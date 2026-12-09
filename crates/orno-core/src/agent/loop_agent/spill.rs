//! Spill of oversized tool output to files the agent can page back.
//!
//! `ScriptRunner` owns the run-scoped directory (`RunSpill`); each agent node
//! gets a subdirectory (`NodeSpill`) that the loop adds to the read-only file
//! tools' roots. Everything written there is already redacted.

use std::io;
use std::path::{Path, PathBuf};

use tokio::io::AsyncWriteExt as _;
use tracing::{debug, warn};

use crate::util::spill::{Fit, create_unique, head_tail_of, safe_component};

/// Excerpt bytes below which a spill note is not worth its overhead; the
/// loop sends a plain excerpt instead.
const MIN_EXCERPT_BYTES: usize = 64;

/// Upper bound on the note's text beside the path: wording, two numbers and a file name.
const NOTE_OVERHEAD_BYTES: usize = 320;

/// The run-scoped directory `<base>/orno-<run_id>`, removed on [`Self::close`]
/// or drop, on a good run and a failed one alike.
pub(crate) struct RunSpill {
    dir: tempfile::TempDir,
}

fn run_dir(base: &Path, run_id: &str) -> PathBuf {
    base.join(format!("orno-{}", safe_component(run_id)))
}

#[cfg(unix)]
fn owned_private(meta: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt as _;
    // No group or other permission bits: the low six mode bits are clear.
    meta.is_dir()
        && meta.mode().trailing_zeros() >= 6
        && meta.uid() == rustix::process::geteuid().as_raw()
}

#[cfg(not(unix))]
fn owned_private(meta: &std::fs::Metadata) -> bool {
    meta.is_dir()
}

impl RunSpill {
    /// Create the directory, owner-only. A leftover of a killed run with the
    /// same id (a resumed run) is replaced when it is ours and private.
    pub(crate) fn create(base: &Path, run_id: &str) -> io::Result<Self> {
        let path = run_dir(base, run_id);
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .expect("run dir name is UTF-8")
            .to_owned();
        let make = || {
            let mut builder = tempfile::Builder::new();
            builder.prefix(&name).rand_bytes(0);
            // `tempfile` follows the umask unless told otherwise.
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                builder.permissions(std::fs::Permissions::from_mode(0o700));
            }
            builder.tempdir_in(base)
        };
        match make() {
            Ok(dir) => Ok(Self { dir }),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                let meta = std::fs::symlink_metadata(&path)?;
                if !owned_private(&meta) {
                    return Err(e);
                }
                warn!(spill.dir = %path.display(), "removing a leftover spill dir of an earlier run");
                std::fs::remove_dir_all(&path)?;
                make().map(|dir| Self { dir })
            },
            Err(e) => Err(e),
        }
    }

    pub(crate) fn path(&self) -> &Path {
        self.dir.path()
    }

    /// Remove the directory, reporting a failure the drop would hide.
    pub(crate) fn close(self) -> io::Result<()> {
        self.dir.close()
    }
}

/// Which of the file readers the agent may call; decides what the note says.
#[derive(Debug, Clone, Copy)]
pub(super) struct Readers {
    pub read: bool,
    pub grep: bool,
}

impl Readers {
    pub(super) fn from_allowed(allowed: &[String]) -> Option<Self> {
        let has = |name: &str| allowed.iter().any(|t| t == name);
        let readers = Self {
            read: has("Read"),
            grep: has("Grep"),
        };
        (readers.read || readers.grep).then_some(readers)
    }

    fn hint(self) -> &'static str {
        match (self.read, self.grep) {
            (true, true) => "Read it with Read offset/limit or Grep",
            (true, false) => "Page through it with Read offset/limit",
            _ => "Search it with Grep",
        }
    }
}

/// One agent node's spill directory.
pub(super) struct NodeSpill {
    dir: PathBuf,
    readers: Readers,
}

impl NodeSpill {
    /// Open `<base>/orno-<run_id>/<node_id>`, creating the node directory.
    /// `None` (with a debug or warn log) when there is no usable run
    /// directory: spilling is then off for this node.
    pub(super) async fn open(
        base: &Path,
        run_id: &str,
        node_id: &str,
        readers: Readers,
    ) -> Option<Self> {
        let run = run_dir(base, run_id);
        let usable = tokio::fs::symlink_metadata(&run)
            .await
            .is_ok_and(|meta| owned_private(&meta));
        if !usable {
            debug!(spill.dir = %run.display(), "no run spill dir; tool output is excerpted only");
            return None;
        }
        let node = run.join(safe_component(node_id));
        let mut builder = tokio::fs::DirBuilder::new();
        #[cfg(unix)]
        builder.mode(0o700);
        match builder.create(&node).await {
            Ok(()) => {},
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {},
            Err(e) => {
                warn!(spill.dir = %node.display(), error = %e, "cannot create the node spill dir; tool output is excerpted only");
                return None;
            },
        }
        // A symlink planted at the node path would turn the read root into
        // wherever it points, so only a real directory is accepted.
        let is_real_dir = tokio::fs::symlink_metadata(&node)
            .await
            .is_ok_and(|meta| meta.is_dir());
        let dir = match tokio::fs::canonicalize(&node).await {
            Ok(dir) if is_real_dir => dir,
            _ => {
                warn!(spill.dir = %node.display(), "node spill path is not a plain directory; tool output is excerpted only");
                return None;
            },
        };
        Some(Self { dir, readers })
    }

    pub(super) fn dir(&self) -> &Path {
        &self.dir
    }

    /// The agent's own roots with this directory last, so relative paths
    /// still resolve against the first root.
    pub(super) fn read_roots(&self, roots: &[PathBuf]) -> Vec<PathBuf> {
        let mut all = roots.to_vec();
        all.push(self.dir.clone());
        all
    }

    /// Whether `cap` leaves room for the note, whatever the file name, and a useful excerpt.
    pub(super) fn fits(&self, cap: usize) -> bool {
        cap >= self.dir.as_os_str().len() + NOTE_OVERHEAD_BYTES + MIN_EXCERPT_BYTES
    }

    /// Save `text` (already redacted) as `<call_id>.txt`, owner-only.
    pub(super) async fn save(&self, call_id: &str, text: &str) -> io::Result<PathBuf> {
        let (mut file, path, _) = create_unique(&self.dir, &safe_component(call_id), "txt").await?;
        file.write_all(text.as_bytes()).await?;
        file.flush().await?;
        Ok(path)
    }

    /// The note, then a head-and-tail excerpt, all within `cap`.
    pub(super) fn feedback(&self, text: &str, cap: usize, path: &Path) -> String {
        let note = format!(
            "[output is {} bytes, over the {cap}-byte limit; the full text is saved at {}. {}.]\n",
            text.len(),
            path.display(),
            self.readers.hint(),
        );
        let fit = Fit {
            budget: cap.saturating_sub(note.len()),
            head_pct: 50,
            counted: true,
        };
        let excerpt = head_tail_of(text, fit);
        format!("{note}{excerpt}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_dir_exists_until_closed() {
        let base = tempfile::TempDir::new().unwrap();
        let spill = RunSpill::create(base.path(), "run_01ABC").unwrap();
        let path = spill.path().to_path_buf();
        assert_eq!(path, base.path().join("orno-run_01ABC"));
        assert!(path.is_dir());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(
                mode & 0o777,
                0o700,
                "other users must not read spilled output"
            );
        }

        spill.close().unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn dropping_the_run_dir_removes_it() {
        let base = tempfile::TempDir::new().unwrap();
        let path = {
            let spill = RunSpill::create(base.path(), "run_drop").unwrap();
            std::fs::write(spill.path().join("f"), "x").unwrap();
            spill.path().to_path_buf()
        };
        assert!(!path.exists());
    }

    #[test]
    fn a_leftover_dir_of_a_killed_run_is_replaced() {
        let base = tempfile::TempDir::new().unwrap();
        let stale = base.path().join("orno-run_again");
        std::fs::create_dir(&stale).unwrap();
        std::fs::write(stale.join("stale"), "x").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&stale, std::fs::Permissions::from_mode(0o700)).unwrap();
        }

        let second = RunSpill::create(base.path(), "run_again").unwrap();
        assert!(!second.path().join("stale").exists());
    }

    #[tokio::test]
    async fn node_dir_is_private_and_rejects_a_planted_symlink() {
        let base = tempfile::TempDir::new().unwrap();
        let outside = tempfile::TempDir::new().unwrap();
        let spill = RunSpill::create(base.path(), "run_n").unwrap();
        let readers = Readers {
            read: true,
            grep: false,
        };

        let node = NodeSpill::open(base.path(), "run_n", "agent#1", readers)
            .await
            .expect("node dir opens");
        assert!(node.dir().is_dir());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(node.dir()).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700);

            std::os::unix::fs::symlink(outside.path(), spill.path().join("agent#2")).unwrap();
            assert!(
                NodeSpill::open(base.path(), "run_n", "agent#2", readers)
                    .await
                    .is_none(),
                "a symlinked node dir must not become a read root",
            );
        }
    }

    #[tokio::test]
    async fn no_run_dir_means_no_spill() {
        let base = tempfile::TempDir::new().unwrap();
        let readers = Readers {
            read: true,
            grep: true,
        };
        assert!(
            NodeSpill::open(base.path(), "run_missing", "n", readers)
                .await
                .is_none()
        );
    }
}
