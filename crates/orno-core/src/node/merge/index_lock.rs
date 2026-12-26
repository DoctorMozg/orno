//! Source index locking, snapshotting, crash recovery, and atomic replacement.

use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use crate::error::{MergeError, WorktreeError};

use super::super::worktree::{CheckoutHead, SOURCE_INDEX_PENDING};
use super::source::{Source, SourceCommitGuard};

pub(super) struct SourceIndexLock {
    dir: PathBuf,
}

impl SourceIndexLock {
    pub(super) fn acquire(dir: &Path) -> Result<Self, WorktreeError> {
        let path = dir.join("index.lock");
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|err| index_io("lock the source index at", &path, err))?;
        Ok(Self {
            dir: dir.to_owned(),
        })
    }

    pub(super) fn snapshot(&self, dir: &Path) -> Result<(), WorktreeError> {
        let index = self.dir.join("index");
        if is_index_file(&index)? {
            let original = dir.join("original");
            fs::copy(&index, &original)
                .map_err(|err| index_io("snapshot the source index at", &original, err))?;
            let prepared = dir.join("index");
            fs::copy(&original, &prepared)
                .map_err(|err| index_io("prepare the private source index at", &prepared, err))?;
        }
        Ok(())
    }

    pub(super) fn retain(&self, guard: SourceCommitGuard) -> Result<PathBuf, WorktreeError> {
        let pending = self.dir.join(SOURCE_INDEX_PENDING);
        if path_exists(&pending)? {
            return Err(index_io(
                "prepare another source commit with recovery pending at",
                &pending,
                io::Error::new(ErrorKind::AlreadyExists, "retry source index recovery"),
            ));
        }
        // Keep the candidate discoverable if the Git future is dropped after publishing.
        fs::rename(guard.dir.path(), &pending)
            .map_err(|err| index_io("retain the source index at", &pending, err))?;
        drop(guard.dir.keep());
        Ok(pending)
    }

    pub(super) async fn reconcile(
        &self,
        source: &Source<'_>,
    ) -> Result<Option<String>, MergeError> {
        let pending = self.dir.join(SOURCE_INDEX_PENDING);
        if !path_exists(&pending)? {
            return Ok(None);
        }
        let approved = pending.join("approved");
        if !path_exists(&approved)? {
            self.retire(&pending)?;
            return Ok(None);
        }
        let sha = fs::read_to_string(&approved)
            .map_err(|err| index_io("read the approved source SHA from", &approved, err))?;
        let sha = sha.trim();
        let refusal = |detail: String| MergeError::SourceCommitIndexInstall {
            name: source.name.to_string(),
            sha: sha.to_string(),
            detail,
        };
        let expected = pending.join("expected");
        let expected = fs::read_to_string(&expected).map_err(|err| {
            refusal(index_io("read the original source checkout at", &expected, err).to_string())
        })?;
        let (reference, old) = expected.trim_end().split_once('\n').ok_or_else(|| {
            refusal("the original source checkout record is incomplete".to_string())
        })?;
        let head = CheckoutHead::read(&source.tree)
            .await
            .map_err(|err| refusal(err.to_string()))?;
        if head.reference == reference
            && head.sha == old
            && !path_exists(&pending.join("published"))?
        {
            self.retire(&pending)?;
            return Ok(None);
        }
        if head.reference != reference || head.sha != sha {
            return Err(refusal(format!(
                "the checkout is {} at {}, expected {reference} at {sha}",
                head.reference, head.sha,
            )));
        }
        self.install(&pending)
            .map_err(|err| refusal(err.to_string()))?;
        self.retire(&pending)?;
        tracing::event!(
            target: "orno_core::node::merge",
            tracing::Level::DEBUG,
            worktree.name = %source.name,
            source.sha = %sha,
            "reconciled the source index"
        );
        Ok(Some(sha.to_string()))
    }

    fn install(&self, pending: &Path) -> Result<(), WorktreeError> {
        let index = self.dir.join("index");
        let current = read_index(&index)?;
        let prepared = pending.join("index");
        let candidate = fs::read(&prepared)
            .map_err(|err| index_io("read the prepared source index at", &prepared, err))?;
        if current.as_deref() == Some(candidate.as_slice()) {
            return Ok(());
        }
        if current != read_index(&pending.join("original"))? {
            return Err(index_io(
                "replace the changed source index at",
                &index,
                io::Error::new(ErrorKind::InvalidData, "it differs from the original index"),
            ));
        }
        let replacement = pending.join("replacement");
        fs::copy(&prepared, &replacement).map_err(|err| {
            index_io("prepare the replacement source index at", &replacement, err)
        })?;
        fs::rename(&replacement, &index)
            .map_err(|err| index_io("install the prepared source index at", &index, err))
    }

    fn retire(&self, pending: &Path) -> Result<(), WorktreeError> {
        // Retire the record atomically so cleanup cannot leave half a recovery record.
        let cleanup = tempfile::tempdir_in(&self.dir).map_err(|err| {
            index_io("create a source index cleanup directory in", &self.dir, err)
        })?;
        fs::rename(pending, cleanup.path().join("finished"))
            .map_err(|err| index_io("retire source index recovery at", pending, err))
    }
}

fn read_index(path: &Path) -> Result<Option<Vec<u8>>, WorktreeError> {
    if !is_index_file(path)? {
        return Ok(None);
    }
    fs::read(path)
        .map(Some)
        .map_err(|err| index_io("read the source index at", path, err))
}

fn is_index_file(path: &Path) -> Result<bool, WorktreeError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(true),
        Ok(_) => Err(index_io(
            "read the source index at",
            path,
            io::Error::new(ErrorKind::InvalidData, "the path is not a regular file"),
        )),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(err) => Err(index_io("inspect the source index at", path, err)),
    }
}

impl Drop for SourceIndexLock {
    fn drop(&mut self) {
        let path = self.dir.join("index.lock");
        if let Err(error) = fs::remove_file(&path) {
            tracing::event!(
                target: "orno_core::node::merge",
                tracing::Level::WARN,
                index.path = %path.display(),
                %error,
                "could not release the source index lock"
            );
        }
    }
}

pub(super) fn path_exists(path: &Path) -> Result<bool, WorktreeError> {
    path.try_exists()
        .map_err(|err| index_io("check", path, err))
}

pub(super) fn index_io(operation: &str, path: &Path, source: io::Error) -> WorktreeError {
    WorktreeError::Io {
        context: format!("cannot {operation} {}: {source}", path.display()),
        source,
    }
}
