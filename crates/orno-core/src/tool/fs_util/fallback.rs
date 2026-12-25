//! Non-Unix fallback atomic file mutation via `tempfile::NamedTempFile`.

use std::fs::File;
use std::io::{self, Write as _};
use std::path::Path;

use crate::error::ToolError;

use super::super::path_guard::{Access, ensure_regular_file};
use super::{CommitIdentity, Mutation, file_error, identity_denial};

pub(super) struct Target<'a> {
    path: &'a Path,
    parent: &'a Path,
    ancestor: &'a Path,
    mutation: Mutation,
}

impl<'a> Target<'a> {
    pub(super) fn prepare(
        root: &Path,
        path: &'a Path,
        mutation: Mutation,
    ) -> Result<Self, ToolError> {
        let parent = path.parent().ok_or_else(identity_denial)?;
        let mut ancestor = parent;
        if mutation == Mutation::Write {
            while let Err(e) = ancestor.symlink_metadata() {
                if e.kind() != io::ErrorKind::NotFound {
                    return Err(file_error(mutation.name(), ancestor, e));
                }
                ancestor = ancestor.parent().ok_or_else(identity_denial)?;
            }
        }
        if !ancestor.starts_with(root) {
            return Err(identity_denial());
        }
        verify_canonical_directory(mutation, ancestor)?;
        Ok(Self {
            path,
            parent,
            ancestor,
            mutation,
        })
    }

    pub(super) fn commit(
        self,
        _identity: CommitIdentity,
        transform: impl FnOnce(Option<File>, &Path) -> Result<Vec<u8>, ToolError>,
        check_grant: impl FnOnce(&Path) -> Result<(), ToolError>,
    ) -> Result<(), ToolError> {
        let path = self.path;
        let parent = self.parent;
        let io = |e| file_error(self.mutation.name(), path, e);
        if self.mutation == Mutation::Write {
            verify_canonical_directory(self.mutation, self.ancestor)?;
            std::fs::create_dir_all(parent).map_err(io)?;
        }
        verify_canonical_directory(self.mutation, parent)?;
        ensure_regular_file(path, Access::Write, true)?;
        let input = if self.mutation == Mutation::Edit {
            Some(File::open(path).map_err(io)?)
        } else {
            None
        };
        let content = transform(input, path)?;
        let mut temp = tempfile::NamedTempFile::new_in(parent).map_err(io)?;
        temp.as_file_mut().write_all(&content).map_err(io)?;
        match path.symlink_metadata() {
            Ok(meta) if meta.is_file() => temp
                .as_file()
                .set_permissions(meta.permissions())
                .map_err(io)?,
            Ok(_) => return Err(identity_denial()),
            Err(e) if e.kind() == io::ErrorKind::NotFound && self.mutation == Mutation::Write => {},
            Err(e) => return Err(io(e)),
        }
        temp.as_file().sync_all().map_err(io)?;
        check_grant(self.ancestor)?;
        verify_canonical_directory(self.mutation, parent)?;
        ensure_regular_file(path, Access::Write, true)?;
        temp.persist(path).map_err(|e| io(e.error))?;
        Ok(())
    }
}

fn verify_canonical_directory(mutation: Mutation, path: &Path) -> Result<(), ToolError> {
    let actual = path
        .canonicalize()
        .map_err(|e| file_error(mutation.name(), path, e))?;
    if actual == path {
        Ok(())
    } else {
        Err(identity_denial())
    }
}
