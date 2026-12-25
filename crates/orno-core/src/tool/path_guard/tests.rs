mod dangling_links;
mod jail;
mod root_modes;
mod several_roots;

use super::*;
use crate::pipeline::RootMode;
use std::fs;

fn assert_denied(got: Result<PathBuf, ToolError>, want: ToolDenialCode) -> String {
    match got {
        Err(ToolError::Denied { code, reason }) if code == want => reason,
        other => panic!("expected {want:?}, got {other:?}"),
    }
}
