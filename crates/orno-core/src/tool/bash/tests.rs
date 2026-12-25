mod bash_env;
mod cwd;
#[cfg(unix)]
mod projection;
mod run;
mod sandbox;
#[cfg(unix)]
mod timeout;

use super::*;
use crate::pipeline::Root;

use serde_json::json;
use tempfile::TempDir;
