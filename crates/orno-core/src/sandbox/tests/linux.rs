//! Real `bwrap` launches and the arguments they get.

mod argv;
mod bash_tool;
mod bash_tool_links;
mod confinement;
mod lookup;
mod runtime;

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt as _;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use super::*;
use crate::error::{NodeError, ToolError};
use crate::events::{Redactor, ToolDenialCode};
use crate::node::{NodeExecutor, NodeRequest, ShellExecutor, ShellNodeRequest};
use crate::sandbox::probe_test::{Probe, with_heartbeat};
use crate::tool::{BashHandler, ToolHandler, ToolInvocation, WriteHandler};

fn bwrap() -> Arc<dyn SandboxBackend> {
    Arc::new(Bwrap::locate().expect("bubblewrap is required to run the sandbox tests"))
}

/// The directory tests run in, which a sandboxed command starts in.
fn here() -> PathBuf {
    std::env::current_dir()
        .and_then(|dir| dir.canonicalize())
        .expect("current dir")
}

async fn run(
    sandbox: Option<SandboxSpec>,
    bwrap: Option<Arc<dyn SandboxBackend>>,
    argv: &[&str],
    env: BTreeMap<String, String>,
    timeout: Option<Duration>,
) -> Result<Value, NodeError> {
    let secrets = BTreeMap::from([("T".to_string(), "s3cret-value".to_string())]);
    let exec = ShellExecutor::with_config(
        Arc::new(crate::events::InMemorySink::new()),
        1 << 20,
        Arc::new(Redactor::new(&secrets)),
    )
    .with_sandbox(bwrap);
    let request = NodeRequest::Shell(ShellNodeRequest {
        command: argv[0].to_string(),
        args: argv[1..].iter().map(ToString::to_string).collect(),
        stdin: None,
        env,
        timeout,
        sandbox,
        cwd: None,
    });
    exec.execute("run_test", "n", request)
        .await
        .map(|r| r.output)
}

fn bash_in(rw: &Path) -> (BashHandler, SandboxSpec, Vec<Root>) {
    let sandbox = spec(&[], &[rw], false);
    (
        BashHandler::with_sandbox(Some(bwrap())),
        sandbox,
        vec![Root::rw(rw)],
    )
}

async fn bash(
    handler: &BashHandler,
    sandbox: &SandboxSpec,
    roots: &[Root],
    args: Value,
) -> Result<String, ToolError> {
    let inv = ToolInvocation {
        sandbox: Some(sandbox),
        ..ToolInvocation::for_test_with_roots("c1", roots)
    };
    handler.invoke(inv, args).await
}

fn canonical_tmp() -> (TempDir, PathBuf) {
    let dir = tmp();
    let path = dir.path().canonicalize().expect("canonical");
    (dir, path)
}
