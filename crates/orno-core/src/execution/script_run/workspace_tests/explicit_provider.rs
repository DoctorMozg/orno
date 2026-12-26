//! Workspaces resolved by an embedder's own provider.

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::error::NodeError;
use crate::events::InMemorySink;
use crate::node::{ShellExecutor, WorkspaceProvider, WorktreeExecutor};

#[derive(Debug, PartialEq, Eq)]
enum ProviderCall {
    Locate {
        run_id: String,
        name: String,
        path: PathBuf,
    },
    Finish {
        run_id: String,
        ok: bool,
    },
}

struct StandaloneProvider {
    directory: PathBuf,
    calls: Mutex<Vec<ProviderCall>>,
}

#[async_trait::async_trait]
impl WorkspaceProvider for StandaloneProvider {
    async fn locate(&self, run_id: &str, name: &str, path: &str) -> Result<PathBuf, NodeError> {
        self.calls
            .lock()
            .expect("provider calls")
            .push(ProviderCall::Locate {
                run_id: run_id.to_owned(),
                name: name.to_owned(),
                path: PathBuf::from(path),
            });
        Ok(self.directory.clone())
    }

    async fn finish_run(&self, run_id: &str, run_ok: bool) -> Vec<String> {
        self.calls
            .lock()
            .expect("provider calls")
            .push(ProviderCall::Finish {
                run_id: run_id.to_owned(),
                ok: run_ok,
            });
        vec![self.directory.to_str().expect("provider path").to_owned()]
    }
}

#[tokio::test]
async fn a_standalone_provider_supplies_the_bound_cwd_and_retained_path() {
    let supplied_dir = tempfile::tempdir().expect("handle directory");
    let provider_dir = tempfile::tempdir().expect("provider directory");
    let supplied = supplied_dir.path().canonicalize().expect("handle path");
    let resolved = provider_dir.path().canonicalize().expect("provider path");
    assert_ne!(supplied, resolved);
    let handle = json!({ "name": "standalone", "path": supplied });
    let s = script(
        &spec(),
        &format!(r#"return (await ctx.cmd.pwd(["-P"], {{ workspace: {handle} }})).stdout.trim();"#),
    );
    let sink = Arc::new(InMemorySink::new());
    let provider = Arc::new(StandaloneProvider {
        directory: resolved.clone(),
        calls: Mutex::default(),
    });
    let mut registry = NodeRegistry::new();
    registry.register("shell", Arc::new(ShellExecutor::default()));
    registry.register_workspace_provider(provider.clone());

    let done = run_with_registry(&s, registry, sink.clone(), ScriptTape::default()).await;

    assert!(done.ok, "{done:?}");
    assert!(done.failed_nodes.is_empty(), "{done:?}");
    assert_eq!(done.output, Some(json!(resolved)));
    assert_eq!(
        *provider.calls.lock().expect("provider calls"),
        [
            ProviderCall::Locate {
                run_id: "run_test".to_string(),
                name: "standalone".to_string(),
                path: supplied,
            },
            ProviderCall::Finish {
                run_id: "run_test".to_string(),
                ok: true,
            },
        ]
    );
    let expected = [resolved.to_str().expect("provider path")];
    assert_eq!(done.kept_worktrees, expected);
    assert!(matches!(
        &sink.snapshot().last().expect("run finished").event,
        Event::RunFinished { ok: true, kept_worktrees, .. } if *kept_worktrees == expected
    ));
    assert!(resolved.is_dir());
}

async fn record_resume_prefix(value: &mut Value, marker: &Path) -> (ReplayTape, String) {
    value["commands"]["prefix"] = json!({
        "argv": ["sh", "-c", "touch \"$1\" && printf 'recorded prefix'", "resume-fixture"]
    });
    let call = format!("(await ctx.cmd.prefix({})).stdout", json!([marker]));
    let prefix = script(value, &format!("return {call};"));
    let path = prefix.dir.path().join("prefix.ndjson");
    let original = run_script_with(
        &prefix,
        FakeTransport::echo(),
        1,
        TapeSetup {
            record_to: Some(path.clone()),
            ..TapeSetup::default()
        },
    )
    .await;
    assert_eq!(output(&original), json!("recorded prefix"));
    std::fs::remove_file(marker).expect("recording ran the prefix");
    let tape = ReplayTape::load(&path, OnMiss::GoLive).expect("recording loads");
    assert_eq!(tape.unused(), 1);
    let verify =
        format!(r#"if ({call} !== "recorded prefix") throw new Error("prefix was not replayed");"#);
    (tape, verify)
}

#[rstest::rstest]
#[case::succeeded(false, false)]
#[case::failed(true, false)]
#[case::resumed_success(false, true)]
#[tokio::test]
async fn an_explicit_provider_binds_commands_and_finalizes_real_checkouts(
    #[case] fail: bool,
    #[case] resume: bool,
) {
    let fx = Fixture::new();
    let mut value = spec();
    value["commands"]["touch"] = json!({
        "argv": ["sh", "-c", "test \"$(pwd -P)\" = \"$1\" && touch keep.txt", "workspace-fixture"]
    });
    let marker = fx.path().join("prefix-launched");
    let (replay, verify_prefix) = if resume {
        let (tape, verify) = record_resume_prefix(&mut value, &marker).await;
        (Some(tape), verify)
    } else {
        (None, String::new())
    };
    let after_commands = if fail {
        "throw new Error(cwd);"
    } else {
        "return cwd;"
    };
    let s = script(
        &value,
        &format!(
            r#"{verify_prefix}
                   const clean = await ctx.worktree.create({{ name: "clean" }});
                   const dirty = await ctx.worktree.create({{ name: "dirty" }});
                   const cwd = (await ctx.cmd.pwd([], {{ workspace: clean }})).stdout.trim();
                   await ctx.cmd.touch([dirty.path], {{ workspace: dirty }});
                   {after_commands}"#
        ),
    );
    let sink = Arc::new(InMemorySink::new());
    let worktrees = Arc::new(WorktreeExecutor::new(fx.path(), sink.clone()));
    let mut registry = NodeRegistry::new();
    registry.register("worktree", worktrees.clone());
    registry.register("shell", Arc::new(ShellExecutor::default()));
    registry.register_workspace_provider(worktrees);
    let tape = ScriptTape {
        replay,
        ..ScriptTape::default()
    };

    let done = run_with_registry(&s, registry, sink.clone(), tape).await;
    assert!(
        !marker.exists(),
        "resume launched the already recorded command"
    );

    let clean = fx.run_dir().join("clean");
    let dirty = fx.run_dir().join("dirty");
    let cwd = clean.to_str().expect("clean checkout path");
    assert_eq!(done.ok, !fail, "{done:?}");
    assert!(done.failed_nodes.is_empty(), "{done:?}");
    if fail {
        let Some(RunFailure::Exception { message, .. }) = &done.error else {
            panic!("expected the deliberate exception after the commands: {done:?}");
        };
        assert_eq!(message, cwd);
    } else {
        assert_eq!(done.output, Some(json!(cwd)));
    }
    assert_eq!(clean.exists(), fail);
    assert!(dirty.join("keep.txt").is_file());
    let expected: Vec<_> = if fail {
        vec![clean, dirty]
    } else {
        vec![dirty]
    };
    let expected: Vec<_> = expected
        .into_iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    assert_eq!(done.kept_worktrees, expected);
    assert!(matches!(
        &sink.snapshot().last().expect("run finished").event,
        Event::RunFinished { ok, kept_worktrees, .. } if *ok != fail && *kept_worktrees == expected
    ));
}

#[derive(Default)]
struct ReplayProvider(AtomicUsize);

#[async_trait::async_trait]
impl WorkspaceProvider for ReplayProvider {
    async fn locate(&self, _: &str, _: &str, path: &str) -> Result<PathBuf, NodeError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(PathBuf::from(path))
    }

    async fn finish_run(&self, _: &str, _: bool) -> Vec<String> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Vec::new()
    }
}

pub(super) async fn assert_strict_replay_skips_provider(
    s: &Script,
    tape_path: &Path,
    repo: &Path,
    expected: Option<&Value>,
) {
    let sink = Arc::new(InMemorySink::new());
    let provider = Arc::new(ReplayProvider::default());
    let mut registry = NodeRegistry::new();
    registry.register_workspace_provider(provider.clone());
    assert!(registry.workspace_provider().is_some());
    let tape = ScriptTape {
        replay: Some(ReplayTape::load(tape_path, OnMiss::Fail).expect("recording loads")),
        ..ScriptTape::default()
    };

    let replayed = run_with_registry(s, registry, sink, tape).await;

    assert_eq!(provider.0.load(Ordering::Relaxed), 0, "provider calls");
    assert!(replayed.ok, "{replayed:?}");
    assert_eq!(replayed.output.as_ref(), expected);
    assert!(replayed.failed_nodes.is_empty());
    assert!(replayed.kept_worktrees.is_empty());
    assert!(!repo.exists(), "replay recreated the repository");
}
