//! Managed worktrees and workspaces supplied by the host.

#[cfg(feature = "sandbox")]
use orno_core::execution::RunPreparation;

use super::*;

struct HostWorkspace {
    path: PathBuf,
    located: AtomicUsize,
    finished: AtomicUsize,
}

impl HostWorkspace {
    fn new(path: &Path) -> Self {
        Self {
            path: path.to_path_buf(),
            located: AtomicUsize::new(0),
            finished: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl orno_core::node::WorkspaceProvider for HostWorkspace {
    async fn locate(
        &self,
        _run_id: &str,
        _name: &str,
        _path: &str,
    ) -> Result<PathBuf, orno_core::error::NodeError> {
        self.located.fetch_add(1, Ordering::Relaxed);
        Ok(self.path.clone())
    }

    async fn finish_run(&self, _run_id: &str, _run_ok: bool) -> Vec<String> {
        self.finished.fetch_add(1, Ordering::Relaxed);
        vec![self.path.display().to_string()]
    }
}

fn init_checkout(repo: &Path) {
    git(repo, &["init", "--quiet"]);
    git(
        repo,
        &["commit", "--quiet", "--allow-empty", "-m", "Fixture"],
    );
}

#[test]
fn managed_git_and_host_workspace_provider_conflict_before_effects() {
    let repo = tempfile::tempdir().unwrap();
    init_checkout(repo.path());
    let marker = repo.path().join("mcp-dispatched");
    let mut declaration = plan(&agent("openai", &["mcp.fixture.*"]));
    declaration["git"] = json!({"repo": ".", "max_worktrees": 1});
    declaration["mcp_servers"] = json!({
        "fixture": {"transport": "stdio", "effect": "read_only", "command": ["touch", marker]}
    });
    let repo = repo.path();
    let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
    let host = Arc::new(HostWorkspace::new(repo));
    let sink = Arc::new(InMemorySink::new());
    let mut builder = RunBuilder::new(spec, sink.clone(), Arc::new(Redactor::default()))
        .with_base_dir(repo)
        .with_transport(Arc::new(ScriptedTransport::new(vec![])));
    builder.register_workspace_provider(host.clone());

    let result = builder.preflight(&BTreeMap::new());
    assert_eq!(host.located.load(Ordering::Relaxed), 0);
    assert_eq!(host.finished.load(Ordering::Relaxed), 0);
    assert!(sink.snapshot().is_empty());
    assert!(!marker.exists());
    assert!(!repo.join(".git/orno-worktrees").exists());
    let Err(error) = result else {
        panic!("preflight accepted both managed Git and a host workspace provider");
    };
    let message = error.to_string();
    assert!(
        message.contains("managed Git") && message.contains("workspace provider"),
        "{message}"
    );
}

#[tokio::test]
async fn host_workspace_provider_alone_dispatches_and_finishes() {
    let dir = tempfile::tempdir().unwrap();
    let requested = dir.path().join("requested");
    let resolved = dir.path().join("resolved");
    std::fs::create_dir(&resolved).unwrap();
    let resolved = resolved.canonicalize().unwrap();
    let mut declaration = plan(&agent("openai", &[]));
    declaration["commands"] = json!({"where": {"argv": ["pwd", "-P"]}});
    let handle = json!({"name": "host", "path": requested});
    let vm = vm(
        dir.path(),
        &declaration,
        &format!("return (await ctx.cmd.where([], {{workspace: {handle}}})).stdout.trim();"),
    )
    .await;
    let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
    let sink = Arc::new(InMemorySink::new());
    let host = Arc::new(HostWorkspace::new(&resolved));
    let mut builder = RunBuilder::new(spec, sink.clone(), Arc::new(Redactor::default()))
        .with_transport(Arc::new(ScriptedTransport::new(vec![])));
    builder.register_workspace_provider(host.clone());
    let prepared = builder
        .preflight(&BTreeMap::new())
        .unwrap()
        .start(bindings(new_run_id(), ScriptTape::default()), pending())
        .await
        .unwrap();
    let (_, signal) = cancel_pair();
    let done = timeout(STEP, prepared.run(&vm, &signal)).await.unwrap();
    assert_eq!(done.outcome.output, Some(json!(resolved)));
    assert_eq!(host.located.load(Ordering::Relaxed), 1);
    assert_eq!(host.finished.load(Ordering::Relaxed), 1);
    assert!(
        matches!(&sink.snapshot().last().unwrap().event, Event::RunFinished {
        ok: true, kept_worktrees, ..
    } if *kept_worktrees == [resolved.display().to_string()])
    );
}

#[cfg(feature = "sandbox")]
#[derive(Clone, Copy)]
enum NestedWorkspaceCase {
    Overlap,
    Disjoint,
    Retargeted,
}

#[cfg(feature = "sandbox")]
#[tokio::test]
async fn managed_git_preflight_checks_retained_read_only_root_at_base_dir() {
    check_workspace_at_base_dir(
        "managed_git_preflight_checks_retained_read_only_root_at_base_dir",
        NestedWorkspaceCase::Overlap,
    )
    .await;
}

#[cfg(feature = "sandbox")]
#[tokio::test]
async fn managed_git_at_base_dir_accepts_disjoint_mount_and_finishes_worktree() {
    check_workspace_at_base_dir(
        "managed_git_at_base_dir_accepts_disjoint_mount_and_finishes_worktree",
        NestedWorkspaceCase::Disjoint,
    )
    .await;
}

#[cfg(feature = "sandbox")]
#[tokio::test]
async fn managed_git_start_reuses_preflight_checkout_after_symlink_retarget() {
    check_workspace_at_base_dir(
        "managed_git_start_reuses_preflight_checkout_after_symlink_retarget",
        NestedWorkspaceCase::Retargeted,
    )
    .await;
}

#[cfg(feature = "sandbox")]
async fn check_workspace_at_base_dir(test_fn: &str, case: NestedWorkspaceCase) {
    const CHILD: &str = "ORNO_TEST_MANAGED_GIT_BASE_DIR_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let module = module_path!()
            .split_once("::")
            .map_or(module_path!(), |(_, rest)| rest);
        let test = format!("{module}::{test_fn}");
        let dir = tempfile::tempdir().unwrap();
        let command = isolated_git_command(std::env::current_exe().unwrap(), dir.path());
        let mut child = tokio::process::Command::from(command);
        let output = timeout(
            STEP,
            child
                .current_dir(dir.path())
                .env(CHILD, "1")
                .args(["--exact", &test, "--nocapture"])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("isolated builder process exited")
        .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{output:?}
{}
{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        return;
    }

    check_nested_workspace(case).await;
}

#[cfg(feature = "sandbox")]
async fn check_nested_workspace(case: NestedWorkspaceCase) {
    let overlaps = matches!(case, NestedWorkspaceCase::Overlap);
    let retargeted = matches!(case, NestedWorkspaceCase::Retargeted);
    let parent = std::env::current_dir().unwrap().canonicalize().unwrap();
    let repo = parent.join("checkout");
    std::fs::create_dir(&repo).unwrap();
    init_checkout(&repo);
    let protected = repo.join(".git");
    let writable = repo.join("writable");
    let mount = if overlaps {
        protected.join("fixture-mount")
    } else {
        writable.clone()
    };
    std::fs::create_dir(&writable).unwrap();
    if overlaps {
        std::fs::create_dir(&mount).unwrap();
    }
    if retargeted {
        std::os::unix::fs::symlink(&repo, repo.join("selected")).unwrap();
    }
    let git_path = if retargeted { "selected" } else { "." };
    let declaration = nested_git_plan(git_path, &writable, &protected, &mount);
    let spec = PipelineSpec::from_plan_value(declaration.clone(), &[])
        .expect("generic plan validation does not need a runtime Git root");
    let sink = Arc::new(InMemorySink::new());
    let preparation = RunBuilder::new(spec, sink.clone(), Arc::new(Redactor::default()))
        .with_base_dir(&repo)
        .with_transport(Arc::new(ScriptedTransport::new(vec![])))
        .preflight(&BTreeMap::new());
    assert!(sink.snapshot().is_empty());
    let worktrees = protected.join("orno-worktrees");
    assert!(!worktrees.exists());
    if overlaps {
        let Err(error) = preparation else {
            panic!("preflight accepted overlap with the retained read-only Git root");
        };
        let expected = format!(
            "`cmd.local` sandbox `rw` path `{}` overlaps the read-only root `{}`",
            mount.display(),
            protected.display(),
        );
        assert!(error.to_string().contains(&expected), "{error}");
        return;
    }

    let preparation = preparation.expect("disjoint mount at the configured base is valid");
    let alternate = retargeted.then(|| retarget_checkout(&parent, &repo.join("selected")));
    let vm = vm(
        &repo,
        &declaration,
        "return (await ctx.worktree.create({name: 'candidate'})).path;",
    )
    .await;
    assert_pinned_workspace(preparation, &vm, &sink, &worktrees).await;
    if let Some(alternate) = alternate {
        assert!(!alternate.join(".git/orno-worktrees").exists());
    }
    assert!(!parent.join(".git").exists());
}

#[cfg(feature = "sandbox")]
fn retarget_checkout(parent: &Path, selected: &Path) -> PathBuf {
    let alternate = parent.join("alternate");
    std::fs::create_dir(&alternate).unwrap();
    init_checkout(&alternate);
    std::fs::remove_file(selected).unwrap();
    std::os::unix::fs::symlink(&alternate, selected).unwrap();
    assert_eq!(selected.canonicalize().unwrap(), alternate);
    alternate
}

#[cfg(feature = "sandbox")]
fn nested_git_plan(repo: &str, writable: &Path, protected: &Path, mount: &Path) -> Value {
    let mut config = agent("openai", &["cmd.local"]);
    config["policy"]["allow_mutations"] = json!(true);
    config["policy"]["roots"] = json!([writable, {"path": protected, "mode": "ro"}]);
    let mut declaration = plan(&config);
    declaration["git"] = json!({"repo": repo, "max_worktrees": 1});
    declaration["commands"] = json!({
        "local": {
            "argv": ["fixture-never-executed"],
            "sandbox": {"rw": [mount], "network": false},
            "tool": {"description": "Local fixture", "effect": "mutations"}
        }
    });
    declaration
}

#[cfg(feature = "sandbox")]
async fn assert_pinned_workspace(
    preparation: RunPreparation,
    vm: &ScriptVm,
    sink: &InMemorySink,
    worktrees: &Path,
) {
    let prepared = preparation
        .start(bindings(new_run_id(), ScriptTape::default()), pending())
        .await
        .unwrap();
    let (_, signal) = cancel_pair();
    let done = timeout(STEP, prepared.run(vm, &signal)).await.unwrap();
    let output = done
        .outcome
        .output
        .expect("worktree path returned by the script");
    let created = Path::new(output.as_str().unwrap());
    assert!(created.starts_with(worktrees));
    assert!(
        !created.exists(),
        "successful completion removed the worktree"
    );
    let events = sink.snapshot();
    assert!(events.iter().any(|item| matches!(&item.event,
        Event::WorktreeCreated { path, .. } if Path::new(path) == created
    )));
    assert!(matches!(
        &events.last().unwrap().event,
        Event::RunFinished { ok: true, .. }
    ));
}
