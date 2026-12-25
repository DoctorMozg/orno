use super::roots::{check_child_roots, check_child_shell};
use super::*;
use crate::agent::LoopAgent;
use crate::events::ToolDenialCode;
use crate::pipeline::{OnHistoryOverflow, Root, RootMode};
use std::path::Path;

fn policy(allow_mutations: bool, allow_network: bool) -> AgentPolicy {
    AgentPolicy {
        max_iterations: 1,
        max_total_tokens: 1_000,
        max_output_tokens: None,
        max_cost_usd: None,
        max_tool_calls: 1,
        max_subagent_depth: 0,
        max_tool_output_bytes: None,
        allow_mutations,
        allow_network,
        allow_context_writes: false,
        allowed_domains: Vec::new(),
        blocked_domains: Vec::new(),
        max_parse_retries: 0,
        on_tool_denied: Default::default(),
        on_unknown_tool: Default::default(),
        max_output_corrections: None,
        on_iteration_limit: Default::default(),
        roots: Vec::new(),
        search: Default::default(),
        bash_env: Default::default(),
        max_message_history_bytes: None,
        on_history_overflow: OnHistoryOverflow::Truncate,
        unconfined_shell: false,
        sandbox: None,
    }
}

#[test]
fn effect_from_policy_four_quadrants() {
    // One row per combination of the two booleans. A new
    // row must be added here before a new `AgentPolicy` flag can
    // widen the effect surface at the subagent boundary.
    let cases: &[(bool, bool, ToolEffect)] = &[
        (false, false, ToolEffect::ReadOnly),
        (true, false, ToolEffect::Mutations),
        (false, true, ToolEffect::Network),
        (true, true, ToolEffect::MutationsAndNetwork),
    ];
    for &(mutations, network, expected) in cases {
        let got = effect_from_policy(&policy(mutations, network));
        assert_eq!(
            got, expected,
            "expected effect {expected:?} for (allow_mutations={mutations}, allow_network={network}), got {got:?}",
        );
    }
}

fn child_with_roots(roots: Vec<Root>) -> SubagentHandler {
    let config = AgentConfig {
        model: "gpt-5".into(),
        effort: None,
        provider: "openai".into(),
        system: None,
        allowed_tools: Vec::new(),
        output_schema: None,
        base_url: None,
        headers: std::collections::BTreeMap::new(),
        price: None,
        retry: None,
        middleware: crate::middleware::MiddlewareConfig::default(),
        policy: AgentPolicy {
            roots,
            ..policy(false, false)
        },
    };
    SubagentHandler::new(
        "subagent.child".into(),
        "child".into(),
        config,
        Weak::<LoopAgent>::new(),
        Arc::new(crate::events::InMemorySink::new()),
    )
}

/// `repo/{sub,vendor/x,src}`, `docs/api` and `elsewhere` under one temp dir, so roots canonicalize.
fn parent_tree() -> tempfile::TempDir {
    let base = tempfile::TempDir::new().expect("create tempdir");
    for dir in [
        "repo/sub",
        "repo/vendor/x",
        "repo/src",
        "docs/api",
        "elsewhere",
    ] {
        std::fs::create_dir_all(base.path().join(dir)).expect("mkdir");
    }
    base
}

fn under(base: &Path, roots: &[(&str, RootMode)]) -> Vec<Root> {
    roots
        .iter()
        .map(|&(rel, mode)| match mode {
            RootMode::Rw => Root::rw(base.join(rel)),
            RootMode::Ro => Root::ro(base.join(rel)),
        })
        .collect()
}

fn check(parent: &[Root], child: Vec<Root>) -> Result<(), ToolError> {
    let inv = ToolInvocation::for_test_with_roots("call-1", parent);
    let handler = child_with_roots(child);
    check_child_roots(
        &handler.child_agent_name,
        inv.roots,
        &handler.child_config.policy.roots,
    )
}

fn assert_outcome(got: Result<(), ToolError>, expected: Option<ToolDenialCode>) {
    match (got, expected) {
        (Ok(()), None) => {},
        (Err(ToolError::Denied { code, .. }), Some(want)) => assert_eq!(code, want),
        (got, want) => panic!("expected denial {want:?}, got {got:?}"),
    }
}

const ESCAPE: Option<ToolDenialCode> = Some(ToolDenialCode::SubagentRootEscape);

// Parent: rw `repo`, ro `docs`.
#[rstest::rstest]
#[case::rw_inside_parent_rw(&[("repo/sub", RootMode::Rw)], None)]
#[case::ro_inside_parent_rw(&[("repo", RootMode::Rw), ("repo/vendor", RootMode::Ro)], None)]
#[case::ro_inside_parent_ro(&[("repo", RootMode::Rw), ("docs/api", RootMode::Ro)], None)]
#[case::rw_inside_parent_ro(&[("docs/api", RootMode::Rw)], ESCAPE)]
#[case::later_rw_inside_parent_ro(&[("repo", RootMode::Rw), ("docs", RootMode::Rw)], ESCAPE)]
#[case::outside_every_parent_root(&[("elsewhere", RootMode::Ro)], ESCAPE)]
#[case::missing_child_root(&[("repo/gone", RootMode::Rw)], ESCAPE)]
#[case::dotdot_in_child_root(&[("repo/sub/../src", RootMode::Rw)], ESCAPE)]
fn subagent_child_roots_respect_parent_root_modes(
    #[case] child: &[(&str, RootMode)],
    #[case] expected: Option<ToolDenialCode>,
) {
    let base = parent_tree();
    let parent = under(
        base.path(),
        &[("repo", RootMode::Rw), ("docs", RootMode::Ro)],
    );

    assert_outcome(check(&parent, under(base.path(), child)), expected);
}

// Parent: rw `repo`, ro `repo/vendor`, built in code (validation refuses the overlap).
#[rstest::rstest]
#[case::rw_containing_parent_ro(&[("repo", RootMode::Rw)], ESCAPE)]
#[case::rw_equal_to_parent_ro(&[("repo/vendor", RootMode::Rw)], ESCAPE)]
#[case::rw_under_parent_ro(&[("repo/vendor/x", RootMode::Rw)], ESCAPE)]
#[case::rw_beside_parent_ro(&[("repo/src", RootMode::Rw)], None)]
#[case::ro_containing_parent_ro(&[("repo", RootMode::Ro)], None)]
#[case::copy_of_parent_roots(&[("repo", RootMode::Rw), ("repo/vendor", RootMode::Ro)], ESCAPE)]
fn subagent_child_roots_against_a_nested_parent_ro_root(
    #[case] child: &[(&str, RootMode)],
    #[case] expected: Option<ToolDenialCode>,
) {
    let base = parent_tree();
    let parent = under(
        base.path(),
        &[("repo", RootMode::Rw), ("repo/vendor", RootMode::Ro)],
    );

    assert_outcome(check(&parent, under(base.path(), child)), expected);
}

#[cfg(unix)]
#[test]
fn subagent_child_rw_root_symlinked_to_a_nested_parent_ro_root_is_refused() {
    let base = parent_tree();
    std::os::unix::fs::symlink(
        base.path().join("repo/vendor"),
        base.path().join("repo/link"),
    )
    .expect("symlink");
    let parent = under(
        base.path(),
        &[("repo", RootMode::Rw), ("repo/vendor", RootMode::Ro)],
    );

    let got = check(&parent, under(base.path(), &[("repo/link", RootMode::Rw)]));

    assert_outcome(got, ESCAPE);
}

#[cfg(unix)]
#[test]
fn subagent_child_rw_root_symlinked_to_a_parent_ro_root_is_refused() {
    let base = parent_tree();
    std::os::unix::fs::symlink(base.path().join("docs"), base.path().join("repo/docs_link"))
        .expect("symlink");
    let parent = under(
        base.path(),
        &[("repo", RootMode::Rw), ("docs", RootMode::Ro)],
    );

    let got = check(
        &parent,
        under(base.path(), &[("repo/docs_link", RootMode::Rw)]),
    );

    assert_outcome(got, ESCAPE);
}

#[cfg(unix)]
#[test]
fn subagent_child_ro_root_symlinked_outside_every_parent_root_is_refused() {
    let base = parent_tree();
    std::os::unix::fs::symlink(
        base.path().join("elsewhere"),
        base.path().join("repo/out_link"),
    )
    .expect("symlink");
    let parent = under(
        base.path(),
        &[("repo", RootMode::Rw), ("docs", RootMode::Ro)],
    );

    let got = check(
        &parent,
        under(base.path(), &[("repo/out_link", RootMode::Ro)]),
    );

    assert_outcome(got, ESCAPE);
}

#[test]
fn subagent_unresolvable_parent_root_refuses_the_child() {
    let base = parent_tree();
    let parent = under(
        base.path(),
        &[("repo", RootMode::Rw), ("gone", RootMode::Ro)],
    );

    let got = check(&parent, under(base.path(), &[("repo/sub", RootMode::Ro)]));

    match got {
        Err(ToolError::Denied {
            code: ToolDenialCode::SubagentRootEscape,
            reason,
        }) => assert!(reason.contains("cannot be resolved"), "{reason}"),
        other => panic!("expected subagent_root_escape, got {other:?}"),
    }
}

#[derive(Clone, Copy, Debug)]
enum Shape {
    BashNoRoots,
    BashNoSandbox,
    BashUnconfined,
    BashSandboxed,
    WebOnlyNoRoots,
}

fn shaped_child(base: &Path, shape: Shape) -> AgentConfig {
    let mut config = child_with_roots(under(base, &[("repo/sub", RootMode::Rw)])).child_config;
    config.allowed_tools = vec!["Bash".to_string()];
    config.policy.sandbox = Some(crate::sandbox::SandboxSpec {
        ro: Vec::new(),
        rw: Vec::new(),
        network: false,
    });
    match shape {
        Shape::BashNoRoots => config.policy.roots.clear(),
        Shape::BashNoSandbox => config.policy.sandbox = None,
        Shape::BashUnconfined => config.policy.unconfined_shell = true,
        Shape::BashSandboxed => {},
        Shape::WebOnlyNoRoots => {
            config.allowed_tools = vec!["WebFetch".to_string()];
            config.policy.roots.clear();
            config.policy.sandbox = None;
        },
    }
    config
}

#[rstest::rstest]
#[case::bash_with_no_roots(Shape::BashNoRoots, ESCAPE)]
#[case::bash_with_no_sandbox(Shape::BashNoSandbox, ESCAPE)]
#[case::bash_with_unconfined_shell(Shape::BashUnconfined, ESCAPE)]
#[case::bash_sandboxed_in_its_roots(Shape::BashSandboxed, None)]
#[case::web_only_with_no_roots(Shape::WebOnlyNoRoots, None)]
fn subagent_bash_child_of_a_parent_with_an_ro_root_needs_sandboxed_roots(
    #[case] shape: Shape,
    #[case] expected: Option<ToolDenialCode>,
) {
    let base = parent_tree();
    let parent = under(
        base.path(),
        &[("repo", RootMode::Rw), ("docs", RootMode::Ro)],
    );
    let child = shaped_child(base.path(), shape);

    assert_outcome(check_child_shell("child", &parent, &child), expected);
}

#[test]
fn subagent_bash_child_without_roots_is_fine_under_an_all_rw_parent() {
    let base = parent_tree();
    let parent = under(base.path(), &[("repo", RootMode::Rw)]);
    let child = shaped_child(base.path(), Shape::BashNoRoots);

    assert_outcome(check_child_shell("child", &parent, &child), None);
}

// Parent: rw `repo`, ro `repo/vendor`; the child's rw root `repo/sub` is fine, its sandbox mount may not be.
#[rstest::rstest]
#[case::sandbox_rw_over_the_parent_ro_root("repo", ESCAPE)]
#[case::sandbox_rw_on_the_parent_ro_root("repo/vendor", ESCAPE)]
#[case::sandbox_rw_outside_the_child_rw_root("repo/src", ESCAPE)]
#[case::sandbox_rw_inside_the_child_rw_root("repo/sub", None)]
fn subagent_child_sandbox_rw_must_stay_in_its_rw_roots_and_off_parent_ro_roots(
    #[case] sandbox_rw: &str,
    #[case] expected: Option<ToolDenialCode>,
) {
    let base = parent_tree();
    let parent = under(
        base.path(),
        &[("repo", RootMode::Rw), ("repo/vendor", RootMode::Ro)],
    );
    let mut child = shaped_child(base.path(), Shape::BashSandboxed);
    child.policy.sandbox = Some(crate::sandbox::SandboxSpec {
        ro: Vec::new(),
        rw: vec![base.path().join(sandbox_rw)],
        network: false,
    });

    assert_outcome(check_child_shell("child", &parent, &child), expected);
}

// Lexically inside the child's rw root `repo/sub`, canonically the parent's ro root.
#[cfg(unix)]
#[test]
fn subagent_child_sandbox_rw_symlinked_into_the_parent_ro_root_is_refused() {
    let base = parent_tree();
    std::os::unix::fs::symlink(
        base.path().join("repo/vendor"),
        base.path().join("repo/sub/link"),
    )
    .expect("symlink");
    let parent = under(
        base.path(),
        &[("repo", RootMode::Rw), ("repo/vendor", RootMode::Ro)],
    );
    let mut child = shaped_child(base.path(), Shape::BashSandboxed);
    child.policy.sandbox = Some(crate::sandbox::SandboxSpec {
        ro: Vec::new(),
        rw: vec![base.path().join("repo/sub/link")],
        network: false,
    });

    assert_outcome(check_child_shell("child", &parent, &child), ESCAPE);
}

// The delegation-time check passes; the child then relinks its nested `rw` root out of its parent root.
#[cfg(unix)]
#[tokio::test]
async fn subagent_child_cannot_write_through_a_relocated_nested_rw_root() {
    let base = parent_tree();
    std::fs::create_dir_all(base.path().join("repo/sub/b/gen")).expect("mkdir");
    let parent = under(
        base.path(),
        &[("repo", RootMode::Rw), ("repo/vendor", RootMode::Ro)],
    );
    let child = under(
        base.path(),
        &[("repo/sub", RootMode::Rw), ("repo/sub/b/gen", RootMode::Rw)],
    );
    assert_outcome(check(&parent, child.clone()), None);
    let generated = base.path().join("repo/sub/b/gen");
    std::fs::remove_dir(&generated).expect("rmdir");
    std::os::unix::fs::symlink(base.path().join("repo/vendor/x"), &generated).expect("symlink");
    let args = json!({ "path": generated.join("evil.rs").display().to_string(), "content": "x" });

    let got = crate::tool::WriteHandler
        .invoke(ToolInvocation::for_test_with_roots("call-2", &child), args)
        .await;

    assert!(matches!(got, Err(ToolError::Denied { .. })), "{got:?}");
    assert!(!base.path().join("repo/vendor/x/evil.rs").exists());
}

/// Answers every request at once and records the deadline each one carried.
#[derive(Default)]
struct DeadlineRecorder {
    seen: std::sync::Mutex<Vec<Option<Instant>>>,
}

#[async_trait]
impl crate::llm::LlmTransport for DeadlineRecorder {
    async fn complete(
        &self,
        req: crate::llm::LlmRequest,
    ) -> Result<crate::llm::LlmResponse, crate::error::LlmError> {
        self.seen.lock().expect("recorder mutex").push(req.deadline);
        Ok(crate::llm::LlmResponse {
            content: "child done".into(),
            finish_reason: Some("stop".to_string()),
            ..crate::llm::LlmResponse::default()
        })
    }
}

// Offsets from one `now`; the child must carry the earlier of the two deadlines.
#[rstest::rstest]
#[case::call_deadline_before_run_deadline(Some(1), Some(60), Some(1))]
#[case::run_deadline_before_call_deadline(Some(60), Some(1), Some(1))]
#[case::call_deadline_only(Some(1), None, Some(1))]
#[case::run_deadline_only(None, Some(60), Some(60))]
#[case::neither(None, None, None)]
#[tokio::test]
async fn subagent_child_deadline_is_the_earlier_of_call_and_run_deadlines(
    #[case] call_secs: Option<u64>,
    #[case] run_secs: Option<u64>,
    #[case] expected_secs: Option<u64>,
) {
    let now = Instant::now();
    let at = |secs: Option<u64>| secs.map(|s| now + std::time::Duration::from_secs(s));
    let transport = Arc::new(DeadlineRecorder::default());
    let sink: Arc<dyn EventSink> = Arc::new(crate::events::InMemorySink::new());
    let agent = Arc::new(LoopAgent::new(crate::agent::loop_agent::LoopAgentConfig {
        transport: transport.clone(),
        sink: sink.clone(),
        redactor: Arc::new(crate::events::Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: Vec::new(),
    }));
    let mut handler = SubagentHandler::new(
        "subagent.child".into(),
        "child".into(),
        child_with_roots(Vec::new()).child_config,
        Arc::<LoopAgent>::downgrade(&agent),
        sink,
    );
    if let Some(run_deadline) = at(run_secs) {
        handler = handler.with_run_deadline(run_deadline);
    }

    let out = handler
        .invoke(
            ToolInvocation {
                deadline: at(call_secs),
                ..ToolInvocation::for_test("c1")
            },
            json!({ "prompt": "go" }),
        )
        .await
        .expect("the child answers");

    assert_eq!(out, "child done");
    let seen = transport.seen.lock().expect("recorder mutex").clone();
    assert_eq!(seen, vec![at(expected_secs)]);
}
