//! Read-only roots that bind every descendant.

use super::*;

/// Replays one script per agent, keyed by system prompt, so a refused delegation
/// does not hand the leaf's replies to another agent.
struct PerAgentTransport(Mutex<HashMap<&'static str, VecDeque<LlmResponse>>>);

#[async_trait::async_trait]
impl LlmTransport for PerAgentTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        let system = req.system.as_deref().unwrap_or_default();
        self.0
            .lock()
            .expect("transport mutex")
            .get_mut(system)
            .and_then(VecDeque::pop_front)
            .ok_or_else(|| LlmError::Rejected(format!("no scripted reply left for `{system}`")))
    }
}

fn chain_agent(system: &str, tools: &[&str]) -> AgentConfig {
    let mut config = child_agent_config();
    config.system = Some(system.into());
    config.allowed_tools = tools.iter().map(|tool| (*tool).to_string()).collect();
    config.policy.max_iterations = 3;
    config.policy.max_tool_calls = 5;
    config.policy.allow_mutations = true;
    config.policy.allow_network = true;
    config
}

/// Each middle agent's only job is to delegate one level down and then answer.
fn delegating_script(next: &str) -> VecDeque<LlmResponse> {
    let call = format!("subagent_{next}");
    VecDeque::from([
        tool_calls_response(&[("c", &call, serde_json::json!({"prompt": "go"}))]),
        text_response("done"),
    ])
}

/// `mid_roots` holds one entry per middle agent (`mid`, then `mid2`); depth
/// budgets shrink by one per hop so the leaf is exactly reachable.
async fn run_chain(
    parent_roots: Vec<Root>,
    mid_roots: Vec<Vec<Root>>,
    leaf: AgentConfig,
    leaf_script: Vec<LlmResponse>,
) -> (Vec<crate::events::EventEnvelope>, String) {
    let names: Vec<&'static str> = ["mid", "mid2"][..mid_roots.len()]
        .iter()
        .copied()
        .chain(["leaf"])
        .collect();
    let levels = u32::try_from(names.len()).expect("short chain");
    let mut scripts = HashMap::from([
        (
            "parent",
            VecDeque::from([
                tool_calls_response(&[(
                    "c",
                    &format!("subagent_{}", names[0]),
                    serde_json::json!({"prompt": "go"}),
                )]),
                text_response("parent done"),
            ]),
        ),
        ("leaf", leaf_script.into()),
    ]);
    let mut children = Vec::new();
    for (hop, (roots, pair)) in mid_roots.into_iter().zip(names.windows(2)).enumerate() {
        let (name, next) = (pair[0], pair[1]);
        let mut mid = chain_agent(name, &[&format!("subagent.{next}")]);
        mid.policy.max_subagent_depth = levels - 1 - u32::try_from(hop).expect("short chain");
        mid.policy.roots = roots;
        scripts.insert(name, delegating_script(next));
        children.push((name, mid));
    }
    children.push(("leaf", leaf));
    let transport = Arc::new(PerAgentTransport(Mutex::new(scripts)));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(
        transport,
        sink.clone(),
        children,
        vec![
            Arc::new(crate::tool::WriteHandler),
            Arc::new(crate::tool::BashHandler::default()),
            Arc::new(crate::tool::WebFetchHandler::default()),
        ],
    );

    let mut req = request();
    req.system = Some(Arc::from("parent"));
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 10;
    req.policy.max_subagent_depth = levels;
    req.policy.allow_mutations = true;
    req.policy.allow_network = true;
    req.policy.roots = parent_roots;
    req.allowed_tools = vec![format!("subagent.{}", names[0])];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("a child failure is fed back to the parent");
    (sink.snapshot(), out.content)
}

/// `base/{src,vendor}`, so every root canonicalizes.
fn chain_tree() -> tempfile::TempDir {
    let base = tempfile::TempDir::new().expect("create tempdir");
    for dir in ["src", "vendor"] {
        std::fs::create_dir(base.path().join(dir)).expect("mkdir");
    }
    base
}

fn leaf_denial(events: &[crate::events::EventEnvelope]) -> Option<ToolDenialCode> {
    events.iter().find_map(|e| match &e.event {
        Event::ToolDenied {
            tool_name,
            reason_code,
            ..
        } if tool_name == "subagent.leaf" => Some(*reason_code),
        _ => None,
    })
}

/// A leaf with an `rw` root on `dir` whose first turn writes `dir/evil.txt`.
fn write_leaf(dir: &Path) -> (AgentConfig, LlmResponse) {
    let mut leaf = chain_agent("leaf", &["Write"]);
    leaf.policy.roots = vec![Root::rw(dir)];
    let args =
        serde_json::json!({"path": dir.join("evil.txt").display().to_string(), "content": "x"});
    (leaf, tool_calls_response(&[("c3", "Write", args)]))
}

/// A root-less, unconfined Bash leaf whose first turn touches `dir/evil.txt`.
fn bash_leaf(dir: &Path) -> (AgentConfig, LlmResponse) {
    let mut leaf = chain_agent("leaf", &["Bash"]);
    leaf.policy.unconfined_shell = true;
    let command = format!("touch '{}'", dir.join("evil.txt").display());
    (
        leaf,
        tool_calls_response(&[("c3", "Bash", serde_json::json!({ "command": command }))]),
    )
}

/// Runs `parent(rw base, ro base/vendor)` -> middle agents -> a leaf aimed at
/// `vendor`, and asserts the leaf is refused before it can write there.
async fn assert_leaf_held_to_the_ro_root(
    mid_roots: impl FnOnce(&Path) -> Vec<Vec<Root>>,
    leaf: fn(&Path) -> (AgentConfig, LlmResponse),
) {
    let base = chain_tree();
    let vendor = base.path().join("vendor");
    let (leaf, first_turn) = leaf(&vendor);

    let (events, _) = run_chain(
        vec![Root::rw(base.path()), Root::ro(&vendor)],
        mid_roots(base.path()),
        leaf,
        vec![first_turn, text_response("leaf done")],
    )
    .await;

    assert_eq!(
        leaf_denial(&events),
        Some(ToolDenialCode::SubagentRootEscape)
    );
    assert!(!child_started(&events, "leaf"), "the leaf must never start");
    assert!(
        !vendor.join("evil.txt").exists(),
        "nothing may land in the ro root"
    );
}

#[rstest::rstest]
#[case::rw_leaf_root_on_the_ro_root(write_leaf)]
#[case::unconfined_bash_leaf_without_roots(bash_leaf)]
#[tokio::test]
async fn subagent_below_a_root_less_mid_is_held_to_the_ro_ancestor(
    #[case] leaf: fn(&Path) -> (AgentConfig, LlmResponse),
) {
    assert_leaf_held_to_the_ro_root(|_| vec![Vec::new()], leaf).await;
}

// `mid` is jailed rw-only to `src`, which says nothing about `vendor`; the
// grandparent's ro root must still bind the leaf's shell.
#[tokio::test]
async fn subagent_unconfined_bash_leaf_below_a_rooted_rw_only_mid_is_held_to_the_ro_grandparent() {
    assert_leaf_held_to_the_ro_root(|base| vec![vec![Root::rw(base.join("src"))]], bash_leaf).await;
}

#[tokio::test]
async fn subagent_ro_ancestor_roots_propagate_across_two_root_less_hops() {
    assert_leaf_held_to_the_ro_root(|_| vec![Vec::new(), Vec::new()], write_leaf).await;
}

#[rstest::rstest]
#[case::rw_leaf_root_inside_the_parent_rw_root(write_leaf)]
#[case::unconfined_bash_leaf_without_roots(bash_leaf)]
#[tokio::test]
async fn subagent_three_level_all_rw_chain_still_delegates(
    #[case] leaf: fn(&Path) -> (AgentConfig, LlmResponse),
) {
    let base = chain_tree();
    let (leaf, _) = leaf(&base.path().join("src"));

    let (events, answer) = run_chain(
        vec![Root::rw(base.path())],
        vec![Vec::new()],
        leaf,
        vec![text_response("leaf done")],
    )
    .await;

    assert_eq!(completed_depth(&events, "leaf"), Some(2));
    assert_eq!(answer, "parent done");
}

#[tokio::test]
async fn subagent_web_only_leaf_without_roots_is_admitted_under_an_ro_ancestor() {
    let base = chain_tree();
    let leaf = chain_agent("leaf", &["WebFetch"]);

    let (events, answer) = run_chain(
        vec![Root::rw(base.path()), Root::ro(base.path().join("vendor"))],
        vec![Vec::new()],
        leaf,
        vec![text_response("leaf done")],
    )
    .await;

    assert_eq!(completed_depth(&events, "leaf"), Some(2));
    assert_eq!(answer, "parent done");
}

// A root not created yet says nothing about a child that touches no files.
#[tokio::test]
async fn subagent_web_only_leaf_without_roots_is_admitted_under_a_missing_ro_root() {
    let base = chain_tree();
    let leaf = chain_agent("leaf", &["WebFetch"]);

    let (events, answer) = run_chain(
        vec![
            Root::ro(base.path()),
            Root::ro(base.path().join("not-created-yet")),
        ],
        Vec::new(),
        leaf,
        vec![text_response("leaf done")],
    )
    .await;

    assert_eq!(leaf_denial(&events), None);
    assert_eq!(completed_depth(&events, "leaf"), Some(1));
    assert_eq!(answer, "parent done");
}
