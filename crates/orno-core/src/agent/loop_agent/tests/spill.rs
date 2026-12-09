use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rstest::rstest;
use serde_json::json;
use tempfile::TempDir;

use super::helpers::{RecordingScriptedTransport, request, text_response, tool_calls_response};
use crate::agent::Agent;
use crate::agent::AgentRequest;
use crate::agent::loop_agent::spill::RunSpill;
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::error::{AgentError, LlmError, ToolError};
use crate::events::{InMemorySink, Redactor, ToolDenialCode};
use crate::llm::{LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage};
use crate::tool::{
    EditHandler, ReadHandler, ToolEffect, ToolHandler, ToolInvocation, WriteHandler,
};

const CAP: usize = 2_000;
const RUN_ID: &str = "run_test";
const NODE_ID: &str = "n";

/// Returns a fixed text for any call.
struct EmitTool(String);

#[async_trait]
impl ToolHandler for EmitTool {
    fn name(&self) -> &str {
        "Emit"
    }
    fn description(&self) -> &str {
        "Returns a fixed text."
    }
    fn schema(&self) -> serde_json::Value {
        json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(
        &self,
        _inv: ToolInvocation<'_>,
        _args: serde_json::Value,
    ) -> Result<String, ToolError> {
        Ok(self.0.clone())
    }
}

/// A directory the loop may spill into, and the project the agent is jailed to.
struct Fixture {
    base: TempDir,
    project: TempDir,
    _run: RunSpill,
}

impl Fixture {
    fn new() -> Self {
        let base = TempDir::new().unwrap();
        let run = RunSpill::create(base.path(), RUN_ID).unwrap();
        Self {
            base,
            project: TempDir::new().unwrap(),
            _run: run,
        }
    }

    fn node_dir(&self) -> PathBuf {
        self.base
            .path()
            .canonicalize()
            .unwrap()
            .join(format!("orno-{RUN_ID}"))
            .join(NODE_ID)
    }

    fn agent(
        &self,
        transport: Arc<dyn LlmTransport>,
        tools: Vec<Arc<dyn ToolHandler>>,
    ) -> LoopAgent {
        self.agent_with(transport, tools, Redactor::default(), true)
    }

    fn agent_with(
        &self,
        transport: Arc<dyn LlmTransport>,
        tools: Vec<Arc<dyn ToolHandler>>,
        redactor: Redactor,
        spill: bool,
    ) -> LoopAgent {
        LoopAgent::new(LoopAgentConfig {
            transport,
            sink: Arc::new(InMemorySink::new()),
            redactor: Arc::new(redactor),
            body_excerpt_max_bytes: 256,
            spill: spill.then(|| self.base.path().to_path_buf()),
            tools,
        })
    }

    fn request(&self, allowed: &[&str]) -> AgentRequest {
        let mut req = request();
        req.policy.max_iterations = 40;
        req.policy.max_tool_calls = 40;
        req.policy.max_total_tokens = u64::MAX;
        req.policy.max_tool_output_bytes = Some(CAP);
        req.policy.allow_mutations = true;
        req.policy.roots = vec![self.project.path().to_path_buf()];
        req.allowed_tools = allowed.iter().map(ToString::to_string).collect();
        req
    }

    async fn run(&self, agent: &LoopAgent, req: AgentRequest) -> Result<(), AgentError> {
        agent.run(RUN_ID, NODE_ID, req).await.map(drop)
    }
}

fn long_text() -> String {
    let mut text = String::new();
    for i in 0..300 {
        writeln!(text, "line {i:04} {}", "x".repeat(50)).unwrap();
    }
    text
}

fn tool_result(transport: &RecordingScriptedTransport, request_index: usize) -> String {
    transport.messages_seen()[request_index]
        .iter()
        .rev()
        .find_map(|m| match m {
            OrnoChatMessage::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .expect("request carries a tool result")
}

fn spill_path_in(feedback: &str) -> PathBuf {
    let start = feedback.find("saved at ").expect("a spill note") + "saved at ".len();
    let end = feedback[start..].find(".txt").expect("a .txt path") + start + ".txt".len();
    PathBuf::from(&feedback[start..end])
}

fn files_in(dir: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(dir)
        .map(|entries| entries.map(|e| e.unwrap().path()).collect())
        .unwrap_or_default()
}

/// Calls `Emit`, then pages the spilled file back with `Read` the way a model
/// would: following each continuation marker until the file ends.
struct PagingTransport {
    state: Mutex<PagerState>,
}

#[derive(Default)]
struct PagerState {
    requests: usize,
    path: Option<PathBuf>,
    pages: String,
    first_feedback: String,
}

impl PagingTransport {
    fn new() -> Self {
        Self {
            state: Mutex::new(PagerState::default()),
        }
    }
}

#[async_trait]
impl LlmTransport for PagingTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        let mut state = self.state.lock().unwrap();
        state.requests += 1;
        let Some(OrnoChatMessage::ToolResult { content, .. }) = req.messages.last() else {
            return Ok(tool_calls_response(&[("c1", "Emit", json!({}))]));
        };
        let offset = if state.path.is_none() {
            state.first_feedback = content.clone();
            state.path = Some(spill_path_in(content));
            1
        } else {
            let (body, marker) = match content.rfind("[showing lines") {
                Some(at) => (&content[..at], Some(&content[at..])),
                None => (content.as_str(), None),
            };
            state.pages.push_str(body);
            let Some(marker) = marker else {
                return Ok(text_response("done"));
            };
            marker
                .rsplit("offset=")
                .next()
                .and_then(|n| n.trim_end_matches(']').parse::<u64>().ok())
                .expect("a next offset")
        };
        let path = state.path.clone().unwrap();
        let call_id = format!("r{}", state.requests);
        Ok(tool_calls_response(&[(
            call_id.as_str(),
            "Read",
            json!({ "path": path, "offset": offset }),
        )]))
    }
}

#[tokio::test]
async fn oversized_output_is_spilled_and_read_back_byte_for_byte() {
    let fx = Fixture::new();
    let text = long_text();
    let transport = Arc::new(PagingTransport::new());
    let agent = fx.agent(
        transport.clone(),
        vec![Arc::new(EmitTool(text.clone())), Arc::new(ReadHandler)],
    );

    fx.run(&agent, fx.request(&["Emit", "Read"]))
        .await
        .expect("the agent pages the file back");

    let state = transport.state.lock().unwrap();
    assert!(
        state.first_feedback.len() <= CAP,
        "{} bytes",
        state.first_feedback.len()
    );
    assert!(state.first_feedback.contains("line 0000"), "head is kept");
    assert!(state.first_feedback.contains("line 0299"), "tail is kept");
    assert!(
        state
            .first_feedback
            .contains(&format!("{} bytes", text.len()))
    );
    assert!(state.first_feedback.starts_with("[output is "));
    assert_eq!(
        state.path.as_ref().unwrap().parent().unwrap(),
        fx.node_dir()
    );
    assert_eq!(state.pages, text);
}

#[rstest]
#[case::read_only(&["Emit", "Read"], "Page through it with Read offset/limit")]
#[case::grep_only(&["Emit", "Grep"], "Search it with Grep")]
#[case::both(&["Emit", "Read", "Grep"], "Read it with Read offset/limit or Grep")]
#[tokio::test]
async fn the_note_names_only_the_readers_the_agent_has(
    #[case] allowed: &[&str],
    #[case] hint: &str,
) {
    let fx = Fixture::new();
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "Emit", json!({}))]),
        text_response("done"),
    ]));
    let tools: Vec<Arc<dyn ToolHandler>> = vec![
        Arc::new(EmitTool(long_text())),
        Arc::new(ReadHandler),
        Arc::new(crate::tool::GrepHandler),
    ];
    let agent = fx.agent(transport.clone(), tools);

    fx.run(&agent, fx.request(allowed)).await.unwrap();

    let fed_back = tool_result(&transport, 1);
    assert!(fed_back.len() <= CAP);
    assert!(fed_back.contains(hint), "{fed_back}");
    assert!(spill_path_in(&fed_back).is_file());
}

#[tokio::test]
async fn a_secret_is_redacted_in_the_feedback_and_in_the_file() {
    let fx = Fixture::new();
    let secret = "sk-live-0123456789abcdef";
    let text = format!(
        "{}{secret}{}{secret}\n",
        "a".repeat(5_000),
        "b".repeat(5_000)
    );
    let redactor = Redactor::new(&BTreeMap::from([("KEY".to_string(), secret.to_string())]));
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "Emit", json!({}))]),
        text_response("done"),
    ]));
    let agent = fx.agent_with(
        transport.clone(),
        vec![Arc::new(EmitTool(text)), Arc::new(ReadHandler)],
        redactor,
        true,
    );

    fx.run(&agent, fx.request(&["Emit", "Read"])).await.unwrap();

    let fed_back = tool_result(&transport, 1);
    let saved = std::fs::read_to_string(spill_path_in(&fed_back)).unwrap();
    assert!(
        !fed_back.contains(secret) && !fed_back.contains("sk-live"),
        "{fed_back}"
    );
    assert!(
        !saved.contains("sk-live"),
        "the file holds what the model may see"
    );
    assert_eq!(saved.matches("***").count(), 2);
    assert!(fed_back.ends_with("***\n") || fed_back.contains("***"));
}

#[rstest]
#[case::no_reader(&["Emit"], true)]
#[case::spill_off(&["Emit", "Read"], false)]
#[tokio::test]
async fn without_a_reachable_file_the_output_is_a_head_and_tail_excerpt(
    #[case] allowed: &[&str],
    #[case] spill: bool,
) {
    let fx = Fixture::new();
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "Emit", json!({}))]),
        text_response("done"),
    ]));
    let agent = fx.agent_with(
        transport.clone(),
        vec![Arc::new(EmitTool(long_text())), Arc::new(ReadHandler)],
        Redactor::default(),
        spill,
    );

    fx.run(&agent, fx.request(allowed)).await.unwrap();

    let fed_back = tool_result(&transport, 1);
    assert!(fed_back.len() <= CAP, "{} bytes", fed_back.len());
    assert!(fed_back.starts_with("line 0000") && fed_back.trim_end().ends_with('x'));
    assert!(fed_back.contains('…') && fed_back.contains("line 0299"));
    assert!(!fed_back.contains("saved at"));
    assert!(files_in(&fx.node_dir()).is_empty(), "nothing is written");
}

#[tokio::test]
async fn output_within_the_cap_is_untouched_and_writes_nothing() {
    let fx = Fixture::new();
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "Emit", json!({}))]),
        text_response("done"),
    ]));
    let agent = fx.agent(
        transport.clone(),
        vec![Arc::new(EmitTool("short".into())), Arc::new(ReadHandler)],
    );

    fx.run(&agent, fx.request(&["Emit", "Read"])).await.unwrap();

    assert_eq!(tool_result(&transport, 1), "short");
    assert!(files_in(&fx.node_dir()).is_empty());
}

#[rstest]
#[case::write("Write", json!({ "content": "overwritten" }))]
#[case::edit("Edit", json!({ "old_string": "line", "new_string": "LINE" }))]
#[tokio::test]
async fn mutating_tools_cannot_touch_the_spill_dir(
    #[case] tool: &str,
    #[case] extra: serde_json::Value,
) {
    let fx = Fixture::new();
    let text = long_text();
    let spilled = fx.node_dir().join("c1.txt");
    let mut args = extra;
    args["path"] = json!(spilled);
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "Emit", json!({}))]),
        tool_calls_response(&[("c2", tool, args)]),
    ]));
    let agent = fx.agent(
        transport,
        vec![
            Arc::new(EmitTool(text.clone())),
            Arc::new(ReadHandler),
            Arc::new(WriteHandler),
            Arc::new(EditHandler),
        ],
    );

    let err = fx
        .run(&agent, fx.request(&["Emit", "Read", tool]))
        .await
        .expect_err("the jail refuses the spill dir for mutations");

    assert!(
        matches!(
            &err,
            AgentError::Tool {
                source: ToolError::Denied {
                    code: ToolDenialCode::OutsideRoots,
                    ..
                },
                ..
            }
        ),
        "{err:?}",
    );
    assert_eq!(std::fs::read_to_string(spilled).unwrap(), text);
}

#[cfg(unix)]
#[tokio::test]
async fn a_symlink_planted_in_the_spill_dir_is_not_followed() {
    let fx = Fixture::new();
    let outside = TempDir::new().unwrap();
    std::fs::write(outside.path().join("secret.txt"), "top secret").unwrap();
    std::fs::create_dir_all(fx.node_dir()).unwrap();
    let link = fx.node_dir().join("link.txt");
    std::os::unix::fs::symlink(outside.path().join("secret.txt"), &link).unwrap();
    let transport = Arc::new(RecordingScriptedTransport::new(vec![tool_calls_response(
        &[("c1", "Read", json!({ "path": link }))],
    )]));
    let agent = fx.agent(transport, vec![Arc::new(ReadHandler)]);

    let err = fx
        .run(&agent, fx.request(&["Read"]))
        .await
        .expect_err("a symlink out of the spill dir is refused");

    assert!(
        matches!(
            &err,
            AgentError::Tool {
                source: ToolError::Denied {
                    code: ToolDenialCode::OutsideRoots,
                    ..
                },
                ..
            }
        ),
        "{err:?}",
    );
}

#[tokio::test]
async fn hostile_and_repeated_call_ids_stay_inside_the_node_dir() {
    let fx = Fixture::new();
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("../../evil", "Emit", json!({}))]),
        tool_calls_response(&[("dup", "Emit", json!({}))]),
        tool_calls_response(&[("dup", "Emit", json!({}))]),
        text_response("done"),
    ]));
    let agent = fx.agent(
        transport.clone(),
        vec![Arc::new(EmitTool(long_text())), Arc::new(ReadHandler)],
    );

    fx.run(&agent, fx.request(&["Emit", "Read"])).await.unwrap();

    let mut names: Vec<String> = files_in(&fx.node_dir())
        .iter()
        .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names.len(), 3, "{names:?}");
    assert!(names.contains(&"dup.txt".to_string()) && names.contains(&"dup-2.txt".to_string()));
    assert!(names.iter().all(|n| !n.contains('/')), "{names:?}");
    let fed_back = tool_result(&transport, 1);
    assert_eq!(spill_path_in(&fed_back).parent().unwrap(), fx.node_dir());
    assert_eq!(
        files_in(fx.base.path().canonicalize().unwrap().as_path()).len(),
        1
    );
}
