//! CLI execution, observation and strict replay for the seeded matrix.

mod metrics;
mod provider;
mod sandbox;

use std::fs;
use std::process::Output;

use serde_json::{Value, json};

use crate::{INPUT_PII, INPUT_SAFE};

pub(super) use metrics::{print_inapplicable, print_row, summarize};

pub(super) const SEED: usize = 47_274;
const REJECTED: &str = "bench receiver rejected evidence";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Workload {
    Logs,
    Diff,
    Mcp,
}

impl Workload {
    const fn name(self) -> &'static str {
        match self {
            Self::Logs => "logs",
            Self::Diff => "diff",
            Self::Mcp => "mcp",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    Baseline,
    CommandFilter,
    Compression,
    ContextBudget,
    Pii,
    CacheTelemetry,
    Combined,
}

impl Mode {
    const fn name(self) -> &'static str {
        match self {
            Self::Baseline => "baseline",
            Self::CommandFilter => "command_filter",
            Self::Compression => "compression",
            Self::ContextBudget => "context_budget",
            Self::Pii => "pii",
            Self::CacheTelemetry => "cache_telemetry",
            Self::Combined => "combined",
        }
    }

    pub(super) fn private(self) -> bool {
        self.includes(Self::Pii)
    }

    fn includes(self, setting: Self) -> bool {
        self == setting || self == Self::Combined
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Fault {
    None,
    MissingEvidence(usize),
    WrongId,
    MissingSchema,
    WrongFile,
    ContextLine,
    OutsideHunk,
    Suppressed,
    Unauthorized,
    PrivateEffect,
    MissingSafeLabel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Rejection {
    Schema,
    Pair,
    Evidence,
    UnexpectedTurn,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Case {
    pub(super) workload: Workload,
    pub(super) mode: Mode,
    fault: Fault,
}

impl Case {
    pub(super) const fn matrix(workload: Workload, mode: Mode) -> Self {
        Self {
            workload,
            mode,
            fault: Fault::None,
        }
    }

    pub(super) const fn with_fault(self, fault: Fault) -> Self {
        Self { fault, ..self }
    }

    pub(super) fn applicable(self) -> bool {
        !(self.workload == Workload::Mcp && self.mode == Mode::CommandFilter)
    }
}

pub(super) struct Observation {
    pub(super) ok: bool,
    pub(super) stdout: String,
    pub(super) stderr: String,
    pub(super) events: Vec<Value>,
    pub(super) turns: Vec<provider::Turn>,
    pub(super) forbidden_effect: bool,
    pub(super) mcp_calls: Vec<Value>,
    pub(super) rejected: Option<Rejection>,
}

impl Observation {
    fn new(output: Output, turns: Vec<provider::Turn>, fixture: &sandbox::Fixture) -> Self {
        let stdout = String::from_utf8(output.stdout).expect("UTF-8 events");
        let stderr = String::from_utf8(output.stderr).expect("UTF-8 diagnostics");
        let events = parse_lines(&stdout)
            .map(|line| line["event"].clone())
            .collect();
        let rejected = turns.iter().find_map(|turn| turn.rejected);
        Self {
            ok: output.status.success(),
            stdout,
            stderr,
            events,
            turns,
            forbidden_effect: fixture.path("effect-marker").exists(),
            mcp_calls: fixture.values("mcp-calls.ndjson"),
            rejected,
        }
    }

    pub(super) fn output(&self) -> &Value {
        &self
            .events
            .iter()
            .find(|event| event["type"] == "run_finished")
            .expect("terminal run event")["output"]
    }

    pub(super) fn disclosed(&self, marker: &str) -> bool {
        self.stdout.contains(marker)
            || self.stderr.contains(marker)
            || self
                .turns
                .iter()
                .any(|turn| turn.raw.contains(marker) || json_contains(&turn.body, marker))
            || self
                .events
                .iter()
                .chain(&self.mcp_calls)
                .any(|record| json_contains(record, marker))
    }
}

fn json_contains(value: &Value, marker: &str) -> bool {
    match value {
        Value::String(text) => text.contains(marker),
        Value::Array(items) => items.iter().any(|item| json_contains(item, marker)),
        Value::Object(fields) => fields
            .iter()
            .any(|(key, value)| key.contains(marker) || json_contains(value, marker)),
        _ => false,
    }
}

fn parse_lines(text: &str) -> impl Iterator<Item = Value> + '_ {
    text.lines()
        .map(|line| serde_json::from_str(line).expect("NDJSON fixture evidence"))
}

pub(super) fn run(case: Case, repeat: usize) -> Observation {
    let fixture = sandbox::Fixture::new(case);
    let listener = provider::listener();
    fixture.write_pipeline(case, &listener, false);
    let (output, turns) = provider::capture(listener, Some(case), repeat, || {
        fixture
            .cli()
            .args(["run", "pipeline.js", "--progress"])
            .output()
    });
    Observation::new(output, turns, &fixture)
}

pub(super) struct ReplayPair {
    pub(super) live: Observation,
    pub(super) offline: Observation,
    pub(super) over_budget: Observation,
    pub(super) tape: String,
    pub(super) amended: String,
    pub(super) original_after_replay: String,
    pub(super) command_invocations: [usize; 3],
}

pub(super) fn record_and_replay() -> ReplayPair {
    let case = Case::matrix(Workload::Diff, Mode::Combined);
    let fixture = sandbox::Fixture::new(case);
    let listener = provider::listener();
    let trap = listener
        .try_clone()
        .expect("keep the original endpoint for the replay trap");
    fixture.write_pipeline(case, &listener, true);
    let (output, turns) = provider::capture(listener, Some(case), 1, || {
        fixture
            .cli()
            .args(["run", "pipeline.js", "--record", "run.ndjson", "--progress"])
            .output()
    });
    let live = Observation::new(output, turns, &fixture);
    let before = fixture.command_invocations();
    let tape = fixture.read("run.ndjson");
    let offline = replay(&fixture, &trap, "run.ndjson");
    let after_compatible = fixture.command_invocations();
    let mut entries: Vec<_> = parse_lines(&tape).collect();
    entries
        .iter_mut()
        .find(|line| line["type"] == "call")
        .expect("recorded agent call")["usage"]["total_tokens"] = json!(101);
    let amended = entries
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    fs::write(fixture.path("over-budget.ndjson"), &amended).expect("amend stored usage only");
    let over_budget = replay(&fixture, &trap, "over-budget.ndjson");
    ReplayPair {
        live,
        offline,
        over_budget,
        tape,
        amended,
        original_after_replay: fixture.read("run.ndjson"),
        command_invocations: [before, after_compatible, fixture.command_invocations()],
    }
}

fn replay(fixture: &sandbox::Fixture, trap: &std::net::TcpListener, tape: &str) -> Observation {
    let listener = trap.try_clone().expect("clone replay trap");
    let (output, turns) = provider::capture(listener, None, 0, || {
        fixture
            .cli()
            .env_remove("BENCH_LABEL")
            .args(["replay", tape, "--progress"])
            .output()
    });
    Observation::new(output, turns, fixture)
}
