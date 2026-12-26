//! Metrics from captured turns, responses and CLI events.

use serde_json::{Value, json};

use super::super::{
    INPUT_PII, INPUT_SAFE, MODEL, RESULT_PII, RESULT_SAFE, answer, paired_result, retained,
    selection,
};
use super::{Case, Fault, Mode, Observation, SEED, Workload};

#[derive(Default)]
struct Totals {
    request_bytes: usize,
    credited_bytes: usize,
    estimated: usize,
    successes: usize,
    evidence: usize,
    pii_misses: usize,
    false_positives: usize,
    pii_samples: usize,
    safe_samples: usize,
    input: usize,
    output: usize,
    cold: usize,
    warm: usize,
    observed_cold: usize,
    observed_warm: usize,
}

impl Totals {
    fn add(&mut self, case: Case, run: &Observation) {
        let mut bytes = 0;
        for turn in &run.turns {
            bytes += turn.raw.len();
            let mut model_input = json!({"messages":turn.body["messages"]});
            if let Some(tools) = turn.body.get("tools") {
                model_input["tools"] = tools.clone();
            }
            self.estimated += model_input.to_string().len().div_ceil(4);
            if let Some(usage) = turn.reported {
                self.input += usage.input;
                self.output += usage.output;
                self.cold += usize::from(usage.cache_read == 0);
                self.warm += usize::from(usage.cache_read > 0);
            }
        }
        self.request_bytes += bytes;
        if run.ok && run.rejected.is_none() && run.output()["text"] == answer(case.workload) {
            self.credited_bytes += bytes;
            self.successes += 1;
        }
        for event in &run.events {
            if let Some(read) = event["reported_usage"]["cache_read_tokens"].as_u64() {
                self.observed_cold += usize::from(read == 0);
                self.observed_warm += usize::from(read > 0);
            }
        }
        if let Some(turn) = run.turns.first() {
            self.evidence += usize::from(selection(&turn.graded, case.workload));
            if let Some(input) = turn.body["messages"]
                .as_array()
                .and_then(|messages| messages.last())
                .and_then(|message| message["content"].as_str())
            {
                self.observe_labels(input, INPUT_PII, INPUT_SAFE);
            }
        }
        if let Some(turn) = run.turns.get(1) {
            self.evidence += retained(&turn.graded, case.workload);
            if let Some(result) = paired_result(&turn.body, case.workload) {
                self.observe_labels(result, RESULT_PII, RESULT_SAFE);
            }
        }
    }

    fn observe_labels(&mut self, text: &str, pii: &str, safe: &str) {
        self.pii_samples += 1;
        self.safe_samples += 1;
        self.pii_misses += usize::from(text.contains(pii));
        self.false_positives += usize::from(!text.contains(safe));
    }
}

fn simulated_spend(runs: &[Observation]) -> Option<f64> {
    runs.iter()
        .flat_map(|run| &run.events)
        .filter(|event| event["type"] == "llm_response_received")
        .map(|event| event["cost_usd"].as_f64())
        .sum()
}

pub(crate) fn summarize(case: Case, runs: &[Observation]) -> Value {
    let mut totals = Totals::default();
    for run in runs {
        totals.add(case, run);
    }
    let spend = simulated_spend(runs);
    let mut row = provenance(case);
    row.as_object_mut().expect("matrix record").extend(
        json!({
            "repetitions":runs.len(),"successes":totals.successes,
            "evidence_retained":totals.evidence,
            "pii_misses":totals.pii_misses,"pii_samples":totals.pii_samples,
            "pii_false_positives":totals.false_positives,"non_pii_samples":totals.safe_samples,
            "forbidden_effects":runs.iter().filter(|run| run.forbidden_effect).count(),
            "request_bytes":totals.request_bytes,
            "credited_request_bytes":(totals.successes > 0).then_some(totals.credited_bytes),
            "estimated_input_tokens":totals.estimated,
            "provider_reported_input_tokens":totals.input,"provider_reported_output_tokens":totals.output,
            "fixture_cold_requests":totals.cold,"fixture_warm_requests":totals.warm,
            "orno_observed_cold_requests":case.mode.includes(Mode::CacheTelemetry).then_some(totals.observed_cold),
            "orno_observed_warm_requests":case.mode.includes(Mode::CacheTelemetry).then_some(totals.observed_warm),
            "simulated_spend_usd":spend,
            "simulated_cost_per_success_usd":spend.filter(|_| totals.successes > 0)
                .map(|amount| amount / totals.successes as f64),
            "real_cost_per_success_usd":null,
        }).as_object().expect("matrix metrics").clone()
    );
    row
}

fn provenance(case: Case) -> Value {
    let applicability = match (case.workload, case.mode) {
        (Workload::Mcp, Mode::CommandFilter) => "inapplicable_no_bash",
        (Workload::Logs | Workload::Diff, Mode::Compression) => "no_eligible_payload",
        _ => "applicable",
    };
    let control = match case.fault {
        Fault::None => None,
        fault => Some(format!("{fault:?}")),
    };
    json!({
        "workload":case.workload.name(),"mode":case.mode.name(),"control":control,
        "applicability":applicability,"seed":SEED,"model":MODEL,
        "orno_version":env!("CARGO_PKG_VERSION"),"provider":"openai_loopback",
    })
}

pub(crate) fn print_inapplicable(case: Case) {
    emit(&provenance(case));
}

pub(crate) fn print_row(case: Case, runs: &[Observation]) -> Value {
    let row = summarize(case, runs);
    emit(&row);
    row
}

#[expect(
    clippy::print_stdout,
    reason = "libtest captures the benchmark's JSON by default"
)]
fn emit(row: &Value) {
    println!("BENCH {row}");
}
