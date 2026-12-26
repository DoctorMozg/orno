//! The events JSON Schema must describe what serde actually writes: every
//! variant validates, no serialized field is undeclared, and every variant
//! the schema names has a sample here.

mod git_events;
mod llm_failure;
mod schema;
mod streaming_sink;

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use orno_core::events::{
    BudgetKind, CallMetadata, Event, EventEnvelope, EventSink, GitEventSink, InMemorySink,
    LlmFailure, MergeStatus, NodeFailure, Redactor, RunFailure, RunUsage, StreamingSink,
    ToolDenialCode, Usage,
};
use orno_core::llm::{Effort, EffortResolution};
use orno_core::middleware::ResolvedMiddleware;
use orno_core::middleware::cache::ReportedUsage;
use orno_core::middleware::privacy::{FieldRule, PiiSettings, PrivacyAction, Recognizer};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::sync::Notify;

fn s(v: &str) -> String {
    v.to_string()
}

fn metadata() -> CallMetadata {
    CallMetadata {
        phase: Some(s("plan")),
        label: Some(s("first")),
    }
}

fn secret_redactor(secret: &str) -> Redactor {
    Redactor::new(&BTreeMap::from([("TOKEN".to_string(), secret.to_string())]))
}
