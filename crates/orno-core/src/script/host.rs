//! The functions the pipeline's JS prelude and the `orno` module call into.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::{Arc, Mutex, PoisonError};

use rquickjs::{Ctx, Exception, Function, Object, Result};
use serde::Deserialize;
use serde_json::Value;

use crate::events::{CallMetadata, Redactor};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};

use super::jail::PipelineDir;
use super::run::{CallRequest, HostKind, RunLink};

/// State behind the host functions. `declared_secrets` is `None` until the
/// module has loaded, because `export const secrets` cannot be read earlier.
pub(crate) struct HostState {
    pub(crate) jail: PipelineDir,
    pub(crate) console: Arc<Mutex<Console>>,
    pub(crate) declared_secrets: RefCell<Option<Vec<String>>>,
    /// Set while `run()` executes; the only time a host call has somewhere to go.
    pub(crate) run: RefCell<Option<RunLink>>,
}

/// Build the object handed to the prelude and, through a one-shot global,
/// to the `orno` module.
pub(crate) fn build_host<'js>(ctx: &Ctx<'js>, state: &Rc<HostState>) -> Result<Object<'js>> {
    let host = Object::new(ctx.clone())?;

    let console = Arc::clone(&state.console);
    host.set(
        "log",
        Function::new(ctx.clone(), move |level: String, arguments: String| {
            console
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .record(level, arguments);
        })?,
    )?;

    let files = Rc::clone(state);
    host.set(
        "readFile",
        Function::new(ctx.clone(), move |ctx: Ctx<'js>, rel: String| {
            files
                .jail
                .read_text(&rel)
                .map_err(|reason| Exception::throw_message(&ctx, &reason))
        })?,
    )?;

    let secrets = Rc::clone(state);
    host.set(
        "checkSecret",
        Function::new(ctx.clone(), move |ctx: Ctx<'js>, name: String| {
            let declared = secrets.declared_secrets.borrow();
            let Some(declared) = declared.as_ref() else {
                return Err(Exception::throw_message(
                    &ctx,
                    "secret() cannot be called while the module loads; call it inside plan()",
                ));
            };
            if declared.contains(&name) {
                Ok(())
            } else {
                Err(Exception::throw_message(
                    &ctx,
                    &format!("secret `{name}` is not declared in `export const secrets`"),
                ))
            }
        })?,
    )?;

    host.set("dispatch", dispatch_function(ctx, state)?)?;

    Ok(host)
}

#[derive(Deserialize)]
struct CallData {
    payload: Value,
    #[serde(flatten)]
    metadata: CallMetadata,
}

/// `host.dispatch(id, kind, name, seq, callJson)`: hands one `ctx.agent`,
/// `ctx.cmd`, `ctx.worktree` or `ctx.merge` call to the run's owner.
fn dispatch_function<'js>(ctx: &Ctx<'js>, state: &Rc<HostState>) -> Result<Function<'js>> {
    let calls = Rc::clone(state);
    Function::new(
        ctx.clone(),
        move |ctx: Ctx<'js>, id: u32, kind: String, name: String, seq: u32, data: String| {
            let link = calls.run.borrow();
            let Some(link) = link.as_ref() else {
                return Err(Exception::throw_message(
                    &ctx,
                    "ctx calls can only be made while run() executes",
                ));
            };
            let kind = match kind.as_str() {
                "agent" => HostKind::Agent,
                "cmd" => HostKind::Cmd,
                "worktree" => HostKind::Worktree,
                "merge" => HostKind::Merge,
                other => {
                    return Err(Exception::throw_message(
                        &ctx,
                        &format!("unknown host call kind `{other}`"),
                    ));
                },
            };
            let CallData { payload, metadata } = serde_json::from_str(&data)
                .map_err(|e| Exception::throw_message(&ctx, &format!("host call payload: {e}")))?;
            link.call(
                id,
                CallRequest {
                    kind,
                    name,
                    seq,
                    payload,
                    metadata,
                },
            );
            Ok(())
        },
    )
}

const MAX_PENDING_CONSOLE_BYTES: usize = 1024 * 1024;
const OMITTED_ARGUMENT: &str = "[console argument omitted by privacy policy]";

#[derive(Default)]
pub(crate) struct Console {
    pending: Vec<(String, String)>,
    pending_bytes: usize,
    dropped: usize,
    policy: Option<ConsolePolicy>,
}

pub(crate) struct ConsolePolicy {
    pub(crate) middleware: ResolvedMiddleware,
    pub(crate) redactor: Arc<Redactor>,
    /// There is agent-only privacy and no single policy for a shared log.
    pub(crate) metadata_only: bool,
}

impl Console {
    fn record(&mut self, level: String, arguments: String) {
        if let Some(policy) = &self.policy {
            log_line(&level, &policy.render(&arguments));
        } else {
            let bytes = level.len() + arguments.len() + size_of::<(String, String)>();
            if bytes <= MAX_PENDING_CONSOLE_BYTES - self.pending_bytes {
                self.pending_bytes += bytes;
                self.pending.push((level, arguments));
            } else {
                self.dropped += 1;
            }
        }
    }

    pub(crate) fn admit(&mut self, policy: ConsolePolicy) -> bool {
        if self.policy.is_some() {
            return false;
        }
        for (level, arguments) in self.pending.drain(..) {
            log_line(&level, &policy.render(&arguments));
        }
        if self.dropped > 0 {
            tracing::debug!(records = self.dropped, "pending JS console limit exceeded");
        }
        self.policy = Some(policy);
        true
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ConsoleArgument {
    Text(String),
    Json(String),
    Opaque(String),
}

impl ConsolePolicy {
    fn render(&self, arguments: &str) -> String {
        if self.metadata_only {
            return "[console payload omitted by privacy policy]".into();
        }
        let Ok(arguments) = serde_json::from_str::<Vec<ConsoleArgument>>(arguments) else {
            return OMITTED_ARGUMENT.into();
        };
        let mut line = arguments
            .into_iter()
            .map(|argument| self.argument(argument))
            .collect::<Vec<_>>()
            .join(" ");
        let decision = privacy::apply(
            Payload::Text(&mut line),
            Boundary::Content,
            &self.middleware,
            Some(&self.redactor),
        );
        if matches!(decision.disposition, Disposition::Blocked(_)) {
            return "[console payload omitted by privacy policy]".into();
        }
        self.redactor.redact(&line).into_owned()
    }

    fn argument(&self, argument: ConsoleArgument) -> String {
        if self.middleware.pii.is_none() {
            return match argument {
                ConsoleArgument::Text(text)
                | ConsoleArgument::Json(text)
                | ConsoleArgument::Opaque(text) => text,
            };
        }

        let mut value = match argument {
            ConsoleArgument::Text(text) => Value::String(text),
            ConsoleArgument::Json(json) => match serde_json::from_str(&json) {
                Ok(value) => value,
                Err(_) => return OMITTED_ARGUMENT.into(),
            },
            ConsoleArgument::Opaque(_) => return OMITTED_ARGUMENT.into(),
        };
        let decision = privacy::apply(
            Payload::Json(&mut value),
            Boundary::Content,
            &self.middleware,
            Some(&self.redactor),
        );
        if matches!(decision.disposition, Disposition::Blocked(_)) {
            return OMITTED_ARGUMENT.into();
        }
        match value {
            Value::String(text) => text,
            other => other.to_string(),
        }
    }
}

/// `console.*` lands on stderr through tracing, never on stdout.
fn log_line(level: &str, message: &str) {
    match level {
        "error" => tracing::error!(js.level = level, "{message}"),
        "warn" => tracing::warn!(js.level = level, "{message}"),
        "debug" => tracing::debug!(js.level = level, "{message}"),
        _ => tracing::info!(js.level = level, "{message}"),
    }
}
