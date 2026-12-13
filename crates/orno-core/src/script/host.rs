//! The functions the pipeline's JS prelude and the `orno` module call into.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;

use rquickjs::{Ctx, Exception, Function, Object, Result};
use serde::Deserialize;
use serde_json::Value;

use crate::events::{CallMetadata, Redactor};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};

use super::jail::PipelineDir;
use super::modules::StartupInputs;
use super::run::{AgentInput, CallRequest, HostKind, RunLink};

/// State behind the host functions. `declared_secrets` is `None` until the
/// module has loaded, because `export const secrets` cannot be read earlier.
pub(crate) struct HostState {
    pub(crate) jail: PipelineDir,
    pub(crate) startup: Rc<StartupInputs>,
    pub(crate) console: RefCell<Option<Box<ConsolePolicy>>>,
    pub(crate) declared_secrets: RefCell<Option<Vec<String>>>,
    /// Set while `run()` executes; the only time a host call has somewhere to go.
    pub(crate) run: RefCell<Option<RunLink>>,
    /// Gates access to host I/O, secrets, and console logging during retirement.
    pub(crate) draining: Cell<bool>,
}

/// Build the privileged host surface kept private to `prelude.js`:
/// console logging and run-phase host-call dispatch.
pub(crate) fn build_prelude_host<'js>(
    ctx: &Ctx<'js>,
    state: &Rc<HostState>,
) -> Result<Object<'js>> {
    let host = Object::new(ctx.clone())?;

    let console = Rc::clone(state);
    host.set(
        "log",
        Function::new(ctx.clone(), move |level: String, arguments: String| {
            if console.draining.get() {
                return;
            }
            if let Some(policy) = console.console.borrow().as_ref() {
                log_line(&level, &policy.render(&arguments));
            }
        })?,
    )?;

    host.set("dispatch", dispatch_function(ctx, state)?)?;

    let draining = Rc::clone(state);
    host.set(
        "isDraining",
        Function::new(ctx.clone(), move || draining.draining.get())?,
    )?;

    Ok(host)
}

/// Build the capability-scoped host surface handed solely to the pre-evaluated
/// `orno` built-in module: `readFile`, `checkSecret`, and `fence`.
pub(crate) fn build_orno_host<'js>(
    ctx: &Ctx<'js>,
    state: &Rc<HostState>,
    fence: Function<'js>,
) -> Result<Object<'js>> {
    let host = Object::new(ctx.clone())?;

    let files = Rc::clone(state);
    host.set(
        "readFile",
        Function::new(ctx.clone(), move |ctx: Ctx<'js>, rel: String| {
            if files.draining.get() {
                return Err(Exception::throw_message(&ctx, "script phase has ended"));
            }
            let text = files
                .startup
                .read_file(&files.jail, &rel)
                .map_err(|reason| Exception::throw_message(&ctx, &reason))?;
            rquickjs::String::from_str(ctx, &text)
        })?,
    )?;

    let secrets = Rc::clone(state);
    host.set(
        "checkSecret",
        Function::new(ctx.clone(), move |ctx: Ctx<'js>, name: String| {
            if secrets.draining.get() {
                return Err(Exception::throw_message(&ctx, "script phase has ended"));
            }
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

    host.set("fence", fence)?;

    Ok(host)
}

#[derive(Deserialize)]
struct CallData {
    payload: Value,
    #[serde(flatten)]
    metadata: CallMetadata,
}

/// `host.dispatch(id, kind, name, seq, callJson, inputJson)`: hands one `ctx.agent`,
/// `ctx.cmd`, `ctx.worktree` or `ctx.merge` call to the run's owner.
fn dispatch_function<'js>(ctx: &Ctx<'js>, state: &Rc<HostState>) -> Result<Function<'js>> {
    let calls = Rc::clone(state);
    Function::new(
        ctx.clone(),
        move |ctx: Ctx<'js>,
              id: u32,
              kind: String,
              name: String,
              seq: u32,
              data: String,
              input_json: Option<String>| {
            if calls.draining.get() {
                return Err(Exception::throw_message(&ctx, "script phase has ended"));
            }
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
            let mut agent_input = input_json
                .as_deref()
                .map(serde_json::from_str::<AgentInput>)
                .transpose()
                .map_err(|e| Exception::throw_message(&ctx, &format!("host agent input: {e}")))?;
            if let Some(input) = agent_input.as_mut()
                && input.inspectable
            {
                // A dispatch serialization hook can replace the rendered prompt.
                // An unrelated snapshot cannot establish its structured shape.
                let expected = input.fence(&input.prompt, &input.json);
                input.inspectable = payload["prompt"].as_str() == Some(expected.as_str());
            }
            link.call(
                id,
                CallRequest {
                    kind,
                    name,
                    seq,
                    payload,
                    metadata,
                },
                agent_input,
            );
            Ok(())
        },
    )
}

const OMITTED_ARGUMENT: &str = "[console argument omitted by privacy policy]";

#[derive(Clone)]
pub(crate) struct ConsolePolicy {
    pub(crate) middleware: ResolvedMiddleware,
    pub(crate) redactor: Arc<Redactor>,
    /// There is agent-only privacy and no single policy for a shared log.
    pub(crate) metadata_only: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ConsoleArgument {
    Text(String),
    Json(String),
    Opaque(String),
    InvalidUtf16,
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
                ConsoleArgument::InvalidUtf16 => OMITTED_ARGUMENT.into(),
            };
        }

        let mut value = match argument {
            ConsoleArgument::Text(text) => Value::String(text),
            ConsoleArgument::Json(json) => match serde_json::from_str(&json) {
                Ok(value) => value,
                Err(_) => return OMITTED_ARGUMENT.into(),
            },
            ConsoleArgument::Opaque(_) | ConsoleArgument::InvalidUtf16 => {
                return OMITTED_ARGUMENT.into();
            },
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
