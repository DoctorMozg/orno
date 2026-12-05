//! The functions the pipeline's JS prelude and the `orno` module call into.

use std::cell::RefCell;
use std::rc::Rc;

use rquickjs::{Ctx, Exception, Function, Object, Result};
use serde::Deserialize;
use serde_json::Value;

use crate::events::CallMetadata;

use super::jail::PipelineDir;
use super::run::{CallRequest, HostKind, RunLink};

/// State behind the host functions. `declared_secrets` is `None` until the
/// module has loaded, because `export const secrets` cannot be read earlier.
pub(crate) struct HostState {
    pub(crate) jail: PipelineDir,
    pub(crate) declared_secrets: RefCell<Option<Vec<String>>>,
    /// Set while `run()` executes; the only time a host call has somewhere to go.
    pub(crate) run: RefCell<Option<RunLink>>,
}

/// Build the object handed to the prelude and, through a one-shot global,
/// to the `orno` module.
pub(crate) fn build_host<'js>(ctx: &Ctx<'js>, state: &Rc<HostState>) -> Result<Object<'js>> {
    let host = Object::new(ctx.clone())?;

    host.set(
        "log",
        Function::new(ctx.clone(), |level: String, message: String| {
            log_line(&level, &message);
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

/// `console.*` lands on stderr through tracing, never on stdout.
fn log_line(level: &str, message: &str) {
    match level {
        "error" => tracing::error!(js.level = level, "{message}"),
        "warn" => tracing::warn!(js.level = level, "{message}"),
        "debug" => tracing::debug!(js.level = level, "{message}"),
        _ => tracing::info!(js.level = level, "{message}"),
    }
}
