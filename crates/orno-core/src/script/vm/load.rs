//! Pipeline entry module evaluation and export validation.

use std::rc::Rc;

use rquickjs::{Context, Ctx, Function, Object, Persistent, Value};

use crate::error::ScriptError;
use crate::pipeline::spec::is_secret_name;

use super::super::Declared;
use super::super::host::HostState;
use super::super::modules::declare_source;
use super::Boot;
use super::bootstrap::{bootstrap_orno, bootstrap_prelude};
use super::guards::{Guards, Phase, SavedFailure};
use super::realm::Loaded;

fn check_load_guards(guards: &Guards) -> Result<(), ScriptError> {
    if guards.watchdog.cancelled() {
        return Err(ScriptError::Cancelled);
    }
    if guards.watchdog.expired() {
        return Err(ScriptError::Timeout {
            phase: "module load",
            limit: guards.limits.load_deadline,
        });
    }
    Ok(())
}

enum ExportOutcome {
    Ok(
        Persistent<Object<'static>>,
        Persistent<Function<'static>>,
        Declared,
    ),
    Invalid(ScriptError),
    Failure(SavedFailure),
}

fn extract_declared_names(
    ctx: &Ctx<'_>,
    namespace: &Object<'_>,
    name: &'static str,
    guards: &Guards,
) -> Result<Vec<String>, ExportOutcome> {
    let res = match declared_names(namespace, name) {
        Ok(res) => res,
        Err(e) => return Err(ExportOutcome::Failure(SavedFailure::from_error(ctx, e))),
    };
    if let Err(e) = check_load_guards(guards) {
        return Err(ExportOutcome::Invalid(e));
    }
    res.map_err(ExportOutcome::Invalid)
}

fn build_declared(
    env: Vec<String>,
    secrets: Vec<String>,
    exports_run: bool,
) -> Result<Declared, ScriptError> {
    for name in &env {
        if secrets.contains(name) {
            return Err(ScriptError::InvalidExport {
                name: "secrets",
                reason: format!(
                    "`{name}` is also in `env`; keep it in `secrets` so it stays redacted"
                ),
            });
        }
    }
    Ok(Declared {
        env,
        secrets,
        exports_run,
    })
}

fn evaluate_and_extract_exports(
    ctx: &Ctx<'_>,
    name: &str,
    source: &str,
    guards: &Guards,
) -> ExportOutcome {
    let wrap = |e: rquickjs::Error| ExportOutcome::Failure(SavedFailure::from_error(ctx, e));
    let namespace = match evaluate_module(ctx, name, source) {
        Ok(ns) => ns,
        Err(e) => return wrap(e),
    };
    if let Err(job) = ctx.drain_jobs() {
        return ExportOutcome::Failure(SavedFailure::from_job(ctx, &job));
    }
    if let Err(e) = check_load_guards(guards) {
        return ExportOutcome::Invalid(e);
    }

    let plan_res = match namespace_function(&namespace, "plan") {
        Ok(res) => res,
        Err(e) => return wrap(e),
    };
    if let Err(e) = check_load_guards(guards) {
        return ExportOutcome::Invalid(e);
    }
    let plan = match plan_res {
        Ok(f) => f,
        Err(e) => return ExportOutcome::Invalid(e),
    };

    let env = match extract_declared_names(ctx, &namespace, "env", guards) {
        Ok(names) => names,
        Err(outcome) => return outcome,
    };
    let secrets = match extract_declared_names(ctx, &namespace, "secrets", guards) {
        Ok(names) => names,
        Err(outcome) => return outcome,
    };

    let exports_run = match namespace_function(&namespace, "run") {
        Ok(res) => res.is_ok(),
        Err(e) => return wrap(e),
    };
    if let Err(e) = check_load_guards(guards) {
        return ExportOutcome::Invalid(e);
    }
    if let Err(job) = ctx.drain_jobs() {
        return ExportOutcome::Failure(SavedFailure::from_job(ctx, &job));
    }
    if let Err(e) = check_load_guards(guards) {
        return ExportOutcome::Invalid(e);
    }

    match build_declared(env, secrets, exports_run) {
        Ok(declared) => ExportOutcome::Ok(
            Persistent::save(ctx, namespace),
            Persistent::save(ctx, plan),
            declared,
        ),
        Err(e) => ExportOutcome::Invalid(e),
    }
}

pub(super) fn load(
    context: &Context,
    guards: &Guards,
    boot: &Boot,
    host_state: &Rc<HostState>,
) -> Result<Loaded, ScriptError> {
    if guards.watchdog.cancelled() {
        return Err(ScriptError::Cancelled);
    }
    let (prelude, fence) = bootstrap_prelude(context, guards, host_state)?;

    // Pre-evaluate built-in `orno` with its own capability-scoped host before
    // any user entry or helper module runs, then remove the bootstrap global.
    bootstrap_orno(
        context,
        guards,
        host_state,
        fence,
        boot.limits.load_deadline,
    )?;

    let name = boot
        .main
        .to_str()
        .ok_or_else(|| ScriptError::Io {
            path: boot.main.display().to_string(),
            source: std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "script path is not valid UTF-8",
            ),
        })?
        .to_owned();
    guards.watchdog.arm(boot.limits.load_deadline);
    let outcome =
        context.with(|ctx| evaluate_and_extract_exports(&ctx, &name, &boot.source, guards));
    let classified = match outcome {
        ExportOutcome::Ok(namespace, plan, declared) => Ok((namespace, plan, declared)),
        ExportOutcome::Invalid(err) => Err(err),
        ExportOutcome::Failure(failure) => Err(guards.classify(context, failure, Phase::Load)),
    };
    guards.watchdog.disarm();
    let (namespace, plan, declared) = classified?;
    *host_state.declared_secrets.borrow_mut() = Some(declared.secrets.clone());

    Ok(Loaded {
        plan,
        namespace,
        prelude,
        declared,
        host_state: Rc::clone(host_state),
    })
}

pub(super) fn evaluate_module<'js>(
    ctx: &Ctx<'js>,
    name: &str,
    source: &str,
) -> rquickjs::Result<Object<'js>> {
    let module = declare_source(ctx, name, source)?;
    let (module, promise) = module.eval()?;
    promise.finish::<()>()?;
    module.namespace()
}

pub(super) fn namespace_function<'js>(
    namespace: &Object<'js>,
    name: &'static str,
) -> rquickjs::Result<Result<Function<'js>, ScriptError>> {
    let value: Value = namespace.get(name)?;
    Ok(match value.into_function() {
        Some(f) => Ok(f),
        None => Err(ScriptError::MissingExport { name }),
    })
}

/// `export const env = ["A", "B"]`: absent means none; anything but an
/// array of distinct environment-variable names is an error.
fn declared_names(
    namespace: &Object<'_>,
    name: &'static str,
) -> rquickjs::Result<Result<Vec<String>, ScriptError>> {
    let value: Value = namespace.get(name)?;
    if value.is_undefined() {
        return Ok(Ok(Vec::new()));
    }
    let invalid = |reason: String| ScriptError::InvalidExport { name, reason };
    let Some(array) = value.as_array() else {
        return Ok(Err(invalid("must be an array of strings".to_string())));
    };
    let mut names: Vec<String> = Vec::new();
    for i in 0..array.len() {
        let item: Value = array.get(i)?;
        let Some(text) = item.as_string() else {
            return Ok(Err(invalid(format!("item {i} is not a string"))));
        };
        let text = text.to_string()?;
        if !is_secret_name(&text) {
            return Ok(Err(invalid(format!(
                "`{text}` is not a valid variable name (letters, digits, `_`; no leading digit)"
            ))));
        }
        if names.contains(&text) {
            return Ok(Err(invalid(format!("`{text}` is listed twice"))));
        }
        names.push(text);
    }
    Ok(Ok(names))
}
