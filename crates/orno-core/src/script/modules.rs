//! Module resolution: `orno` and relative imports that stay inside the
//! pipeline directory, nothing else.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::path::Path;
use std::rc::Rc;

use rquickjs::loader::{ImportAttributes, Loader, Resolver};
use rquickjs::module::Declared;
use rquickjs::{Ctx, Error, Function, Module, Persistent, Result, Value};

use super::ScriptLimits;
use super::jail::PipelineDir;

pub(crate) const ORNO_SPECIFIER: &str = "orno";
pub(crate) const ORNO_SOURCE: &str = include_str!("orno_module.js");

/// Why an import was refused. Carried in a `WeakMap` keyed by the thrown error
/// object so long module paths never truncate in `QuickJS`'s fixed C error buffer.
#[derive(Debug, Clone)]
pub(crate) struct Rejection {
    pub(crate) importer: String,
    pub(crate) specifier: String,
    pub(crate) reason: String,
}

pub(crate) type MakeRejectionSlot = Rc<RefCell<Option<Persistent<Function<'static>>>>>;

const SNAPSHOT_MAX_ENTRIES: usize = 4096;
const SNAPSHOT_ENTRIES: &str = "initialization snapshot exceeds its limit of 4096 entries";
const SNAPSHOT_BYTES: &str = "initialization snapshot exceeds its retained bytes limit";
const SNAPSHOT_MISS: &str = "initialization snapshot is missing a dependency during replay";

#[derive(Eq, Hash, PartialEq)]
enum StartupKey {
    Resolution { base: String, specifier: String },
    Module(String),
    File(String),
}

impl StartupKey {
    fn retained_bytes(&self) -> Option<usize> {
        match self {
            Self::Resolution { base, specifier } => {
                base.capacity().checked_add(specifier.capacity())
            },
            Self::Module(name) | Self::File(name) => Some(name.capacity()),
        }
    }

    fn hash_input(&self, hasher: &mut blake3::Hasher, input: &StartupInput) {
        match self {
            Self::Resolution { base, specifier } => {
                hasher.update(b"resolution");
                hash_text(hasher, base);
                hash_text(hasher, specifier);
            },
            Self::Module(name) => {
                hasher.update(b"module");
                hash_text(hasher, name);
            },
            Self::File(name) => {
                hasher.update(b"file");
                hash_text(hasher, name);
            },
        }
        match input {
            Ok(data) => {
                hasher.update(b"ok");
                hash_text(hasher, data);
            },
            Err(reason) => {
                hasher.update(b"error");
                hash_text(hasher, reason);
            },
        }
    }
}

type StartupInput = std::result::Result<Rc<String>, String>;

fn hash_text(hasher: &mut blake3::Hasher, text: &str) {
    hasher.update(&text.len().to_le_bytes());
    hasher.update(text.as_bytes());
}

/// Native storage retained so a fresh realm can replay initial I/O.
pub(crate) struct StartupSnapshot {
    inputs: HashMap<StartupKey, StartupInput>,
    retained_bytes: usize,
    byte_limit: usize,
}

impl StartupSnapshot {
    pub(crate) fn new(
        heap_limit: usize,
        entry_path_bytes: usize,
        entry_source_bytes: usize,
    ) -> std::result::Result<Self, &'static str> {
        let default_limit = ScriptLimits::default().memory_bytes;
        let byte_limit = if heap_limit == 0 {
            default_limit
        } else {
            heap_limit.min(default_limit)
        };
        let retained_bytes = entry_path_bytes
            .checked_add(entry_source_bytes)
            .filter(|bytes| *bytes <= byte_limit)
            .ok_or(SNAPSHOT_BYTES)?;
        Ok(Self {
            inputs: HashMap::new(),
            retained_bytes,
            byte_limit,
        })
    }

    fn insert(
        &mut self,
        key: StartupKey,
        input: StartupInput,
    ) -> std::result::Result<(), &'static str> {
        // The pre-read entry also counts toward the aggregate key limit.
        if self.inputs.len() >= SNAPSHOT_MAX_ENTRIES - 1 {
            return Err(SNAPSHOT_ENTRIES);
        }
        let value_bytes = match &input {
            Ok(data) => data.capacity(),
            Err(reason) => reason.capacity(),
        };
        self.retained_bytes = key
            .retained_bytes()
            .and_then(|bytes| bytes.checked_add(value_bytes))
            .and_then(|bytes| self.retained_bytes.checked_add(bytes))
            .filter(|bytes| *bytes <= self.byte_limit)
            .ok_or(SNAPSHOT_BYTES)?;
        self.inputs.insert(key, input);
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartupMode {
    Record,
    Replay,
    Live,
}

pub(crate) struct StartupInputs {
    snapshot: Rc<RefCell<StartupSnapshot>>,
    mode: Cell<StartupMode>,
    failure: Cell<Option<&'static str>>,
    plan_inputs: RefCell<Option<blake3::Hasher>>,
}

impl StartupInputs {
    pub(crate) fn new(snapshot: Rc<RefCell<StartupSnapshot>>, mode: StartupMode) -> Self {
        Self {
            snapshot,
            mode: Cell::new(mode),
            failure: Cell::new(None),
            plan_inputs: RefCell::new(None),
        }
    }

    pub(crate) fn failure(&self) -> Option<&'static str> {
        self.failure.get()
    }

    pub(crate) fn go_live(&self) {
        self.mode.set(StartupMode::Live);
    }

    pub(crate) fn begin_plan(&self) {
        *self.plan_inputs.borrow_mut() = Some(blake3::Hasher::new());
    }

    pub(crate) fn end_plan(&self) -> blake3::Hash {
        self.plan_inputs
            .borrow_mut()
            .take()
            .expect("plan capture started")
            .finalize()
    }

    pub(crate) fn read_file(&self, jail: &PipelineDir, rel: &str) -> StartupInput {
        self.input(StartupKey::File(rel.to_owned()), || jail.read_text(rel))
    }

    fn input(
        &self,
        key: StartupKey,
        read: impl FnOnce() -> std::result::Result<String, String>,
    ) -> StartupInput {
        if let Some(reason) = self.failure.get() {
            return Err(reason.to_owned());
        }
        let mode = self.mode.get();
        if mode == StartupMode::Live {
            let input = read().map(Rc::new);
            if let Some(hasher) = self.plan_inputs.borrow_mut().as_mut() {
                key.hash_input(hasher, &input);
            }
            return input;
        }
        if let Some(input) = self.snapshot.borrow().inputs.get(&key) {
            return input.clone();
        }
        if mode == StartupMode::Replay {
            self.failure.set(Some(SNAPSHOT_MISS));
            return Err(SNAPSHOT_MISS.to_owned());
        }
        let input = read().map(Rc::new);
        if mode == StartupMode::Record
            && let Err(reason) = self.snapshot.borrow_mut().insert(key, input.clone())
        {
            self.failure.set(Some(reason));
            return Err(reason.to_owned());
        }
        input
    }
}

pub(crate) struct JailResolver {
    pub(crate) jail: PipelineDir,
    pub(crate) make_rejection: MakeRejectionSlot,
    pub(crate) startup: Rc<StartupInputs>,
}

fn has_import_attributes(attributes: Option<ImportAttributes<'_>>) -> bool {
    attributes.is_some_and(|attrs| attrs.keys().next().is_some())
}

impl JailResolver {
    fn approve(
        &self,
        base: &str,
        name: &str,
        has_attributes: bool,
    ) -> std::result::Result<String, String> {
        if name == ORNO_SPECIFIER {
            if has_attributes {
                return Err(format!("`{name}` does not accept import attributes"));
            }
            return Ok(name.to_string());
        }
        if !(name.starts_with("./") || name.starts_with("../")) {
            return Err(format!(
                "only `{ORNO_SPECIFIER}` and relative paths inside the pipeline directory can be imported"
            ));
        }
        let key = StartupKey::Resolution {
            base: base.to_owned(),
            specifier: name.to_owned(),
        };
        let resolved = self
            .startup
            .input(key, || self.resolve_relative(base, name))?;
        Ok(Rc::unwrap_or_clone(resolved))
    }

    fn resolve_relative(&self, base: &str, name: &str) -> std::result::Result<String, String> {
        let from_dir = Path::new(base)
            .parent()
            .ok_or_else(|| format!("importer `{base}` has no directory"))?;
        let resolved = self.jail.resolve(from_dir, name)?;
        if !matches!(
            resolved.extension().and_then(|e| e.to_str()),
            Some("js" | "mjs")
        ) {
            return Err("only `.js` and `.mjs` modules can be imported".to_string());
        }
        resolved
            .to_str()
            .map(str::to_owned)
            .ok_or_else(|| "resolved module path is not valid UTF-8".to_string())
    }
}

impl Resolver for JailResolver {
    fn resolve<'js>(
        &mut self,
        ctx: &Ctx<'js>,
        base: &str,
        name: &str,
        attributes: Option<ImportAttributes<'js>>,
    ) -> Result<String> {
        let has_attributes = has_import_attributes(attributes);
        self.approve(base, name, has_attributes).map_err(|reason| {
            tracing::warn!(importer = base, specifier = name, %reason, "import rejected");
            let make_rejection = self.make_rejection.borrow().clone();
            if let Some(make_rejection) = make_rejection {
                match make_rejection.restore(ctx).and_then(|make_fn| {
                    make_fn.call::<_, Value<'js>>((base, name, reason.as_str()))
                }) {
                    Ok(err_val) => ctx.throw(err_val),
                    Err(err) => err,
                }
            } else {
                Error::new_resolving_message(base, name, reason)
            }
        })
    }
}

pub(crate) struct JailLoader {
    pub(crate) jail: PipelineDir,
}

impl JailLoader {
    pub(crate) fn with_startup(self, startup: Rc<StartupInputs>) -> CachedJailLoader {
        CachedJailLoader {
            jail: self.jail,
            startup,
        }
    }
}

pub(crate) struct CachedJailLoader {
    jail: PipelineDir,
    startup: Rc<StartupInputs>,
}

fn load_from_jail<'js>(
    jail: &PipelineDir,
    startup: Option<&StartupInputs>,
    ctx: &Ctx<'js>,
    name: &str,
) -> Result<Module<'js, Declared>> {
    if name == ORNO_SPECIFIER {
        return Err(Error::new_loading_message(
            name,
            format!("built-in `{ORNO_SPECIFIER}` module cannot be reloaded on cache miss"),
        ));
    }
    let read = || jail.read_module(Path::new(name));
    if let Some(startup) = startup {
        let source = startup
            .input(StartupKey::Module(name.to_owned()), read)
            .map_err(|reason| Error::new_loading_message(name, reason))?;
        return declare_source(ctx, name, &source);
    }
    let source = read().map_err(|reason| Error::new_loading_message(name, reason))?;
    Module::declare(ctx.clone(), name, source)
}

pub(crate) fn declare_source<'js>(
    ctx: &Ctx<'js>,
    name: &str,
    source: &str,
) -> Result<Module<'js, Declared>> {
    // The binding appends a NUL to its owned compile buffer.
    let mut input = Vec::with_capacity(source.len() + 1);
    input.extend_from_slice(source.as_bytes());
    Module::declare(ctx.clone(), name, input)
}

impl Loader for JailLoader {
    fn load<'js>(
        &mut self,
        ctx: &Ctx<'js>,
        name: &str,
        _attributes: Option<ImportAttributes<'js>>,
    ) -> Result<Module<'js, Declared>> {
        load_from_jail(&self.jail, None, ctx, name)
    }
}

impl Loader for CachedJailLoader {
    fn load<'js>(
        &mut self,
        ctx: &Ctx<'js>,
        name: &str,
        _attributes: Option<ImportAttributes<'js>>,
    ) -> Result<Module<'js, Declared>> {
        load_from_jail(&self.jail, Some(&self.startup), ctx, name)
    }
}
