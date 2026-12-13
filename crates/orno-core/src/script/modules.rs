//! Module resolution: `orno` and relative imports that stay inside the
//! pipeline directory, nothing else.

use std::cell::RefCell;
use std::collections::HashMap;
use std::path::Path;
use std::rc::Rc;

use rquickjs::loader::{ImportAttributes, Loader, Resolver};
use rquickjs::module::Declared;
use rquickjs::{Ctx, Error, Function, Module, Persistent, Result, Value};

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

/// Snapshot of relative module resolutions and sources loaded during initial
/// VM startup so dirty-realm rebuilds replay the original pipeline graph even
/// if helper files change on disk afterward.
#[derive(Debug, Default)]
pub(crate) struct ModuleCache {
    pub(crate) recording: bool,
    pub(crate) resolved: HashMap<(String, String), String>,
    pub(crate) sources: HashMap<String, String>,
}

impl ModuleCache {
    pub(crate) fn recording() -> Self {
        Self {
            recording: true,
            resolved: HashMap::new(),
            sources: HashMap::new(),
        }
    }
}

pub(crate) struct JailResolver {
    pub(crate) jail: PipelineDir,
    pub(crate) make_rejection: MakeRejectionSlot,
    pub(crate) cache: Option<Rc<RefCell<ModuleCache>>>,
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
        if let Some(cache) = &self.cache
            && let Some(cached) = cache
                .borrow()
                .resolved
                .get(&(base.to_owned(), name.to_owned()))
                .cloned()
        {
            return Ok(cached);
        }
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
        let resolved_path = resolved
            .to_str()
            .map(str::to_owned)
            .ok_or_else(|| "resolved module path is not valid UTF-8".to_string())?;
        if let Some(cache) = &self.cache {
            let mut cache = cache.borrow_mut();
            if cache.recording {
                cache
                    .resolved
                    .insert((base.to_owned(), name.to_owned()), resolved_path.clone());
            }
        }
        Ok(resolved_path)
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
    pub(crate) fn with_cache(self, cache: Rc<RefCell<ModuleCache>>) -> CachedJailLoader {
        CachedJailLoader {
            jail: self.jail,
            cache,
        }
    }
}

pub(crate) struct CachedJailLoader {
    jail: PipelineDir,
    cache: Rc<RefCell<ModuleCache>>,
}

fn load_from_jail<'js>(
    jail: &PipelineDir,
    cache: Option<&Rc<RefCell<ModuleCache>>>,
    ctx: &Ctx<'js>,
    name: &str,
) -> Result<Module<'js, Declared>> {
    if name == ORNO_SPECIFIER {
        return Err(Error::new_loading_message(
            name,
            format!("built-in `{ORNO_SPECIFIER}` module cannot be reloaded on cache miss"),
        ));
    }
    if let Some(cache) = cache
        && let Some(source) = cache.borrow().sources.get(name).cloned()
    {
        return Module::declare(ctx.clone(), name, source);
    }
    let source = jail
        .read_module(Path::new(name))
        .map_err(|reason| Error::new_loading_message(name, reason))?;
    if let Some(cache) = cache {
        let mut cache = cache.borrow_mut();
        if cache.recording {
            cache.sources.insert(name.to_owned(), source.clone());
        }
    }
    Module::declare(ctx.clone(), name, source)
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
        load_from_jail(&self.jail, Some(&self.cache), ctx, name)
    }
}
