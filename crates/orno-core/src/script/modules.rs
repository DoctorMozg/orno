//! Module resolution: `orno` and relative imports that stay inside the
//! pipeline directory, nothing else.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::path::Path;
use std::rc::Rc;

use rquickjs::loader::{ImportAttributes, Loader, Resolver};
use rquickjs::module::Declared;
use rquickjs::{Ctx, Error, Module, Result};

use super::jail::PipelineDir;

pub(crate) const ORNO_SPECIFIER: &str = "orno";
pub(crate) const ORNO_SOURCE: &str = include_str!("orno_module.js");

/// Why an import was refused. The engine reports it as a generic resolution
/// failure; this keeps the reason typed for the caller.
#[derive(Debug, Clone)]
pub(crate) struct Rejection {
    pub(crate) importer: String,
    pub(crate) specifier: String,
    pub(crate) reason: String,
}

const MAX_TRACKED_REJECTIONS: usize = 256;

pub(crate) type RejectionSlot = Rc<RefCell<VecDeque<Rejection>>>;

pub(crate) struct JailResolver {
    pub(crate) jail: PipelineDir,
    pub(crate) rejected: RejectionSlot,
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
        _ctx: &Ctx<'js>,
        base: &str,
        name: &str,
        attributes: Option<ImportAttributes<'js>>,
    ) -> Result<String> {
        let has_attributes = attributes.is_some_and(|attrs| attrs.keys().next().is_some());
        self.approve(base, name, has_attributes).map_err(|reason| {
            tracing::warn!(importer = base, specifier = name, %reason, "import rejected");
            let mut rejected = self.rejected.borrow_mut();
            rejected.retain(|r| !(r.importer == base && r.specifier == name && r.reason == reason));
            if rejected.len() >= MAX_TRACKED_REJECTIONS {
                rejected.pop_front();
            }
            rejected.push_back(Rejection {
                importer: base.to_string(),
                specifier: name.to_string(),
                reason: reason.clone(),
            });
            Error::new_resolving_message(base, name, reason)
        })
    }
}

pub(crate) struct JailLoader {
    pub(crate) jail: PipelineDir,
}

impl Loader for JailLoader {
    fn load<'js>(
        &mut self,
        ctx: &Ctx<'js>,
        name: &str,
        _attributes: Option<ImportAttributes<'js>>,
    ) -> Result<Module<'js, Declared>> {
        if name == ORNO_SPECIFIER {
            return Err(Error::new_loading_message(
                name,
                format!("built-in `{ORNO_SPECIFIER}` module cannot be reloaded on cache miss"),
            ));
        }
        let source = self
            .jail
            .read_module(Path::new(name))
            .map_err(|reason| Error::new_loading_message(name, reason))?;
        Module::declare(ctx.clone(), name, source)
    }
}
