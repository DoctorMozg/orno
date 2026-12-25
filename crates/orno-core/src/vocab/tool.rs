//! Shared tool effect and descriptor metadata used by pipeline specs, validation, and tools.

use std::sync::OnceLock;

/// Legacy effect class for a tool handler, translated to independent [`ToolEffects`]
/// for plan validation and dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ToolEffect {
    /// Read-only. No side effects on the file system or network.
    ReadOnly,
    /// Modifies local state (files, processes). Requires `allow_mutations`.
    Mutations,
    /// Issues network requests. Requires `allow_network` + domain checks.
    Network,
    /// Both mutations and network. Requires both policies.
    MutationsAndNetwork,
    /// Writes the agent call's `state` via the `SetState` builtin.
    /// Requires `allow_context_writes`. Does not imply `Mutations` —
    /// external side effects (fs/process) still require that flag.
    /// Confined to the current call.
    ContextSelf,
}

impl ToolEffect {
    /// True when the effect needs `AgentPolicy.allow_mutations`.
    #[must_use]
    pub fn requires_mutations(self) -> bool {
        matches!(self, Self::Mutations | Self::MutationsAndNetwork)
    }

    /// True when the effect needs `AgentPolicy.allow_network`.
    #[must_use]
    pub fn requires_network(self) -> bool {
        matches!(self, Self::Network | Self::MutationsAndNetwork)
    }

    /// True when the effect needs `AgentPolicy.allow_context_writes`.
    #[must_use]
    pub fn requires_context_writes(self) -> bool {
        self == Self::ContextSelf
    }
}

/// Independent policy grants a tool requires.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ToolEffects {
    /// Requires `allow_mutations`.
    pub mutations: bool,
    /// Requires `allow_network`.
    pub network: bool,
    /// Requires `allow_context_writes`.
    pub context_self: bool,
}

impl From<ToolEffect> for ToolEffects {
    fn from(effect: ToolEffect) -> Self {
        Self {
            mutations: effect.requires_mutations(),
            network: effect.requires_network(),
            context_self: effect.requires_context_writes(),
        }
    }
}

/// A handler's name and the static capabilities used to validate its use in a plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolDescriptor {
    /// Declared name before provider wire aliasing.
    pub name: String,
    /// Grants required to dispatch the handler.
    pub effects: ToolEffects,
    /// Whether the caller must declare a filesystem root.
    pub requires_jail: bool,
}

pub(crate) fn builtin_descriptor(name: &str) -> Option<&'static ToolDescriptor> {
    static DESCRIPTORS: OnceLock<Vec<ToolDescriptor>> = OnceLock::new();
    DESCRIPTORS
        .get_or_init(|| {
            BUILTIN_TOOLS
                .iter()
                .map(|&(name, effect)| ToolDescriptor {
                    name: name.to_owned(),
                    effects: effect.into(),
                    requires_jail: JAILED_BUILTINS.contains(&name),
                })
                .collect()
        })
        .iter()
        .find(|descriptor| descriptor.name == name)
}

/// Every builtin tool name with its legacy effect class.
pub const BUILTIN_TOOLS: &[(&str, ToolEffect)] = &[
    ("Bash", ToolEffect::MutationsAndNetwork),
    ("Read", ToolEffect::ReadOnly),
    ("Write", ToolEffect::Mutations),
    ("Edit", ToolEffect::Mutations),
    ("Grep", ToolEffect::ReadOnly),
    ("Glob", ToolEffect::ReadOnly),
    ("WebFetch", ToolEffect::Network),
    ("SetState", ToolEffect::ContextSelf),
];

/// Builtins that resolve paths against `roots` and so refuse to run without one.
pub const JAILED_BUILTINS: &[&str] = &["Read", "Write", "Edit", "Grep", "Glob"];

/// Declared effect of the builtin named `name`, or `None` when it is not a builtin.
#[must_use]
pub fn builtin_effect(name: &str) -> Option<ToolEffect> {
    BUILTIN_TOOLS
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, effect)| *effect)
}
