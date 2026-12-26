//! Pipeline-aware constructors for [`Redactor`].

use std::collections::{BTreeMap, BTreeSet};

use crate::events::Redactor;
use crate::llm::provider_api_key_env;

use super::secret::opaque_env_value;
use super::{PipelineSpec, credential_env_key};

impl Redactor {
    /// Collect known secret values for this plan, using the caller's environment lookup.
    /// Identical names in different sources can contribute distinct values.
    #[must_use]
    pub fn for_pipeline(
        spec: &PipelineSpec,
        secrets: &BTreeMap<String, String>,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Self {
        let values = Self::pipeline_values(spec, secrets, lookup);
        Self::from_secret_values(values.iter().map(String::as_str))
    }

    pub(crate) fn pipeline_values(
        spec: &PipelineSpec,
        secrets: &BTreeMap<String, String>,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> BTreeSet<String> {
        let mut values: BTreeSet<_> = secrets.values().cloned().collect();
        values.extend(spec.literal_credentials().into_values());
        let provider_keys: BTreeSet<_> = spec
            .agents
            .values()
            .filter_map(|agent| provider_api_key_env(&agent.provider))
            .collect();
        let names: BTreeSet<_> = provider_keys
            .iter()
            .copied()
            .chain(
                spec.agents
                    .values()
                    .flat_map(|agent| agent.policy.bash_env.pass.iter().map(String::as_str)),
            )
            .collect();
        for name in names {
            if let Some(value) = lookup(name)
                && (provider_keys.contains(name)
                    || credential_env_key(name)
                    || opaque_env_value(&value))
            {
                values.insert(value);
            }
        }
        values
    }
}
