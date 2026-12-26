//! Decoding and JSON-Schema validation for `plan()` values.

use std::sync::OnceLock;

use serde_json::Value;

use crate::error::PipelineError;
use crate::pipeline::spec::{HANDLE_KEY, PipelineSpec, ValidationOptions, collect_errors};

impl PipelineSpec {
    /// Build a spec from `plan()`'s JSON result, accepting only the built-in
    /// providers; see [`Self::from_plan_value_with`].
    ///
    /// Errors: `PipelineError::Validation` listing every problem found.
    pub fn from_plan_value(
        value: Value,
        declared_secrets: &[String],
    ) -> Result<Self, PipelineError> {
        Self::from_plan_value_with(value, declared_secrets, &ValidationOptions::default())
    }

    /// Build a spec from `plan()`'s JSON result.
    ///
    /// The shape is validated against the schema so errors carry the JSON
    /// field path, then every secret handle is checked against
    /// `declared_secrets`, then the semantic checks run under `options`.
    ///
    /// Errors: `PipelineError::Validation` listing every problem found.
    pub fn from_plan_value_with(
        mut value: Value,
        declared_secrets: &[String],
        options: &ValidationOptions,
    ) -> Result<Self, PipelineError> {
        // Normalize effort before the canonical schema checks its uppercase enum.
        if let Some(agents) = value.get_mut("agents").and_then(Value::as_object_mut) {
            for agent in agents.values_mut() {
                if let Some(Value::String(level)) = agent.get_mut("effort") {
                    level.make_ascii_uppercase();
                }
            }
        }
        collect_errors(schema_violations(&value, options.masked_schema_errors))?;
        let spec: Self = serde_json::from_value(value).map_err(|error| {
            let detail = if options.masked_schema_errors {
                "plan() result could not be decoded as a pipeline specification".to_owned()
            } else {
                format!("plan() result: {error}")
            };
            PipelineError::Validation(detail)
        })?;
        if !options.allow_undeclared_secrets {
            collect_errors(undeclared_secrets(&spec, declared_secrets))?;
        }
        spec.validate_with(options)?;
        Ok(spec)
    }
}

/// One error per reference to a secret the script did not declare in
/// `export const secrets`.
fn undeclared_secrets(spec: &PipelineSpec, declared: &[String]) -> Vec<String> {
    let mut errors = Vec::new();
    spec.visit_secret_strings(|path, _, text| {
        if let Some(name) = text.secret_name()
            && !declared.iter().any(|item| item == name)
        {
            errors.push(format!(
                "{path}: secret `{name}` is not declared in `export const secrets`"
            ));
        }
    });
    errors
}

fn spec_validator() -> &'static jsonschema::Validator {
    static VALIDATOR: OnceLock<jsonschema::Validator> = OnceLock::new();
    VALIDATOR.get_or_init(|| {
        let schema = schemars::schema_for!(PipelineSpec);
        jsonschema::validator_for(schema.as_value())
            .expect("the schema generated from PipelineSpec compiles")
    })
}

/// A oneOf error reports the enclosing entry, so the handle can sit deeper.
fn holds_handle(value: &Value) -> bool {
    match value {
        Value::Object(map) => map.contains_key(HANDLE_KEY) || map.values().any(holds_handle),
        Value::Array(items) => items.iter().any(holds_handle),
        _ => false,
    }
}

/// Shape errors, sorted so the output is stable, each with its field path.
fn schema_violations(value: &Value, mask_instances: bool) -> Vec<String> {
    let mut found: Vec<String> = spec_validator()
        .iter_errors(value)
        .map(|e| {
            let pointer = e.instance_path().to_string();
            let path = schema_error_path(&e, mask_instances);
            if is_middleware_path(&pointer) {
                return middleware_shape_error(&e, &path, mask_instances);
            }
            let hint = if holds_handle(e.instance()) {
                "; secret handles go in agent headers and `policy.bash_env.set`, MCP env, headers \
                 and auth, and command env"
            } else {
                ""
            };
            // jsonschema prints the rejected value, and a workflow name may be sensitive.
            let detail = if mask_instances || is_workflow_path(&pointer) {
                masked_schema_detail(&e)
            } else {
                e.to_string()
            };
            if path.is_empty() {
                format!("plan() result: {detail}{hint}")
            } else {
                format!("{path}: {detail}{hint}")
            }
        })
        .collect();
    found.sort();
    found
}

fn schema_error_path(error: &jsonschema::ValidationError<'_>, masked: bool) -> String {
    if !masked {
        return error
            .instance_path()
            .as_str()
            .trim_start_matches('/')
            .replace('/', ".");
    }

    // Schema paths contain the spec's declared fields instead of submitted map keys.
    let mut segments = error.schema_path().as_str().split('/').skip(1);
    let mut path = Vec::new();
    while let Some(segment) = segments.next() {
        match segment {
            "properties" => path.extend(segments.next()),
            "additionalProperties" | "patternProperties" | "items"
                if segments.clone().next().is_some() =>
            {
                path.push("*");
                if segment == "patternProperties" {
                    segments.next();
                }
            },
            _ => {},
        }
    }
    path.join(".")
}

fn masked_schema_detail(error: &jsonschema::ValidationError<'_>) -> String {
    use jsonschema::error::ValidationErrorKind;

    // jsonschema's masked display still prints unexpected property names.
    match error.kind() {
        ValidationErrorKind::AdditionalProperties { .. } => {
            "Additional properties are not allowed".into()
        },
        ValidationErrorKind::UnevaluatedProperties { .. } => {
            "Unevaluated properties are not allowed".into()
        },
        ValidationErrorKind::PropertyNames { .. } => "Invalid property name".into(),
        kind @ (ValidationErrorKind::Referencing(_)
        | ValidationErrorKind::BacktrackLimitExceeded { .. }
        | ValidationErrorKind::Custom { .. }) => {
            format!("failed the {} constraint", kind.keyword())
        },
        _ => error.masked().to_string(),
    }
}

fn is_workflow_path(pointer: &str) -> bool {
    pointer == "/workflow" || pointer.starts_with("/workflow/")
}

fn is_middleware_path(pointer: &str) -> bool {
    let mut segments = pointer.split('/').skip(1);
    match segments.next() {
        Some("middleware") => true,
        Some("agents") => segments.nth(1) == Some("middleware"),
        _ => false,
    }
}

fn middleware_shape_error(
    error: &jsonschema::ValidationError<'_>,
    path: &str,
    masked: bool,
) -> String {
    use jsonschema::error::ValidationErrorKind;

    // The first alternative is the plugin settings object. Its nested paths
    // carry the location of shape failures without printing any rule values.
    if let ValidationErrorKind::AnyOf { context } = error.kind()
        && error.instance().is_object()
        && let Some(branch) = context.first()
    {
        let mut paths: Vec<_> = branch
            .iter()
            .flat_map(|error| middleware_error_paths(error, masked))
            .collect();
        paths.sort();
        paths.dedup();
        if !paths.is_empty() {
            return format!("{}: invalid middleware declaration", paths.join(", "));
        }
    }
    format!("{path}: invalid middleware declaration")
}

fn middleware_error_paths(error: &jsonschema::ValidationError<'_>, masked: bool) -> Vec<String> {
    use jsonschema::error::ValidationErrorKind;

    // A recognizer's tagged union can report errors from unrelated variants.
    // Only descend into the branch whose discriminator matched.
    if let ValidationErrorKind::OneOfNotValid { context } = error.kind()
        && let Some(branch) = context.iter().find(|branch| {
            !branch.iter().any(|error| {
                matches!(error.kind(), ValidationErrorKind::Constant { .. })
                    && error.instance_path().to_string().ends_with("/kind")
            })
        })
    {
        return branch
            .iter()
            .flat_map(|error| middleware_error_paths(error, masked))
            .collect();
    }
    vec![schema_error_path(error, masked)]
}
