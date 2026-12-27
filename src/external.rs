// Adapted by pi-runtime contributors. See LICENSE and LICENSES/MIT.txt.
//! Protocol-neutral, model-facing tools supplied by an external backend.
//!
//! Definitions and arguments are untrusted input: validation does not grant
//! filesystem access, establish caller provenance, or install additional tools.
//! The backend remains responsible for authorization and resource cleanup.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use crate::agent::{
    agent_tool::AgentTool,
    error::AgentError,
    types::{AgentToolResult, ToolExecutionMode, ToolResultPartial},
};
use crate::ai::types::{Schema, Tool};
use async_trait::async_trait;
use jsonschema::Validator;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

/// How long one external call may take when its definition sets no `timeoutMs`.
pub const DEFAULT_EXTERNAL_TOOL_TIMEOUT_MS: u64 = 60_000;
/// The longest accepted `timeoutMs`: 24 hours, for tools that wait for a person.
pub const MAX_EXTERNAL_TOOL_TIMEOUT_MS: u64 = 24 * 60 * 60 * 1000;

/// A caller-supplied tool definition. Limits are measured in UTF-8 bytes.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExternalToolDefinition {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    /// May run at the same time as other parallel tools of one model reply.
    #[serde(default)]
    pub parallel: bool,
    /// The host checks the arguments itself and gets any JSON object the model sent.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub host_validates: bool,
    /// The host may define this tool differently, or not at all, in another of
    /// its sessions. Such tools are sent after the ones every session shares.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub varies_by_session: bool,
}

/// The backend owns any resources it creates and must honor cancellation.
/// Its execution future may be dropped on cancellation; detached resources must
/// still be cleaned up. Arguments are forwarded unchanged after validation,
/// which for a `host_validates` tool only requires a JSON object.
#[async_trait]
pub trait ExternalToolBackend: Send + Sync {
    async fn execute(
        &self,
        call_id: &str,
        name: &str,
        arguments: Value,
        timeout: Duration,
        cancel: CancellationToken,
    ) -> Result<AgentToolResult, AgentError>;
}

fn invalid(message: impl Into<String>) -> AgentError {
    AgentError::Validation(message.into())
}

const DRAFT_2020_12: &str = "https://json-schema.org/draft/2020-12/schema";

fn is_draft_2020_12(schema: &Value) -> bool {
    schema
        .get("$schema")
        .and_then(Value::as_str)
        .is_some_and(|s| s.strip_suffix('#').unwrap_or(s) == DRAFT_2020_12)
}

/// Refuses keywords that the validator would skip or misread for this dialect.
fn check_keywords(root: &Value, schemas: &[&Value]) -> Result<(), AgentError> {
    if root.get("$schema").is_none() {
        // Read as Draft 7 by our choice, not the author's: say what gets lost.
        for key in [
            "prefixItems",
            "dependentSchemas",
            "dependentRequired",
            "unevaluatedProperties",
            "unevaluatedItems",
            "minContains",
            "maxContains",
        ] {
            if schemas.iter().any(|schema| schema.get(key).is_some()) {
                return Err(invalid(format!(
                    "{key} needs a schema that declares $schema {DRAFT_2020_12}"
                )));
            }
        }
    }
    Ok(())
}

// Only root-local JSON Pointers in recognized schema positions are supported.
fn check_refs(root: &Value) -> Result<(), AgentError> {
    const MAX_NODES: usize = 4096;
    const MAX_EXPANDED_NODES: usize = 16384;
    const MAX_REPEATED_CHECKS: usize = 16 * MAX_EXPANDED_NODES;
    const MAX_DEPTH: usize = 64;

    // A node is an actual schema, not an arbitrary JSON object. In particular,
    // const/default/enum/examples and extension annotations are opaque data.
    let mut schemas = vec![root];
    let mut indices = HashMap::from([(root as *const Value, 0usize)]);
    // Each edge says whether an unevaluated* keyword applies its target again.
    let mut edges: Vec<Vec<(usize, bool)>> = vec![Vec::new()];
    let mut references = Vec::new();
    let mut cursor = 0;
    while cursor < schemas.len() {
        let schema = schemas[cursor];
        if let Some(object) = schema.as_object() {
            if let Some(dialect) = object.get("$schema") {
                if !dialect.as_str().is_some_and(|s| {
                    matches!(
                        s.strip_suffix('#').unwrap_or(s),
                        "http://json-schema.org/draft-04/schema"
                            | "http://json-schema.org/draft-06/schema"
                            | "http://json-schema.org/draft-07/schema"
                            | DRAFT_2020_12
                    )
                }) {
                    return Err(invalid(
                        "external tool schema uses an unsupported $schema dialect",
                    ));
                }
                // The validator applies a nested dialect only behind a $ref.
                if is_draft_2020_12(schema) != is_draft_2020_12(root) {
                    return Err(invalid(
                        "external tool schemas cannot mix 2020-12 with another $schema dialect",
                    ));
                }
            }
            // Even fragment IDs introduce aliases / resolution scopes. Exclude
            // them so every reference has exactly the root-pointer meaning.
            for key in ["$id", "id"] {
                if object.contains_key(key) {
                    return Err(invalid(
                        "external tool schemas cannot set base URI or anchor IDs",
                    ));
                }
            }
            for key in [
                "$recursiveRef",
                "$dynamicRef",
                "$recursiveAnchor",
                "$dynamicAnchor",
                "$anchor",
            ] {
                if object.contains_key(key) {
                    return Err(invalid(
                        "external tool schemas do not support anchor or dynamic references",
                    ));
                }
            }
            if let Some(reference) = object.get("$ref") {
                let reference = reference
                    .as_str()
                    .ok_or_else(|| invalid("external tool $ref must be a string"))?;
                let pointer = reference.strip_prefix('#').ok_or_else(|| {
                    invalid("external tool schemas permit only root-local fragment $ref values")
                })?;
                if !pointer.is_empty() && !pointer.starts_with('/') {
                    return Err(invalid(
                        "external tool $ref fragments must be JSON Pointers, not anchors",
                    ));
                }
                // URL fragment percent decoding is deliberately unsupported;
                // accepting it without matching the resolver would hide edges.
                if pointer.contains('%') || pointer.chars().any(|c| c.is_control() || c == ' ') {
                    return Err(invalid(
                        "external tool $ref requires an unencoded JSON Pointer",
                    ));
                }
                for token in pointer.split('/').skip(1) {
                    let mut chars = token.chars();
                    while let Some(c) = chars.next() {
                        if c == '~' && !matches!(chars.next(), Some('0' | '1')) {
                            return Err(invalid(
                                "external tool $ref has an invalid JSON Pointer escape",
                            ));
                        }
                    }
                }
                let target = root
                    .pointer(pointer)
                    .ok_or_else(|| invalid("external tool $ref target does not exist"))?;
                references.push((cursor, target as *const Value));
            }

            let mut children = Vec::new();
            let mut repeats = Vec::new();
            for (key, value) in object {
                match key.as_str() {
                    "properties" | "patternProperties" | "definitions" | "$defs"
                    | "dependentSchemas" => {
                        children.extend(value.as_object().into_iter().flat_map(|m| m.values()));
                    }
                    "dependencies" => {
                        if let Some(map) = value.as_object() {
                            children
                                .extend(map.values().filter(|v| v.is_object() || v.is_boolean()));
                        }
                    }
                    "allOf" | "anyOf" | "oneOf" | "prefixItems" => {
                        if let Some(array) = value.as_array() {
                            children.extend(array);
                        }
                    }
                    "items" => {
                        if let Some(array) = value.as_array() {
                            children.extend(array);
                        } else {
                            children.push(value);
                        }
                    }
                    "additionalProperties"
                    | "additionalItems"
                    | "propertyNames"
                    | "contains"
                    | "not"
                    | "if"
                    | "then"
                    | "else"
                    | "unevaluatedProperties"
                    | "unevaluatedItems"
                    | "contentSchema" => {
                        children.push(value);
                    }
                    _ => {}
                }
                let again = matches!(
                    key.as_str(),
                    "allOf"
                        | "anyOf"
                        | "oneOf"
                        | "if"
                        | "then"
                        | "else"
                        | "dependentSchemas"
                        | "contains"
                        | "unevaluatedProperties"
                        | "unevaluatedItems"
                );
                repeats.resize(children.len(), again);
            }
            for (child, again) in children.into_iter().zip(repeats) {
                if !child.is_object() && !child.is_boolean() {
                    return Err(invalid(
                        "external tool subschemas must be objects or booleans",
                    ));
                }
                let next = schemas.len();
                let index = *indices.entry(child as *const Value).or_insert(next);
                if index == next {
                    if next >= MAX_NODES {
                        return Err(invalid("external tool schema graph exceeds node budget"));
                    }
                    schemas.push(child);
                    edges.push(Vec::new());
                }
                edges[cursor].push((index, again));
            }
        }
        cursor += 1;
    }
    let has_references = !references.is_empty();
    for (source, target) in references {
        let index = indices.get(&target).ok_or_else(|| {
            invalid("external tool $ref must target a recognized schema position")
        })?;
        edges[source].push((*index, true));
    }

    // An annotation ID must not shadow one of our root-pointer targets. This is
    // a resolver ambiguity check, not a scan of literal $ref or base-URI data.
    // Without schema IDs, only an ID containing a fragment can shadow a
    // nonempty root pointer (including absolute json-schema:/// aliases).
    // Ordinary literal IDs and literal $ref values remain unrestricted.
    if has_references {
        let mut values = vec![root];
        while let Some(value) = values.pop() {
            match value {
                Value::Object(object) => {
                    if !indices.contains_key(&(value as *const Value))
                        && ["id", "$id"].iter().any(|key| {
                            object
                                .get(*key)
                                .and_then(Value::as_str)
                                .is_some_and(|id| id.contains('#'))
                        })
                    {
                        return Err(invalid(
                            "external tool local references cannot use annotation ID aliases",
                        ));
                    }
                    values.extend(
                        object
                            .iter()
                            .filter(|(key, _)| *key != "const" && *key != "enum")
                            .map(|(_, value)| value),
                    );
                }
                Value::Array(array) => values.extend(array),
                _ => {}
            }
        }
    }

    // Iterative tri-color DFS includes containment AND reference edges: this
    // rejects consuming recursive schemas too, including unused definitions.
    // Bound expansion as well as depth: a small acyclic ref DAG can otherwise
    // expand exponentially in the validator. This is not hard preemption of
    // arbitrary validator work (e.g. regular-expression execution).
    //
    // To learn what the subschemas for the same instance evaluated, an
    // unevaluated* keyword validates them again and walks down into each. Below
    // another such keyword this repeats at every level, so a chain of a few
    // hundred bytes never finishes a call. `walks` is that second pass, and
    // `checks` everything one validation does. Both are upper bounds, so their
    // limit is larger than the one for the expansion.
    let mut checks = vec![1usize; schemas.len()];
    let mut walks = vec![1usize; schemas.len()];
    let mut colors = vec![0u8; schemas.len()];
    let mut costs = vec![1usize; schemas.len()];
    let mut depths = vec![1usize; schemas.len()];
    for start in 0..schemas.len() {
        if colors[start] != 0 {
            continue;
        }
        colors[start] = 1;
        let mut stack = vec![(start, 0usize)];
        while let Some((node, next)) = stack.last_mut() {
            if *next == edges[*node].len() {
                if ["unevaluatedProperties", "unevaluatedItems"]
                    .iter()
                    .any(|key| schemas[*node].get(key).is_some())
                {
                    checks[*node] = checks[*node].saturating_add(walks[*node]);
                    if checks[*node] > MAX_REPEATED_CHECKS {
                        return Err(invalid(
                            "external tool schema exceeds the budget for nested unevaluated keywords",
                        ));
                    }
                }
                colors[*node] = 2;
                stack.pop();
                continue;
            }
            let (child, again) = edges[*node][*next];
            if colors[child] == 1 {
                return Err(invalid(
                    "external tool schema reference cycles are not supported",
                ));
            }
            if colors[child] == 0 {
                colors[child] = 1;
                stack.push((child, 0));
                if stack.len() > MAX_DEPTH {
                    return Err(invalid("external tool schema exceeds depth budget"));
                }
                continue;
            }
            costs[*node] = costs[*node].saturating_add(costs[child]);
            checks[*node] = checks[*node].saturating_add(checks[child]);
            if again {
                walks[*node] = walks[*node]
                    .saturating_add(checks[child])
                    .saturating_add(walks[child]);
            }
            depths[*node] = depths[*node].max(depths[child] + 1);
            if costs[*node] > MAX_EXPANDED_NODES || depths[*node] > MAX_DEPTH {
                return Err(invalid(
                    "external tool schema exceeds expansion or depth budget",
                ));
            }
            *next += 1;
        }
    }
    check_keywords(root, &schemas)
}

pub(crate) fn valid_tool_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn compile(definition: &ExternalToolDefinition) -> Result<Validator, AgentError> {
    let name = &definition.name;
    if !valid_tool_name(name) {
        return Err(invalid(
            "external tool name must contain 1..64 ASCII letters, digits, '_' or '-'",
        ));
    }
    if definition.description.len() > 8192 {
        return Err(invalid("external tool description exceeds 8192 bytes"));
    }
    if !definition.input_schema.is_object()
        || definition.input_schema.get("type").and_then(Value::as_str) != Some("object")
    {
        return Err(invalid(
            "external tool inputSchema must be an object with type 'object'",
        ));
    }
    if definition
        .timeout_ms
        .is_some_and(|ms| !(1..=MAX_EXTERNAL_TOOL_TIMEOUT_MS).contains(&ms))
    {
        return Err(invalid(format!(
            "external tool timeoutMs must be 1..={MAX_EXTERNAL_TOOL_TIMEOUT_MS}"
        )));
    }
    check_refs(&definition.input_schema)?;
    crate::ai::schema::compile_tool_schema(&definition.input_schema)
        .map_err(|e| invalid(format!("invalid external tool schema: {e}")))
}

/// Validate a complete registration batch before installing any tools.
/// Reserved names are compared exactly, as are duplicate names.
pub fn validate_external_tool_definitions(
    definitions: &[ExternalToolDefinition],
    reserved: &[String],
) -> Result<(), AgentError> {
    if definitions.len() > 128 {
        return Err(invalid("at most 128 external tools are allowed"));
    }
    let bytes = serde_json::to_vec(definitions).map_err(|e| invalid(e.to_string()))?;
    if bytes.len() > 256 * 1024 {
        return Err(invalid("external tool definitions exceed 256 KiB"));
    }
    let mut names = HashSet::new();
    for definition in definitions {
        if reserved.contains(&definition.name) {
            return Err(invalid(format!(
                "reserved external tool name: {}",
                definition.name
            )));
        }
        if !names.insert(&definition.name) {
            return Err(invalid(format!(
                "duplicate external tool name: {}",
                definition.name
            )));
        }
        // A batch fails as a whole, so the caller must learn which tool to drop.
        compile(definition).map_err(|error| match error {
            AgentError::Validation(message) => {
                invalid(format!("external tool {:?}: {message}", definition.name))
            }
            other => other,
        })?;
    }
    Ok(())
}

struct ExternalTool {
    schema: Tool,
    validator: Result<Validator, AgentError>,
    timeout: Duration,
    parallel: bool,
    host_validates: bool,
    backend: Arc<dyn ExternalToolBackend>,
}

/// Create a tool with the supplied schema, without coercion or fallback.
/// Validate the entire batch first with [`validate_external_tool_definitions`].
/// An invalid individual definition fails closed on execution, never calling the backend.
pub fn create_external_tool(
    definition: ExternalToolDefinition,
    backend: Arc<dyn ExternalToolBackend>,
) -> Arc<dyn AgentTool> {
    let validator = validate_external_tool_definitions(std::slice::from_ref(&definition), &[])
        .and_then(|()| compile(&definition));
    Arc::new(ExternalTool {
        schema: Tool {
            name: definition.name,
            description: definition.description,
            parameters: Schema::new(definition.input_schema),
            constrained_sampling: None,
        },
        validator,
        timeout: Duration::from_millis(
            definition
                .timeout_ms
                .unwrap_or(DEFAULT_EXTERNAL_TOOL_TIMEOUT_MS),
        ),
        parallel: definition.parallel,
        host_validates: definition.host_validates,
        backend,
    })
}

impl ExternalTool {
    fn validate_raw(&self, params: &Value) -> Result<(), AgentError> {
        let validator = self.validator.as_ref().map_err(Clone::clone)?;
        if self.host_validates {
            return if params.is_object() {
                Ok(())
            } else {
                Err(invalid("tool arguments must be a JSON object"))
            };
        }
        validator
            .validate(params)
            .map_err(|e| invalid(e.to_string()))
    }
}

#[async_trait]
impl AgentTool for ExternalTool {
    fn schema(&self) -> &Tool {
        &self.schema
    }
    fn label(&self) -> &str {
        &self.schema.name
    }
    fn execution_mode(&self) -> ToolExecutionMode {
        if self.parallel {
            ToolExecutionMode::Parallel
        } else {
            ToolExecutionMode::Sequential
        }
    }

    fn validate_arguments(
        &self,
        call: &crate::ai::types::ToolCall,
    ) -> Result<Value, crate::ai::error::AiError> {
        self.validate_raw(&call.arguments)
            .map_err(|e| crate::ai::error::AiError::Schema {
                message: e.to_string(),
            })?;
        Ok(call.arguments.clone())
    }

    async fn execute(
        &self,
        tool_call_id: &str,
        params: Value,
        signal: CancellationToken,
        _on_update: Arc<dyn Fn(ToolResultPartial) + Send + Sync>,
    ) -> Result<AgentToolResult, AgentError> {
        if signal.is_cancelled() {
            return Err(AgentError::Abort);
        }
        self.validate_raw(&params)?;
        tokio::select! {
            biased;
            _ = signal.cancelled() => Err(AgentError::Abort),
            result = self.backend.execute(tool_call_id, &self.schema.name, params, self.timeout, signal.clone()) => {
                if signal.is_cancelled() { Err(AgentError::Abort) } else { result }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::types::TextContentOrImage;
    use crate::ai::types::{ImageContent, ImageContentType};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn definition() -> ExternalToolDefinition {
        ExternalToolDefinition {
            name: "external-test_1".into(),
            description: "Real external tool".into(),
            input_schema: json!({"type":"object", "properties":{"value":{"type":"integer"}}, "required":["value"], "additionalProperties":false}),
            timeout_ms: None,
            parallel: false,
            host_validates: false,
            varies_by_session: false,
        }
    }

    #[derive(Default)]
    struct Backend {
        calls: AtomicUsize,
        wait: bool,
        started: tokio::sync::Notify,
    }

    fn response() -> AgentToolResult {
        AgentToolResult {
            content: vec![
                TextContentOrImage::text("first"),
                TextContentOrImage::Image(ImageContent {
                    kind: ImageContentType,
                    data: "aW1hZ2U=".into(),
                    mime_type: "image/png".into(),
                }),
                TextContentOrImage::text("last"),
            ],
            details: json!({"nested":{"unchanged":true}}),
            terminate: true,
            ..Default::default()
        }
    }

    #[async_trait]
    impl ExternalToolBackend for Backend {
        async fn execute(
            &self,
            _call_id: &str,
            name: &str,
            arguments: Value,
            _timeout: Duration,
            cancel: CancellationToken,
        ) -> Result<AgentToolResult, AgentError> {
            assert_eq!(name, "external-test_1");
            assert_eq!(arguments, json!({"value":7}));
            assert!(!cancel.is_cancelled());
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.started.notify_one();
            if self.wait {
                // Deliberately ignore cancellation: the factory must stop waiting
                // even when a backend fails to cooperate.
                return std::future::pending().await;
            }
            Ok(response())
        }
    }

    #[tokio::test]
    async fn factory_preserves_schema_and_complete_result() {
        let backend = Arc::new(Backend::default());
        let def = definition();
        let expected_schema = Schema::new(def.input_schema.clone());
        let expected_description = def.description.clone();
        let tool = create_external_tool(def, backend.clone());
        assert_eq!(tool.schema().parameters, expected_schema);
        assert_eq!(tool.schema().description, expected_description);
        assert!(tool.schema().constrained_sampling.is_none());
        assert_eq!(tool.label(), "external-test_1");
        let result = tool
            .execute(
                "id",
                json!({"value":7}),
                CancellationToken::new(),
                Arc::new(|_| {}),
            )
            .await
            .unwrap();
        assert_eq!(result.content, response().content);
        assert_eq!(result.details, response().details);
        assert!(result.terminate);
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn definitions_are_strict_and_bounded() {
        let def = definition();
        let encoded = serde_json::to_value(&def).unwrap();
        assert!(encoded.get("inputSchema").is_some());
        let mut extra = encoded;
        extra["unexpected"] = json!(true);
        assert!(serde_json::from_value::<ExternalToolDefinition>(extra).is_err());
        assert!(validate_external_tool_definitions(std::slice::from_ref(&def), &[]).is_ok());
        assert!(validate_external_tool_definitions(&[def.clone(), def.clone()], &[]).is_err());
        assert!(validate_external_tool_definitions(
            std::slice::from_ref(&def),
            std::slice::from_ref(&def.name)
        )
        .is_err());
        for name in ["", "has space", "unicodeé", &"a".repeat(65)] {
            let mut bad = def.clone();
            bad.name = name.into();
            assert!(validate_external_tool_definitions(&[bad], &[]).is_err());
        }
        for (timeout_ms, accepted) in [
            (0, false),
            (1, true),
            (MAX_EXTERNAL_TOOL_TIMEOUT_MS, true),
            (MAX_EXTERNAL_TOOL_TIMEOUT_MS + 1, false),
        ] {
            let mut bounded = def.clone();
            bounded.timeout_ms = Some(timeout_ms);
            assert_eq!(
                validate_external_tool_definitions(&[bounded], &[]).is_ok(),
                accepted,
                "{timeout_ms}"
            );
        }
        let mut boundary = def.clone();
        boundary.name = "a".repeat(64);
        boundary.description = "x".repeat(8192);
        assert!(validate_external_tool_definitions(&[boundary.clone()], &[]).is_ok());
        boundary.description.push('x');
        assert!(validate_external_tool_definitions(&[boundary], &[]).is_err());
        let mut batch: Vec<_> = (0..128)
            .map(|i| {
                let mut d = def.clone();
                d.name = format!("tool{i}");
                d
            })
            .collect();
        assert!(validate_external_tool_definitions(&batch, &[]).is_ok());
        batch.push(def.clone());
        assert!(validate_external_tool_definitions(&batch, &[]).is_err());
        batch.pop();
        for d in &mut batch {
            d.description = "x".repeat(8192);
        }
        assert!(validate_external_tool_definitions(&batch, &[]).is_err());
        for schema in [
            json!(true),
            json!({}),
            json!({"type":"array"}),
            json!({"type":"object","properties":{"x":{"type":42}}}),
            json!({"type":"object","$ref":"https://example.com/schema"}),
            json!({"type":"object","definitions":{"unused":{"$ref":"file:///secret"}}}),
            json!({"type":"object","$ref":42}),
            json!({"type":"object","$ref":""}),
            json!({"type":"object","$ref":"//example.com/schema"}),
            json!({"type":"object","$id":"https://example.com/base","$ref":"#"}),
            json!({"type":"object","id":"file:///secret","$ref":"#"}),
            json!({"type":"object","definitions":{"unused":{"$id":"relative/base"}}}),
            json!({"type":"object","allOf":[{"$ref":"relative.json#/x"}]}),
            json!({"type":"object","$id":42}),
        ] {
            let mut bad = def.clone();
            bad.input_schema = schema;
            assert!(validate_external_tool_definitions(&[bad], &[]).is_err());
        }
        let mut local = def;
        local.input_schema = json!({"type":"object","properties":{"value":{"$ref":"#/definitions/n"}},"definitions":{"n":{"type":"integer"}}});
        assert!(validate_external_tool_definitions(&[local], &[]).is_ok());
    }

    #[test]
    fn external_definition_size_boundary_and_schema_map_names() {
        let mut def = definition();
        def.input_schema = json!({
            "type":"object",
            "properties":{
                "id":{"type":"string"},
                "$id":{"type":"string"},
                "$ref":{"$ref":"#/definitions/id"}
            },
            "definitions":{"id":{"type":"integer"}},
            "x-padding":""
        });
        assert!(validate_external_tool_definitions(&[def.clone()], &[]).is_ok());
        let bytes = serde_json::to_vec(std::slice::from_ref(&def))
            .unwrap()
            .len();
        def.input_schema["x-padding"] = json!("x".repeat(256 * 1024 - bytes));
        assert_eq!(
            serde_json::to_vec(std::slice::from_ref(&def))
                .unwrap()
                .len(),
            256 * 1024
        );
        assert!(validate_external_tool_definitions(&[def.clone()], &[]).is_ok());
        def.description.push('x');
        assert!(validate_external_tool_definitions(&[def], &[]).is_err());
    }

    #[test]
    fn external_rejects_reference_cycles_before_compilation() {
        let mut def = definition();
        let mut schemas = vec![
            json!({"type":"object","$ref":"#"}),
            json!({"type":"object","$defs":{"a":{"$ref":"#/$defs/b"},"b":{"$ref":"#/$defs/a"}}}),
            json!({"type":"object","properties":{"child":{"$ref":"#"}}}),
            json!({"type":"object","definitions":{"a/b~c":{"$ref":"#/definitions/a~1b~0c"}}}),
        ];
        for keyword in ["allOf", "anyOf", "oneOf", "items", "prefixItems"] {
            schemas.push(json!({"type":"object",keyword:[{"$ref":"#"}]}));
        }
        for keyword in [
            "not",
            "contains",
            "propertyNames",
            "additionalItems",
            "additionalProperties",
            "items",
            "if",
            "then",
            "else",
            "unevaluatedProperties",
            "unevaluatedItems",
            "contentSchema",
        ] {
            schemas.push(json!({"type":"object",keyword:{"$ref":"#"}}));
        }
        for keyword in [
            "properties",
            "patternProperties",
            "definitions",
            "$defs",
            "dependentSchemas",
            "dependencies",
        ] {
            schemas.push(json!({"type":"object",keyword:{"unused":{"$ref":"#"}}}));
        }
        for schema in schemas {
            def.input_schema = schema.clone();
            let error = validate_external_tool_definitions(&[def.clone()], &[]).unwrap_err();
            assert!(error.to_string().contains("cycles"), "{schema}: {error}");
        }
    }

    #[test]
    fn external_references_fail_closed_for_unsupported_resolution() {
        let mut def = definition();
        for schema in [
            json!({"type":"object","$ref":"#anchor"}),
            json!({"type":"object","$ref":"#/%64efinitions/a","definitions":{"a":{}}}),
            json!({"type":"object","$ref":"#/definitions/a~2b","definitions":{"a~2b":{}}}),
            json!({"type":"object","$ref":"#/missing"}),
            json!({"type":"object","$ref":"#/const","const":{"$ref":"#"}}),
            json!({"type":"object","$ref":"http://127.0.0.1:9/schema"}),
            json!({"type":"object","$schema":"http://127.0.0.1:9/meta"}),
            json!({"type":"object","$schema":"https://json-schema.org/draft/2020-12/schema","$dynamicRef":"#"}),
            json!({"type":"object","$defs":{"a":{"$schema":"https://json-schema.org/draft/2019-09/schema","$recursiveRef":"#"}}}),
            json!({"type":"object","$dynamicRef":"#"}),
            json!({"type":"object","$recursiveRef":"#"}),
            json!({"type":"object","$id":"#anchor"}),
            json!({"type":"object","$ref":"#/definitions/a","definitions":{"a":{}},"default":{"$id":"#/definitions/a","$ref":"#/definitions/a"}}),
            json!({"type":"object","$ref":"#/definitions/a","definitions":{"a":{}},"default":{"$id":"json-schema:///#/definitions/a","$ref":"#/definitions/a"}}),
        ] {
            def.input_schema = schema.clone();
            assert!(
                validate_external_tool_definitions(&[def.clone()], &[]).is_err(),
                "{schema}"
            );
        }
    }

    #[test]
    fn external_rejects_network_references_and_meta_schemas_without_connecting() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}/schema", listener.local_addr().unwrap());
        let mut def = definition();
        for schema in [
            json!({"type":"object","$schema":url}),
            json!({"type":"object","$ref":url}),
            json!({"type":"object","definitions":{"unused":{"$ref":url}}}),
        ] {
            def.input_schema = schema;
            assert!(validate_external_tool_definitions(&[def.clone()], &[]).is_err());
            assert_eq!(
                listener.accept().unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
        }
    }

    #[test]
    fn external_acyclic_escaped_references_and_literals_are_valid() {
        let mut def = definition();
        def.input_schema = json!({
            "type":"object",
            "properties":{"value":{"$ref":"#/$defs/a~1b~0c"}},
            "$defs":{
                "a/b~c":{"$ref":"#/definitions/integer"},
                "literal":{"const":{"id":"ordinary-value","$id":"file:///data","$ref":"#"}}
            },
            "definitions":{"integer":{"type":"integer"}},
            "required":["value"],
            "default":{"id":"ordinary-value","$id":"relative/data","$ref":"file:///data"},
            "examples":[{"id":"ordinary-value","$ref":"#"}],
            "enum":[{"value":7,"$ref":"#"}],
            "dependencies":{"value":["value"]}
        });
        validate_external_tool_definitions(&[def.clone()], &[]).unwrap();
        let validator = compile(&def).unwrap();
        assert!(validator.is_valid(&json!({"value":7,"$ref":"#"})));
        assert!(!validator.is_valid(&json!({"value":"7","$ref":"#"})));
        for dialect in [
            "http://json-schema.org/draft-04/schema#",
            "http://json-schema.org/draft-06/schema#",
            "http://json-schema.org/draft-07/schema#",
        ] {
            def.input_schema = json!({"type":"object","$schema":dialect,"properties":{"value":{"$ref":"#/definitions/n"}},"definitions":{"n":{"type":"integer"}}});
            validate_external_tool_definitions(&[def.clone()], &[]).unwrap();
            assert!(compile(&def).unwrap().is_valid(&json!({"value":7})));
        }
        for literal_keyword in ["const", "default", "enum", "examples"] {
            let literal = json!({"id":"ordinary-value","$id":"relative/data","$ref":"https://example.com/data"});
            let literal = if matches!(literal_keyword, "enum" | "examples") {
                json!([literal])
            } else {
                literal
            };
            def.input_schema = json!({"type":"object",literal_keyword:literal});
            validate_external_tool_definitions(&[def.clone()], &[]).unwrap();
        }
        // The review's exact compatibility repro: const is data, not a schema.
        def.input_schema = json!({"type":"object","properties":{"x":{"const":{"id":"ordinary-value","$ref":"https://example.com/data"}}}});
        validate_external_tool_definitions(&[def], &[]).unwrap();
    }

    #[test]
    fn external_rejects_explosive_acyclic_reference_dag_and_deep_chain() {
        for (count, branching) in [(16, true), (70, false)] {
            let mut defs = serde_json::Map::new();
            for index in 0..count {
                let next = format!("#/$defs/n{}", index + 1);
                let schema = if index + 1 == count {
                    json!({"type":"object"})
                } else if branching {
                    json!({"allOf":[{"$ref":next},{"$ref":next}]})
                } else {
                    json!({"$ref":next})
                };
                defs.insert(format!("n{index}"), schema);
            }
            let mut def = definition();
            def.input_schema = json!({"type":"object","$ref":"#/$defs/n0","$defs":defs});
            let error = validate_external_tool_definitions(&[def], &[]).unwrap_err();
            assert!(error.to_string().contains("budget"), "{error}");
        }

        // Nested on one instance, validation repeats at every level. Nested
        // through object members it does not.
        let chain = |levels, nest: fn(Value) -> Value| (0..levels).fold(json!({}), |v, _| nest(v));
        // A flattened tagged enum with `deny_unknown_fields`, as schemars writes
        // it: `nested` of its 10 variants flatten the next level.
        let tagged = |levels: usize, nested: usize| {
            let level = |level: usize| {
                let variant = |i: usize| {
                    let mut variant = json!({"type":"object","required":[format!("t{level}")],
                        "properties":{format!("t{level}"):{"const":i},"a":{"type":"integer"}}});
                    if level + 1 < levels && i < nested {
                        variant["$ref"] = json!(format!("#/$defs/l{}", level + 1));
                    }
                    variant
                };
                json!({"oneOf":(0..10).map(variant).collect::<Vec<_>>(),"unevaluatedProperties":false})
            };
            let defs = (0..levels).map(|n| (format!("l{n}"), level(n)));
            json!({"$ref":"#/$defs/l0","$defs":defs.collect::<serde_json::Map<_, _>>()})
        };
        let schemas = [
            (
                chain(8, |v| json!({"allOf":[v],"unevaluatedProperties":{}})),
                true,
            ),
            (
                chain(16, |v| json!({"allOf":[v],"unevaluatedProperties":{}})),
                false,
            ),
            (
                chain(16, |v| json!({"anyOf":[v],"unevaluatedItems":{}})),
                false,
            ),
            (
                chain(
                    16,
                    |v| json!({"properties":{"a":v},"unevaluatedProperties":false}),
                ),
                true,
            ),
            (tagged(6, 1), true),
            (tagged(4, 2), true),
        ];
        for (mut schema, accepted) in schemas {
            schema["$schema"] = json!(DRAFT_2020_12);
            schema["type"] = json!("object");
            let mut def = definition();
            def.input_schema = schema;
            let result = validate_external_tool_definitions(&[def.clone()], &[]);
            let refused = result.is_err_and(|error| error.to_string().contains("budget"));
            assert_eq!(refused, !accepted, "{}", def.input_schema);
        }
    }

    #[tokio::test]
    async fn external_cyclic_factory_schema_fails_without_backend() {
        let backend = Arc::new(Backend::default());
        let mut def = definition();
        def.input_schema = json!({"type":"object","$ref":"#"});
        let tool = create_external_tool(def, backend.clone());
        assert!(matches!(
            tool.execute("id", json!({}), CancellationToken::new(), Arc::new(|_| {}))
                .await,
            Err(AgentError::Validation(_))
        ));
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn external_fragment_reference_validates_arguments_before_backend() {
        let backend = Arc::new(Backend::default());
        let mut def = definition();
        def.input_schema = json!({
            "type":"object",
            "properties":{"value":{"$ref":"#/definitions/n"}},
            "definitions":{"n":{"type":"integer"}},
            "required":["value"],
            "additionalProperties":false
        });
        let tool = create_external_tool(def, backend.clone());
        assert!(matches!(
            tool.execute(
                "id",
                json!({"value":"7"}),
                CancellationToken::new(),
                Arc::new(|_| {})
            )
            .await,
            Err(AgentError::Validation(_))
        ));
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        tool.execute(
            "id",
            json!({"value":7}),
            CancellationToken::new(),
            Arc::new(|_| {}),
        )
        .await
        .unwrap();
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn invalid_arguments_and_cancel_never_call_backend() {
        let backend = Arc::new(Backend::default());
        let tool = create_external_tool(definition(), backend.clone());
        for args in [
            json!({}),
            json!({"value":"7"}),
            json!({"value":7,"extra":true}),
            json!([]),
        ] {
            assert!(matches!(
                tool.execute("id", args, CancellationToken::new(), Arc::new(|_| {}))
                    .await,
                Err(AgentError::Validation(_))
            ));
        }
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(matches!(
            tool.execute("id", json!({"value":7}), cancel, Arc::new(|_| {}))
                .await,
            Err(AgentError::Abort)
        ));
        let mut bad = definition();
        bad.input_schema = json!({});
        assert!(matches!(
            create_external_tool(bad, backend.clone())
                .execute("id", json!({}), CancellationToken::new(), Arc::new(|_| {}))
                .await,
            Err(AgentError::Validation(_))
        ));
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn in_flight_cancellation_returns_abort() {
        let backend = Arc::new(Backend {
            wait: true,
            ..Default::default()
        });
        let tool = create_external_tool(definition(), backend.clone());
        let cancel = CancellationToken::new();
        let run = tool.execute("id", json!({"value":7}), cancel.clone(), Arc::new(|_| {}));
        let cancellation = async {
            backend.started.notified().await;
            cancel.cancel();
        };
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            tokio::join!(run, cancellation)
        })
        .await
        .unwrap();
        assert!(matches!(result, Err(AgentError::Abort)));
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn draft_2020_12_is_checked_or_refused() {
        let schema = |v: &Value, referenced: bool| {
            let mut def = definition();
            def.input_schema =
                json!({"$schema":DRAFT_2020_12,"type":"object","properties":{"v":v}});
            if referenced {
                def.input_schema["properties"]["v"] = json!({"$ref":"#/$defs/v"});
                def.input_schema["$defs"] = json!({"v":v});
            }
            def
        };
        let mut wrong = Vec::new();
        let refused = [
            json!({"type":"strng"}),
            json!({"minLength":"5"}),
            json!({"minItems":-1}),
            json!({"maximum":"3"}),
            json!({"exclusiveMinimum":true}),
            json!({"multipleOf":0}),
            json!({"uniqueItems":"x"}),
            json!({"required":"x"}),
            json!({"enum":3}),
            json!({"pattern":"("}),
            json!({"format":3}),
            json!({"properties":[]}),
            json!({"properties":{"a":3}}),
            json!({"patternProperties":{"(":{}}}),
            json!({"additionalProperties":3}),
            json!({"unevaluatedProperties":3}),
            json!({"unevaluatedItems":3}),
            json!({"items":3}),
            json!({"items":[{}]}),
            json!({"prefixItems":{}}),
            json!({"prefixItems":[]}),
            json!({"contains":{},"minContains":"a"}),
            json!({"allOf":{}}),
            json!({"anyOf":[]}),
            json!({"then":3}),
            json!({"dependentRequired":{"a":"b"}}),
            json!({"dependentSchemas":{"a":3}}),
        ];
        let accepted = [
            json!(true),
            json!({"const":1}),
            json!({"title":"t","default":[],"examples":[1],"deprecated":true,"format":"custom"}),
            json!({"type":["string","null"],"enum":["a",null]}),
            json!({"type":"string","pattern":"^\\p{L}+(?=x)"}),
            json!({"if":{"type":"string"}}),
        ];
        let cases = refused.iter().map(|v| (v, false));
        for (v, ok) in cases.chain(accepted.iter().map(|v| (v, true))) {
            for referenced in [false, true] {
                let result = validate_external_tool_definitions(&[schema(v, referenced)], &[]);
                if result.is_ok() != ok {
                    wrong.push(format!("{v} referenced={referenced}: {result:?}"));
                }
            }
        }

        let object = json!({"properties":{"k":{"type":"string"}}});
        let either = json!([{"properties":{"a":true},"required":["a"]},{"properties":{"b":true},"required":["b"]}]);
        for (v, valid, invalid) in [
            (json!({"format":"email"}), vec![json!("no-email")], vec![]),
            (
                json!({"prefixItems":[{"type":"string"},{"const":1}],"items":{"type":"integer"}}),
                vec![json!([]), json!(["1"]), json!(["1", 1, 2])],
                vec![json!([1]), json!(["1", 2]), json!(["1", 1, "2"])],
            ),
            (
                json!({"prefixItems":[true],"unevaluatedItems":false}),
                vec![json!([1])],
                vec![json!([1, 2])],
            ),
            (
                json!({"prefixItems":[true],"items":false}),
                vec![json!([1])],
                vec![json!([1, 2])],
            ),
            (
                json!({"contains":{"type":"integer"},"minContains":2,"maxContains":3}),
                vec![json!([1, 2, "a"])],
                vec![json!([1, "a"]), json!([1, 2, 3, 4])],
            ),
            (
                json!({"contains":{"type":"integer"},"minContains":0}),
                vec![json!(["a"])],
                vec![],
            ),
            (
                json!({"dependentRequired":{"a":["b"]},"dependentSchemas":{"c":{"maxProperties":1}}}),
                vec![json!({"a":1,"b":1}), json!({"c":1})],
                vec![json!({"a":1}), json!({"c":1,"b":1})],
            ),
            (
                json!({"$defs":{"o":object},"allOf":[object],"unevaluatedProperties":false}),
                vec![json!({"k":"s"})],
                vec![json!({"k":"s","z":1}), json!({"k":1})],
            ),
            (
                json!({"anyOf":either,"unevaluatedProperties":{"type":"string"}}),
                vec![json!({"a":1}), json!({"a":1,"b":1}), json!({"a":1,"z":"s"})],
                vec![json!({"a":1,"z":1}), json!({"z":"s"})],
            ),
            (
                json!({"oneOf":either,"unevaluatedProperties":false}),
                vec![json!({"a":1}), json!({"b":1})],
                vec![json!({"a":1,"b":1}), json!({"a":1,"z":1})],
            ),
            (
                json!({"if":{"properties":{"k":{"const":"x"}},"required":["k"]},
                    "then":{"properties":{"t":true}},"else":{"properties":{"e":true}},
                    "unevaluatedProperties":false}),
                vec![json!({"k":"x","t":1}), json!({"e":1})],
                vec![
                    json!({"k":"x","e":1}),
                    json!({"t":1}),
                    json!({"k":"z","e":1}),
                ],
            ),
            (
                json!({"dependentSchemas":{"a":{"properties":{"b":true}}},"properties":{"a":true},
                    "patternProperties":{"^x":true},"unevaluatedProperties":false}),
                vec![json!({"a":1,"b":1}), json!({"x1":1})],
                vec![json!({"b":1}), json!({"y":1})],
            ),
        ] {
            for referenced in [false, true] {
                let validator = compile(&schema(&v, referenced)).unwrap();
                let cases = valid.iter().map(|a| (a, true));
                for (argument, ok) in cases.chain(invalid.iter().map(|a| (a, false))) {
                    if validator.is_valid(&json!({"v":argument})) != ok {
                        wrong.push(format!("{v} referenced={referenced} with {argument}"));
                    }
                }
            }
        }
        // A keyword next to $ref counts in 2020-12, also for unevaluatedProperties.
        let mut def = schema(&object, true);
        def.input_schema["properties"]["v"]["unevaluatedProperties"] = json!(false);
        let validator = compile(&def).unwrap();
        assert!(validator.is_valid(&json!({"v":{"k":"s"}})));
        assert!(!validator.is_valid(&json!({"v":{"k":"s","z":1}})));
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[test]
    fn undeclared_schema_is_draft_7_without_losing_newer_keywords() {
        let mut def = definition();
        def.input_schema =
            json!({"type":"object","properties":{"v":{"type":"string","format":"email"}}});
        assert!(!compile(&def).unwrap().is_valid(&json!({"v":"no-email"})));
        for keyword in [
            "unevaluatedProperties",
            "unevaluatedItems",
            "minContains",
            "prefixItems",
        ] {
            def.input_schema = json!({"type":"object",keyword:0});
            if keyword == "prefixItems" {
                def.input_schema[keyword] = json!([true]);
            } else if keyword != "minContains" {
                def.input_schema[keyword] = json!(false);
            }
            let error = validate_external_tool_definitions(&[def.clone()], &[]).unwrap_err();
            let error = error.to_string();
            assert!(
                error.contains(keyword) && error.contains(&def.name),
                "{error}"
            );
        }
    }
}
