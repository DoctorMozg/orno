//! Every public path of the crate, so a move that drops a re-export fails to compile.
//!
//! Remove or change a line here only in a release that may break embedders.

#![expect(unused_imports, reason = "compiling each import is the test")]

mod root {
    use orno_core::{
        AgentError, LlmError, McpAuthFailure, McpError, McpStartupTimeout, MergeError, NodeError,
        PipelineError, RecoverableKind, SandboxError, ScriptError, TapeError, TimelineFault,
        ToolError, WorktreeError, events_json_schema_string, pipeline_json_schema_string,
    };
}

mod agent {
    use orno_core::agent::{
        Agent, AgentOutput, AgentRequest, AgentRun, AssistantTurn, BudgetScope, CancelHandle,
        CancelSignal, HookAbort, HookContext, INTERRUPTED_TOOL_RESULT, LlmCallKind, LoopAgent,
        LoopAgentConfig, LoopHooks, NoopHooks, RESPOND_ACCEPTED_RESULT, cancel_pair,
    };
}

mod agent_budget {
    use orno_core::agent::budget::BudgetScope;
}

mod agent_loop_agent {
    use orno_core::agent::loop_agent::{
        AssistantTurn, HookAbort, HookContext, LlmCallKind, LoopAgent, LoopAgentConfig, LoopHooks,
        NoopHooks, wire_name,
    };
}

mod error {
    use orno_core::error::{
        AgentError, CallAdmissionError, LlmError, McpAuthFailure, McpError, McpStartupTimeout,
        MergeError, NodeError, PipelineError, RecoverableKind, SandboxError, ScriptError,
        TapeError, TimelineFault, ToolError, WorktreeError,
    };
}

mod events {
    use orno_core::events::{
        BudgetKind, CURRENT_SCHEMA_VERSION, CallMetadata, DeltaRedactor, Event, EventEnvelope,
        EventSink, GitEventSink, InMemorySink, LlmFailure, MergeStatus, NodeFailure, ORNO_VERSION,
        RedactionSnapshot, Redactor, RunFailure, RunUsage, StreamingSink, ToolDenialCode, Usage,
        protect_diagnostic_with_snapshot, truncate_excerpt, valid_output_schema,
    };
}

mod events_git_sink {
    use orno_core::events::GitEventSink as FromEvents;
    use orno_core::events::git_sink::GitEventSink as FromModule;

    // Compiles only while both paths name the same type.
    const _: fn(FromModule) -> FromEvents = |sink| sink;
}

mod execution {
    use orno_core::execution::{DEFAULT_MAX_PARALLEL_CALLS, RunnerConfig, new_run_id};
}

mod llm {
    use orno_core::llm::{
        DestinationPolicy, DummyTransport, Effort, EffortResolution, EndpointOverride,
        GenAiTransport, GenAiTransportOptions, ImagePart, KNOWN_PROVIDERS, LlmRequest, LlmResponse,
        LlmTransport, OrnoChatMessage, OrnoChatTool, OrnoChatToolCall, PreparedCompletion,
        ProviderDescriptor, ProviderProtocol, RawBlock, ReasoningPart, ScriptedTransport,
        StreamDelta, StreamObserver, Usage, provider_api_key_env,
    };
}

mod llm_dummy {
    use orno_core::llm::dummy::{DummyTransport, ScriptedTransport};
}

mod llm_providers {
    use orno_core::llm::providers::{
        KNOWN_PROVIDERS, ProviderDescriptor, ProviderProtocol, provider_api_key_env,
    };
}

mod llm_stream {
    use orno_core::llm::stream::{StreamDelta, StreamObserver};
}

mod mcp {
    use orno_core::mcp::{McpClient, McpTool, McpToolCallResult, McpToolReply};
}

mod middleware {
    use orno_core::middleware::{
        Disabled, MiddlewareConfig, MiddlewareStage, Plugin, ResolvedMiddleware, STAGE_ORDER,
        StageOutcome, StageRequest, StageResponse,
    };
}

mod middleware_budget {
    use orno_core::middleware::budget::{
        ContextBudgetError, ContextBudgetSettings, wire_input_bytes,
    };
}

mod middleware_cache {
    use orno_core::middleware::cache::{
        CacheTelemetrySettings, CacheTtl, PromptCacheSettings, ReportedUsage,
    };
}

mod middleware_command {
    use orno_core::middleware::command::CommandFilterSettings;
}

mod middleware_compress {
    use orno_core::middleware::compress::CompressionSettings;
}

mod middleware_privacy {
    use orno_core::middleware::privacy::{
        ALGORITHM_VERSION, BlockReason, Boundary, CompiledRules, Decision, Disposition, EntityType,
        FieldRule, Payload, PiiSettings, PrivacyAction, Recognizer, RuleCount, apply,
    };
}

mod node {
    use orno_core::node::{
        AgentExecutor, AgentNodeRequest, CallControls, CustomNodeRequest,
        DEFAULT_MAX_NODE_OUTPUT_BYTES, MergeBranch, MergeDeps, MergeExecutor, MergeNodeRequest,
        NodeExecutor, NodeRegistry, NodeRequest, NodeResponse, ShellExecutor, ShellNodeRequest,
        ShellOutput, WorkspaceProvider, WorktreeExecutor, WorktreeNodeRequest,
    };
}

mod node_registry {
    use orno_core::node::registry::NodeRegistry;
}

mod pipeline {
    use orno_core::pipeline::{
        AgentConfig, AgentPolicy, BashEnv, CallbackToolSpec, CommandSpec, CommandTool,
        DEFAULT_OUTPUT_CORRECTIONS, DeclaredEffect, DenialRecovery, GitSpec, JwtAlgorithm,
        MAX_RECOVERY_RETRIES, McpAuthConfig, McpDefaults, McpHttpConfig, McpServerConfig,
        McpStdioConfig, OnHistoryOverflow, OnIterationLimit, PipelineSpec, Price, RetryPolicy,
        Root, RootMode, SearchPolicy, SecretRef, SecretString, SpecBudget, ValidationOptions,
        credential_env_key, expand_agent_wildcards, is_valid_workflow,
    };
}

mod pipeline_checks {
    use orno_core::pipeline::checks::{check_endpoint, warnings};
}

mod pipeline_git {
    use orno_core::pipeline::git::GitSpec;
}

mod pipeline_schema {
    use orno_core::pipeline::schema::{
        AgentConfig, AgentPolicy, BashEnv, DEFAULT_OUTPUT_CORRECTIONS, DeclaredEffect,
        DenialRecovery, JwtAlgorithm, MAX_RECOVERY_RETRIES, McpAuthConfig, McpDefaults,
        McpHttpConfig, McpServerConfig, McpStdioConfig, OnHistoryOverflow, OnIterationLimit, Price,
        RetryPolicy, Root, RootMode, SearchPolicy,
    };
}

mod pipeline_secret {
    use orno_core::pipeline::secret::{
        SecretRef, SecretString, credential_env_key, opaque_env_value,
    };
}

mod pipeline_spec {
    use orno_core::pipeline::spec::{
        CallbackToolSpec, CommandSpec, CommandTool, PipelineSpec, SpecBudget, ValidationOptions,
        agent_sandbox_sites, is_secret_name, is_valid_workflow,
    };
}

mod pipeline_wildcards {
    use orno_core::pipeline::wildcards::expand_agent_wildcards;
}

mod sandbox {
    use orno_core::sandbox::{Bwrap, SandboxBackend, SandboxSite, SandboxSpec, prepare};
}

mod tool {
    use orno_core::tool::{
        BUILTIN_TOOLS, BashHandler, CallbackCall, CallbackHub, CallbackReply, CallbackToolHandler,
        CommandToolHandler, DispatchCutoff, DomainRules, DomainVerdict, EditHandler, GlobHandler,
        GrepHandler, JAILED_BUILTINS, McpToolHandler, McpToolHandlerConfig, ReadHandler,
        SetStateHandler, StateHandle, SubagentHandler, ToolDescriptor, ToolEffect, ToolEffects,
        ToolHandler, ToolInvocation, ToolOutput, WebFetchHandler, WriteHandler, builtin_effect,
        builtin_handlers, callback_tool_handlers, command_tool_handlers,
    };
}

#[cfg(feature = "script")]
mod script_feature {
    mod execution {
        use orno_core::execution::{
            CallEntry, CallResult, CallUsage, InterruptStage, ManagedHooks, OnMiss,
            PreStartRefusal, PreparedRun, RecordedCall, RefusalKind, ReplayHooks, ReplayTape,
            RunBindings, RunBuilder, RunCompletion, RunPreparation, RunPreparationError,
            RunRecordingError, ScriptRef, ScriptRunInputs, ScriptRunOutcome, ScriptRunner,
            ScriptTape, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapeIoHooks, TapePhase,
            TapeRecorder, digest_of, masked_secrets,
        };
    }

    mod execution_sdk_protocol {
        use orno_core::execution::sdk_protocol::{
            CAPABILITIES, Call, CallKind, ClientFrame, DeltaFrame, EngineFrame, FrameDecodeError,
            HookKind, HookPayload, PROTOCOL, PreStartRefusal, RefusalKind, ReplyFrame,
            StartRequest, Turn,
        };
    }

    mod script {
        use orno_core::script::{
            CallRequest, Declared, ExternalReply, ExternalSettlement, HostCall, HostKind,
            RunParams, ScriptEntry, ScriptEvent, ScriptLimits, ScriptRun, ScriptVm,
            SettlementDisposition, read_bounded_regular_file,
        };
    }
}

#[cfg(feature = "mcp")]
mod mcp_feature {
    mod mcp {
        use orno_core::mcp::{
            InvalidMcpTimeout, McpSessionConfig, McpSessionPool, McpSessionStartError, RmcpClient,
        };
    }
}
