// Comprehensive Orno 3.0.0 CLI pipeline showcasing the full declarative and
// runtime surface in one workflow:
// - portable `workflow` identity for format-2 cross-host record / replay / resume
// - `schema as s`, `fence`, `secret` from "orno"
// - `budget`, `retry`, `mcp_defaults`, read-only HTTP MCP server (`effect`)
// - all 6 middleware controls (`command_filter`, `compression`, `context_budget`,
//   `pii`, `cache_telemetry`, `prompt_cache`) plus per-agent overrides
// - normal commands + sandboxed `cmd.<name>` command tools (`allow_args`)
// - `policy.roots` (`ro` + `rw`), `policy.search`, `policy.bash_env`, `sandbox`
// - recovery controls (`on_tool_denied`, `on_unknown_tool`, `on_iteration_limit`,
//   `max_output_corrections`, `max_output_tokens`, `max_parse_retries`)
// - `price` (including cache read/write tiers), `effort`, `SetState`
// - subagent delegation (`subagent.checker`) and multi-turn `history` + `transcript`
//
// Validate offline:  orno validate examples/full-features/pipeline.js
// Inspect plan:      orno plan examples/full-features/pipeline.js
// Record & replay:   orno run examples/full-features/pipeline.js --secrets-file .env.secrets --record run.ndjson
//                    orno replay run.ndjson
// Resume (deferred MCP): orno run examples/full-features/pipeline.js --secrets-file .env.secrets --resume run.ndjson --record combined.ndjson
import { fence, schema as s, secret } from "orno";

export const secrets = ["ANTHROPIC_API_KEY", "DEMO_TOKEN"];

const FINDING_SCHEMA = s.object({
  verdict: s.enum(["ready", "needs_follow_up"]),
  highlights: s.array(s.string()),
  open_questions: s.array(s.string()),
  note: s.optional(s.string()),
});

export function plan() {
  return {
    workflow: "orno-3.0-feature-tour",
    budget: {
      max_agent_calls: 3,
      max_cmd_calls: 4,
      max_total_tokens: 120000,
      max_cost_usd: 1.5,
      timeout_secs: 300,
    },
    retry: {
      max_attempts: 3,
      base_delay_ms: 250,
      max_delay_ms: 4000,
    },
    mcp_defaults: {
      call_timeout_secs: 20,
    },
    mcp_servers: {
      docs: {
        transport: "http",
        url: "https://gitmcp.io/modelcontextprotocol/python-sdk",
        effect: "read_only",
        startup_timeout_secs: 30,
        auth: { kind: "none" },
      },
    },
    middleware: {
      command_filter: {},
      compression: {},
      context_budget: {
        window_tokens: 32000,
        completion_reserve: 4000,
      },
      pii: {
        recognizers: [{ id: "email", kind: "email", action: "redact" }],
      },
      cache_telemetry: {},
      prompt_cache: { ttl: "5m" },
    },
    commands: {
      git_status: {
        argv: ["git", "status", "--short", "--branch"],
        env: { DEMO_TOKEN: secret("DEMO_TOKEN") },
        timeout_secs: 15,
        sandbox: { ro: ["."], network: false },
      },
      git_log: {
        argv: ["git", "log", "--oneline", "--no-decorate", "-n", "15"],
        timeout_secs: 15,
        sandbox: { ro: ["."], network: false },
        tool: {
          description:
            "Inspect recent Git commits. Optional args pass extra git log flags or paths.",
          effect: "read_only",
          allow_args: true,
        },
      },
    },
    agents: {
      analyst: {
        provider: "anthropic",
        model: "claude-sonnet-4-6",
        effort: "medium",
        system:
          "Inspect the repository status and recent commits using Read, Grep, Glob, " +
          "cmd.git_log, or mcp.docs.* tools, delegate verification to subagent.checker, " +
          "record a short summary via SetState, and return the structured JSON verdict.",
        allowed_tools: [
          "Read",
          "Grep",
          "Glob",
          "Bash",
          "SetState",
          "cmd.git_log",
          "mcp.docs.*",
          "subagent.checker",
        ],
        price: {
          input_usd_per_mtok: 3.0,
          output_usd_per_mtok: 15.0,
          cache_read_usd_per_mtok: 0.3,
          cache_write_usd_per_mtok: 3.75,
          cache_write_1h_usd_per_mtok: 6.0,
        },
        policy: {
          roots: [
            { path: ".", mode: "rw" },
            { path: "/tmp/orno-feature-tour-ro", mode: "ro" },
          ],
          search: {
            hidden: false,
            respect_ignore: true,
          },
          bash_env: {
            set: { ORNO_FEATURE_TOUR: "1" },
            pass: ["LANG"],
          },
          sandbox: {
            ro: [".", "/tmp/orno-feature-tour-ro"],
            network: false,
          },
          max_iterations: 6,
          max_total_tokens: 60000,
          max_output_tokens: 4096,
          max_tool_calls: 8,
          max_subagent_depth: 1,
          allow_mutations: true,
          allow_network: true,
          allow_context_writes: true,
          max_parse_retries: 1,
          max_output_corrections: 2,
          on_tool_denied: "feedback",
          on_unknown_tool: "feedback",
        },
        output_schema: FINDING_SCHEMA,
      },
      checker: {
        provider: "anthropic",
        model: "claude-haiku-4-5",
        system:
          "Double-check claims from the analyst against files in the repository using Read and Grep.",
        allowed_tools: ["Read", "Grep"],
        price: {
          input_usd_per_mtok: 1.0,
          output_usd_per_mtok: 5.0,
          cache_read_usd_per_mtok: 0.1,
          cache_write_usd_per_mtok: 1.25,
          cache_write_1h_usd_per_mtok: 2.0,
        },
        middleware: {
          compression: false,
          prompt_cache: false,
        },
        policy: {
          roots: [{ path: ".", mode: "rw" }],
          search: { hidden: false, respect_ignore: true },
          max_iterations: 4,
          max_total_tokens: 20000,
          max_tool_calls: 4,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          max_parse_retries: 1,
          on_iteration_limit: "wrap_up",
        },
      },
    },
  };
}

export async function run(ctx) {
  const [status, log] = await Promise.all([
    ctx.cmd.git_status([], { phase: "collect", label: "status" }),
    ctx.cmd.git_log([], { phase: "collect", label: "recent-log" }),
  ]);

  const initial = await ctx.agent.analyst(
    "Review the current checkout status and recent commits:\n" +
      fence("git-status", status.stdout) +
      "\n" +
      fence("git-log", log.stdout),
    {
      input: { branch_ok: status.ok, log_ok: log.ok },
      phase: "analyze",
      label: "turn-1",
    },
  );

  // Multi-turn continuation: carry the first call's transcript into a follow-up turn.
  const followUp = await ctx.agent.analyst(
    "Tighten the highlights into a release-readiness verdict and confirm no open blockers remain.",
    {
      history: initial.transcript ?? [],
      phase: "analyze",
      label: "turn-2",
    },
  );

  return {
    verdict: followUp.json,
    state: followUp.state ?? initial.state ?? {},
    turns: (followUp.transcript ?? []).length,
    usage: followUp.usage,
  };
}
