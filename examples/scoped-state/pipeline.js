// An agent triages a bug report and publishes structured fields through
// SetState. run() reads them from the result's `state` instead of parsing
// the free-form reply, and a command persists the summary.
const BUG_DESCRIPTION = `Users report the "Export CSV" button on the reports page hangs for
large datasets (>50k rows). Browser freezes for ~20s, then resolves.
Started after the 2026-04-18 release. No errors in server logs.`;

const OUTPUT_DIR = "target/orno-scoped-state";
const SUMMARY_PATH = `${OUTPUT_DIR}/triage-summary.md`;

export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 300 },
    agents: {
      triager: {
        model: "anthropic/claude-haiku-4.5",
        provider: "openrouter",
        system: `You triage bug reports into structured fields. You have exactly
one tool -- \`SetState\` -- and three fields to publish.

Method (follow in order):
  1. Call SetState with key="severity" and a JSON string value
     from the set {"low", "medium", "high", "critical"}.
  2. Call SetState with key="category" and a JSON string value
     from {"performance", "correctness", "ui", "infra", "other"}.
  3. Call SetState with key="next_action" and a JSON string
     value -- one imperative sentence describing the immediate
     next step.
  4. Reply with a one-sentence summary of the triage. Do not
     call any more tools after the reply.

Base every field on the bug description. Do not invent context
the description does not contain. If the description is too thin
to pick a level with confidence, choose "low" / "other" / "Ask
the reporter for reproduction steps."`,
        allowed_tools: ["SetState"],
        policy: {
          max_iterations: 6,
          max_total_tokens: 8000,
          max_tool_calls: 6,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          allow_context_writes: true,
          on_parse_error: "retry_once",
        },
      },
    },
    commands: {
      // The agent has no filesystem tools; this command persists the triage.
      write_summary: {
        argv: ["sh", "-c", `mkdir -p ${OUTPUT_DIR} && cat > ${SUMMARY_PATH}`],
      },
    },
  };
}

export async function run(ctx) {
  const triage = await ctx.agent.triager(
    `Follow the method in your system prompt. Publish the three fields via
SetState, then reply with the summary.`,
    { input: BUG_DESCRIPTION },
  );
  const { severity, category, next_action } = triage.state;

  const written = await ctx.cmd.write_summary([], {
    stdin: `# Triage summary

- Severity:    ${severity}
- Category:    ${category}
- Next action: ${next_action}

Agent summary: ${triage.text}
`,
  });
  if (!written.ok) throw new Error(`writing the summary failed: ${written.stderr}`);
  return triage.state;
}
