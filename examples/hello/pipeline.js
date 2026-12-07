// Smallest useful pipeline: one command call, one agent call, a returned value.
// Print the editor types with `orno types > orno.d.ts`.
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 120 },
    agents: {
      greeter: {
        model: "openai/gpt-5",
        provider: "openrouter",
        effort: "NONE",
        system: "You are friendly.",
        allowed_tools: [],
        policy: {
          max_iterations: 1,
          max_total_tokens: 1000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          on_parse_error: "fail",
        },
      },
    },
    commands: {
      today: { argv: ["date", "+%Y-%m-%d"], timeout_secs: 5 },
    },
  };
}

export async function run(ctx) {
  const date = await ctx.cmd.today();
  const reply = await ctx.agent.greeter(
    `Say hello to README.md in one sentence and mention that today is ${date.stdout.trim()}.`,
  );
  return { greeting: reply.text, tokens: reply.usage };
}
