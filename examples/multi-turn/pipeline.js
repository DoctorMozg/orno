// Two agent calls as one conversation: the second continues the first through
// its transcript, so the model sees the earlier question and answer.
export function plan() {
  return {
    budget: { max_agent_calls: 2, timeout_secs: 120 },
    agents: {
      chat: {
        model: "openai/gpt-5",
        provider: "openrouter",
        effort: "NONE",
        system: "You answer in one or two sentences.",
        allowed_tools: [],
        policy: {
          max_iterations: 1,
          max_total_tokens: 2000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          on_parse_error: "fail",
        },
      },
    },
  };
}

export async function run(ctx) {
  const first = await ctx.agent.chat("Name one good reason to record an agent run.");
  const second = await ctx.agent.chat("Now give one reason against it.", { history: first.transcript });
  return { first: first.text, answer: second.text };
}
