// Recorded with orno 2.3.0 (6a741cd), then migrated to `max_parse_retries`, to
// pin that 3.0.0 does not replay recordings made before it.
export function plan() {
  return {
    budget: { max_agent_calls: 2, max_cmd_calls: 1, timeout_secs: 30 },
    agents: {
      lens: {
        model: "m",
        provider: "openai",
        system: "be brief",
        allowed_tools: [],
        price: { input_usd_per_mtok: 1000.0, output_usd_per_mtok: 2000.0 },
        policy: {
          max_iterations: 1,
          max_total_tokens: 1000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          max_parse_retries: 0,
        },
      },
    },
    commands: {
      echo: { argv: ["echo"] },
    },
  };
}

export async function run(ctx) {
  const said = await ctx.cmd.echo(["hi"]);
  const first = await ctx.agent.lens(`saw ${said.stdout.trim()}`);
  const second = await ctx.agent.lens(`fix: ${first.text}`);
  return { text: second.text, usage: second.usage };
}
