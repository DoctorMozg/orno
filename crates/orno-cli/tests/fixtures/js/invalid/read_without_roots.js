export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 60 },
    agents: {
      a: {
        model: "m",
        provider: "openai",
        allowed_tools: ["Read"],
        policy: {
          max_iterations: 1, max_total_tokens: 1, max_tool_calls: 1, max_subagent_depth: 0,
          allow_mutations: false, allow_network: false, on_parse_error: "fail",
        },
      },
    },
  };
}

export async function run() {}
