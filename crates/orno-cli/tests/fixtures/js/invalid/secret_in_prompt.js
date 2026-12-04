import { secret } from "orno";

export const secrets = ["TOKEN"];

export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 60 },
    agents: {
      a: {
        model: "m",
        provider: "openai",
        system: secret("TOKEN"),
        policy: {
          max_iterations: 1, max_total_tokens: 1, max_tool_calls: 0, max_subagent_depth: 0,
          allow_mutations: false, allow_network: false, on_parse_error: "fail",
        },
      },
    },
  };
}
