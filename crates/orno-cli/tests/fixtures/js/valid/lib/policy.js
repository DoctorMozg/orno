export const policy = () => ({
  max_iterations: 4,
  max_total_tokens: 20000,
  max_tool_calls: 1,
  max_subagent_depth: 0,
  allow_mutations: false,
  allow_network: false,
  on_parse_error: "fail",
});
