import "../valid/lib/policy.js";

export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 } };
}
