import { secret } from "orno";

export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 60 },
    commands: { c: { argv: ["true"], env: { T: secret("MISSING") } } },
  };
}
