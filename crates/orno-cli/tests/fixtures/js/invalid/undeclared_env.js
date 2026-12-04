export const env = ["DECLARED"];

export function plan(ctx) {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 60 },
    commands: { c: { argv: ["echo", ctx.env.OTHER] } },
  };
}
