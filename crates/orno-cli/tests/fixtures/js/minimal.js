export function plan() {
  console.log("minimal plan");
  return { budget: { max_agent_calls: 1, timeout_secs: 30 } };
}

export async function run() {}
