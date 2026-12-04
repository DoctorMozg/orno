import { file, secret } from "orno";
import { policy } from "./lib/policy.js";

export const env = ["TICKET"];
export const secrets = ["GATEWAY_TOKEN", "REPO_TOKEN"];

export function plan(ctx) {
  console.info("planning ticket", ctx.env.TICKET);
  return {
    budget: { max_agent_calls: 6, timeout_secs: 900, max_cmd_calls: 12, max_cost_usd: 2.5 },
    agents: {
      triage: {
        model: "gpt-5-mini",
        provider: "openai",
        system: file("prompts/triage.txt"),
        base_url: "https://gateway.example/v1",
        headers: { "x-api-key": secret("GATEWAY_TOKEN") },
        price: { input_usd_per_mtok: 0.25, output_usd_per_mtok: 2.0 },
        output_schema: { type: "object", properties: { route: { type: "string" } }, required: ["route"] },
        policy: policy(),
      },
    },
    mcp_servers: {
      repo: {
        transport: "http",
        url: "https://mcp.example/repo",
        auth: { kind: "bearer", token: secret("REPO_TOKEN") },
      },
    },
    commands: {
      build: {
        argv: ["make", "-j4", `TICKET=${ctx.env.TICKET}`],
        env: { REPO_TOKEN: secret("REPO_TOKEN") },
        timeout_secs: 600,
      },
    },
  };
}

export async function run() {}
