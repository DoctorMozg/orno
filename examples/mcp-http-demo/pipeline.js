// MCP-over-HTTP demo: one agent talks to a public, no-auth MCP HTTP server
// (GitMCP) and summarizes a documentation surface in one paragraph.
//
// Why GitMCP: no auth, no credentials in the recording, a stable URL pattern
// (https://gitmcp.io/<owner>/<repo>) and read-only tools. Tool names embed the
// repo slug, so the agent allows `mcp.gitmcp.*`, which expands at run start
// against whatever the server advertises.
//
// Run live:   orno run examples/mcp-http-demo/pipeline.js
// Record:     orno run examples/mcp-http-demo/pipeline.js --record run.ndjson
// Replay:     orno replay run.ndjson   (no LLM, no network)
//
// To swap servers, change `url` to another gitmcp.io repo. For an
// authenticated server use `auth: { kind: "bearer", token: secret("NAME") }`
// with `NAME` listed in `export const secrets`; orno redacts it from the
// recording.
export const secrets = ["OPENROUTER_API_KEY"];

const TOPIC = "How does this MCP server expose its tools to clients?";

export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 300 },
    mcp_servers: {
      gitmcp: {
        transport: "http",
        url: "https://gitmcp.io/modelcontextprotocol/python-sdk",
        auth: { kind: "none" },
      },
    },
    agents: {
      doc_summarizer: {
        model: "anthropic/claude-haiku-4.5",
        provider: "openrouter",
        system: `You are a documentation summarizer. You have one MCP server
(\`gitmcp\`) wired to https://gitmcp.io/modelcontextprotocol/python-sdk.
It advertises a small set of read-only tools (visible via
\`tools/list\`) for fetching the repo's primary documentation,
searching its docs, and searching its code.

Make exactly one MCP call (prefer the documentation-fetch tool),
then write a single short paragraph (at most 120 words) answering the
user's prompt grounded in what you fetched. No lists, no headings,
no commentary about the call itself. If the first call returns
empty content, answer briefly with what you do know rather than
retrying -- do not exhaust the tool-call budget.`,
        // Partial wildcards such as `mcp.gitmcp.fetch_*` are not supported.
        allowed_tools: ["mcp.gitmcp.*"],
        policy: {
          max_iterations: 4,
          max_total_tokens: 8000,
          max_tool_calls: 3,
          max_subagent_depth: 0,
          // The server declares no `effect`, so its tools default to mutating and
          // networked. GitMCP is read-only, so granting both is safe here, and
          // `effect: "network"` on the server would make `allow_mutations` unneeded.
          allow_mutations: true,
          allow_network: true,
          // Gates URLs passed in MCP tool arguments; the server itself runs
          // outside orno's domain checks (`orno validate` warns about this).
          allowed_domains: ["gitmcp.io"],
          on_parse_error: "fail",
        },
      },
    },
  };
}

export async function run(ctx) {
  const summary = await ctx.agent.doc_summarizer(
    `${TOPIC}

Fetch the documentation via the MCP server, then answer in one short paragraph.`,
  );
  return summary.text;
}
