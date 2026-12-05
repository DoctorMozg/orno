// Pipeline writer: an agent drafts a pipeline from a goal, `orno validate`
// checks it, and the errors go back to the agent for a fix. The output is a
// file for a human to read. Nothing here runs the generated script.
//
// Needs `orno` on PATH: the commands call it, so what the agent is shown and
// what checks its work are the same binary version.
//
// Inputs (env):
//   GOAL       what the generated pipeline should do
//   REFERENCE  path to docs/reference/pipeline-js.md, read from the working
//              directory because `file()` cannot leave this directory
import { file } from "orno";

export const env = ["GOAL", "REFERENCE"];

const MAX_ROUNDS = 3;
const OUTPUT_DIR = "generated";
const OUTPUT_FILE = `${OUTPUT_DIR}/pipeline.js`;

// A missing name throws, so a typo fails the run instead of sending "undefined".
function prompt(path, vars) {
  return file(path)
    .trimEnd()
    .replace(/\$\{(\w+)\}/g, (_, name) => {
      if (!(name in vars)) throw new Error(`${path}: no value for \${${name}}`);
      return String(vars[name]);
    });
}

export function plan() {
  return {
    // One validate and at most one agent call per round, plus the three setup commands.
    budget: {
      max_agent_calls: MAX_ROUNDS,
      max_cmd_calls: MAX_ROUNDS + 3,
      timeout_secs: 1800,
    },
    agents: {
      writer: {
        model: "anthropic/claude-sonnet-4.5",
        provider: "openrouter",
        system: file("prompts/system.md").trimEnd(),
        allowed_tools: ["Read", "Write", "Edit"],
        policy: {
          max_iterations: 15,
          max_total_tokens: 150000,
          max_tool_calls: 20,
          max_subagent_depth: 0,
          allow_mutations: true,
          allow_network: false,
          // The agent can only touch the output directory.
          roots: [OUTPUT_DIR],
          on_parse_error: "retry_once",
        },
      },
    },
    commands: {
      make_output_dir: { argv: ["mkdir", "-p", OUTPUT_DIR], timeout_secs: 5 },
      show_types: { argv: ["orno", "types"], timeout_secs: 30 },
      show_reference: { argv: ["cat"], timeout_secs: 5 },
      validate: { argv: ["orno", "validate"], timeout_secs: 60 },
    },
  };
}

export async function run(ctx) {
  const { GOAL, REFERENCE } = ctx.env;

  // `roots` must exist when the agent call starts.
  const made = await ctx.cmd.make_output_dir();
  if (!made.ok) throw new Error(`creating ${OUTPUT_DIR}/ failed: ${made.stderr}`);

  const [types, reference] = await Promise.all([
    ctx.cmd.show_types(),
    ctx.cmd.show_reference([REFERENCE]),
  ]);
  if (!types.ok) throw new Error(`orno types failed: ${types.stderr}`);
  if (!reference.ok) throw new Error(`reading ${REFERENCE} failed: ${reference.stderr}`);
  const references = { typescript_api: types.stdout, user_reference: reference.stdout };

  let task = prompt("prompts/task.md", { GOAL });
  let validation;
  for (let round = 1; round <= MAX_ROUNDS; round++) {
    // A fresh conversation each round, so the references travel every time.
    await ctx.agent.writer(task, { input: references });
    validation = await ctx.cmd.validate([OUTPUT_FILE]);
    if (validation.ok) {
      return { path: OUTPUT_FILE, valid: true, rounds: round, validation: validation.stdout.trim() };
    }
    if (round < MAX_ROUNDS) {
      task = prompt("prompts/fix.md", {
        ROUND: round + 1,
        MAX_ROUNDS,
        ERRORS: validation.stderr.trim(),
      });
    }
  }
  return { path: OUTPUT_FILE, valid: false, rounds: MAX_ROUNDS, validation: validation.stderr.trim() };
}
