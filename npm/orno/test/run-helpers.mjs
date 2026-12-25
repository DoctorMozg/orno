import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import { after } from "node:test";
import { fileURLToPath } from "node:url";
import * as orno from "../dist/index.js";

const eventSchema = JSON.parse(readFileSync(new URL("../../../schemas/events.schema.json", import.meta.url), "utf8"));
const eventVariants = new Map(eventSchema.$defs.Event.oneOf.map((variant) => [variant.properties.type.const, variant]));

export const mockBinary = fileURLToPath(new URL("./mock-engine.mjs", import.meta.url));
export const initialBinary = process.env.ORNO_BINARY;
// The real worker, when one is built: `ORNO_BINARY` from the caller or the repository's debug build.
export const nativeBinary = [initialBinary, fileURLToPath(new URL("../../../target/debug/orno", import.meta.url))]
  .find((path) => path && path !== mockBinary && existsSync(path));

export const budget = { max_agent_calls: 1, timeout_secs: 30 };
export const command = { argv: ["echo"] };

// Whether the message states some number of seconds within [low, high].
export function namesTotalDeadline(message, low, high) {
  return (message.match(/\d+(?:\.\d+)?/g) ?? []).map(Number).some((n) => n >= low && n <= high);
}

export async function withBinary(path, body) {
  const previous = process.env.ORNO_BINARY;
  process.env.ORNO_BINARY = path;
  try {
    return await body();
  } finally {
    if (previous === undefined) delete process.env.ORNO_BINARY;
    else process.env.ORNO_BINARY = previous;
  }
}

export function useMockEngine({ checkEmitted = true } = {}) {
  const emittedTypes = new Set();
  const oldBinary = process.env.ORNO_BINARY;
  process.env.ORNO_BINARY = mockBinary;
  after(() => {
    if (checkEmitted) {
      assert.deepEqual([...emittedTypes].sort(), ["run_finished", "run_started"]);
    }
    if (oldBinary === undefined) delete process.env.ORNO_BINARY;
    else process.env.ORNO_BINARY = oldBinary;
  });

  // Every event the mock emits must have a generated type and match the schema's keys.
  function checkEvent({ event }) {
    assert.ok(orno.EVENT_TYPES.includes(event.type), `no generated type for ${event.type}`);
    assert.ok(orno.isEvent(event, event.type));
    const variant = eventVariants.get(event.type);
    for (const key of variant.required) assert.ok(Object.hasOwn(event, key), `${event.type} lacks ${key}`);
    for (const key of Object.keys(event)) assert.ok(key in variant.properties, `${event.type} has no ${key}`);
    emittedTypes.add(event.type);
  }

  return function run(plan, callback, options = {}) {
    return orno.run(plan, callback, {
      ...options,
      onEvent: (event) => {
        checkEvent(event);
        options.onEvent?.(event);
      },
    });
  };
}
