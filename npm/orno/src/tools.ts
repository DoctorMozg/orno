import { protocolError } from "./errors.js";
import { jsonOutput } from "./json.js";
import type { CallbackToolFn } from "./options.js";
import type { ClientFrame, JsonValue, ToolCallFrame } from "./protocol.js";

/** Dispatches callback tool invocations and suppresses replies for retired calls. */
export class ToolServer {
  readonly #tools: Readonly<Record<string, CallbackToolFn>>;
  readonly #send: (frame: ClientFrame) => void;
  readonly #callbacks = new Map<number, string>();

  constructor(tools: Readonly<Record<string, CallbackToolFn>>, send: (frame: ClientFrame) => void) {
    this.#tools = tools;
    this.#send = send;
  }

  start(call: ToolCallFrame, track: (task: Promise<void>) => void): void {
    if (this.#callbacks.has(call.id)) throw protocolError("Orno repeated an active callback tool id");
    this.#callbacks.set(call.id, call.agentNodeId);
    track(this.#callTool(call));
  }

  retireNode(nodeId: string): void {
    for (const [id, node] of this.#callbacks) {
      if (node === nodeId) this.#callbacks.delete(id);
    }
  }

  clear(): void {
    this.#callbacks.clear();
  }

  // A handler failure goes to the model as a tool error; the run carries on.
  async #callTool(call: ToolCallFrame): Promise<void> {
    let reply: { ok: boolean; content: JsonValue };
    try {
      const handler = this.#tools[call.tool];
      if (handler === undefined) throw new Error(`no handler for callback tool ${call.tool}`);
      const result = (await handler(call.args, Object.freeze({ agentNodeId: call.agentNodeId }))) ?? null;
      if (!this.#callbacks.has(call.id)) return;
      reply = { ok: true, content: jsonOutput(result, `callback tool ${call.tool}`, new Set()) };
    } catch (error) {
      if (!this.#callbacks.has(call.id)) return;
      console.error(`Orno callback tool ${call.tool} threw; the model receives the error:`, error);
      const reason = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
      reply = { ok: false, content: reason };
    }
    if (this.#callbacks.delete(call.id)) this.#send({ type: "tool_result", id: call.id, ...reply });
  }
}
