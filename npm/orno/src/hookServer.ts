import { protocolError } from "./errors.js";
import { hookAbortReason, hookInvocation, type HookInvocation, type HookKind, type LoopHooks } from "./hooks.js";
import type { ClientFrame, HookFrame } from "./protocol.js";

/** Dispatches agent loop hooks and suppresses replies for retired nodes or stopped runs. */
export class HookServer {
  readonly #handlers: Readonly<LoopHooks>;
  readonly kinds: readonly HookKind[];
  readonly #send: (frame: ClientFrame) => void;
  readonly #pending = new Map<number, string>();

  constructor(
    hooks: { readonly handlers: Readonly<LoopHooks>; readonly kinds: readonly HookKind[] },
    send: (frame: ClientFrame) => void,
  ) {
    this.#handlers = hooks.handlers;
    this.kinds = hooks.kinds;
    this.#send = send;
  }

  start(frame: HookFrame, track: (task: Promise<void>) => void): void {
    if (this.#pending.has(frame.id)) throw protocolError("Orno repeated an active hook id");
    const handler = hookInvocation(this.#handlers, frame);
    if (handler === undefined) throw protocolError(`Orno sent an unregistered hook ${frame.hook}`);
    this.#pending.set(frame.id, frame.nodeId);
    track(this.#runHook(frame, handler));
  }

  retireNode(nodeId: string): void {
    for (const [id, node] of this.#pending) {
      if (node === nodeId) this.#pending.delete(id);
    }
  }

  clear(): void {
    this.#pending.clear();
  }

  async #runHook(frame: HookFrame, handler: HookInvocation): Promise<void> {
    const abort = await hookAbortReason(handler, frame.hook);
    if (this.#pending.delete(frame.id)) {
      this.#send({ type: "hook_result", id: frame.id, ...(abort === undefined ? {} : { abort }) });
    }
  }
}
