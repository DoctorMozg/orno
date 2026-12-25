import { addAbortListener } from "node:events";
import type { CallControls, StreamDelta } from "./context.js";
import { deliverDelta } from "./deltas.js";
import { OrnoError, protocolError } from "./errors.js";
import { callError } from "./json.js";
import { missingCapability, type RunSignal } from "./options.js";
import type { CallFrame, ClientFrame, DeltaFrame, EngineFrame } from "./protocol.js";

type ReplyFrame = Extract<EngineFrame, { type: "reply" }>;

interface PendingCall {
  resolve: (value: unknown) => void;
  reject: (error: Error) => void;
  onDelta?: (delta: StreamDelta) => void;
  signal?: RunSignal;
  nodeId?: string;
}

export interface CallRegistryDeps {
  readonly send: (frame: ClientFrame) => void;
  readonly isStopped: () => boolean;
  readonly endedError: () => Error;
  readonly onRetireNode: (nodeId: string) => void;
}

/**
 * Tracks in-flight host calls, per-name node ordinals, cancellation, and delta routing.
 *
 * Ordering invariants:
 * - A cancel frame always follows the call frame on the wire, even if serialization aborts.
 * - Node ordinals are allocated after `send` succeeds so wire order matches the worker.
 */
export class CallRegistry {
  readonly #deps: CallRegistryDeps;
  readonly #pending = new Map<number, PendingCall>();
  readonly #ordinals = new Map<string, number>();
  readonly #cancelledNodes = new Set<string>();
  #id = 0;
  #capabilities: readonly string[] = [];
  #workerVersion = "unknown";

  constructor(deps: CallRegistryDeps) {
    this.#deps = deps;
  }

  setWorkerInfo(version: string, capabilities: readonly string[]): void {
    this.#workerVersion = version;
    this.#capabilities = capabilities;
  }

  isNodeCancelled(nodeId: string): boolean {
    return this.#cancelledNodes.has(nodeId);
  }

  dispatch = <Reply>(call: Omit<CallFrame, "type" | "id">, controls: CallControls = {}): Promise<Reply> => {
    if (this.#deps.isStopped()) return Promise.reject(this.#deps.endedError());
    const callSignal = controls.signal;
    // Nothing has reached the worker yet, so an aborted call needs no capability.
    if (callSignal?.aborted) {
      return Promise.reject(new OrnoError(
        "Orno call was cancelled before it started",
        { kind: "cancelled", reason: "cancelled before the call started" },
      ));
    }
    if (callSignal !== undefined && !this.#capabilities.includes("cancel")) {
      return Promise.reject(missingCapability("cancel", "per-call cancel", this.#workerVersion));
    }
    const { onDelta } = controls;
    if (onDelta !== undefined && !this.#capabilities.includes("deltas")) {
      return Promise.reject(missingCapability("deltas", "streamed text deltas", this.#workerVersion));
    }
    const callId = ++this.#id;
    return new Promise((resolve, reject) => {
      let callSent = false;
      let cancelRequested = false;
      let cancelSent = false;
      const sendCancel = (): void => {
        if (cancelSent || this.#deps.isStopped()) return;
        cancelSent = true;
        const nodeId = this.#pending.get(callId)?.nodeId;
        if (nodeId !== undefined) {
          this.#cancelledNodes.add(nodeId);
          this.#deps.onRetireNode(nodeId);
        }
        try {
          this.#deps.send({ type: "cancel", id: callId });
        } catch {
          // A disconnected worker is reported by the run itself.
        }
      };
      // Serializing the payload can run user code that aborts; the cancel must follow the call frame.
      const onCallAbort = (): void => {
        // The reply entry stays so the cancelled reply is consumed; only the delta reader retires.
        const entry = this.#pending.get(callId);
        if (entry !== undefined) delete entry.onDelta;
        if (callSent) sendCancel();
        else cancelRequested = true;
      };
      const nativeSignal = callSignal instanceof AbortSignal ? callSignal : undefined;
      let subscription: Disposable | undefined;
      const release = (): void => {
        if (nativeSignal !== undefined) subscription?.[Symbol.dispose]();
        else callSignal?.removeEventListener("abort", onCallAbort);
      };
      // The pinned Rust engine sends the result shape of the matching host operation.
      this.#pending.set(callId, {
        resolve: (value) => { release(); resolve(value as Reply); },
        reject: (error) => { release(); reject(error); },
        ...(onDelta === undefined ? {} : { onDelta }),
        ...(callSignal === undefined ? {} : { signal: callSignal }),
      });
      try {
        if (nativeSignal !== undefined) subscription = addAbortListener(nativeSignal, onCallAbort);
        else callSignal?.addEventListener("abort", onCallAbort, { once: true });
        this.#deps.send({ ...call, type: "call", id: callId, ...(onDelta === undefined ? {} : { stream: true }) });
        // The worker allocates its per-name ordinal in wire order.
        const ordinal = (this.#ordinals.get(call.name) ?? 0) + 1;
        this.#ordinals.set(call.name, ordinal);
        const request = this.#pending.get(callId);
        if (request !== undefined) request.nodeId = `${call.name}#${ordinal}`;
      } catch (error) {
        this.#pending.delete(callId);
        release();
        reject(error);
        return;
      }
      callSent = true;
      if (cancelRequested || callSignal?.aborted) sendCancel();
    });
  };

  handleReply(frame: ReplyFrame): void {
    const request = this.#pending.get(frame.id);
    if (request === undefined) {
      if (this.#deps.isStopped()) return;
      throw protocolError(`Orno replied to unknown SDK call ${frame.id}`);
    }
    const error = frame.ok ? undefined : callError(frame.value);
    this.#pending.delete(frame.id);
    if (request.nodeId !== undefined) this.#deps.onRetireNode(request.nodeId);
    if (error === undefined) request.resolve(frame.value);
    else request.reject(error);
  }

  handleDelta(frame: DeltaFrame): void {
    const request = this.#pending.get(frame.id);
    if (request?.onDelta === undefined) return;
    // A structural signal can report abort before it notifies the listener.
    if (request.signal?.aborted === true) delete request.onDelta;
    else deliverDelta(request.onDelta, frame);
  }

  failAll(error: Error): void {
    for (const request of this.#pending.values()) request.reject(error);
    this.#pending.clear();
  }
}
