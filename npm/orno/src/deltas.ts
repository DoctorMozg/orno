import { isNativeError } from "node:util/types";
import type { StreamDelta } from "./context.js";
import type { DeltaFrame } from "./protocol.js";

function errorCategory(error: unknown): string {
  // Native branding avoids reading properties or invoking proxy traps on the thrown value.
  return isNativeError(error) ? "Error" : typeof error;
}

function warnDeltaError(nodeId: string, diagnostic: string): void {
  process.emitWarning(`onDelta failed for ${nodeId} (${diagnostic}). The call continues.`, {
    type: "OrnoWarning", code: "ORNO_ON_DELTA_ERROR",
  });
}

export function deliverDelta(onDelta: (delta: StreamDelta) => void, frame: DeltaFrame): void {
  try {
    const result: unknown = onDelta(Object.freeze({ kind: frame.kind, text: frame.text, nodeId: frame.nodeId }));
    if (result === null || (typeof result !== "object" && typeof result !== "function")) return;
    const then: unknown = Reflect.get(result, "then");
    // Ignore ordinary generator objects returned by synchronous wrappers, like other non-thenables.
    if (typeof then !== "function") return;

    // Keep native settlement while dropping fulfillment values to avoid recursive then lookups.
    void Promise.resolve({
      then(resolve: (value: unknown) => void, reject: (reason: unknown) => void): void {
        Reflect.apply(then, result, [(): void => resolve(undefined), reject]);
      },
    }).catch((error: unknown) => {
      warnDeltaError(frame.nodeId, errorCategory(error));
    });
    warnDeltaError(frame.nodeId, "Error: onDelta returned a promise");
  } catch (error) {
    warnDeltaError(frame.nodeId, errorCategory(error));
  }
}
