import type { RunFailure, RunUsage } from "./events.js";
import type { NodeFailureDetails, OrnoError as PipelineCallError } from "./pipeline-types.js";

export interface ProtocolErrorDetails {
  readonly kind: "protocol";
  readonly capability?: string | undefined;
  readonly worker_version?: string | undefined;
}

export type RefusalKind =
  | "invalid_options"
  | "tape_io"
  | "tape_format"
  | "tape_identity"
  | "tape_privacy"
  | "plan_invalid"
  | "preflight_failed";

export interface RefusalErrorDetails {
  readonly kind: RefusalKind;
}

export interface WorkerErrorDetails {
  readonly kind: "worker" | "transport";
  readonly exit_code?: number | null | undefined;
  readonly signal?: string | null | undefined;
}

export interface WorkerTimeoutDetails {
  readonly kind: "worker_timeout";
  readonly phase: "handshake" | "run";
  readonly timeout_secs: number;
  readonly elapsed_secs: number;
  readonly budget_secs?: number | undefined;
  readonly margin_secs?: number | undefined;
}

export interface UnknownErrorDetails {
  readonly kind: "unknown";
  readonly worker_kind: string;
  readonly [key: string]: unknown;
}

export type OrnoErrorDetails = (
  | NodeFailureDetails | RunFailure | ProtocolErrorDetails | RefusalErrorDetails
  | WorkerErrorDetails | WorkerTimeoutDetails | UnknownErrorDetails
) & {
  readonly node_id?: string | undefined;
  /** A failed run's spend, from run_finished.usage. */
  readonly spend?: RunUsage | undefined;
};

// The worker's flattened call-error fields remain available on the exception.
export interface OrnoError extends Omit<PipelineCallError, keyof Error | "kind"> {}

export class OrnoError extends Error {
  override readonly name = "OrnoError";
  readonly kind: string;
  readonly details: OrnoErrorDetails;

  constructor(message: string, details: OrnoErrorDetails, options?: ErrorOptions) {
    super(message, options);
    this.kind = details.kind === "unknown" ? details.worker_kind : details.kind;
    this.details = Object.freeze({ ...details });
    for (const [key, value] of Object.entries(this.details)) {
      if (!(key in this)) {
        Object.defineProperty(this, key, { value, enumerable: true, configurable: true, writable: true });
      }
    }
  }
}

export function protocolError(message: string): OrnoError {
  return new OrnoError(message, { kind: "protocol" });
}

export function transportError(message: string, cause?: unknown): OrnoError {
  return new OrnoError(message, { kind: "transport" }, { cause });
}
