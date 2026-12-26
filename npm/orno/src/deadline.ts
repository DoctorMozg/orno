import { OrnoError, type WorkerTimeoutDetails } from "./errors.js";
import { isRecord } from "./protocol.js";

export const SHUTDOWN_GRACE_MS = 10_000;
export const HANDSHAKE_TIMEOUT_MS = 30_000;
// The worker enforces the budget itself; this margin covers MCP setup and drain.
export const TIMEOUT_MARGIN_MS = 60_000;
// Node's timers fire immediately for delays above a signed 32-bit integer.
export const MAX_TIMER_MS = 2 ** 31 - 1;

export function handshakeTimeout(elapsedSecs: number): OrnoError {
  const details: WorkerTimeoutDetails = {
    kind: "worker_timeout", phase: "handshake", timeout_secs: HANDSHAKE_TIMEOUT_MS / 1000, elapsed_secs: elapsedSecs,
  };
  return new OrnoError(`The Orno worker did not open the SDK session within ${details.timeout_secs} seconds`, details);
}

/** The run-phase timer, armed once the start frame is sent. */
export interface RunDeadline {
  readonly ms: number;
  readonly budgetSecs: number | undefined;
  readonly armedAtSecs: number;
}

export function runDeadline(plan: Record<string, unknown>, requestedSecs: number | undefined, armedAtSecs: number): RunDeadline {
  const budget = plan.budget;
  const seconds = isRecord(budget) ? budget.timeout_secs : undefined;
  // The worker rejects an invalid budget before the run starts.
  const budgetSecs = typeof seconds === "number" && seconds > 0 ? seconds : undefined;
  const ms = requestedSecs !== undefined ? requestedSecs * 1000
    : Math.min((budgetSecs ?? 0) * 1000 + TIMEOUT_MARGIN_MS, MAX_TIMER_MS);
  return { ms, budgetSecs, armedAtSecs };
}

export function runTimeout(deadline: RunDeadline, elapsedSecs: number): OrnoError {
  const timeoutSecs = deadline.ms / 1000;
  const details: WorkerTimeoutDetails = {
    kind: "worker_timeout", phase: "run", timeout_secs: timeoutSecs, elapsed_secs: elapsedSecs,
    ...(deadline.budgetSecs === undefined ? {} : { budget_secs: deadline.budgetSecs }),
    margin_secs: TIMEOUT_MARGIN_MS / 1000,
  };
  const total = (deadline.armedAtSecs + timeoutSecs).toFixed(1);
  return new OrnoError(
    `The Orno worker did not finish the run within ${total} seconds of starting `
      + `(${timeoutSecs} s run timeout after a ${deadline.armedAtSecs.toFixed(1)} s handshake)`,
    details,
  );
}

export class DeadlineTimer {
  #timer: ReturnType<typeof setTimeout> | undefined;
  #timedOut: OrnoError | undefined;

  get timedOut(): OrnoError | undefined {
    return this.#timedOut;
  }

  arm(ms: number, expired: () => OrnoError, onExpire: (error: OrnoError) => void): void {
    clearTimeout(this.#timer);
    this.#timer = setTimeout(() => {
      const error = expired();
      this.#timedOut = error;
      onExpire(error);
    }, ms);
  }

  clear(): void {
    clearTimeout(this.#timer);
    this.#timer = undefined;
  }
}
