import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import { createInterface, type Interface } from "node:readline";
import { OrnoError, transportError } from "./errors.js";
import { binaryPath } from "./binary.js";
import type { CallFrame, ClientFrame } from "./protocol.js";

export interface Exit {
  code: number | null;
  signal: NodeJS.Signals | null;
}

const STDERR_LIMIT = 8192;
const POSIX = process.platform !== "win32";
export const TERMINATE_GRACE_MS = 3000;

export class EngineProcess {
  readonly lines: Interface;
  readonly closed: Promise<Exit>;
  readonly #child: ChildProcessWithoutNullStreams;
  #stderr = "";
  #error: Error | undefined;
  readonly #ioErrors = new WeakSet<Error>();
  #writeError: OrnoError | undefined;
  #termination: Promise<Exit> | undefined;

  constructor(
    cwd: string | undefined,
    workerEnv: Readonly<Record<string, string>> | undefined,
    extraArgs: readonly string[] = [],
  ) {
    // Node forwards its coverage setting unless the child environment defines the key.
    const env = workerEnv === undefined ? undefined : { NODE_V8_COVERAGE: undefined, ...workerEnv };
    // A separate session keeps terminal signals away; the SDK alone stops the worker.
    const path = binaryPath();
    try {
      this.#child = spawn(path, ["sdk-run", ...extraArgs], { cwd, env, detached: POSIX });
    } catch (error) {
      throw transportError("Could not start the Orno worker", error);
    }
    this.lines = createInterface({ input: this.#child.stdout, crlfDelay: Infinity });
    this.closed = new Promise((resolve) => {
      this.#child.once("close", (code, signal) => resolve({ code, signal }));
    });
    const captureError = (error: Error): void => {
      this.#ioErrors.add(error);
      this.#error ??= error;
    };
    this.#child.on("error", captureError);
    this.#child.stdin.on("error", captureError);
    this.#child.stdout.on("error", captureError);
    this.#child.stderr.on("error", captureError);
    this.#child.stderr.setEncoding("utf8").on("data", (chunk: string) => {
      this.#stderr = (this.#stderr + chunk).slice(-STDERR_LIMIT);
    });
  }

  send(frame: ClientFrame): void {
    const line = (frame.type === "call" ? serializeCall(frame) : JSON.stringify(frame)) + "\n";
    try {
      if (this.#child.stdin.destroyed || this.#child.stdin.writableEnded) {
        throw new Error("Orno stdin is closed");
      }
      this.#child.stdin.write(line);
    } catch (error) {
      this.#writeError ??= transportError("Could not write to the Orno worker", error);
      throw this.#writeError;
    }
  }

  isTransportFailure(error: unknown): boolean {
    return error instanceof Error && (this.#ioErrors.has(error) || error === this.#writeError);
  }

  closeInput(): void {
    if (!this.#child.stdin.destroyed && !this.#child.stdin.writableEnded) this.#child.stdin.end();
  }

  terminate(graceMs: number): Promise<Exit> {
    return this.#termination ??= this.#terminate(graceMs);
  }

  async #terminate(graceMs: number): Promise<Exit> {
    this.closeInput();
    this.lines.close();
    // Readline can pause stdout when iteration ends with unread frames.
    this.#child.stdout.resume();
    this.#child.stderr.resume();

    const steps: [NodeJS.Signals, number][] = POSIX
      ? [["SIGTERM", graceMs], ["SIGKILL", TERMINATE_GRACE_MS]]
      : [["SIGKILL", graceMs]];
    for (const [signal, waitMs] of steps) {
      const exited = await this.#exitWithin(waitMs);
      if (exited !== undefined) return exited;
      this.#signal(signal);
    }
    const exited = await this.#exitWithin(TERMINATE_GRACE_MS);
    if (exited !== undefined) return exited;
    // A descendant outside the worker group can keep an inherited pipe open.
    this.#child.stdin.destroy();
    this.#child.stdout.destroy();
    this.#child.stderr.destroy();
    this.#child.unref();
    return { code: this.#child.exitCode, signal: this.#child.signalCode };
  }

  #signal(signal: NodeJS.Signals): void {
    const pid = this.#child.pid;
    if (!POSIX || pid === undefined) {
      this.#child.kill(signal);
      return;
    }
    try {
      process.kill(-pid, signal);
    } catch (error) {
      const code: unknown = (error as NodeJS.ErrnoException).code;
      if (code !== "ESRCH" && error instanceof Error) this.#error ??= error;
    }
  }

  async #exitWithin(ms: number): Promise<Exit | undefined> {
    const timer = new AbortController();
    try {
      return await Promise.race([this.closed, delay(ms, undefined, { signal: timer.signal })]);
    } finally {
      timer.abort();
    }
  }

  diagnostic(): string | undefined {
    return this.#stderr.trim() || undefined;
  }

  failure(exit: Exit): OrnoError {
    const reason = this.diagnostic();
    const status = exit.signal ?? (exit.code === null ? "an unknown status" : `code ${exit.code}`);
    const cause = this.#error ?? this.#writeError?.cause;
    const kind = reason !== undefined || exit.code !== null || exit.signal !== null ? "worker" : "transport";
    const message = kind === "transport" ? (cause instanceof Error ? cause.message : "Orno disconnected")
      : `Orno stopped with ${status} before reporting a successful run`;
    return new OrnoError(reason ?? message, { kind, exit_code: exit.code, signal: exit.signal }, { cause });
  }
}

function serializeCall(frame: CallFrame): string {
  const { payload } = frame;
  return JSON.stringify(frame, function (this: unknown, key: string, value: unknown): unknown {
    if ((typeof value === "number" && !Number.isFinite(value)) || typeof value === "function"
        || typeof value === "symbol" || typeof value === "bigint" || (value === undefined && Array.isArray(this))) {
      throw new TypeError(`SDK call payload must be JSON-serializable (invalid value at ${JSON.stringify(key)})`);
    }
    if (this === payload && key === "input" && value === undefined && frame.kind === "agent"
        && typeof payload === "object" && payload !== null && "input" in payload && payload.input !== undefined) {
      throw new TypeError("input must be JSON-serializable");
    }
    return value;
  });
}
