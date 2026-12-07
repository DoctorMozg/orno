import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { createInterface, type Interface } from "node:readline";
import { binaryPath } from "./binary.js";
import type { ClientFrame } from "./protocol.js";

interface Exit {
  code: number | null;
  signal: NodeJS.Signals | null;
}

const STDERR_LIMIT = 8192;

export class EngineProcess {
  readonly lines: Interface;
  readonly closed: Promise<Exit>;
  readonly #child: ChildProcessWithoutNullStreams;
  #stderr = "";
  #error: Error | undefined;

  constructor(cwd: string | undefined, workerEnv: Readonly<Record<string, string>> | undefined) {
    // Node forwards its coverage setting unless the child environment defines the key.
    const env = workerEnv === undefined ? undefined : { NODE_V8_COVERAGE: undefined, ...workerEnv };
    this.#child = spawn(binaryPath(), ["sdk-run"], { cwd, env });
    this.lines = createInterface({ input: this.#child.stdout, crlfDelay: Infinity });
    this.closed = new Promise((resolve) => {
      this.#child.once("close", (code, signal) => resolve({ code, signal }));
    });
    const captureError = (error: Error): void => { this.#error ??= error; };
    this.#child.on("error", captureError);
    this.#child.stdin.on("error", captureError);
    this.#child.stdout.on("error", captureError);
    this.#child.stderr.on("error", captureError);
    this.#child.stderr.setEncoding("utf8").on("data", (chunk: string) => {
      this.#stderr = (this.#stderr + chunk).slice(-STDERR_LIMIT);
    });
  }

  send(frame: ClientFrame): void {
    if (this.#child.stdin.destroyed || this.#child.stdin.writableEnded) {
      throw new Error("Orno disconnected");
    }
    this.#child.stdin.write(JSON.stringify(frame) + "\n");
  }

  closeInput(): void {
    this.#child.stdin.destroy();
  }

  failure(exit: Exit): Error {
    const reason = this.#stderr.trim() || this.#error?.message;
    const status = exit.signal ?? (exit.code === null ? "an unknown status" : `code ${exit.code}`);
    return new Error(reason || `Orno stopped with ${status} before reporting a successful run`, {
      cause: this.#error,
    });
  }
}
