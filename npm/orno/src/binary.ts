import { OrnoError } from "./errors.js";
import { execFile } from "node:child_process";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { promisify } from "node:util";

const require = createRequire(import.meta.url);
const targets: Readonly<Record<string, string>> = {
  "darwin-arm64": "@doctormozg/orno-darwin-arm64",
  "linux-arm64": "@doctormozg/orno-linux-arm64",
  "linux-x64": "@doctormozg/orno-linux-x64",
  "win32-x64": "@doctormozg/orno-win32-x64",
};
const VERSION_TIMEOUT_MS = 10_000;

/** This SDK's package version. */
export const version: string = (require("../package.json") as { version: string }).version;

/** Where the worker comes from: `ORNO_BINARY`, the platform package, or `PATH` (Python only). */
export type WorkerSource = "env" | "bundled" | "path";

/** The Orno worker `run()` would start, and whether its version matches this SDK. */
export interface WorkerInfo {
  readonly path: string;
  readonly source: WorkerSource;
  readonly version: string;
  readonly sdkVersion: string;
  readonly compatible: boolean;
}

function majorMinor(value: string): string | undefined {
  return /^(\d+)\.(\d+)(?:\.|$)/.exec(value)?.slice(1, 3).join(".");
}

/** Whether a worker version shares this SDK's major.minor. */
export function compatible(workerVersion: string): boolean {
  const ours = majorMinor(version);
  return ours !== undefined && ours === majorMinor(workerVersion);
}

function workerLocation(): { path: string; source: WorkerSource } {
  if (process.env.ORNO_BINARY) {
    return { path: resolve(process.env.ORNO_BINARY), source: "env" };
  }
  const target = `${process.platform}-${process.arch}`;
  const name = targets[target];
  if (name === undefined) {
    throw new OrnoError(`Orno does not ship a binary for ${target}. Set ORNO_BINARY to a local build.`, { kind: "worker" });
  }
  const executable = process.platform === "win32" ? "orno.exe" : "orno";
  try {
    return { path: join(dirname(require.resolve(`${name}/package.json`)), executable), source: "bundled" };
  } catch (error) {
    throw new OrnoError(
      `Orno binary package ${name} is missing. Install with optional dependencies or set ORNO_BINARY.`,
      { kind: "worker" }, { cause: error },
    );
  }
}

export function binaryPath(): string {
  return workerLocation().path;
}

/** Report the worker binary and its `--version` without opening a session. */
export async function workerInfo(): Promise<WorkerInfo> {
  const { path, source } = workerLocation();
  let stdout: string;
  try {
    ({ stdout } = await promisify(execFile)(path, ["--version"], { timeout: VERSION_TIMEOUT_MS }));
  } catch (error) {
    throw new OrnoError(`Could not read the version of the Orno worker ${path}`, { kind: "worker" }, { cause: error });
  }
  const [name, workerVersion] = stdout.trim().split(" ");
  if (name !== "orno" || !workerVersion) {
    throw new OrnoError(`The Orno worker ${path} printed an unexpected version`, { kind: "protocol" });
  }
  return { path, source, version: workerVersion, sdkVersion: version, compatible: compatible(workerVersion) };
}
