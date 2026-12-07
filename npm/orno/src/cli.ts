#!/usr/bin/env node
import { spawn } from "node:child_process";
import { binaryPath } from "./binary.js";

function fail(error: unknown): void {
  console.error(error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
}

try {
  // Keep the Rust child out of the terminal's process group on POSIX. The
  // shim forwards Ctrl+C so Orno receives a single interrupt to clean up.
  const child = spawn(binaryPath(), process.argv.slice(2), {
    stdio: "inherit",
    detached: process.platform !== "win32",
  });
  const interrupt = (): void => { child.kill("SIGINT"); };
  const terminate = (): void => { child.kill("SIGTERM"); };
  process.on("SIGINT", interrupt);
  process.on("SIGTERM", terminate);
  child.on("error", fail);
  child.on("close", (code, signal) => {
    process.off("SIGINT", interrupt);
    process.off("SIGTERM", terminate);
    process.exitCode ??= code ?? (signal === "SIGINT" ? 130 : signal === "SIGTERM" ? 143 : 1);
  });
} catch (error) {
  fail(error);
}
