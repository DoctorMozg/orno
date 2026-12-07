import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";

const require = createRequire(import.meta.url);
const targets: Readonly<Record<string, string>> = {
  "darwin-arm64": "@doctormozg/orno-darwin-arm64",
  "linux-arm64": "@doctormozg/orno-linux-arm64",
  "linux-x64": "@doctormozg/orno-linux-x64",
  "win32-x64": "@doctormozg/orno-win32-x64",
};

export function binaryPath(): string {
  if (process.env.ORNO_BINARY) {
    return resolve(process.env.ORNO_BINARY);
  }
  const target = `${process.platform}-${process.arch}`;
  const name = targets[target];
  if (name === undefined) {
    throw new Error(`Orno does not ship a binary for ${target}. Set ORNO_BINARY to a local build.`);
  }
  const executable = process.platform === "win32" ? "orno.exe" : "orno";
  try {
    return join(dirname(require.resolve(`${name}/package.json`)), executable);
  } catch (error) {
    throw new Error(
      `Orno binary package ${name} is missing. Install with optional dependencies or set ORNO_BINARY.`,
      { cause: error },
    );
  }
}
