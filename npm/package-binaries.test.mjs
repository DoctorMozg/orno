import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

test("packs the released binary, platform selectors, license, and readme", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const tag = "v2.1.0-rc.1";
  const executable = "#!/bin/sh\nprintf 'orno 2.1.0-rc.1\\n'\n";
  writeFileSync(join(dir, "orno"), executable, { mode: 0o755 });
  writeFileSync(join(dir, "orno.exe"), "windows binary");

  for (const target of [
    "x86_64-unknown-linux-musl",
    "aarch64-unknown-linux-musl",
    "aarch64-apple-darwin",
  ]) {
    execFileSync("tar", ["-czf", `orno-${tag}-${target}.tar.gz`, "orno"], { cwd: dir });
  }
  execFileSync("zip", ["-q", `orno-${tag}-x86_64-pc-windows-msvc.zip`, "orno.exe"], { cwd: dir });

  const script = fileURLToPath(new URL("./package-binaries.mjs", import.meta.url));
  const packages = join(dir, "packages");
  execFileSync(process.execPath, [script, tag, dir, packages]);

  for (const [os, cpu, binary] of [
    ["linux", "x64", "orno"],
    ["linux", "arm64", "orno"],
    ["darwin", "arm64", "orno"],
    ["win32", "x64", "orno.exe"],
  ]) {
    const archive = join(packages, `doctormozg-orno-${os}-${cpu}-${tag.slice(1)}.tgz`);
    const readEntry = (entry) =>
      execFileSync("tar", ["-xOzf", archive, `package/${entry}`], { encoding: "utf8" });
    const manifest = JSON.parse(readEntry("package.json"));
    assert.equal(manifest.name, `@doctormozg/orno-${os}-${cpu}`);
    assert.equal(manifest.version, tag.slice(1));
    assert.deepEqual(manifest.os, [os]);
    assert.deepEqual(manifest.cpu, [cpu]);
    assert.equal(manifest.libc, undefined);
    assert.match(readEntry("LICENSE"), /GNU AFFERO GENERAL PUBLIC LICENSE/);
    assert.match(readEntry("README.md"), new RegExp(`# @doctormozg/orno-${os}-${cpu}\\n`));
    assert.match(readEntry("README.md"), /npm install @doctormozg\/orno/);
    assert.equal(readEntry(binary), os === "win32" ? "windows binary" : executable);
  }

  const archive = join(packages, `doctormozg-orno-linux-x64-${tag.slice(1)}.tgz`);
  execFileSync("tar", ["-xzf", archive, "-C", dir, "package/orno"]);
  assert.equal(
    execFileSync(join(dir, "package", "orno"), { encoding: "utf8" }),
    "orno 2.1.0-rc.1\n",
  );
});
