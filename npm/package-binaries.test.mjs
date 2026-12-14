import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { beforeEach, describe, test } from "node:test";

import {
  packageBinaries,
  parseSha256Sidecar,
  readCargoWorkspaceVersion,
  releaseTargets,
} from "./package-binaries.mjs";

const TAG = "v2.1.0-rc.1";
const VERSION = TAG.slice(1);
const hostIsReleaseTarget = releaseTargets.some(
  ({ os, cpu }) => os === process.platform && cpu === process.arch,
);

function writeRepo(root, { cargoVersion = VERSION, sdkVersion = VERSION, pinned = VERSION } = {}) {
  mkdirSync(join(root, "npm/orno"), { recursive: true });
  writeFileSync(
    join(root, "Cargo.toml"),
    `[workspace]\nmembers = []\n\n[workspace.package]\nversion = "${cargoVersion}"\nedition = "2024"\n`,
  );
  const optionalDependencies = Object.fromEntries(
    releaseTargets.map(({ os, cpu }) => [`@doctormozg/orno-${os}-${cpu}`, pinned]),
  );
  writeFileSync(
    join(root, "npm/orno/package.json"),
    JSON.stringify({ name: "@doctormozg/orno", version: sdkVersion, optionalDependencies }),
  );
  copyFileSync(new URL("../LICENSE", import.meta.url), join(root, "LICENSE"));
}

function writeSidecar(dir, base, archiveName) {
  const digest = createHash("sha256").update(readFileSync(join(dir, archiveName))).digest("hex");
  writeFileSync(join(dir, `${base}.sha256`), `${digest} *${archiveName}\n`);
}

function writeRelease(dir, unixExecutable) {
  writeFileSync(join(dir, "orno"), unixExecutable, { mode: 0o755 });
  writeFileSync(join(dir, "orno.exe"), "windows binary");
  for (const { target, os } of releaseTargets) {
    const base = `orno-${TAG}-${target}`;
    const archiveName = os === "win32" ? `${base}.zip` : `${base}.tar.gz`;
    if (os === "win32") {
      execFileSync("zip", ["-q", archiveName, "orno.exe"], { cwd: dir });
    } else {
      execFileSync("tar", ["-czf", archiveName, "orno"], { cwd: dir });
    }
    writeSidecar(dir, base, archiveName);
  }
}

describe("packageBinaries", () => {
  const executable = `#!/bin/sh\nprintf 'orno ${VERSION}\\n'\n`;
  let dir;
  let repo;
  let release;
  let output;

  beforeEach((t) => {
    dir = mkdtempSync(join(tmpdir(), "orno-npm-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    repo = join(dir, "repo");
    release = join(dir, "release");
    output = join(dir, "packages");
    mkdirSync(release);
    writeRepo(repo);
    writeRelease(release, executable);
  });

  const pack = () => packageBinaries({ tag: TAG, releaseDir: release, outputDir: output, repoRoot: repo });

  test("packs the released binary, platform selectors, license, and readme", () => {
    pack();
    for (const { os, cpu } of releaseTargets) {
      const binary = os === "win32" ? "orno.exe" : "orno";
      const archive = join(output, `doctormozg-orno-${os}-${cpu}-${VERSION}.tgz`);
      const readEntry = (entry) =>
        execFileSync("tar", ["-xOzf", archive, `package/${entry}`], { encoding: "utf8" });
      const manifest = JSON.parse(readEntry("package.json"));
      assert.equal(manifest.name, `@doctormozg/orno-${os}-${cpu}`);
      assert.equal(manifest.version, VERSION);
      assert.deepEqual(manifest.os, [os]);
      assert.deepEqual(manifest.cpu, [cpu]);
      assert.equal(manifest.libc, undefined);
      assert.match(readEntry("LICENSE"), /GNU AFFERO GENERAL PUBLIC LICENSE/);
      assert.match(readEntry("README.md"), new RegExp(`# @doctormozg/orno-${os}-${cpu}\\n`));
      assert.match(readEntry("README.md"), /npm install @doctormozg\/orno/);
      assert.equal(readEntry(binary), os === "win32" ? "windows binary" : executable);
    }
  });

  test("rejects an archive whose digest does not match its sidecar, before packing anything", () => {
    const archiveName = `orno-${TAG}-aarch64-apple-darwin.tar.gz`;
    writeFileSync(join(release, archiveName), "tampered");
    assert.throws(pack, new RegExp(`${archiveName} has SHA-256 [0-9a-f]{64}, sidecar expects`));
    assert.equal(existsSync(output), false);
  });

  test("rejects a missing sidecar", () => {
    rmSync(join(release, `orno-${TAG}-x86_64-pc-windows-msvc.sha256`));
    assert.throws(pack, /ENOENT.*x86_64-pc-windows-msvc\.sha256/);
    assert.equal(existsSync(output), false);
  });

  test("rejects a sidecar that names another archive", () => {
    const base = `orno-${TAG}-x86_64-unknown-linux-musl`;
    const digest = "a".repeat(64);
    writeFileSync(join(release, `${base}.sha256`), `${digest}  orno-other.tar.gz\n`);
    assert.throws(pack, /sidecar refers to orno-other\.tar\.gz, expected/);
  });

  test("rejects a tag that disagrees with Cargo.toml", () => {
    writeRepo(repo, { cargoVersion: "2.0.0" });
    assert.throws(pack, /Cargo\.toml version 2\.0\.0 does not match tag version 2\.1\.0-rc\.1/);
  });

  test("rejects an SDK version or platform pin that disagrees with the tag", () => {
    writeRepo(repo, { sdkVersion: "2.0.0" });
    assert.throws(pack, /npm\/orno\/package\.json version 2\.0\.0/);
    writeRepo(repo, { pinned: "2.0.0" });
    assert.throws(pack, /pins @doctormozg\/orno-linux-x64 at 2\.0\.0/);
  });

  test("rejects a host binary that reports the wrong version", { skip: !hostIsReleaseTarget }, () => {
    rmSync(release, { recursive: true });
    mkdirSync(release);
    writeRelease(release, "#!/bin/sh\nprintf 'orno 1.0.0\\n'\n");
    assert.throws(pack, /--version printed "orno 1\.0\.0", expected "orno 2\.1\.0-rc\.1"/);
  });
});

describe("parseSha256Sidecar", () => {
  test("accepts text and binary mode lines", () => {
    const digest = "0".repeat(64);
    assert.equal(parseSha256Sidecar(`${digest}  a.zip\n`, "a.zip"), digest);
    assert.equal(parseSha256Sidecar(`${digest} *a.zip`, "a.zip"), digest);
  });

  test("accepts an uppercase digest and returns it in lowercase", () => {
    assert.equal(parseSha256Sidecar(`${"AB".repeat(32)}  a.zip`, "a.zip"), "ab".repeat(32));
  });

  test("rejects malformed content", () => {
    assert.throws(() => parseSha256Sidecar("", "a.zip"), /malformed/);
    assert.throws(() => parseSha256Sidecar(`${"0".repeat(63)}  a.zip`, "a.zip"), /malformed/);
    assert.throws(() => parseSha256Sidecar(`${"0".repeat(64)}  a.zip\nextra`, "a.zip"), /malformed/);
    assert.throws(() => parseSha256Sidecar(`${"0".repeat(64)}a.zip`, "a.zip"), /malformed/);
  });
});

describe("readCargoWorkspaceVersion", () => {
  test("reads the version from [workspace.package] only", () => {
    const toml = `[package]\nversion = "9.9.9"\n\n[workspace.package]\nversion = "3.0.0"\n\n[deps]\nversion = "1.0.0"\n`;
    assert.equal(readCargoWorkspaceVersion(toml), "3.0.0");
  });

  test("rejects a manifest without a workspace version", () => {
    assert.throws(() => readCargoWorkspaceVersion(`[workspace.package]\nedition = "2024"\n`), /no \[workspace\.package\] version/);
  });

  test("reads the repository's own Cargo.toml", () => {
    const toml = readFileSync(new URL("../Cargo.toml", import.meta.url), "utf8");
    assert.match(readCargoWorkspaceVersion(toml), /^\d+\.\d+\.\d+/);
  });
});
