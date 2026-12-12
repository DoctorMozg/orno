import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  accessSync,
  chmodSync,
  constants,
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, isAbsolute, join, relative, sep } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const REPO_ROOT = fileURLToPath(new URL("..", import.meta.url));
const REAL_SCRIPT = fileURLToPath(new URL("./package-binaries.mjs", import.meta.url));
const REAL_LICENSE = join(REPO_ROOT, "LICENSE");
const REAL_CARGO_TOML = join(REPO_ROOT, "Cargo.toml");
const REAL_SDK_MANIFEST = join(REPO_ROOT, "npm", "orno", "package.json");

const RELEASE_TARGETS = [
  {
    target: "x86_64-unknown-linux-musl",
    os: "linux",
    cpu: "x64",
    binary: "orno",
    ext: "tar.gz",
    packageName: "@doctormozg/orno-linux-x64",
  },
  {
    target: "aarch64-unknown-linux-musl",
    os: "linux",
    cpu: "arm64",
    binary: "orno",
    ext: "tar.gz",
    packageName: "@doctormozg/orno-linux-arm64",
  },
  {
    target: "aarch64-apple-darwin",
    os: "darwin",
    cpu: "arm64",
    binary: "orno",
    ext: "tar.gz",
    packageName: "@doctormozg/orno-darwin-arm64",
  },
  {
    target: "x86_64-pc-windows-msvc",
    os: "win32",
    cpu: "x64",
    binary: "orno.exe",
    ext: "zip",
    packageName: "@doctormozg/orno-win32-x64",
  },
];

const HOST_TARGET = RELEASE_TARGETS.find(
  (entry) => entry.os === process.platform && entry.cpu === process.arch,
);

function findExecutableInPath(name) {
  const dirs = (process.env.PATH ?? "").split(delimiter).filter(Boolean);
  for (const dir of dirs) {
    const candidate = join(dir, name);
    try {
      if (!statSync(candidate).isFile()) continue;
      accessSync(candidate, constants.X_OK);
      return candidate;
    } catch {
      // Continue searching PATH.
    }
  }
  throw new Error(`Could not locate ${name} executable in PATH`);
}

const REAL_TAR = findExecutableInPath("tar");
const REAL_UNZIP = findExecutableInPath("unzip");
const REAL_ZIP = findExecutableInPath("zip");

function readCargoWorkspaceVersion(cargoTomlPath) {
  const text = readFileSync(cargoTomlPath, "utf8");
  let inWorkspacePackage = false;
  for (const rawLine of text.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith("#")) continue;
    if (line.startsWith("[")) {
      inWorkspacePackage = line === "[workspace.package]";
      continue;
    }
    if (inWorkspacePackage) {
      const match = /^version\s*=\s*"([^"]+)"/.exec(line);
      if (match) return match[1];
    }
  }
  throw new Error(`Could not find [workspace.package].version in ${cargoTomlPath}`);
}

function readRepoVersion() {
  const sdkManifest = JSON.parse(readFileSync(REAL_SDK_MANIFEST, "utf8"));
  const cargoVersion = readCargoWorkspaceVersion(REAL_CARGO_TOML);
  assert.equal(
    cargoVersion,
    sdkManifest.version,
    "Cargo.toml [workspace.package].version and npm/orno/package.json version must agree",
  );
  return sdkManifest.version;
}

function sha256File(filePath) {
  return createHash("sha256").update(readFileSync(filePath)).digest("hex");
}

function flipFirstHexNibble(hex) {
  return `${hex[0] === "0" ? "1" : "0"}${hex.slice(1)}`;
}

function hostBinaryScript(reportedVersion, exitCode = 0) {
  if (exitCode !== 0) {
    return `#!/bin/sh\necho "version check failed" >&2\nexit ${exitCode}\n`;
  }
  return `#!/bin/sh\nif [ "$1" = "--version" ]; then\n  printf 'orno ${reportedVersion}\\n'\nelse\n  printf 'unexpected args: %s\\n' "$*" >&2\n  exit 2\nfi\n`;
}

function defaultPayloadForTarget(entry, version, hostPayload) {
  if (HOST_TARGET && entry.target === HOST_TARGET.target) {
    return hostPayload ?? hostBinaryScript(version);
  }
  if (entry.os === "win32") {
    return "windows binary";
  }
  return `non-host-binary-${entry.os}-${entry.cpu}`;
}

function createReleaseAssets(baseDir, tag, options = {}) {
  const version = tag.slice(1);
  const {
    binaryModeSidecar = false,
    includeExtraArchiveMembers = false,
    hostPayload,
    sidecarOverrides = {},
  } = options;

  const releaseDir = join(baseDir, "release-assets");
  const buildDir = join(baseDir, "archive-build");
  mkdirSync(releaseDir, { recursive: true });
  mkdirSync(buildDir, { recursive: true });

  const assets = new Map();

  for (const entry of RELEASE_TARGETS) {
    const targetBuildDir = join(buildDir, entry.target);
    mkdirSync(targetBuildDir, { recursive: true });

    const payload = defaultPayloadForTarget(entry, version, hostPayload);
    const isHost = Boolean(HOST_TARGET && entry.target === HOST_TARGET.target);
    writeFileSync(join(targetBuildDir, entry.binary), payload, {
      mode: isHost ? 0o755 : 0o644,
    });

    const members = [entry.binary];
    if (includeExtraArchiveMembers) {
      writeFileSync(join(targetBuildDir, "extra-sibling.txt"), "should not be packed\n");
      mkdirSync(join(targetBuildDir, "subdir"), { recursive: true });
      writeFileSync(join(targetBuildDir, "subdir", "decoy.txt"), "nested decoy\n");
      members.push("extra-sibling.txt", "subdir/decoy.txt");
    }

    const archiveBase = `orno-${tag}-${entry.target}`;
    const archiveName = `${archiveBase}.${entry.ext}`;
    const archivePath = join(releaseDir, archiveName);

    if (entry.ext === "tar.gz") {
      execFileSync(REAL_TAR, ["-czf", archivePath, ...members], { cwd: targetBuildDir });
    } else {
      execFileSync(REAL_ZIP, ["-q", archivePath, ...members], { cwd: targetBuildDir });
    }

    const digest = sha256File(archivePath);
    const defaultSidecarName = `${archiveBase}.sha256`;
    const defaultSidecarContent = `${digest} ${binaryModeSidecar ? "*" : " "}${archiveName}\n`;

    const override = Object.hasOwn(sidecarOverrides, entry.target)
      ? sidecarOverrides[entry.target]
      : undefined;

    if (override === null) {
      // Intentionally omit sidecar for this target.
    } else if (typeof override === "function") {
      const result = override({
        archiveBase,
        archiveName,
        archivePath,
        digest,
        defaultSidecarName,
        defaultSidecarContent,
      });
      if (result !== null) {
        const name = result.name ?? defaultSidecarName;
        writeFileSync(join(releaseDir, name), result.content);
      }
    } else if (typeof override === "string") {
      writeFileSync(join(releaseDir, defaultSidecarName), override);
    } else {
      writeFileSync(join(releaseDir, defaultSidecarName), defaultSidecarContent);
    }

    assets.set(entry.target, {
      entry,
      payload,
      archiveBase,
      archiveName,
      archivePath,
      digest,
    });
  }

  return { releaseDir, assets };
}

function defaultOptionalDependencies(version) {
  return Object.fromEntries(
    [...RELEASE_TARGETS]
      .sort((a, b) => a.packageName.localeCompare(b.packageName))
      .map((entry) => [entry.packageName, version]),
  );
}

function createTempRepoFixture(baseDir, options) {
  const {
    cargoVersion,
    sdkVersion,
    optionalDependencies = defaultOptionalDependencies(sdkVersion),
  } = options;

  const repoDir = join(baseDir, "repo-fixture");
  const npmDir = join(repoDir, "npm");
  const sdkDir = join(npmDir, "orno");
  mkdirSync(sdkDir, { recursive: true });

  writeFileSync(
    join(repoDir, "Cargo.toml"),
    [
      "[workspace]",
      'resolver = "2"',
      'members = ["crates/orno-core", "crates/orno-cli"]',
      "",
      "[workspace.package]",
      `version = "${cargoVersion}"`,
      'edition = "2024"',
      "",
      "[workspace.dependencies]",
      `orno-core = { path = "crates/orno-core", version = "${cargoVersion}" }`,
      "",
    ].join("\n"),
  );

  copyFileSync(REAL_LICENSE, join(repoDir, "LICENSE"));

  const scriptPath = join(npmDir, "package-binaries.mjs");
  copyFileSync(REAL_SCRIPT, scriptPath);

  const sdkManifest = {
    name: "@doctormozg/orno",
    version: sdkVersion,
    type: "module",
    license: "AGPL-3.0-only",
    optionalDependencies,
  };
  writeFileSync(join(sdkDir, "package.json"), `${JSON.stringify(sdkManifest, null, 2)}\n`);

  return { repoDir, scriptPath };
}

function shellSingleQuote(value) {
  return `'${value.replace(/'/g, "'\\''")}'`;
}

function createExtractorProbe(baseDir, options = {}) {
  const { destroyReleaseDir = null } = options;
  const binDir = join(baseDir, "probe-bin");
  const logFile = join(baseDir, "extractor-invocations.jsonl");
  mkdirSync(binDir, { recursive: true });

  const makeShimScript = (tool, realBin) => `import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  appendFileSync,
  readdirSync,
  readFileSync,
  realpathSync,
  statSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, isAbsolute, join, relative, resolve, sep } from "node:path";

const tool = ${JSON.stringify(tool)};
const realBin = ${JSON.stringify(realBin)};
const logFile = ${JSON.stringify(logFile)};
const destroyReleaseDir = ${JSON.stringify(destroyReleaseDir)};
const args = process.argv.slice(2);
const resolvedTmpDir = realpathSync(tmpdir());

function isStrictlyInside(parent, child) {
  const rel = relative(parent, child);
  return rel !== "" && rel !== ".." && !rel.startsWith(".." + sep) && !isAbsolute(rel);
}

function findArchiveArg(cmd, argv) {
  if (cmd === "tar") {
    for (let i = 0; i < argv.length; i++) {
      const arg = argv[i];
      if (arg.startsWith("--file=")) return arg.slice("--file=".length);
      if (arg === "--file" || arg === "-f" || /^-[^-]*f$/.test(arg)) {
        return argv[i + 1] ?? null;
      }
    }
    return null;
  }
  for (let i = 0; i < argv.length; i++) {
    if (!argv[i].startsWith("-")) return argv[i];
  }
  return null;
}

const archiveArg = findArchiveArg(tool, args);
let resolvedArchive = null;
let parentDir = null;
let ancestorModes = [];
let archiveSha256 = null;

if (archiveArg) {
  try {
    resolvedArchive = realpathSync(archiveArg);
  } catch {
    resolvedArchive = resolve(archiveArg);
  }
  parentDir = dirname(resolvedArchive);
  let cursor = parentDir;
  while (isStrictlyInside(resolvedTmpDir, cursor)) {
    try {
      ancestorModes.push({
        dir: cursor,
        mode: statSync(cursor).mode & 0o777,
      });
    } catch {
      break;
    }
    const next = dirname(cursor);
    if (next === cursor) break;
    cursor = next;
  }
  try {
    archiveSha256 = createHash("sha256").update(readFileSync(resolvedArchive)).digest("hex");
  } catch {
    archiveSha256 = null;
  }
}

appendFileSync(
  logFile,
  JSON.stringify({
    tool,
    argv: args,
    archiveArg,
    resolvedArchive,
    parentDir,
    ancestorModes,
    archiveSha256,
  }) + "\\n",
);

if (destroyReleaseDir) {
  for (const name of readdirSync(destroyReleaseDir)) {
    if (name.endsWith(".tar.gz") || name.endsWith(".zip")) {
      const targetPath = join(destroyReleaseDir, name);
      writeFileSync(targetPath, "corrupted-after-staging");
      unlinkSync(targetPath);
    }
  }
}

const result = spawnSync(realBin, args, { stdio: "inherit" });
if (result.error) {
  throw result.error;
}
process.exit(result.status ?? 1);
`;

  const installWrapper = (tool, realBin) => {
    const shimScriptPath = join(binDir, `${tool}-shim.mjs`);
    const wrapperPath = join(binDir, tool);
    writeFileSync(shimScriptPath, makeShimScript(tool, realBin), { mode: 0o644 });
    writeFileSync(
      wrapperPath,
      `#!/bin/sh\nexec ${shellSingleQuote(process.execPath)} ${shellSingleQuote(shimScriptPath)} "$@"\n`,
      { mode: 0o755 },
    );
    chmodSync(wrapperPath, 0o755);
  };

  installWrapper("tar", REAL_TAR);
  installWrapper("unzip", REAL_UNZIP);

  const env = {
    ...process.env,
    PATH: `${binDir}${delimiter}${process.env.PATH ?? ""}`,
  };

  function readInvocations() {
    if (!existsSync(logFile)) return [];
    return readFileSync(logFile, "utf8")
      .split(/\r?\n/)
      .filter(Boolean)
      .map((line) => JSON.parse(line));
  }

  return { binDir, env, readInvocations };
}

function runPackager(scriptPath, tag, releaseDir, outputDir, env = process.env) {
  return spawnSync(process.execPath, [scriptPath, tag, releaseDir, outputDir], {
    env,
    encoding: "utf8",
  });
}

function listTgzFiles(outputDir) {
  if (!existsSync(outputDir)) return [];
  return readdirSync(outputDir)
    .filter((name) => name.endsWith(".tgz"))
    .sort();
}

function listArchiveMembers(tgzPath) {
  return execFileSync(REAL_TAR, ["-tzf", tgzPath], { encoding: "utf8" })
    .split(/\r?\n/)
    .filter(Boolean)
    .sort();
}

function readArchiveEntry(tgzPath, entryPath) {
  return execFileSync(REAL_TAR, ["-xOzf", tgzPath, `package/${entryPath}`], {
    encoding: "utf8",
  });
}

function assertPackedPackagesValid(outputDir, version, assets, extractDir) {
  const expectedTgz = RELEASE_TARGETS.map(
    ({ os, cpu }) => `doctormozg-orno-${os}-${cpu}-${version}.tgz`,
  ).sort();
  assert.deepEqual(listTgzFiles(outputDir), expectedTgz);

  for (const entry of RELEASE_TARGETS) {
    const { os, cpu, binary, target, packageName } = entry;
    const tgzPath = join(outputDir, `doctormozg-orno-${os}-${cpu}-${version}.tgz`);

    assert.deepEqual(
      listArchiveMembers(tgzPath),
      [
        "package/LICENSE",
        "package/README.md",
        `package/${binary}`,
        "package/package.json",
      ].sort(),
    );

    const manifest = JSON.parse(readArchiveEntry(tgzPath, "package.json"));
    assert.equal(manifest.name, packageName);
    assert.equal(manifest.version, version);
    assert.equal(manifest.description, `Orno executable for ${os} ${cpu}`);
    assert.equal(manifest.license, "AGPL-3.0-only");
    assert.deepEqual(manifest.repository, {
      type: "git",
      url: "git+https://github.com/DoctorMozg/orno.git",
    });
    assert.deepEqual(manifest.os, [os]);
    assert.deepEqual(manifest.cpu, [cpu]);
    assert.equal(manifest.libc, undefined);
    assert.deepEqual(manifest.files, [binary]);
    assert.deepEqual(manifest.publishConfig, { access: "public" });

    assert.match(readArchiveEntry(tgzPath, "LICENSE"), /GNU AFFERO GENERAL PUBLIC LICENSE/);
    const readme = readArchiveEntry(tgzPath, "README.md");
    assert.ok(
      readme.startsWith(`# ${packageName}\n`),
      `expected README.md to start with "# ${packageName}\\n"`,
    );
    assert.match(readme, /npm install @doctormozg\/orno/);
    assert.equal(readArchiveEntry(tgzPath, binary), assets.get(target).payload);
  }

  if (process.platform !== "win32") {
    for (const entry of RELEASE_TARGETS) {
      if (entry.os === "win32") continue;
      const tgzPath = join(
        outputDir,
        `doctormozg-orno-${entry.os}-${entry.cpu}-${version}.tgz`,
      );
      const targetExtractDir = join(extractDir, `${entry.os}-${entry.cpu}`);
      mkdirSync(targetExtractDir, { recursive: true });
      execFileSync(REAL_TAR, ["-xzf", tgzPath, "-C", targetExtractDir, `package/${entry.binary}`]);
      const unpackedBinary = join(targetExtractDir, "package", entry.binary);
      assert.notEqual(
        statSync(unpackedBinary).mode & 0o111,
        0,
        `${entry.packageName} binary must be executable`,
      );
      if (HOST_TARGET && entry.target === HOST_TARGET.target) {
        assert.equal(
          execFileSync(unpackedBinary, ["--version"], { encoding: "utf8" }),
          `orno ${version}\n`,
        );
      }
    }
  }
}

function assertRejectedBeforeExtraction(result, probe, outputDir) {
  assert.equal(result.error, undefined);
  assert.equal(result.signal, null);
  assert.notEqual(
    result.status,
    0,
    `expected non-zero exit status, got 0\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
  );
  assert.ok(
    `${result.stderr}${result.stdout}`.trim().length > 0,
    "expected an informative error message on failure",
  );
  assert.deepEqual(
    probe.readInvocations(),
    [],
    "tar/unzip must never be invoked when validation fails",
  );
  assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
}

// ---------------------------------------------------------------------------
// 1. Happy path preservation (real repo + cross-host + metadata + archive safety)
// ---------------------------------------------------------------------------

test("packs real-repo release archives, cross-host payloads, metadata, license, readme, and ignores extra archive members", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-happy-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const version = readRepoVersion();
  const tag = `v${version}`;
  const { releaseDir, assets } = createReleaseAssets(dir, tag, {
    includeExtraArchiveMembers: true,
  });
  const outputDir = join(dir, "packages");

  const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir);
  assert.equal(
    result.status,
    0,
    `expected packaging to succeed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
  );

  assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
});

test("packs prerelease tag with binary-mode sha256 sidecars in a matching repo fixture", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-prerelease-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const version = "2.1.0-rc.1";
  const tag = `v${version}`;
  const { scriptPath } = createTempRepoFixture(dir, {
    cargoVersion: version,
    sdkVersion: version,
  });
  const { releaseDir, assets } = createReleaseAssets(dir, tag, {
    binaryModeSidecar: true,
  });
  const outputDir = join(dir, "packages");

  const result = runPackager(scriptPath, tag, releaseDir, outputDir);
  assert.equal(
    result.status,
    0,
    `expected prerelease packaging to succeed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
  );

  assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
});

// ---------------------------------------------------------------------------
// 2. Missing, malformed, or mismatched SHA-256 sidecar fails BEFORE extraction
// ---------------------------------------------------------------------------

test("rejects missing sha256 sidecar before invoking tar or unzip", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-missing-sha-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = `v${readRepoVersion()}`;
  const { releaseDir } = createReleaseAssets(dir, tag, {
    // Omit a later target's sidecar to prove all targets are verified before any extraction.
    sidecarOverrides: { "x86_64-pc-windows-msvc": null },
  });
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir);

  const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
  assertRejectedBeforeExtraction(result, probe, outputDir);
});

test("rejects archive-extension sha256 sidecar filename (.tar.gz.sha256) before extraction", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-ext-sha-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = `v${readRepoVersion()}`;
  const { releaseDir } = createReleaseAssets(dir, tag, {
    sidecarOverrides: {
      "aarch64-unknown-linux-musl": ({ archiveName, defaultSidecarContent }) => ({
        name: `${archiveName}.sha256`,
        content: defaultSidecarContent,
      }),
    },
  });
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir);

  const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
  assertRejectedBeforeExtraction(result, probe, outputDir);
});

test("rejects empty or whitespace-only sha256 sidecar before extraction", (t) => {
  const tag = `v${readRepoVersion()}`;
  const blankSidecars = [
    ["empty", ""],
    ["whitespace-only", "   \n"],
  ];

  for (const [label, content] of blankSidecars) {
    const dir = mkdtempSync(join(tmpdir(), `orno-npm-blank-sha-${label}-`));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const { releaseDir } = createReleaseAssets(dir, tag, {
      sidecarOverrides: {
        "aarch64-apple-darwin": content,
      },
    });
    const outputDir = join(dir, "packages");
    const probe = createExtractorProbe(dir);

    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
    assertRejectedBeforeExtraction(result, probe, outputDir);
  }
});

test("rejects malformed sha256 hex digest before extraction", (t) => {
  const tag = `v${readRepoVersion()}`;
  const malformedDigests = [
    ["short-hex", "a".repeat(63)],
    ["non-hex", `${"g".repeat(64)}`],
  ];

  for (const [label, badHex] of malformedDigests) {
    const dir = mkdtempSync(join(tmpdir(), `orno-npm-badhex-${label}-`));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const { releaseDir } = createReleaseAssets(dir, tag, {
      sidecarOverrides: {
        "aarch64-apple-darwin": ({ archiveName }) => ({
          content: `${badHex}  ${archiveName}\n`,
        }),
      },
    });
    const outputDir = join(dir, "packages");
    const probe = createExtractorProbe(dir);

    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
    assertRejectedBeforeExtraction(result, probe, outputDir);
  }
});

test("rejects digest-only sha256 sidecar missing archive basename before extraction", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-digest-only-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = `v${readRepoVersion()}`;
  const { releaseDir } = createReleaseAssets(dir, tag, {
    sidecarOverrides: {
      "aarch64-apple-darwin": ({ digest }) => ({
        content: `${digest}\n`,
      }),
    },
  });
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir);

  const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
  assertRejectedBeforeExtraction(result, probe, outputDir);
});

test("rejects sha256 sidecar with wrong archive basename before extraction", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-wrong-name-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = `v${readRepoVersion()}`;
  const { releaseDir } = createReleaseAssets(dir, tag, {
    sidecarOverrides: {
      "x86_64-unknown-linux-musl": ({ digest }) => ({
        content: `${digest}  orno-${tag}-aarch64-apple-darwin.tar.gz\n`,
      }),
    },
  });
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir);

  const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
  assertRejectedBeforeExtraction(result, probe, outputDir);
});

test("rejects sha256 sidecar with path-traversal archive filename before extraction", (t) => {
  const tag = `v${readRepoVersion()}`;
  const badPrefixes = [
    ["parent-traversal", "../"],
    ["dot-slash", "./"],
  ];

  for (const [label, prefix] of badPrefixes) {
    const dir = mkdtempSync(join(tmpdir(), `orno-npm-traversal-${label}-`));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const { releaseDir } = createReleaseAssets(dir, tag, {
      sidecarOverrides: {
        "aarch64-unknown-linux-musl": ({ digest, archiveName }) => ({
          content: `${digest}  ${prefix}${archiveName}\n`,
        }),
      },
    });
    const outputDir = join(dir, "packages");
    const probe = createExtractorProbe(dir);

    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
    assertRejectedBeforeExtraction(result, probe, outputDir);
  }
});

test("rejects sha256 sidecar with extra or conflicting lines before extraction", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-extra-lines-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = `v${readRepoVersion()}`;
  const { releaseDir } = createReleaseAssets(dir, tag, {
    sidecarOverrides: {
      "aarch64-apple-darwin": ({ digest, archiveName, defaultSidecarContent }) => ({
        content: `${defaultSidecarContent}${flipFirstHexNibble(digest)}  ${archiveName}\n`,
      }),
    },
  });
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir);

  const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
  assertRejectedBeforeExtraction(result, probe, outputDir);
});

test("rejects mismatched sha256 digest before invoking tar or unzip", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-mismatch-sha-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = `v${readRepoVersion()}`;
  const { releaseDir } = createReleaseAssets(dir, tag, {
    // Mismatch a later target's digest to prove no earlier target is extracted first.
    sidecarOverrides: {
      "aarch64-apple-darwin": ({ digest, archiveName }) => ({
        content: `${flipFirstHexNibble(digest)}  ${archiveName}\n`,
      }),
    },
  });
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir);

  const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
  assertRejectedBeforeExtraction(result, probe, outputDir);
});

// ---------------------------------------------------------------------------
// 3. Tag / package manifest skew fails BEFORE packaging
// ---------------------------------------------------------------------------

test("rejects skewed release tag against real repository manifests before extraction", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-real-skew-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const repoVersion = readRepoVersion();
  const skewedTag = repoVersion === "9.9.9" ? "v8.8.8" : "v9.9.9";
  const { releaseDir } = createReleaseAssets(dir, skewedTag);
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir);

  const result = runPackager(REAL_SCRIPT, skewedTag, releaseDir, outputDir, probe.env);
  assertRejectedBeforeExtraction(result, probe, outputDir);
});

test("rejects Cargo.toml workspace version skew before extraction", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-cargo-skew-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = "v4.2.0";
  const { scriptPath } = createTempRepoFixture(dir, {
    cargoVersion: "4.1.0",
    sdkVersion: "4.2.0",
  });
  const { releaseDir } = createReleaseAssets(dir, tag);
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir);

  const result = runPackager(scriptPath, tag, releaseDir, outputDir, probe.env);
  assertRejectedBeforeExtraction(result, probe, outputDir);
});

test("rejects npm/orno/package.json version skew before extraction", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-sdk-skew-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = "v4.2.0";
  const { scriptPath } = createTempRepoFixture(dir, {
    cargoVersion: "4.2.0",
    sdkVersion: "4.1.0",
    optionalDependencies: defaultOptionalDependencies("4.2.0"),
  });
  const { releaseDir } = createReleaseAssets(dir, tag);
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir);

  const result = runPackager(scriptPath, tag, releaseDir, outputDir, probe.env);
  assertRejectedBeforeExtraction(result, probe, outputDir);
});

test("rejects npm/orno/package.json optionalDependencies platform version skew before extraction", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-optdep-ver-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = "v4.2.0";
  const { scriptPath } = createTempRepoFixture(dir, {
    cargoVersion: "4.2.0",
    sdkVersion: "4.2.0",
    optionalDependencies: {
      ...defaultOptionalDependencies("4.2.0"),
      "@doctormozg/orno-win32-x64": "4.1.0",
    },
  });
  const { releaseDir } = createReleaseAssets(dir, tag);
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir);

  const result = runPackager(scriptPath, tag, releaseDir, outputDir, probe.env);
  assertRejectedBeforeExtraction(result, probe, outputDir);
});

test("rejects npm/orno/package.json optionalDependencies missing a required platform package before extraction", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-optdep-missing-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = "v4.2.0";
  const optionalDependencies = defaultOptionalDependencies("4.2.0");
  delete optionalDependencies["@doctormozg/orno-darwin-arm64"];

  const { scriptPath } = createTempRepoFixture(dir, {
    cargoVersion: "4.2.0",
    sdkVersion: "4.2.0",
    optionalDependencies,
  });
  const { releaseDir } = createReleaseAssets(dir, tag);
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir);

  const result = runPackager(scriptPath, tag, releaseDir, outputDir, probe.env);
  assertRejectedBeforeExtraction(result, probe, outputDir);
});

test("rejects npm/orno/package.json optionalDependencies with an unexpected extra package before extraction", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-optdep-extra-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = "v4.2.0";
  const { scriptPath } = createTempRepoFixture(dir, {
    cargoVersion: "4.2.0",
    sdkVersion: "4.2.0",
    optionalDependencies: {
      ...defaultOptionalDependencies("4.2.0"),
      "@doctormozg/orno-freebsd-x64": "4.2.0",
    },
  });
  const { releaseDir } = createReleaseAssets(dir, tag);
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir);

  const result = runPackager(scriptPath, tag, releaseDir, outputDir, probe.env);
  assertRejectedBeforeExtraction(result, probe, outputDir);
});

// ---------------------------------------------------------------------------
// 4. Single-copy staging into private temp dir & never reopening external archive
// ---------------------------------------------------------------------------

test("stages archives once into a private 0o700 temp dir and never reopens external archives", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-staging-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const version = readRepoVersion();
  const tag = `v${version}`;
  const { releaseDir, assets } = createReleaseAssets(dir, tag);
  const outputDir = join(dir, "packages");
  const probe = createExtractorProbe(dir, { destroyReleaseDir: releaseDir });

  const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
  assert.equal(
    result.status,
    0,
    `expected packaging to succeed from staged copies after external archives are removed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
  );

  const invocations = probe.readInvocations();
  assert.equal(invocations.length, RELEASE_TARGETS.length);
  assert.equal(invocations.filter((call) => call.tool === "tar").length, 3);
  assert.equal(invocations.filter((call) => call.tool === "unzip").length, 1);

  const resolvedReleaseDir = realpathSync(releaseDir);
  const expectedDigests = new Set([...assets.values()].map((asset) => asset.digest));
  const seenDigests = new Set();

  for (const call of invocations) {
    assert.ok(call.resolvedArchive, `expected archive argument in ${call.tool} invocation`);
    const rel = relative(resolvedReleaseDir, call.resolvedArchive);
    assert.ok(
      rel === ".." || rel.startsWith(`..${sep}`) || isAbsolute(rel),
      `extractor received external archive inside releaseDir: ${call.resolvedArchive}`,
    );
    const privateStagingDir = call.ancestorModes.find((entry) => entry.mode === 0o700);
    assert.ok(
      privateStagingDir,
      `expected an enclosing staging directory strictly beneath tmpdir() with mode 0o700 for ${call.resolvedArchive}, got ${JSON.stringify(call.ancestorModes.map((entry) => ({ dir: entry.dir, mode: `0o${entry.mode.toString(8)}` })))}`,
    );
    assert.ok(
      !existsSync(call.parentDir),
      `expected staging directory ${call.parentDir} to be removed after packaging`,
    );
    assert.ok(
      !existsSync(privateStagingDir.dir),
      `expected private staging root ${privateStagingDir.dir} to be removed after packaging`,
    );
    assert.ok(
      expectedDigests.has(call.archiveSha256),
      `staged archive digest ${call.archiveSha256} did not match any verified release archive`,
    );
    seenDigests.add(call.archiveSha256);
  }
  assert.equal(seenDigests.size, RELEASE_TARGETS.length);

  // Confirm the probe really destroyed all external archives in releaseDir.
  const remainingExternalArchives = readdirSync(releaseDir).filter(
    (name) => name.endsWith(".tar.gz") || name.endsWith(".zip"),
  );
  assert.deepEqual(remainingExternalArchives, []);

  assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
});

// ---------------------------------------------------------------------------
// 5. Wrong host binary --version fails before packing
// ---------------------------------------------------------------------------

test("rejects host binary reporting wrong --version output before packing", (t) => {
  assert.ok(HOST_TARGET, `unsupported test host ${process.platform}/${process.arch}`);
  const repoVersion = readRepoVersion();
  const tag = `v${repoVersion}`;
  const wrongVersions = [
    ["wrong-version", repoVersion === "0.0.0" ? "9.9.9" : "0.0.0"],
    ["suffix-near-match", `${repoVersion}-dirty`],
  ];

  for (const [label, reportedVersion] of wrongVersions) {
    const dir = mkdtempSync(join(tmpdir(), `orno-npm-wrong-ver-${label}-`));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const { releaseDir } = createReleaseAssets(dir, tag, {
      hostPayload: hostBinaryScript(reportedVersion),
    });
    const outputDir = join(dir, "packages");

    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir);
    assert.equal(result.error, undefined);
    assert.equal(result.signal, null);
    assert.notEqual(
      result.status,
      0,
      `expected non-zero exit when host binary reports "${reportedVersion}":\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
    );
    assert.ok(
      `${result.stderr}${result.stdout}`.trim().length > 0,
      `expected an informative error message when host binary reports "${reportedVersion}"`,
    );
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
  }
});

test("rejects host binary exiting non-zero on --version before packing", (t) => {
  assert.ok(HOST_TARGET, `unsupported test host ${process.platform}/${process.arch}`);
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-fail-ver-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = `v${readRepoVersion()}`;
  const { releaseDir } = createReleaseAssets(dir, tag, {
    hostPayload: hostBinaryScript("ignored", 1),
  });
  const outputDir = join(dir, "packages");

  const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir);
  assert.equal(result.error, undefined);
  assert.equal(result.signal, null);
  assert.notEqual(
    result.status,
    0,
    `expected non-zero exit when host binary fails --version:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
  );
  assert.ok(
    `${result.stderr}${result.stdout}`.trim().length > 0,
    "expected an informative error message when host binary fails --version",
  );
  assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
});
