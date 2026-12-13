import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  accessSync,
  chmodSync,
  closeSync,
  constants,
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
  writeSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { basename, delimiter, dirname, isAbsolute, join, relative, sep } from "node:path";
import { test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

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

const IS_WIN32 = process.platform === "win32";
const POSIX_SKIP = IS_WIN32 ? "POSIX-only test stubs (#!/bin/sh, tar/zip/unzip)" : false;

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

const REAL_TAR = IS_WIN32 ? null : findExecutableInPath("tar");
const REAL_UNZIP = IS_WIN32 ? null : findExecutableInPath("unzip");
const REAL_ZIP = IS_WIN32 ? null : findExecutableInPath("zip");

function readRepoVersion() {
  const sdkManifest = JSON.parse(readFileSync(REAL_SDK_MANIFEST, "utf8"));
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

function deterministicIncompressibleBuffer(byteLength) {
  const chunks = [];
  let total = 0;
  let block = createHash("sha256").update("orno-multi-chunk-seed").digest();
  while (total < byteLength) {
    block = createHash("sha256").update(block).digest();
    chunks.push(block);
    total += block.length;
  }
  return Buffer.concat(chunks, byteLength);
}

function createReleaseAssets(baseDir, tag, options = {}) {
  const version = tag.slice(1);
  const {
    binaryModeSidecar = false,
    includeExtraArchiveMembers = false,
    hostPayload,
    payloadOverrides = {},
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

    const payloadOverride = Object.hasOwn(payloadOverrides, entry.target)
      ? payloadOverrides[entry.target]
      : undefined;
    const isSymlinkPayload =
      payloadOverride !== null &&
      typeof payloadOverride === "object" &&
      !Buffer.isBuffer(payloadOverride) &&
      typeof payloadOverride.symlinkTarget === "string";
    const payload =
      payloadOverride !== undefined && !isSymlinkPayload
        ? payloadOverride
        : defaultPayloadForTarget(entry, version, hostPayload);
    const isHost = Boolean(HOST_TARGET && entry.target === HOST_TARGET.target);
    if (isSymlinkPayload) {
      writeFileSync(join(targetBuildDir, payloadOverride.symlinkTarget), "symlink-decoy-target\n", {
        mode: 0o644,
      });
      symlinkSync(payloadOverride.symlinkTarget, join(targetBuildDir, entry.binary));
    } else {
      writeFileSync(join(targetBuildDir, entry.binary), payload, {
        mode: isHost ? 0o755 : 0o644,
      });
    }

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
    cargoTomlContent = null,
    copyScript = true,
    licenseContent = null,
  } = options;

  const repoDir = join(baseDir, "repo-fixture");
  const npmDir = join(repoDir, "npm");
  const sdkDir = join(npmDir, "orno");
  mkdirSync(sdkDir, { recursive: true });

  writeFileSync(
    join(repoDir, "Cargo.toml"),
    cargoTomlContent ??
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

  if (licenseContent !== null) {
    writeFileSync(join(repoDir, "LICENSE"), licenseContent);
  } else {
    copyFileSync(REAL_LICENSE, join(repoDir, "LICENSE"));
  }

  const scriptPath = copyScript ? join(npmDir, "package-binaries.mjs") : null;
  if (scriptPath) {
    copyFileSync(REAL_SCRIPT, scriptPath);
  }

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

async function runHostEnvProbe() {
  const { appendFileSync, readFileSync, realpathSync, statSync } = await import("node:fs");
  const { dirname } = await import("node:path");
  const [reportFile, version, executablePath, ...args] = process.argv.slice(2);
  const stageDir = realpathSync(dirname(executablePath));
  const entry = {
    args,
    env: process.env,
    cwd: realpathSync(process.cwd()),
    stageDir,
    stageMode: statSync(stageDir).mode & 0o777,
    stdin: readFileSync(0, "utf8"),
  };
  appendFileSync(reportFile, `${JSON.stringify(entry)}\n`);
  process.stdout.write(`orno ${version}\n`);
}

async function runExtractorProbeShim() {
  const { spawnSync } = await import("node:child_process");
  const { createHash } = await import("node:crypto");
  const {
    appendFileSync,
    readdirSync,
    readFileSync,
    realpathSync,
    statSync,
    unlinkSync,
    writeFileSync,
  } = await import("node:fs");
  const { tmpdir } = await import("node:os");
  const { dirname, isAbsolute, join, relative, resolve, sep } = await import("node:path");

  const tool = process.env.ORNO_PROBE_TOOL;
  const realBin = process.env.ORNO_PROBE_REAL_BIN;
  const logFile = process.env.ORNO_PROBE_LOG_FILE;
  const destroyReleaseDir = process.env.ORNO_PROBE_DESTROY_DIR || null;
  const stageRoot = process.env.ORNO_PROBE_STAGE_ROOT || tmpdir();
  const args = process.argv.slice(2);

  let resolvedStageRoot;
  try {
    resolvedStageRoot = realpathSync(stageRoot);
  } catch {
    resolvedStageRoot = resolve(stageRoot);
  }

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
    while (isStrictlyInside(resolvedStageRoot, cursor)) {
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
    `${JSON.stringify({
      tool,
      argv: args,
      archiveArg,
      resolvedArchive,
      parentDir,
      ancestorModes,
      archiveSha256,
    })}\n`,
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
}

function createExtractorProbe(baseDir, options = {}) {
  const { destroyReleaseDir = null, stageRoot = null } = options;
  const binDir = join(baseDir, "probe-bin");
  const logFile = join(baseDir, "extractor-invocations.jsonl");
  mkdirSync(binDir, { recursive: true });

  const shimScriptPath = join(binDir, "extractor-probe-shim.mjs");
  writeFileSync(
    shimScriptPath,
    `${runExtractorProbeShim.toString()}\nawait runExtractorProbeShim();\n`,
    { mode: 0o644 },
  );

  const installWrapper = (tool, realBin) => {
    const wrapperPath = join(binDir, tool);
    writeFileSync(
      wrapperPath,
      [
        "#!/bin/sh",
        `ORNO_PROBE_TOOL=${shellSingleQuote(tool)} \\`,
        `ORNO_PROBE_REAL_BIN=${shellSingleQuote(realBin)} \\`,
        `ORNO_PROBE_LOG_FILE=${shellSingleQuote(logFile)} \\`,
        `ORNO_PROBE_DESTROY_DIR=${shellSingleQuote(destroyReleaseDir ?? "")} \\`,
        `ORNO_PROBE_STAGE_ROOT=${shellSingleQuote(stageRoot ?? "")} \\`,
        `exec ${shellSingleQuote(process.execPath)} ${shellSingleQuote(shimScriptPath)} "$@"`,
        "",
      ].join("\n"),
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

function runPackager(scriptPath, tag, releaseDir, outputDir, env = process.env, options = {}) {
  return spawnSync(process.execPath, [scriptPath, tag, releaseDir, outputDir], {
    env,
    encoding: "utf8",
    ...options,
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

function readArchiveEntryBuffer(tgzPath, entryPath) {
  return execFileSync(REAL_TAR, ["-xOzf", tgzPath, `package/${entryPath}`], {
    maxBuffer: 16 * 1024 * 1024,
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
    const expectedPayload = assets.get(target).payload;
    if (Buffer.isBuffer(expectedPayload)) {
      assert.ok(
        readArchiveEntryBuffer(tgzPath, binary).equals(expectedPayload),
        `${packageName} binary payload mismatch`,
      );
    } else {
      assert.equal(readArchiveEntry(tgzPath, binary), expectedPayload);
    }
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

test(
  "packs real-repo release archives, cross-host payloads, metadata, license, readme, and ignores extra archive members",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "packs prerelease tag with binary-mode sha256 sidecars in a matching repo fixture",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects missing sha256 sidecar before invoking tar or unzip",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects archive-extension sha256 sidecar filename (.tar.gz.sha256) before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects empty or whitespace-only sha256 sidecar before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects malformed sha256 hex digest before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects digest-only sha256 sidecar missing archive basename before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects sha256 sidecar with wrong archive basename before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects sha256 sidecar with path-traversal archive filename before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects sha256 sidecar with extra or conflicting lines before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects mismatched sha256 digest before invoking tar or unzip",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects skewed release tag against real repository manifests before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects Cargo.toml workspace version skew before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects npm/orno/package.json version skew before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects npm/orno/package.json optionalDependencies platform version skew before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects npm/orno/package.json optionalDependencies missing a required platform package before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects npm/orno/package.json optionalDependencies with an unexpected extra package before extraction",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "stages archives once into a private 0o700 temp dir and never reopens external archives",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects host binary reporting wrong --version output before packing",
  { skip: POSIX_SKIP },
  (t) => {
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

test(
  "rejects host binary exiting non-zero on --version before packing",
  { skip: POSIX_SKIP },
  (t) => {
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

// ---------------------------------------------------------------------------
// 6. Host binary isolation, timeout, and error diagnostics
// ---------------------------------------------------------------------------

test(
  "verifyHostBinaryVersion scrubs secret env vars, closes stdin, and runs in binary 0o700 stage dir",
  { skip: POSIX_SKIP },
  (t) => {
    assert.ok(HOST_TARGET, `unsupported test host ${process.platform}/${process.arch}`);
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-host-iso-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const reportFile = join(dir, "host-probe.jsonl");
    const probeScriptPath = join(dir, "host-env-probe.mjs");
    writeFileSync(
      probeScriptPath,
      `${runHostEnvProbe.toString()}\nawait runHostEnvProbe();\n`,
      { mode: 0o644 },
    );
    const hostPayload = [
      "#!/bin/sh",
      `exec ${shellSingleQuote(process.execPath)} ${shellSingleQuote(probeScriptPath)} ${shellSingleQuote(reportFile)} ${shellSingleQuote(version)} "$0" "$@"`,
      "",
    ].join("\n");

    const { releaseDir, assets } = createReleaseAssets(dir, tag, { hostPayload });
    const outputDir = join(dir, "packages");
    const callerCwd = realpathSync(dir);
    const envWithSecrets = {
      ...process.env,
      GH_TOKEN: "ghp_test_secret_token",
      GITHUB_TOKEN: "ghs_test_secret_token",
      NPM_TOKEN: "npm_test_secret_token",
      NODE_AUTH_TOKEN: "node_auth_test_secret",
      ORNO_TEST_SECRET_CANARY: "canary_secret_value",
    };

    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, envWithSecrets, {
      cwd: callerCwd,
      input: "secret-caller-stdin-payload\n",
    });
    assert.equal(
      result.status,
      0,
      `expected packaging with isolated host probe to succeed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
    );

    const probeLines = readFileSync(reportFile, "utf8")
      .split(/\r?\n/)
      .filter(Boolean)
      .map((line) => JSON.parse(line));
    assert.ok(probeLines.length >= 1, "expected host binary --version invocation to be recorded");
    const [hostCall] = probeLines;

    assert.deepEqual(hostCall.args, ["--version"]);
    for (const secretKey of [
      "GH_TOKEN",
      "GITHUB_TOKEN",
      "NPM_TOKEN",
      "NODE_AUTH_TOKEN",
      "ORNO_TEST_SECRET_CANARY",
    ]) {
      assert.equal(
        Object.hasOwn(hostCall.env, secretKey),
        false,
        `secret environment variable ${secretKey} leaked to host binary`,
      );
    }
    assert.equal(hostCall.stdin, "", "stdin passed to host binary must be closed/EOF");
    assert.equal(
      hostCall.cwd,
      hostCall.stageDir,
      "host binary cwd must equal its private staging directory",
    );
    assert.notEqual(hostCall.cwd, callerCwd, "host binary cwd must not inherit caller cwd");
    assert.equal(hostCall.stageMode, 0o700, "host binary stage directory must be mode 0o700");

    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

test(
  "packageBinaries enforces hostVersionTimeoutMs and leaves outputDir empty on timeout",
  { skip: POSIX_SKIP },
  async (t) => {
    assert.ok(HOST_TARGET, `unsupported test host ${process.platform}/${process.arch}`);
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-timeout-opt-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir } = createReleaseAssets(dir, tag, {
      hostPayload: "#!/bin/sh\nexec sleep 5\n",
    });
    const outputDir = join(dir, "packages");

    const mod = await import("./package-binaries.mjs");
    const startMs = Date.now();
    await assert.rejects(
      async () =>
        await mod.packageBinaries({
          tag,
          releaseDir,
          outputDir,
          hostVersionTimeoutMs: 200,
        }),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(
          error.message.includes(HOST_TARGET.binary),
          `expected timeout error to name executable, got: ${error.message}`,
        );
        assert.match(error.message, /200\s*(?:ms|milliseconds?)/i);
        assert.ok(error.cause instanceof Error, "expected timeout error to preserve cause");
        return true;
      },
    );
    const elapsedMs = Date.now() - startMs;
    assert.ok(elapsedMs < 3_000, `expected 200ms timeout well under 3s, elapsed ${elapsedMs}ms`);
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on timeout");
  },
);

test(
  "verifyHostBinaryVersion defaults timeout to 10_000ms and reports executable, deadline, and cause",
  { skip: POSIX_SKIP },
  async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-default-timeout-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const executable = join(dir, "orno");
    writeFileSync(executable, "#!/bin/sh\nexec sleep 15\n", { mode: 0o755 });
    chmodSync(executable, 0o755);

    const mod = await import("./package-binaries.mjs");
    const startMs = Date.now();
    await assert.rejects(
      async () => await mod.verifyHostBinaryVersion(executable, "1.0.0"),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(
          error.message.includes(executable),
          `expected timeout error to name executable, got: ${error.message}`,
        );
        assert.match(error.message, /10[_,]?000\s*(?:ms|milliseconds?)/i);
        assert.ok(error.cause instanceof Error, "expected timeout error to preserve cause");
        return true;
      },
    );
    const elapsedMs = Date.now() - startMs;
    assert.ok(
      elapsedMs >= 9_000 && elapsedMs < 14_500,
      `expected default 10_000ms timeout around 10s, elapsed ${elapsedMs}ms`,
    );
  },
);

test(
  "verifyHostBinaryVersion non-zero exit error includes executable, captured stderr, and cause",
  { skip: POSIX_SKIP },
  async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-host-stderr-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const executable = join(dir, "orno");
    writeFileSync(
      executable,
      '#!/bin/sh\necho "custom host stderr diagnostic" >&2\nexit 7\n',
      { mode: 0o755 },
    );
    chmodSync(executable, 0o755);

    const mod = await import("./package-binaries.mjs");
    await assert.rejects(
      async () => await mod.verifyHostBinaryVersion(executable, "1.0.0"),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(
          error.message.includes(executable),
          `expected error to name executable, got: ${error.message}`,
        );
        assert.ok(
          error.message.includes("custom host stderr diagnostic"),
          `expected error to include captured stderr, got: ${error.message}`,
        );
        assert.ok(error.cause instanceof Error, "expected error to preserve cause");
        return true;
      },
    );
  },
);

// ---------------------------------------------------------------------------
// 7. Entrypoint guard, exported API, TOML parser, and repoRoot isolation
// ---------------------------------------------------------------------------

test("importing package-binaries.mjs does not execute CLI packaging and exports expected API", async () => {
  const mod = await import("./package-binaries.mjs");

  assert.equal(typeof mod.readCargoWorkspaceVersion, "function");
  assert.equal(typeof mod.parseSha256Sidecar, "function");
  assert.equal(typeof mod.verifyRepoManifests, "function");
  assert.equal(typeof mod.verifyHostBinaryVersion, "function");
  assert.equal(typeof mod.packageBinaries, "function");
  assert.deepEqual(
    mod.releaseTargets,
    RELEASE_TARGETS.map(({ target, os, cpu }) => ({ target, os, cpu })),
  );

  // Also verify entrypoint guard when process.argv[1] is absent, and when argv.slice(2)
  // contains CLI-like arguments while process.argv[1] does not match package-binaries.mjs.
  const scriptUrl = pathToFileURL(REAL_SCRIPT).href;
  const noArgv1 = spawnSync(
    process.execPath,
    [
      "--input-type=module",
      "-e",
      `await import(${JSON.stringify(scriptUrl)}); console.log("imported-ok");`,
    ],
    { encoding: "utf8" },
  );
  assert.equal(
    noArgv1.status,
    0,
    `expected importing module with missing process.argv[1] to succeed:\nstdout: ${noArgv1.stdout}\nstderr: ${noArgv1.stderr}`,
  );
  assert.equal(noArgv1.stdout.trim(), "imported-ok");

  const withCliArgs = spawnSync(
    process.execPath,
    [
      "--input-type=module",
      "-e",
      `await import(${JSON.stringify(scriptUrl)}); console.log("imported-ok");`,
      "nonexistent-entrypoint-arg",
      "v9.9.9",
      "nonexistent-release-dir",
      "nonexistent-output-dir",
    ],
    { encoding: "utf8" },
  );
  assert.equal(
    withCliArgs.status,
    0,
    `expected importing module with CLI-like argv to skip CLI execution:\nstdout: ${withCliArgs.stdout}\nstderr: ${withCliArgs.stderr}`,
  );
  assert.equal(withCliArgs.stdout.trim(), "imported-ok");
});

test(
  "CLI entrypoint guard still executes when invoked through a symlink",
  { skip: POSIX_SKIP },
  (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-symlink-entry-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const linkPath = join(dir, "package-binaries-link.mjs");
    symlinkSync(REAL_SCRIPT, linkPath);

    const result = spawnSync(process.execPath, [linkPath], { encoding: "utf8" });
    assert.notEqual(result.status, 0);
    assert.match(`${result.stderr}${result.stdout}`, /Usage:/);
  },
);

test("readCargoWorkspaceVersion parses real Cargo.toml via string, URL, and Buffer and matches repo version", async () => {
  const mod = await import("./package-binaries.mjs");
  const expected = readRepoVersion();

  assert.equal(mod.readCargoWorkspaceVersion(REAL_CARGO_TOML), expected);
  assert.equal(mod.readCargoWorkspaceVersion(pathToFileURL(REAL_CARGO_TOML)), expected);
  assert.equal(mod.readCargoWorkspaceVersion(Buffer.from(REAL_CARGO_TOML)), expected);
});

test("readCargoWorkspaceVersion supports quoted keys, quoted headers, multiline strings, comments, and multiline arrays", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-valid-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const cases = [
    [
      "double-quoted-table-segments",
      [
        '["workspace"."package"]',
        'version = "1.2.3"',
        "",
      ].join("\n"),
      "1.2.3",
    ],
    [
      "spaced-mixed-quoted-header-and-single-quoted-key",
      [
        "[ workspace . 'package' ]",
        "'version' = '2.4.6-beta.1'",
        "",
      ].join("\n"),
      "2.4.6-beta.1",
    ],
    [
      "double-quoted-key-with-inline-comment",
      [
        '[workspace."package"]',
        '"version" = "3.1.4" # release version',
        "",
      ].join("\n"),
      "3.1.4",
    ],
    [
      "multiline-string-and-array-decoys-before-and-inside-workspace-package",
      [
        "[workspace]",
        "# [workspace.package]",
        'description = """',
        "[workspace.package]",
        'version = "0.0.0"',
        '"""',
        "notes = '''",
        "[workspace.package]",
        "version = '0.0.1'",
        "'''",
        "members = [",
        '  "crates/orno-core", # [workspace.package]',
        '  "[workspace.package]",',
        '  "version = \\"0.0.2\\"",',
        '  ["nested", "[workspace.package]"],',
        "]",
        "",
        '["workspace" . \'package\']',
        "# version = '0.0.3'",
        'summary = """',
        "[other.table]",
        'escaped = \\"quoted\\"',
        'version = "0.0.4"',
        '"""',
        "maintainers = '''",
        "[other.table]",
        "version = '0.0.5'",
        "'''",
        "authors = [",
        '  "Author One", # [other.table]',
        '  "[other.table]",',
        "]",
        'version = "4.5.6" # real version',
        "",
        "[other.table]",
        'version = "9.9.9"',
        "",
      ].join("\n"),
      "4.5.6",
    ],
    [
      "crlf-multiline-decoys-single-line-version-and-following-array-of-tables",
      [
        "[workspace.package]",
        'description = """',
        "[workspace.package]",
        'version = "0.0.0"',
        '"""',
        "notes = '''",
        "[[workspace.package]]",
        "version = '0.0.1'",
        "'''",
        'version = "7.8.9"',
        "[[other]]",
        'version = "9.9.9"',
        "",
      ].join("\r\n"),
      "7.8.9",
    ],
  ];

  for (const [label, toml, expected] of cases) {
    const filePath = join(dir, `${label}.toml`);
    writeFileSync(filePath, toml);
    assert.equal(
      mod.readCargoWorkspaceVersion(filePath),
      expected,
      `failed TOML case ${label}`,
    );
  }
});

test("readCargoWorkspaceVersion rejects array-of-tables, duplicate, missing, and invalid version entries", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-invalid-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const invalidCases = [
    ["array-of-tables", '[[workspace.package]]\nversion = "1.2.3"\n'],
    ["missing-table", '[package]\nversion = "1.2.3"\n'],
    ["missing-version", '[workspace.package]\nedition = "2024"\n'],
    [
      "duplicate-bare-and-quoted-version",
      '[workspace.package]\nversion = "1.0.0"\nedition = "2024"\n"version" = "2.0.0"\n',
    ],
    ["integer-version", "[workspace.package]\nversion = 123\n"],
    ["boolean-version", "[workspace.package]\nversion = true\n"],
    ["array-version", '[workspace.package]\nversion = ["1.2.3"]\n'],
    ["empty-basic-version", '[workspace.package]\nversion = ""\n'],
    ["empty-literal-version", "[workspace.package]\nversion = ''\n"],
    ["empty-multiline-version", '[workspace.package]\nversion = """\n"""\n'],
    [
      "multiline-basic-version-with-leading-newline-and-line-ending-backslash",
      [
        "[workspace.package]",
        'version = """',
        "5.6.\\",
        '   7"""',
        "",
      ].join("\n"),
    ],
    [
      "multiline-literal-version-with-leading-newline",
      [
        "[workspace.package]",
        "version = '''",
        "6.7.8'''",
        "",
      ].join("\n"),
    ],
    [
      "crlf-multiline-basic-version",
      [
        "[workspace.package]",
        'version = """',
        "7.8.\\",
        '  9"""',
        "[[other]]",
        'version = "9.9.9"',
        "",
      ].join("\r\n"),
    ],
    ["unclosed-version-string", '[workspace.package]\nversion = "1.2.3\n'],
    ["trailing-tokens", '[workspace.package]\nversion = "1.2.3" extra\n'],
  ];

  for (const [label, toml] of invalidCases) {
    const filePath = join(dir, `${label}.toml`);
    writeFileSync(filePath, toml);
    assert.throws(
      () => mod.readCargoWorkspaceVersion(filePath),
      Error,
      `expected readCargoWorkspaceVersion to reject ${label}`,
    );
  }
});

test("parseSha256Sidecar and verifyRepoManifests validate formats and repoRoot variants", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const digest = "a".repeat(64);
  const archiveName = "orno-v1.0.0-x86_64-unknown-linux-musl.tar.gz";
  const sidecarName = "orno-v1.0.0-x86_64-unknown-linux-musl.sha256";

  assert.equal(mod.parseSha256Sidecar(`${digest}  ${archiveName}\n`, archiveName, sidecarName), digest);
  assert.equal(mod.parseSha256Sidecar(`${digest} *${archiveName}\n`, archiveName, sidecarName), digest);
  assert.throws(() => mod.parseSha256Sidecar("", archiveName, sidecarName), Error);
  assert.throws(() => mod.parseSha256Sidecar(`${digest}  other.tar.gz\n`, archiveName, sidecarName), Error);
  assert.throws(() => mod.parseSha256Sidecar(`xyz  ${archiveName}\n`, archiveName, sidecarName), Error);

  mod.verifyRepoManifests(readRepoVersion());

  const dir = mkdtempSync(join(tmpdir(), "orno-npm-manifests-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const { repoDir } = createTempRepoFixture(dir, {
    cargoVersion: "7.8.9",
    sdkVersion: "7.8.9",
    copyScript: false,
  });

  mod.verifyRepoManifests("7.8.9", repoDir);
  mod.verifyRepoManifests("7.8.9", pathToFileURL(repoDir));
  assert.throws(() => mod.verifyRepoManifests("7.8.0", repoDir), Error);
});

test(
  "CLI packages repo fixture using quoted Cargo.toml keys and multiline string/array decoys",
  { skip: POSIX_SKIP },
  (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-cli-toml-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = "2.3.4";
    const tag = `v${version}`;
    const { scriptPath } = createTempRepoFixture(dir, {
      cargoVersion: version,
      sdkVersion: version,
      cargoTomlContent: [
        "[workspace]",
        'description = """',
        "[workspace.package]",
        'version = "0.0.0"',
        '"""',
        "members = [",
        '  "[workspace.package]",',
        '  "crates/orno-core",',
        "]",
        "",
        '["workspace" . \'package\']',
        'notes = """',
        "[other.table]",
        'version = "0.0.0"',
        '"""',
        `'version' = "${version}"`,
        "",
        "[other.table]",
        'version = "9.9.9"',
        "",
      ].join("\n"),
    });
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");

    const result = runPackager(scriptPath, tag, releaseDir, outputDir);
    assert.equal(
      result.status,
      0,
      `expected packaging with quoted/multiline Cargo.toml to succeed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
    );

    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

test(
  "packageBinaries resolves Cargo.toml, sdk manifest, and LICENSE from repoRoot without copying script",
  { skip: POSIX_SKIP },
  async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-reporoot-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = "5.4.3";
    const tag = `v${version}`;
    const customLicense = `${readFileSync(REAL_LICENSE, "utf8")}\nFixture-License-Marker: ${version}\n`;
    const { repoDir, scriptPath } = createTempRepoFixture(dir, {
      cargoVersion: version,
      sdkVersion: version,
      copyScript: false,
      licenseContent: customLicense,
    });
    assert.equal(scriptPath, null);
    assert.equal(existsSync(join(repoDir, "npm", "package-binaries.mjs")), false);

    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");

    const mod = await import("./package-binaries.mjs");
    await mod.packageBinaries({
      tag,
      releaseDir,
      outputDir,
      repoRoot: repoDir,
    });

    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
    for (const entry of RELEASE_TARGETS) {
      const tgzPath = join(outputDir, `doctormozg-orno-${entry.os}-${entry.cpu}-${version}.tgz`);
      assert.match(
        readArchiveEntry(tgzPath, "LICENSE"),
        new RegExp(`Fixture-License-Marker: ${version.replace(/\./g, "\\.")}`),
      );
    }

    const urlOutputDir = join(dir, "packages-url");
    await mod.packageBinaries({
      tag,
      releaseDir,
      outputDir: urlOutputDir,
      repoRoot: pathToFileURL(repoDir),
    });
    assertPackedPackagesValid(urlOutputDir, version, assets, join(dir, "extracted-host-url"));
  },
);

// ---------------------------------------------------------------------------
// 8. Atomic temp/packed staging prevents partial .tgz output on failure
// ---------------------------------------------------------------------------

test(
  "leaves outputDir free of partial .tgz packages when 3rd npm pack fails",
  { skip: POSIX_SKIP },
  (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-atomic-pack-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");
    const realNpm = findExecutableInPath("npm");

    const binDir = join(dir, "npm-shim-bin");
    mkdirSync(binDir, { recursive: true });
    const countFile = join(dir, "npm-pack-count.txt");
    const shimNpm = join(binDir, "npm");
    writeFileSync(
      shimNpm,
      [
        "#!/bin/sh",
        "set -eu",
        `count_file=${shellSingleQuote(countFile)}`,
        'count=$(cat "$count_file" 2>/dev/null || printf "0")',
        "count=$((count + 1))",
        'printf "%s" "$count" > "$count_file"',
        'if [ "$count" -eq 3 ]; then',
        '  printf "simulated npm pack failure on target 3\\n" >&2',
        "  exit 1",
        "fi",
        `exec ${shellSingleQuote(realNpm)} "$@"`,
        "",
      ].join("\n"),
      { mode: 0o755 },
    );
    chmodSync(shimNpm, 0o755);

    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, {
      ...process.env,
      PATH: `${binDir}${delimiter}${process.env.PATH ?? ""}`,
    });
    assert.notEqual(result.status, 0, "expected packaging to fail when 3rd npm pack fails");
    assert.match(`${result.stderr}${result.stdout}`, /simulated npm pack failure on target 3/);
    assert.equal(readFileSync(countFile, "utf8").trim(), "3");
    assert.deepEqual(
      listTgzFiles(outputDir),
      [],
      "partial .tgz packages must not leak into outputDir when a later npm pack fails",
    );
  },
);

// ---------------------------------------------------------------------------
// 9. Regular-file checks and multi-chunk SHA-256 hashing
// ---------------------------------------------------------------------------

test(
  "rejects symlinked sha256 sidecar and symlinked archive in releaseDir before extraction",
  { skip: POSIX_SKIP },
  (t) => {
    const tag = `v${readRepoVersion()}`;
    const targetEntry = RELEASE_TARGETS[2]; // aarch64-apple-darwin

    for (const mode of ["symlinked-sidecar", "symlinked-archive"]) {
      const dir = mkdtempSync(join(tmpdir(), `orno-npm-${mode}-`));
      t.after(() => rmSync(dir, { recursive: true, force: true }));

      const { releaseDir, assets } = createReleaseAssets(dir, tag);
      const asset = assets.get(targetEntry.target);
      const externalDir = join(dir, "external-targets");
      mkdirSync(externalDir, { recursive: true });

      if (mode === "symlinked-sidecar") {
        const sidecarPath = join(releaseDir, `${asset.archiveBase}.sha256`);
        const movedSidecar = join(externalDir, `${asset.archiveBase}.sha256`);
        writeFileSync(movedSidecar, readFileSync(sidecarPath));
        rmSync(sidecarPath);
        symlinkSync(movedSidecar, sidecarPath);
      } else {
        const movedArchive = join(externalDir, asset.archiveName);
        copyFileSync(asset.archivePath, movedArchive);
        rmSync(asset.archivePath);
        symlinkSync(movedArchive, asset.archivePath);
      }

      const outputDir = join(dir, "packages");
      const probe = createExtractorProbe(dir);
      const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
      assertRejectedBeforeExtraction(result, probe, outputDir);
    }
  },
);

test(
  "rejects directory-as-sidecar and directory-as-archive in releaseDir before extraction",
  { skip: POSIX_SKIP },
  (t) => {
    const tag = `v${readRepoVersion()}`;
    const targetEntry = RELEASE_TARGETS[2]; // aarch64-apple-darwin

    for (const mode of ["directory-sidecar", "directory-archive"]) {
      const dir = mkdtempSync(join(tmpdir(), `orno-npm-${mode}-`));
      t.after(() => rmSync(dir, { recursive: true, force: true }));

      const { releaseDir, assets } = createReleaseAssets(dir, tag);
      const asset = assets.get(targetEntry.target);

      if (mode === "directory-sidecar") {
        const sidecarPath = join(releaseDir, `${asset.archiveBase}.sha256`);
        rmSync(sidecarPath);
        mkdirSync(sidecarPath);
      } else {
        rmSync(asset.archivePath);
        mkdirSync(asset.archivePath);
      }

      const outputDir = join(dir, "packages");
      const probe = createExtractorProbe(dir);
      const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
      assertRejectedBeforeExtraction(result, probe, outputDir);
    }
  },
);

test(
  "verifies multi-chunk archive (> 150 KiB) on valid digest and rejects single-byte tamper past 64 KiB before extraction",
  { skip: POSIX_SKIP },
  (t) => {
    const nonHostTarget = RELEASE_TARGETS.find(
      (entry) => !HOST_TARGET || entry.target !== HOST_TARGET.target,
    );
    assert.ok(nonHostTarget, "expected at least one non-host target");

    const version = readRepoVersion();
    const tag = `v${version}`;
    const largePayload = deterministicIncompressibleBuffer(200 * 1024);

    // Valid multi-chunk archive (> 150 KiB spanning multiple 64 KiB chunks).
    {
      const dir = mkdtempSync(join(tmpdir(), "orno-npm-multichunk-ok-"));
      t.after(() => rmSync(dir, { recursive: true, force: true }));

      const { releaseDir, assets } = createReleaseAssets(dir, tag, {
        payloadOverrides: { [nonHostTarget.target]: largePayload },
      });
      const archivePath = assets.get(nonHostTarget.target).archivePath;
      assert.ok(
        statSync(archivePath).size > 150 * 1024,
        `expected multi-chunk archive > 150 KiB, got ${statSync(archivePath).size}`,
      );

      const outputDir = join(dir, "packages");
      const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir);
      assert.equal(
        result.status,
        0,
        `expected multi-chunk packaging to succeed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
      );
      assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
    }

    // Tamper 1 byte past 64 KiB (at offset 100 KiB) while preserving sidecar digest.
    {
      const dir = mkdtempSync(join(tmpdir(), "orno-npm-multichunk-tamper-"));
      t.after(() => rmSync(dir, { recursive: true, force: true }));

      const { releaseDir, assets } = createReleaseAssets(dir, tag, {
        payloadOverrides: { [nonHostTarget.target]: largePayload },
      });
      const archivePath = assets.get(nonHostTarget.target).archivePath;
      const bytes = readFileSync(archivePath);
      assert.ok(bytes.length > 150 * 1024);
      bytes[100 * 1024] ^= 0xff;
      writeFileSync(archivePath, bytes);

      const outputDir = join(dir, "packages");
      const probe = createExtractorProbe(dir);
      const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
      assertRejectedBeforeExtraction(result, probe, outputDir);
    }
  },
);

// ---------------------------------------------------------------------------
// 10. Non-empty binary check, unmatched host warning, stageRoot, noexec
// ---------------------------------------------------------------------------

test(
  "rejects archive whose non-host orno binary member is 0 bytes before packing",
  { skip: POSIX_SKIP },
  (t) => {
    const nonHostUnix = RELEASE_TARGETS.find(
      (entry) => entry.binary === "orno" && (!HOST_TARGET || entry.target !== HOST_TARGET.target),
    );
    assert.ok(nonHostUnix, "expected a non-host unix target");

    const dir = mkdtempSync(join(tmpdir(), "orno-npm-empty-bin-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const tag = `v${readRepoVersion()}`;
    const { releaseDir } = createReleaseAssets(dir, tag, {
      payloadOverrides: { [nonHostUnix.target]: "" },
    });
    const outputDir = join(dir, "packages");

    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir);
    assert.notEqual(result.status, 0, "expected 0-byte non-host binary to be rejected");
    const combinedOutput = `${result.stderr}${result.stdout}`;
    assert.match(
      combinedOutput,
      new RegExp(`${nonHostUnix.os}-${nonHostUnix.cpu}|${nonHostUnix.target}`),
      `expected diagnostic naming target, got: ${combinedOutput}`,
    );
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
  },
);

test(
  "rejects archive whose non-host orno binary member is a symlink before packing",
  { skip: POSIX_SKIP },
  (t) => {
    const nonHostUnix = RELEASE_TARGETS.find(
      (entry) => entry.binary === "orno" && (!HOST_TARGET || entry.target !== HOST_TARGET.target),
    );
    assert.ok(nonHostUnix, "expected a non-host unix target");

    const dir = mkdtempSync(join(tmpdir(), "orno-npm-symlink-bin-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const tag = `v${readRepoVersion()}`;
    const { releaseDir } = createReleaseAssets(dir, tag, {
      payloadOverrides: { [nonHostUnix.target]: { symlinkTarget: "decoy-target" } },
    });
    const outputDir = join(dir, "packages");

    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir);
    assert.notEqual(result.status, 0, "expected symlink non-host binary member to be rejected");
    assert.ok(
      `${result.stderr}${result.stdout}`.trim().length > 0,
      "expected diagnostic output when extracted binary is invalid",
    );
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
  },
);

test(
  "packageBinaries warns when no target matches hostPlatform/hostArch and still packs all targets",
  { skip: POSIX_SKIP },
  async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-unmatched-host-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const markerFile = join(dir, "host-version-ran.txt");
    const hostPayload = [
      "#!/bin/sh",
      `printf "ran\\n" >> ${shellSingleQuote(markerFile)}`,
      `if [ "$1" = "--version" ]; then printf 'orno ${version}\\n'; else exit 2; fi`,
      "",
    ].join("\n");

    const { releaseDir, assets } = createReleaseAssets(dir, tag, { hostPayload });
    const outputDir = join(dir, "packages");
    const warnings = [];

    const mod = await import("./package-binaries.mjs");
    await mod.packageBinaries({
      tag,
      releaseDir,
      outputDir,
      hostPlatform: "freebsd",
      hostArch: "x64",
      warn: (message) => warnings.push(String(message)),
    });

    assert.equal(
      existsSync(markerFile),
      false,
      "host --version check must be skipped when no target matches hostPlatform/hostArch",
    );
    assert.ok(
      warnings.some((msg) => /skip/i.test(msg) && /--version/i.test(msg) && msg.includes("freebsd/x64")),
      `expected skip warning naming freebsd/x64 and --version, got: ${JSON.stringify(warnings)}`,
    );
    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

test(
  "routes 0o700 staging strictly beneath ORNO_PACK_STAGE_DIR via CLI and cleans up",
  { skip: POSIX_SKIP },
  (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-cli-stage-dir-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");
    const customStageRoot = join(dir, "custom-cli-stage", "nested");

    const probe = createExtractorProbe(dir, { stageRoot: customStageRoot });
    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, {
      ...probe.env,
      ORNO_PACK_STAGE_DIR: customStageRoot,
    });
    assert.equal(
      result.status,
      0,
      `expected packaging with ORNO_PACK_STAGE_DIR to succeed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
    );

    const invocations = probe.readInvocations();
    assert.equal(invocations.length, RELEASE_TARGETS.length);
    for (const call of invocations) {
      const privateStagingDir = call.ancestorModes.find((entry) => entry.mode === 0o700);
      assert.ok(
        privateStagingDir,
        `expected 0o700 staging dir strictly inside ${customStageRoot}, got ${JSON.stringify(call)}`,
      );
      assert.equal(existsSync(call.parentDir), false, "archive stage dir must be cleaned up");
      assert.equal(existsSync(privateStagingDir.dir), false, "staging root temp dir must be cleaned up");
    }
    assert.deepEqual(readdirSync(customStageRoot), []);
    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

test(
  "packageBinaries routes 0o700 staging strictly beneath stageRoot option (overriding ORNO_PACK_STAGE_DIR) and cleans up",
  { skip: POSIX_SKIP },
  async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-api-stage-dir-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");
    const customStageRoot = join(dir, "custom-api-stage", "nested");
    const decoyEnvStageRoot = join(dir, "decoy-env-stage-dir");

    const probe = createExtractorProbe(dir, { stageRoot: customStageRoot });
    const mod = await import("./package-binaries.mjs");

    const prevPath = process.env.PATH;
    const prevStageEnv = process.env.ORNO_PACK_STAGE_DIR;
    process.env.PATH = probe.env.PATH;
    process.env.ORNO_PACK_STAGE_DIR = decoyEnvStageRoot;
    try {
      await mod.packageBinaries({
        tag,
        releaseDir,
        outputDir,
        stageRoot: customStageRoot,
      });
    } finally {
      process.env.PATH = prevPath;
      if (prevStageEnv === undefined) delete process.env.ORNO_PACK_STAGE_DIR;
      else process.env.ORNO_PACK_STAGE_DIR = prevStageEnv;
    }

    assert.equal(
      existsSync(decoyEnvStageRoot),
      false,
      "stageRoot option must take precedence over ORNO_PACK_STAGE_DIR",
    );
    const invocations = probe.readInvocations();
    assert.equal(invocations.length, RELEASE_TARGETS.length);
    for (const call of invocations) {
      const privateStagingDir = call.ancestorModes.find((entry) => entry.mode === 0o700);
      assert.ok(
        privateStagingDir,
        `expected 0o700 staging dir strictly inside ${customStageRoot}, got ${JSON.stringify(call)}`,
      );
      assert.equal(existsSync(call.parentDir), false, "archive stage dir must be cleaned up");
      assert.equal(existsSync(privateStagingDir.dir), false, "staging root temp dir must be cleaned up");
    }
    assert.deepEqual(readdirSync(customStageRoot), []);
    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

test(
  "verifyHostBinaryVersion reports actionable noexec and ORNO_PACK_STAGE_DIR error on EACCES",
  { skip: POSIX_SKIP },
  async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-noexec-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const executable = join(dir, "orno");
    writeFileSync(executable, "#!/bin/sh\nprintf 'orno 1.0.0\\n'\n", { mode: 0o644 });
    chmodSync(executable, 0o644);

    const mod = await import("./package-binaries.mjs");
    await assert.rejects(
      async () => await mod.verifyHostBinaryVersion(executable, "1.0.0"),
      (error) => {
        assert.ok(error instanceof Error);
        assert.match(error.message, /noexec/i);
        assert.match(error.message, /ORNO_PACK_STAGE_DIR/);
        assert.ok(error.cause instanceof Error, "expected error to preserve cause");
        assert.match(String(error.cause.code), /^EACCES|EPERM$/);
        return true;
      },
    );
  },
);

// ---------------------------------------------------------------------------
// 11. Non-destructive tarball publication with staging and backup rollback
// ---------------------------------------------------------------------------

test("publishPackedTarballs preserves pre-existing tarballs and cleans up staged temps on EXDEV copy failure", async (t) => {
  const mod = await import("./package-binaries.mjs");
  assert.equal(typeof mod.publishPackedTarballs, "function");

  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-exdev-fail-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const packDir = join(dir, "packed");
  const outputDir = join(dir, "output");
  mkdirSync(packDir, { recursive: true });
  mkdirSync(outputDir, { recursive: true });

  const expectedNames = [
    "doctormozg-orno-linux-x64-1.0.0.tgz",
    "doctormozg-orno-linux-arm64-1.0.0.tgz",
    "doctormozg-orno-darwin-arm64-1.0.0.tgz",
    "doctormozg-orno-win32-x64-1.0.0.tgz",
  ];

  const sourcePayloads = [
    Buffer.from("new-tarball-0"),
    deterministicIncompressibleBuffer(150 * 1024),
    deterministicIncompressibleBuffer(150 * 1024),
    Buffer.from("new-tarball-3"),
  ];
  for (let i = 0; i < expectedNames.length; i++) {
    writeFileSync(join(packDir, expectedNames[i]), sourcePayloads[i]);
  }

  const priorBytes = [
    Buffer.from("prior-tarball-0"),
    Buffer.from("prior-tarball-1"),
    Buffer.from("prior-tarball-2"),
  ];
  for (let i = 0; i < priorBytes.length; i++) {
    writeFileSync(join(outputDir, expectedNames[i]), priorBytes[i]);
  }
  const unrelatedBytes = Buffer.from("keep-unrelated-output-file");
  writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

  const openFds = new Set();
  const thirdStageFds = new Set();

  const fsOps = {
    renameSync(from, to) {
      if (dirname(from) === packDir) {
        throw Object.assign(new Error("EXDEV: cross-device link not permitted"), {
          code: "EXDEV",
        });
      }
      return renameSync(from, to);
    },
    openSync(filePath, ...rest) {
      const fd = openSync(filePath, ...rest);
      openFds.add(fd);
      if (dirname(filePath) === outputDir && basename(filePath).includes(expectedNames[2])) {
        thirdStageFds.add(fd);
      }
      return fd;
    },
    writeSync(fd, ...rest) {
      if (thirdStageFds.has(fd)) {
        throw Object.assign(new Error("ENOSPC: simulated disk full on target 3"), {
          code: "ENOSPC",
        });
      }
      return writeSync(fd, ...rest);
    },
    closeSync(fd) {
      openFds.delete(fd);
      thirdStageFds.delete(fd);
      return closeSync(fd);
    },
  };

  await assert.rejects(
    async () => await mod.publishPackedTarballs(packDir, outputDir, expectedNames, fsOps),
    (error) => {
      assert.ok(error instanceof Error);
      assert.equal(error.code, "ENOSPC");
      return true;
    },
  );

  assert.equal(openFds.size, 0, "all opened file descriptors must be closed after copy failure");
  for (let i = 0; i < priorBytes.length; i++) {
    assert.ok(
      readFileSync(join(outputDir, expectedNames[i])).equals(priorBytes[i]),
      `pre-existing tarball ${expectedNames[i]} must remain byte-for-byte untouched`,
    );
  }
  assert.equal(
    existsSync(join(outputDir, expectedNames[3])),
    false,
    "tarball without a pre-existing destination must not be created",
  );
  assert.ok(
    readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes),
    "unrelated file in outputDir must remain untouched",
  );
  assert.deepEqual(
    readdirSync(outputDir).sort(),
    [...expectedNames.slice(0, 3), "unrelated.txt"].sort(),
    "outputDir must contain zero .orno-stage-* or .orno-backup-* leftovers",
  );
  for (let i = 0; i < expectedNames.length; i++) {
    assert.ok(
      readFileSync(join(packDir, expectedNames[i])).equals(sourcePayloads[i]),
      `source tarball ${expectedNames[i]} in packDir must remain intact after staging failure`,
    );
  }
});

test("publishPackedTarballs restores backups, removes newly placed tarballs, and cleans up temps when commit fails", async (t) => {
  const mod = await import("./package-binaries.mjs");
  assert.equal(typeof mod.publishPackedTarballs, "function");

  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-commit-fail-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const packDir = join(dir, "packed");
  const outputDir = join(dir, "output");
  mkdirSync(packDir, { recursive: true });
  mkdirSync(outputDir, { recursive: true });

  const expectedNames = [
    "doctormozg-orno-linux-x64-1.0.0.tgz",
    "doctormozg-orno-linux-arm64-1.0.0.tgz",
    "doctormozg-orno-darwin-arm64-1.0.0.tgz",
    "doctormozg-orno-win32-x64-1.0.0.tgz",
  ];

  for (let i = 0; i < expectedNames.length; i++) {
    writeFileSync(join(packDir, expectedNames[i]), Buffer.from(`new-tarball-${i}`));
  }

  // Pre-populate slots 0, 2, and 3 while leaving slot 1 absent to verify mixed rollback.
  const prior0 = Buffer.from("prior-tarball-0-content");
  const prior2 = Buffer.from("prior-tarball-2-content");
  const prior3 = Buffer.from("prior-tarball-3-content");
  const unrelatedBytes = Buffer.from("keep-unrelated-output-file");
  writeFileSync(join(outputDir, expectedNames[0]), prior0);
  writeFileSync(join(outputDir, expectedNames[2]), prior2);
  writeFileSync(join(outputDir, expectedNames[3]), prior3);
  writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

  const fsOps = {
    renameSync(from, to) {
      if (
        dirname(from) === outputDir &&
        basename(from).startsWith(".orno-stage-") &&
        to === join(outputDir, expectedNames[2])
      ) {
        throw Object.assign(new Error("EIO: simulated commit failure on target 3"), {
          code: "EIO",
        });
      }
      return renameSync(from, to);
    },
  };

  await assert.rejects(
    async () => await mod.publishPackedTarballs(packDir, outputDir, expectedNames, fsOps),
    (error) => {
      assert.ok(error instanceof Error);
      assert.equal(error.code, "EIO");
      return true;
    },
  );

  assert.ok(
    readFileSync(join(outputDir, expectedNames[0])).equals(prior0),
    "pre-existing tarball 0 must be restored byte-for-byte",
  );
  assert.equal(
    existsSync(join(outputDir, expectedNames[1])),
    false,
    "newly placed tarball 1 with no prior file must be removed on rollback",
  );
  assert.ok(
    readFileSync(join(outputDir, expectedNames[2])).equals(prior2),
    "pre-existing tarball 2 must be restored byte-for-byte",
  );
  assert.ok(
    readFileSync(join(outputDir, expectedNames[3])).equals(prior3),
    "pre-existing tarball 3 must remain byte-for-byte intact",
  );
  assert.ok(
    readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes),
    "unrelated file in outputDir must remain untouched",
  );
  assert.deepEqual(
    readdirSync(outputDir).sort(),
    [expectedNames[0], expectedNames[2], expectedNames[3], "unrelated.txt"].sort(),
    "outputDir must contain zero .orno-stage-* or .orno-backup-* leftovers after rollback",
  );
});

test("publishPackedTarballs replaces pre-existing tarballs cleanly via same-FS rename", async (t) => {
  const mod = await import("./package-binaries.mjs");
  assert.equal(typeof mod.publishPackedTarballs, "function");

  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-samefs-ok-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const packDir = join(dir, "packed");
  const outputDir = join(dir, "output");
  mkdirSync(packDir, { recursive: true });
  mkdirSync(outputDir, { recursive: true });

  const expectedNames = [
    "doctormozg-orno-linux-x64-1.0.0.tgz",
    "doctormozg-orno-linux-arm64-1.0.0.tgz",
    "doctormozg-orno-darwin-arm64-1.0.0.tgz",
    "doctormozg-orno-win32-x64-1.0.0.tgz",
  ];
  const newPayloads = [
    Buffer.from("fresh-0"),
    deterministicIncompressibleBuffer(150 * 1024),
    Buffer.from("fresh-2"),
    Buffer.from("fresh-3"),
  ];
  for (let i = 0; i < expectedNames.length; i++) {
    writeFileSync(join(packDir, expectedNames[i]), newPayloads[i]);
  }

  writeFileSync(join(outputDir, expectedNames[0]), Buffer.from("stale-0"));
  writeFileSync(join(outputDir, expectedNames[2]), Buffer.from("stale-2"));
  const unrelatedBytes = Buffer.from("keep-unrelated");
  writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

  await mod.publishPackedTarballs(packDir, outputDir, expectedNames);

  for (let i = 0; i < expectedNames.length; i++) {
    assert.ok(
      readFileSync(join(outputDir, expectedNames[i])).equals(newPayloads[i]),
      `published ${expectedNames[i]} must match new payload byte-for-byte`,
    );
  }
  assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes));
  assert.deepEqual(
    readdirSync(outputDir).sort(),
    [...expectedNames, "unrelated.txt"].sort(),
    "outputDir must contain zero .orno-stage-* or .orno-backup-* leftovers",
  );
  assert.deepEqual(readdirSync(packDir), [], "packDir must have no leftover tarballs");
});

test("publishPackedTarballs falls back to multi-chunk copy on EXDEV, replaces pre-existing tarballs, and cleans up", async (t) => {
  const mod = await import("./package-binaries.mjs");
  assert.equal(typeof mod.publishPackedTarballs, "function");

  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-exdev-ok-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const packDir = join(dir, "packed");
  const outputDir = join(dir, "output");
  mkdirSync(packDir, { recursive: true });
  mkdirSync(outputDir, { recursive: true });

  const expectedNames = [
    "doctormozg-orno-linux-x64-1.0.0.tgz",
    "doctormozg-orno-linux-arm64-1.0.0.tgz",
    "doctormozg-orno-darwin-arm64-1.0.0.tgz",
    "doctormozg-orno-win32-x64-1.0.0.tgz",
  ];
  const newPayloads = [
    Buffer.from("exdev-fresh-0"),
    deterministicIncompressibleBuffer(150 * 1024),
    Buffer.from("exdev-fresh-2"),
    Buffer.from("exdev-fresh-3"),
  ];
  for (let i = 0; i < expectedNames.length; i++) {
    writeFileSync(join(packDir, expectedNames[i]), newPayloads[i]);
  }

  writeFileSync(join(outputDir, expectedNames[0]), Buffer.from("stale-0"));
  writeFileSync(join(outputDir, expectedNames[1]), Buffer.from("stale-1"));
  writeFileSync(join(outputDir, expectedNames[3]), Buffer.from("stale-3"));
  const unrelatedBytes = Buffer.from("keep-unrelated");
  writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

  let exdevCount = 0;
  const openFds = new Set();
  const fsOps = {
    renameSync(from, to) {
      if (dirname(from) === packDir) {
        exdevCount += 1;
        throw Object.assign(new Error("EXDEV: cross-device link not permitted"), {
          code: "EXDEV",
        });
      }
      return renameSync(from, to);
    },
    openSync(filePath, ...rest) {
      const fd = openSync(filePath, ...rest);
      openFds.add(fd);
      return fd;
    },
    closeSync(fd) {
      openFds.delete(fd);
      return closeSync(fd);
    },
  };

  await mod.publishPackedTarballs(packDir, outputDir, expectedNames, fsOps);

  assert.equal(exdevCount, expectedNames.length, "EXDEV fallback must run for all tarballs");
  assert.equal(openFds.size, 0, "all opened file descriptors must be closed after copy");
  for (let i = 0; i < expectedNames.length; i++) {
    assert.ok(
      readFileSync(join(outputDir, expectedNames[i])).equals(newPayloads[i]),
      `published ${expectedNames[i]} must match new payload byte-for-byte after EXDEV copy`,
    );
  }
  assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes));
  assert.deepEqual(
    readdirSync(outputDir).sort(),
    [...expectedNames, "unrelated.txt"].sort(),
    "outputDir must contain zero .orno-stage-* or .orno-backup-* leftovers",
  );
  assert.deepEqual(
    readdirSync(packDir),
    [],
    "source copies in packDir must be removed after EXDEV copy commit succeeds",
  );
});

test(
  "packageBinaries atomically overwrites pre-existing .tgz packages in outputDir with zero leftovers",
  { skip: POSIX_SKIP },
  async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-overwrite-e2e-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");
    mkdirSync(outputDir, { recursive: true });

    for (const entry of RELEASE_TARGETS) {
      writeFileSync(
        join(outputDir, `doctormozg-orno-${entry.os}-${entry.cpu}-${version}.tgz`),
        `stale-previous-tarball-${entry.target}`,
      );
    }
    writeFileSync(join(outputDir, "unrelated.txt"), "keep-me\n");

    const mod = await import("./package-binaries.mjs");
    await mod.packageBinaries({ tag, releaseDir, outputDir });

    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
    assert.equal(readFileSync(join(outputDir, "unrelated.txt"), "utf8"), "keep-me\n");
    const leftovers = readdirSync(outputDir).filter((name) => name.startsWith(".orno-"));
    assert.deepEqual(leftovers, [], "no .orno-* temp or backup files may remain in outputDir");
  },
);

// ---------------------------------------------------------------------------
// 12. Timeout validation, SIGKILL enforcement, signal classification, null stageRoot
// ---------------------------------------------------------------------------

test("verifyHostBinaryVersion rejects non-positive and non-finite timeoutMs values with RangeError", async () => {
  const mod = await import("./package-binaries.mjs");
  const dummyExecutable = join(tmpdir(), "orno-invalid-timeout-probe");

  for (const invalidTimeout of [0, -1, NaN, Infinity, -Infinity]) {
    await assert.rejects(
      async () =>
        await mod.verifyHostBinaryVersion(dummyExecutable, "1.0.0", {
          timeoutMs: invalidTimeout,
        }),
      (error) => {
        assert.ok(
          error instanceof RangeError,
          `expected RangeError for timeoutMs=${String(invalidTimeout)}, got ${error?.constructor?.name}: ${error?.message}`,
        );
        return true;
      },
    );
  }
});

test(
  "verifyHostBinaryVersion kills SIGTERM-ignoring host binary promptly via SIGKILL at timeoutMs: 200",
  { skip: POSIX_SKIP },
  async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-sigkill-timeout-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const executable = join(dir, "orno");
    writeFileSync(executable, "#!/bin/sh\ntrap '' TERM\nexec sleep 10\n", { mode: 0o755 });
    chmodSync(executable, 0o755);

    const mod = await import("./package-binaries.mjs");
    const startMs = Date.now();
    await assert.rejects(
      async () => await mod.verifyHostBinaryVersion(executable, "1.0.0", { timeoutMs: 200 }),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(
          error.message.includes(executable),
          `expected timeout error to name executable, got: ${error.message}`,
        );
        assert.match(error.message, /timed?\s*out/i);
        assert.match(error.message, /200\s*(?:ms|milliseconds?)/i);
        assert.ok(error.cause instanceof Error, "expected timeout error to preserve cause");
        return true;
      },
    );
    const elapsedMs = Date.now() - startMs;
    assert.ok(elapsedMs < 3_000, `expected 200ms SIGKILL timeout well under 3s, elapsed ${elapsedMs}ms`);
  },
);

test(
  "packageBinaries kills SIGTERM-ignoring host binary promptly at hostVersionTimeoutMs: 200 and leaves outputDir empty",
  { skip: POSIX_SKIP },
  async (t) => {
    assert.ok(HOST_TARGET, `unsupported test host ${process.platform}/${process.arch}`);
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-pkg-sigkill-timeout-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir } = createReleaseAssets(dir, tag, {
      hostPayload: "#!/bin/sh\ntrap '' TERM\nexec sleep 10\n",
    });
    const outputDir = join(dir, "packages");

    const mod = await import("./package-binaries.mjs");
    const startMs = Date.now();
    await assert.rejects(
      async () =>
        await mod.packageBinaries({
          tag,
          releaseDir,
          outputDir,
          hostVersionTimeoutMs: 200,
        }),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(
          error.message.includes(HOST_TARGET.binary),
          `expected timeout error to name executable, got: ${error.message}`,
        );
        assert.match(error.message, /timed?\s*out/i);
        assert.match(error.message, /200\s*(?:ms|milliseconds?)/i);
        assert.ok(error.cause instanceof Error, "expected timeout error to preserve cause");
        return true;
      },
    );
    const elapsedMs = Date.now() - startMs;
    assert.ok(elapsedMs < 3_000, `expected 200ms SIGKILL timeout well under 3s, elapsed ${elapsedMs}ms`);
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on timeout");
  },
);

test(
  "verifyHostBinaryVersion distinguishes external signal termination from timeout and includes stderr and cause",
  { skip: POSIX_SKIP },
  async (t) => {
    const mod = await import("./package-binaries.mjs");

    for (const [signalName, killFlag] of [
      ["SIGKILL", "KILL"],
      ["SIGTERM", "TERM"],
    ]) {
      const dir = mkdtempSync(join(tmpdir(), `orno-npm-ext-signal-${signalName.toLowerCase()}-`));
      t.after(() => rmSync(dir, { recursive: true, force: true }));

      const executable = join(dir, "orno");
      writeFileSync(
        executable,
        `#!/bin/sh\necho "child diagnostic output" >&2\nkill -${killFlag} $$\n`,
        { mode: 0o755 },
      );
      chmodSync(executable, 0o755);

      await assert.rejects(
        async () => await mod.verifyHostBinaryVersion(executable, "1.0.0", { timeoutMs: 5_000 }),
        (error) => {
          assert.ok(error instanceof Error);
          assert.ok(
            error.message.includes(executable),
            `expected error to name executable, got: ${error.message}`,
          );
          assert.match(
            error.message,
            new RegExp(`terminated by signal ${signalName}`),
            `expected error to report signal termination (${signalName}), got: ${error.message}`,
          );
          assert.doesNotMatch(
            error.message,
            /timed?\s*out/i,
            `external signal termination must not be misclassified as timeout: ${error.message}`,
          );
          assert.ok(
            error.message.includes("child diagnostic output"),
            `expected error to include captured stderr, got: ${error.message}`,
          );
          assert.ok(error.cause instanceof Error, "expected error to preserve cause");
          assert.equal(error.cause.signal, signalName);
          return true;
        },
      );
    }
  },
);

test(
  "packageBinaries with stageRoot: null falls back cleanly to ORNO_PACK_STAGE_DIR when set",
  { skip: POSIX_SKIP },
  async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-null-stage-env-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");
    const envStageRoot = join(dir, "env-stage-root", "nested");

    const probe = createExtractorProbe(dir, { stageRoot: envStageRoot });
    const mod = await import("./package-binaries.mjs");

    const prevPath = process.env.PATH;
    const prevStageEnv = process.env.ORNO_PACK_STAGE_DIR;
    process.env.PATH = probe.env.PATH;
    process.env.ORNO_PACK_STAGE_DIR = envStageRoot;
    try {
      await mod.packageBinaries({
        tag,
        releaseDir,
        outputDir,
        stageRoot: null,
      });
    } finally {
      process.env.PATH = prevPath;
      if (prevStageEnv === undefined) delete process.env.ORNO_PACK_STAGE_DIR;
      else process.env.ORNO_PACK_STAGE_DIR = prevStageEnv;
    }

    const invocations = probe.readInvocations();
    assert.equal(invocations.length, RELEASE_TARGETS.length);
    for (const call of invocations) {
      const privateStagingDir = call.ancestorModes.find((entry) => entry.mode === 0o700);
      assert.ok(
        privateStagingDir,
        `expected 0o700 staging dir strictly inside ${envStageRoot}, got ${JSON.stringify(call)}`,
      );
      assert.equal(existsSync(privateStagingDir.dir), false, "staging root temp dir must be cleaned up");
    }
    assert.deepEqual(readdirSync(envStageRoot), []);
    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

test(
  "packageBinaries with stageRoot: null falls back cleanly to tmpdir() when ORNO_PACK_STAGE_DIR is unset",
  { skip: POSIX_SKIP },
  async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-null-stage-tmpdir-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");

    const probe = createExtractorProbe(dir);
    const mod = await import("./package-binaries.mjs");

    const prevPath = process.env.PATH;
    const prevStageEnv = process.env.ORNO_PACK_STAGE_DIR;
    process.env.PATH = probe.env.PATH;
    delete process.env.ORNO_PACK_STAGE_DIR;
    try {
      await mod.packageBinaries({
        tag,
        releaseDir,
        outputDir,
        stageRoot: null,
      });
    } finally {
      process.env.PATH = prevPath;
      if (prevStageEnv === undefined) delete process.env.ORNO_PACK_STAGE_DIR;
      else process.env.ORNO_PACK_STAGE_DIR = prevStageEnv;
    }

    const invocations = probe.readInvocations();
    assert.equal(invocations.length, RELEASE_TARGETS.length);
    for (const call of invocations) {
      const privateStagingDir = call.ancestorModes.find((entry) => entry.mode === 0o700);
      assert.ok(
        privateStagingDir,
        `expected 0o700 staging dir strictly beneath tmpdir(), got ${JSON.stringify(call)}`,
      );
      assert.equal(existsSync(privateStagingDir.dir), false, "staging root temp dir must be cleaned up");
    }
    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

// ---------------------------------------------------------------------------
// 13. TOML edge cases: multiline version rejection, table conflicts, dotted keys
// ---------------------------------------------------------------------------

test("readCargoWorkspaceVersion rejects multiline version strings while skipping non-version multiline decoys", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-multiline-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const rejectedCases = [
    ["multiline-basic-single-line", '[workspace.package]\nversion = """3.0.0"""\n'],
    ["multiline-literal-single-line", "[workspace.package]\nversion = '''3.0.0'''\n"],
    [
      "multiline-basic-leading-newline-and-backslash",
      '[workspace.package]\nversion = """\n3.0.\\\n  0"""\n',
    ],
    ["multiline-literal-leading-newline", "[workspace.package]\nversion = '''\n3.0.0'''\n"],
    ["dotted-multiline-basic", '[workspace]\npackage.version = """3.0.0"""\n'],
    ["dotted-multiline-literal", "[workspace]\npackage.version = '''3.0.0'''\n"],
  ];

  for (const [label, toml] of rejectedCases) {
    const filePath = join(dir, `reject-${label}.toml`);
    writeFileSync(filePath, toml);
    assert.throws(
      () => mod.readCargoWorkspaceVersion(filePath),
      Error,
      `expected readCargoWorkspaceVersion to reject ${label}`,
    );
  }

  const acceptedControlCases = [
    [
      "table-with-multiline-decoys",
      [
        "[workspace.package]",
        'description = """',
        'version = "0.0.0"',
        '"""',
        "notes = '''",
        "[other]",
        "version = '0.0.1'",
        "'''",
        'version = "3.0.0"',
        "",
      ].join("\n"),
      "3.0.0",
    ],
    [
      "workspace-dotted-with-multiline-decoys",
      [
        "[workspace]",
        'description = """',
        "[workspace.package]",
        'version = "0.0.0"',
        '"""',
        'package.version = "3.0.1"',
        "",
      ].join("\n"),
      "3.0.1",
    ],
  ];

  for (const [label, toml, expected] of acceptedControlCases) {
    const filePath = join(dir, `accept-${label}.toml`);
    writeFileSync(filePath, toml);
    assert.equal(mod.readCargoWorkspaceVersion(filePath), expected, `failed ${label}`);
  }
});

test("readCargoWorkspaceVersion rejects conflicting [workspace.package] and [[workspace.package]] headers", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-aot-conflict-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const conflictCases = [
    ["table-then-aot", '[workspace.package]\nversion = "1.2.3"\n[[workspace.package]]\n'],
    ["aot-then-table", '[[workspace.package]]\n[workspace.package]\nversion = "1.2.3"\n'],
    [
      "table-then-quoted-aot",
      '[workspace.package]\nversion = "1.2.3"\n[["workspace"."package"]]\n',
    ],
    [
      "spaced-quoted-aot-then-table",
      '[[ "workspace" . \'package\' ]]\n[workspace.package]\nversion = "1.2.3"\n',
    ],
    ["quoted-aot-only", '[["workspace"."package"]]\nversion = "1.2.3"\n'],
    [
      "workspace-dotted-then-aot",
      '[workspace]\npackage.version = "1.2.3"\n[[workspace.package]]\n',
    ],
    [
      "aot-then-workspace-dotted",
      '[[workspace.package]]\n[workspace]\npackage.version = "1.2.3"\n',
    ],
  ];

  for (const [label, toml] of conflictCases) {
    const filePath = join(dir, `${label}.toml`);
    writeFileSync(filePath, toml);
    assert.throws(
      () => mod.readCargoWorkspaceVersion(filePath),
      Error,
      `expected readCargoWorkspaceVersion to reject ${label}`,
    );
  }
});

test("readCargoWorkspaceVersion accepts dotted package.version under [workspace] and rejects cross-table duplicates", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-dotted-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const validCases = [
    ["bare-dotted-key", '[workspace]\npackage.version = "3.0.0"\n', "3.0.0"],
    [
      "quoted-dotted-key-with-comment",
      '[workspace]\n"package".\'version\' = \'3.0.1\' # workspace version\n',
      "3.0.1",
    ],
    [
      "spaced-quoted-dotted-key",
      '[workspace]\n\'package\' . "version" = "3.0.2"\n',
      "3.0.2",
    ],
    [
      "quoted-workspace-header-and-other-dotted-keys",
      [
        '["workspace"]',
        'package.edition = "2024"',
        'package.version = "3.0.3"',
        "",
        "[other]",
        'package.version = "9.9.9"',
        "",
      ].join("\n"),
      "3.0.3",
    ],
    ["crlf-dotted-key", '[workspace]\r\npackage.version = "3.0.4"\r\n', "3.0.4"],
  ];

  for (const [label, toml, expected] of validCases) {
    const filePath = join(dir, `valid-${label}.toml`);
    writeFileSync(filePath, toml);
    assert.equal(mod.readCargoWorkspaceVersion(filePath), expected, `failed ${label}`);
  }

  const invalidCases = [
    ["dotted-outside-workspace", '[other]\npackage.version = "3.0.0"\n'],
    ["dotted-inside-workspace-package", '[workspace.package]\npackage.version = "3.0.0"\n'],
    [
      "duplicate-dotted-then-table",
      '[workspace]\npackage.version = "1.0.0"\n[workspace.package]\nversion = "2.0.0"\n',
    ],
    [
      "duplicate-table-then-dotted",
      '[workspace.package]\nversion = "1.0.0"\n[workspace]\npackage.version = "2.0.0"\n',
    ],
    [
      "duplicate-quoted-identical-values",
      '[workspace]\n"package".\'version\' = "1.0.0"\n["workspace"."package"]\n"version" = "1.0.0"\n',
    ],
    [
      "duplicate-dotted-within-workspace",
      '[workspace]\npackage.version = "1.0.0"\n"package".version = "2.0.0"\n',
    ],
  ];

  for (const [label, toml] of invalidCases) {
    const filePath = join(dir, `invalid-${label}.toml`);
    writeFileSync(filePath, toml);
    assert.throws(
      () => mod.readCargoWorkspaceVersion(filePath),
      Error,
      `expected readCargoWorkspaceVersion to reject ${label}`,
    );
  }
});
