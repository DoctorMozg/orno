import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import fs, {
  accessSync,
  chmodSync,
  closeSync,
  constants,
  copyFileSync,
  existsSync,
  lstatSync,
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
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { basename, delimiter, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import { gzipSync } from "node:zlib";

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

const STAGE_TEMP_NAME_RE = /^\.orno-pub-[^/]+-\d+\.tmp$/;
const BACKUP_TEMP_NAME_RE = /^\.orno-pub-[^/]+-\d+\.bak$/;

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

function defaultPayloadForTarget(entry, version, hostPayload, hostTarget = HOST_TARGET) {
  if (hostTarget && entry.target === hostTarget.target) {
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

function zipCrc32(buf) {
  let crc = 0xffffffff;
  for (let i = 0; i < buf.length; i++) {
    crc ^= buf[i];
    for (let bit = 0; bit < 8; bit++) {
      crc = (crc >>> 1) ^ (crc & 1 ? 0xedb88320 : 0);
    }
  }
  return (crc ^ 0xffffffff) >>> 0;
}

function createStoredZipBuffer(entries, options = {}) {
  const { cdSlackBytes = Buffer.alloc(0), cdTrailingBytes = Buffer.alloc(0) } = options;
  const localParts = [];
  const cdParts = [];
  let offset = 0;

  for (const entry of entries) {
    const nameBytes = Buffer.from(entry.name, "utf8");
    const lfhNameBytes = Buffer.from(entry.localName ?? entry.name, "utf8");
    const lfhExtraBytes = Buffer.isBuffer(entry.localExtraField)
      ? entry.localExtraField
      : entry.localExtraField !== undefined
        ? Buffer.from(entry.localExtraField)
        : Buffer.alloc(0);
    const cdExtraBytes = Buffer.isBuffer(entry.extraField)
      ? entry.extraField
      : entry.extraField !== undefined
        ? Buffer.from(entry.extraField)
        : Buffer.alloc(0);
    const data = Buffer.isBuffer(entry.data) ? entry.data : Buffer.from(entry.data ?? "");
    const crc = zipCrc32(data);

    const lfh = Buffer.alloc(30 + lfhNameBytes.length + lfhExtraBytes.length);
    lfh.writeUInt32LE(entry.lfhSignature ?? 0x04034b50, 0);
    lfh.writeUInt16LE(20, 4);
    lfh.writeUInt16LE(entry.lfhFlags ?? 0, 6);
    lfh.writeUInt16LE(0, 8);
    lfh.writeUInt16LE(0, 10);
    lfh.writeUInt16LE(0x5421, 12);
    lfh.writeUInt32LE(crc, 14);
    lfh.writeUInt32LE(data.length, 18);
    lfh.writeUInt32LE(data.length, 22);
    lfh.writeUInt16LE(lfhNameBytes.length, 26);
    lfh.writeUInt16LE(lfhExtraBytes.length, 28);
    lfhNameBytes.copy(lfh, 30);
    lfhExtraBytes.copy(lfh, 30 + lfhNameBytes.length);
    localParts.push(lfh, data);

    const cdfh = Buffer.alloc(46 + nameBytes.length + cdExtraBytes.length);
    cdfh.writeUInt32LE(0x02014b50, 0);
    cdfh.writeUInt16LE(entry.versionMadeBy ?? 20, 4);
    cdfh.writeUInt16LE(20, 6);
    cdfh.writeUInt16LE(0, 8);
    cdfh.writeUInt16LE(0, 10);
    cdfh.writeUInt16LE(0, 12);
    cdfh.writeUInt16LE(0x5421, 14);
    cdfh.writeUInt32LE(crc, 16);
    cdfh.writeUInt32LE(data.length, 20);
    cdfh.writeUInt32LE(data.length, 24);
    cdfh.writeUInt16LE(nameBytes.length, 28);
    cdfh.writeUInt16LE(cdExtraBytes.length, 30);
    cdfh.writeUInt16LE(0, 32);
    cdfh.writeUInt16LE(0, 34);
    cdfh.writeUInt16LE(0, 36);
    cdfh.writeUInt32LE((entry.externalAttributes ?? 0) >>> 0, 38);
    cdfh.writeUInt32LE(entry.localHeaderOffset ?? offset, 42);
    nameBytes.copy(cdfh, 46);
    cdExtraBytes.copy(cdfh, 46 + nameBytes.length);
    cdParts.push(cdfh);

    offset += lfh.length + data.length;
  }

  const cdBuffer = Buffer.concat([...cdParts, cdTrailingBytes]);
  const eocd = Buffer.alloc(22);
  eocd.writeUInt32LE(0x06054b50, 0);
  eocd.writeUInt16LE(0, 4);
  eocd.writeUInt16LE(0, 6);
  eocd.writeUInt16LE(entries.length, 8);
  eocd.writeUInt16LE(entries.length, 10);
  eocd.writeUInt32LE(cdBuffer.length, 12);
  eocd.writeUInt32LE(offset, 16);
  eocd.writeUInt16LE(0, 20);

  return Buffer.concat([...localParts, cdBuffer, cdSlackBytes, eocd]);
}

function createInfoZipUnicodePathExtraField(headerFileName, unicodeName) {
  const unicodeBytes = Buffer.from(unicodeName, "utf8");
  const payload = Buffer.alloc(1 + 4 + unicodeBytes.length);
  payload.writeUInt8(1, 0);
  payload.writeUInt32LE(zipCrc32(Buffer.from(headerFileName, "utf8")), 1);
  unicodeBytes.copy(payload, 5);
  const record = Buffer.alloc(4 + payload.length);
  record.writeUInt16LE(0x7075, 0);
  record.writeUInt16LE(payload.length, 2);
  payload.copy(record, 4);
  return record;
}

function createExtendedTimestampExtraField(mtimeSeconds = 0x65000000) {
  const record = Buffer.alloc(9);
  record.writeUInt16LE(0x5455, 0);
  record.writeUInt16LE(5, 2);
  record.writeUInt8(1, 4);
  record.writeUInt32LE(mtimeSeconds >>> 0, 5);
  return record;
}

function createReleaseAssets(baseDir, tag, options = {}) {
  const version = tag.slice(1);
  const {
    binaryModeSidecar = false,
    includeExtraArchiveMembers = false,
    hostPayload,
    hostTarget = HOST_TARGET,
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
        : defaultPayloadForTarget(entry, version, hostPayload, hostTarget);
    const isHost = Boolean(hostTarget && entry.target === hostTarget.target);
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
      const zipArgs = isSymlinkPayload
        ? ["-q", "--symlinks", archivePath, ...members]
        : ["-q", archivePath, ...members];
      execFileSync(REAL_ZIP, zipArgs, { cwd: targetBuildDir });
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

async function runSubprocessExitShim() {
  const stdoutText = process.env.ORNO_SHIM_STDOUT ?? "";
  const stderrText = process.env.ORNO_SHIM_STDERR ?? "";
  const exitCode = Number.parseInt(process.env.ORNO_SHIM_EXIT_CODE ?? "1", 10);
  const signal = process.env.ORNO_SUBPROC_SIGNAL ?? "";
  if (stdoutText.length > 0) {
    await new Promise((resolveWrite) => process.stdout.write(stdoutText, resolveWrite));
  }
  if (stderrText.length > 0) {
    await new Promise((resolveWrite) => process.stderr.write(stderrText, resolveWrite));
  }
  if (signal.length > 0) {
    process.kill(process.pid, signal);
    await new Promise((resolve) => setTimeout(resolve, 5000));
  }
  process.exit(exitCode);
}

function installSubprocessExitShim(binDir, toolName, options = {}) {
  const { stdout = "", stderr = "", exitCode = 1, signal = "" } = options;
  mkdirSync(binDir, { recursive: true });
  const shimScriptPath = join(binDir, `${toolName}-exit-shim.mjs`);
  writeFileSync(
    shimScriptPath,
    `${runSubprocessExitShim.toString()}\nawait runSubprocessExitShim();\n`,
    { mode: 0o644 },
  );
  const wrapperPath = join(binDir, toolName);
  writeFileSync(
    wrapperPath,
    [
      "#!/bin/sh",
      `ORNO_SHIM_STDOUT=${shellSingleQuote(stdout)} \\`,
      `ORNO_SHIM_STDERR=${shellSingleQuote(stderr)} \\`,
      `ORNO_SHIM_EXIT_CODE=${shellSingleQuote(String(exitCode))} \\`,
      `ORNO_SUBPROC_SIGNAL=${shellSingleQuote(signal ?? "")} \\`,
      `exec ${shellSingleQuote(process.execPath)} ${shellSingleQuote(shimScriptPath)} "$@"`,
      "",
    ].join("\n"),
    { mode: 0o755 },
  );
  chmodSync(wrapperPath, 0o755);
}

async function runNpmPackProbeShim() {
  const { realpathSync, statSync, writeFileSync } = await import("node:fs");
  writeFileSync(
    process.env.ORNO_NPM_PACK_PROBE_REPORT,
    JSON.stringify({
      cwd: realpathSync(process.cwd()),
      cwdMode: statSync(process.cwd()).mode & 0o777,
    }),
  );
  process.stdout.write("simulated npm pack stdout diagnostic\n");
  process.stderr.write("simulated npm pack failure diagnostic\n");
  process.exitCode = 1;
}

async function runNpmEnvProbeShim() {
  const { spawnSync } = await import("node:child_process");
  const { appendFileSync } = await import("node:fs");
  const realNpm = process.env.ORNO_NPM_PROBE_REAL_NPM;
  const logFile = process.env.ORNO_NPM_PROBE_LOG_FILE;
  const argv = process.argv.slice(2);
  const dryRunEntries = Object.entries(process.env).filter(
    ([key]) => key.toLowerCase() === "npm_config_dry_run",
  );
  const forbiddenKeys = Object.keys(process.env).filter((key) =>
    ["gh_token", "github_token", "npm_token", "node_auth_token", "npm_config_workspaces"].includes(
      key.toLowerCase(),
    ),
  );
  appendFileSync(logFile, `${JSON.stringify({ argv, dryRunEntries, forbiddenKeys })}\n`);
  const result = spawnSync(realNpm, argv, { stdio: "inherit" });
  if (result.error) throw result.error;
  process.exit(result.status ?? 1);
}

async function runNoisyStderrWrapperShim() {
  const { spawnSync } = await import("node:child_process");
  const { appendFileSync } = await import("node:fs");
  const tool = process.env.ORNO_WRAPPER_TOOL;
  const realBin = process.env.ORNO_WRAPPER_REAL_BIN;
  const logFile = process.env.ORNO_WRAPPER_LOG_FILE;
  const args = process.argv.slice(2);
  appendFileSync(logFile, `${JSON.stringify({ tool, args })}\n`);
  const stderrPayload = Buffer.alloc(2 * 1024 * 1024, 0x78);
  stderrPayload[stderrPayload.length - 1] = 0x0a;
  process.stderr.on("error", () => process.exit(1));
  process.stderr.write(stderrPayload, () => {
    const result = spawnSync(realBin, args, { stdio: "inherit" });
    if (result.error) throw result.error;
    process.exit(result.status ?? 1);
  });
}

async function runNpmPackdirShim() {
  const { spawnSync } = await import("node:child_process");
  const { appendFileSync, readFileSync, symlinkSync, writeFileSync } = await import("node:fs");
  const { join } = await import("node:path");
  const realNpm = process.env.ORNO_PACK_SHIM_REAL_NPM;
  const modeFile = process.env.ORNO_PACK_SHIM_MODE_FILE;
  const symlinkTarget = process.env.ORNO_PACK_SHIM_SYMLINK_TARGET;
  const logFile = process.env.ORNO_PACK_SHIM_LOG_FILE;
  const argv = process.argv.slice(2);
  const mode = readFileSync(modeFile, "utf8").trim();
  const stageDir = argv[1];
  const destIdx = argv.indexOf("--pack-destination");
  const packDir = destIdx !== -1 ? argv[destIdx + 1] : process.cwd();
  const pkg = JSON.parse(readFileSync(join(stageDir, "package.json"), "utf8"));
  const tarballName = `${pkg.name.replace(/^@/, "").replace(/\//g, "-")}-${pkg.version}.tgz`;
  const tarballPath = join(packDir, tarballName);
  appendFileSync(logFile, `${JSON.stringify({ mode, pkgName: pkg.name, tarballName })}\n`);
  if (pkg.name === "@doctormozg/orno-win32-x64") {
    if (mode === "missing") process.exit(0);
    if (mode === "zero-byte") {
      writeFileSync(tarballPath, Buffer.alloc(0));
      process.exit(0);
    }
    if (mode === "symlink") {
      symlinkSync(symlinkTarget, tarballPath);
      process.exit(0);
    }
  }
  const result = spawnSync(realNpm, argv, { stdio: "inherit" });
  if (result.error) throw result.error;
  if (result.status !== 0) process.exit(result.status ?? 1);
  if (pkg.name === "@doctormozg/orno-win32-x64" && mode === "extra-file") {
    writeFileSync(join(packDir, "unexpected-extra.txt"), "stray packed artifact\n");
  }
  process.exit(0);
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

function assertCargoTomlRejected(mod, dir, cases, options = {}) {
  const { filePrefix = "", defaultPattern = null } = options;
  for (const [label, toml, casePattern] of cases) {
    const expectedPattern = casePattern === undefined ? defaultPattern : casePattern;
    const filePath = join(dir, `${filePrefix}${label}.toml`);
    writeFileSync(filePath, toml);
    assert.throws(
      () => mod.readCargoWorkspaceVersion(filePath),
      (error) => {
        assert.ok(error instanceof Error, `expected Error for ${label}`);
        if (expectedPattern) {
          assert.match(
            error.message,
            expectedPattern,
            `unexpected error message for ${label}: ${error.message}`,
          );
        }
        return true;
      },
    );
  }
}

function isPathInside(childPath, parentPath) {
  const rel = relative(parentPath, childPath);
  return rel !== "" && rel !== ".." && !rel.startsWith(`..${sep}`) && !isAbsolute(rel);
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

function assertPackedPackagesValid(outputDir, version, assets, extractDir, hostTarget = HOST_TARGET) {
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
      if (hostTarget && entry.target === hostTarget.target) {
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

// Happy path packaging (real repository, cross-host payloads, metadata, and archive safety).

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
  for (const entry of RELEASE_TARGETS) {
    const tgzName = `doctormozg-orno-${entry.os}-${entry.cpu}-${version}.tgz`;
    assert.ok(
      result.stdout.includes(tgzName),
      `expected CLI stdout to forward npm pack tarball filename ${tgzName}, got:\n${result.stdout}`,
    );
  }

  assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
});

test("CLI passes all three caller streams to real npm pack", { skip: POSIX_SKIP }, (t) => {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pack-streams-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const version = readRepoVersion();
  const tag = `v${version}`;
  const { releaseDir, assets } = createReleaseAssets(dir, tag);
  const outputDir = join(dir, "packages");
  const realNpm = resolve(findExecutableInPath("npm"));
  const binDir = join(dir, "bin");
  mkdirSync(binDir);
  const report = join(dir, "npm-descriptors.jsonl");
  const recordDescriptors = `
    const { appendFileSync, fstatSync } = require("node:fs");
    const descriptors = [0, 1, 2].map((fd) => {
      const { dev, ino } = fstatSync(fd);
      return { dev, ino };
    });
    appendFileSync(process.argv[1], JSON.stringify(descriptors) + "\\n");
  `;
  writeFileSync(
    join(binDir, "npm"),
    [
      "#!/bin/sh",
      `${shellSingleQuote(process.execPath)} -e ${shellSingleQuote(recordDescriptors)} ${shellSingleQuote(report)} || exit $?`,
      `exec ${shellSingleQuote(realNpm)} "$@"`,
      "",
    ].join("\n"),
    { mode: 0o755 },
  );

  const streamPaths = ["stdin", "stdout", "stderr"].map((name) => join(dir, name));
  writeFileSync(streamPaths[0], "npm pack caller input\n");
  const stdio = [];
  let result;
  try {
    for (const [index, path] of streamPaths.entries()) {
      stdio.push(openSync(path, index === 0 ? "r" : "w"));
    }
    result = runPackager(
      REAL_SCRIPT,
      tag,
      releaseDir,
      outputDir,
      { ...process.env, PATH: `${binDir}${delimiter}${process.env.PATH ?? ""}` },
      { stdio },
    );
  } finally {
    for (const fd of stdio) closeSync(fd);
  }

  assert.ifError(result.error);
  assert.equal(result.status, 0, readFileSync(streamPaths[2], "utf8"));
  const expectedDescriptors = streamPaths.map((path) => {
    const { dev, ino } = statSync(path);
    return { dev, ino };
  });
  const calls = readFileSync(report, "utf8").trim().split("\n").map((line) => JSON.parse(line));
  assert.equal(calls.length, RELEASE_TARGETS.length);
  for (const descriptors of calls) {
    assert.deepEqual(descriptors, expectedDescriptors, "npm must inherit stdin, stdout, and stderr");
  }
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

// Missing, malformed, or mismatched SHA-256 sidecars fail before extraction.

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

// Tag and package manifest version skew fails before extraction.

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

// Single-copy staging into a private 0o700 directory without reopening external archives.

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
  const defaultStageRoot = join(dir, "default-stage-root");
  mkdirSync(defaultStageRoot);
  const probe = createExtractorProbe(dir, {
    destroyReleaseDir: releaseDir,
    stageRoot: defaultStageRoot,
  });
  const env = { ...probe.env, TMPDIR: defaultStageRoot };
  delete env.ORNO_PACK_STAGE_DIR;

  const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, env);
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
  const resolvedDefaultStageRoot = realpathSync(defaultStageRoot);
  const expectedDigests = new Set([...assets.values()].map((asset) => asset.digest));
  const seenDigests = new Set();

  for (const call of invocations) {
    assert.ok(call.resolvedArchive, `expected archive argument in ${call.tool} invocation`);
    const rel = relative(resolvedReleaseDir, call.resolvedArchive);
    assert.ok(
      rel === ".." || rel.startsWith(`..${sep}`) || isAbsolute(rel),
      `extractor received external archive inside releaseDir: ${call.resolvedArchive}`,
    );
    assert.ok(
      isPathInside(call.resolvedArchive, resolvedDefaultStageRoot),
      `expected ${call.resolvedArchive} under fixture TMPDIR ${resolvedDefaultStageRoot}`,
    );
    const privateStagingDir = call.ancestorModes.find((entry) => entry.mode === 0o700);
    assert.ok(
      privateStagingDir,
      `expected a mode 0o700 staging directory inside fixture TMPDIR for ${call.resolvedArchive}`,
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

// Host binary version checks reject mismatched versions and non-zero exits before packing.

test(
  "rejects host binary reporting wrong --version output before packing",
  { skip: POSIX_SKIP },
  async (t) => {
  const targetFixture = HOST_TARGET ?? RELEASE_TARGETS.find((entry) => entry.os !== "win32");
  assert.ok(targetFixture, "expected at least one POSIX release target");
  const repoVersion = readRepoVersion();
  const tag = `v${repoVersion}`;
  const wrongVersions = [
    ["wrong-version", repoVersion === "0.0.0" ? "9.9.9" : "0.0.0"],
    ["suffix-near-match", `${repoVersion}-dirty`],
  ];
  const mod = HOST_TARGET ? null : await import("./package-binaries.mjs");

  for (const [label, reportedVersion] of wrongVersions) {
    const dir = mkdtempSync(join(tmpdir(), `orno-npm-wrong-ver-${label}-`));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const { releaseDir } = createReleaseAssets(dir, tag, {
      hostPayload: hostBinaryScript(reportedVersion),
      hostTarget: targetFixture,
    });
    const outputDir = join(dir, "packages");

    if (HOST_TARGET) {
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
    } else {
      await assert.rejects(
        async () =>
          await mod.packageBinaries({
            tag,
            releaseDir,
            outputDir,
            hostPlatform: targetFixture.os,
            hostArch: targetFixture.cpu,
          }),
        (error) => {
          assert.ok(error instanceof Error && error.message.trim().length > 0);
          return true;
        },
      );
    }
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
  }
});

test(
  "rejects host binary exiting non-zero on --version before packing",
  { skip: POSIX_SKIP },
  async (t) => {
  const targetFixture = HOST_TARGET ?? RELEASE_TARGETS.find((entry) => entry.os !== "win32");
  assert.ok(targetFixture, "expected at least one POSIX release target");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-fail-ver-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const tag = `v${readRepoVersion()}`;
  const { releaseDir } = createReleaseAssets(dir, tag, {
    hostPayload: hostBinaryScript("ignored", 1),
    hostTarget: targetFixture,
  });
  const outputDir = join(dir, "packages");

  if (HOST_TARGET) {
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
  } else {
    const mod = await import("./package-binaries.mjs");
    await assert.rejects(
      async () =>
        await mod.packageBinaries({
          tag,
          releaseDir,
          outputDir,
          hostPlatform: targetFixture.os,
          hostArch: targetFixture.cpu,
        }),
      (error) => {
        assert.ok(error instanceof Error && error.message.trim().length > 0);
        return true;
      },
    );
  }
  assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
});

test(
  "verifyHostBinaryVersion scrubs secret env vars, closes stdin, and runs in binary 0o700 stage dir",
  { skip: POSIX_SKIP },
  (t) => {
    const targetFixture = HOST_TARGET ?? RELEASE_TARGETS.find((entry) => entry.os !== "win32");
    assert.ok(targetFixture, "expected at least one POSIX release target");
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

    const { releaseDir, assets } = createReleaseAssets(dir, tag, {
      hostPayload,
      hostTarget: targetFixture,
    });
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

    const result = HOST_TARGET
      ? runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, envWithSecrets, {
          cwd: callerCwd,
          input: "secret-caller-stdin-payload\n",
        })
      : spawnSync(
          process.execPath,
          [
            "--input-type=module",
            "-e",
            `const mod = await import(${JSON.stringify(pathToFileURL(REAL_SCRIPT).href)}); await mod.packageBinaries(${JSON.stringify({
              tag,
              releaseDir,
              outputDir,
              hostPlatform: targetFixture.os,
              hostArch: targetFixture.cpu,
            })});`,
          ],
          {
            env: envWithSecrets,
            encoding: "utf8",
            cwd: callerCwd,
            input: "secret-caller-stdin-payload\n",
          },
        );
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

    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"), targetFixture);
  },
);

test(
  "packageBinaries enforces hostVersionTimeoutMs and leaves outputDir empty on timeout",
  { skip: POSIX_SKIP },
  async (t) => {
    const targetFixture = HOST_TARGET ?? RELEASE_TARGETS.find((entry) => entry.os !== "win32");
    assert.ok(targetFixture, "expected at least one POSIX release target");
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-timeout-opt-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir } = createReleaseAssets(dir, tag, {
      hostPayload: "#!/bin/sh\nexec sleep 5\n",
      hostTarget: targetFixture,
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
          hostPlatform: targetFixture.os,
          hostArch: targetFixture.cpu,
        }),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(
          error.message.includes(targetFixture.binary),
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
  "verifyHostBinaryVersion defaults timeout to 10_000ms, maxBuffer to 1 MiB, and reports ETIMEDOUT with executable, deadline, and cause",
  async () => {
    const mod = await import("./package-binaries.mjs");
    const executable = join(tmpdir(), "orno-default-timeout-probe");
    const resolvedExecutable = resolve(executable);
    const calls = [];
    const timeoutCause = Object.assign(new Error("spawnSync orno ETIMEDOUT"), {
      code: "ETIMEDOUT",
      signal: "SIGKILL",
    });
    const startMs = Date.now();

    await assert.rejects(
      async () =>
        await mod.verifyHostBinaryVersion(executable, "1.0.0", {
          execFile(file, args, opts) {
            calls.push({ file, args, opts });
            throw timeoutCause;
          },
        }),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(
          error.message.includes(resolvedExecutable),
          `expected timeout error to name executable, got: ${error.message}`,
        );
        assert.match(error.message, /10[_,]?000\s*(?:ms|milliseconds?)/i);
        assert.equal(error.cause, timeoutCause);
        return true;
      },
    );

    const elapsedMs = Date.now() - startMs;
    assert.ok(elapsedMs < 1_000, `expected instant seam check, elapsed ${elapsedMs}ms`);
    assert.equal(calls.length, 1);
    assert.equal(calls[0].file, resolvedExecutable);
    assert.deepEqual(calls[0].args, ["--version"]);
    assert.equal(calls[0].opts.timeout, 10_000);
    assert.equal(calls[0].opts.maxBuffer, 1024 * 1024);
    assert.equal(calls[0].opts.killSignal, "SIGKILL");
    assert.equal(calls[0].opts.cwd, dirname(resolvedExecutable));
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

test("importing package-binaries.mjs does not execute CLI packaging and exports expected API", async () => {
  const mod = await import("./package-binaries.mjs");

  assert.equal(typeof mod.readCargoWorkspaceVersion, "function");
  assert.equal(typeof mod.parseSha256Sidecar, "function");
  assert.equal(typeof mod.verifyRepoManifests, "function");
  assert.equal(typeof mod.verifyHostBinaryVersion, "function");
  assert.equal(typeof mod.publishPackedTarballs, "function");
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

test("importing package-binaries.mjs with query or hash suffix stays inert even when argv[1] matches script", () => {
  const baseUrl = pathToFileURL(REAL_SCRIPT).href;
  for (const suffix of ["?cacheBust=1", "#frag"]) {
    const code = [
      `process.argv[1] = ${JSON.stringify(REAL_SCRIPT)};`,
      "process.argv.splice(2);",
      `const mod = await import(${JSON.stringify(`${baseUrl}${suffix}`)});`,
      'if (typeof mod.packageBinaries !== "function") throw new Error("missing packageBinaries export");',
      'console.log("inert-ok");',
    ].join(" ");
    const result = spawnSync(process.execPath, ["--input-type=module", "-e", code], {
      encoding: "utf8",
    });
    assert.equal(
      result.status,
      0,
      `expected query/hash import (${suffix}) to remain inert:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
    );
    assert.equal(result.stderr, "", `expected empty stderr for ${suffix}`);
    assert.equal(result.stdout.trim(), "inert-ok");
  }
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

test(
  "CLI entrypoint guard executes when invoked through a symlink with --preserve-symlinks-main",
  { skip: POSIX_SKIP },
  (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-preserve-symlinks-main-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const linkPath = join(dir, "package-binaries-link.mjs");
    symlinkSync(REAL_SCRIPT, linkPath);

    const result = spawnSync(process.execPath, ["--preserve-symlinks-main", linkPath], {
      encoding: "utf8",
    });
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

test("readCargoWorkspaceVersion accepts dotted version after an implicit workspace.package parent", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-implicit-parent-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const version = "3.2.1";
  const { repoDir } = createTempRepoFixture(dir, {
    cargoVersion: version,
    sdkVersion: version,
    copyScript: false,
    cargoTomlContent: [
      "[workspace.package.metadata]",
      'version = "9.9.9"',
      "",
      "[workspace]",
      "members = []",
      `package.version = "${version}"`,
      "",
    ].join("\n"),
  });

  assert.equal(mod.readCargoWorkspaceVersion(join(repoDir, "Cargo.toml")), version);
  mod.verifyRepoManifests(version, repoDir);
});

test("readCargoWorkspaceVersion reports specific dotted version errors after an implicit workspace.package parent", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-implicit-diagnostics-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const manifestPrefix = '[workspace.package.metadata]\nversion = "9.9.9"\n[workspace]\n';

  await t.test("reports the repeated version as a duplicate key", () => {
    assertCargoTomlRejected(mod, dir, [
      [
        "duplicate-after-implicit-parent",
        manifestPrefix + 'package.version = "3.2.1"\npackage."version" = "3.2.1"\n',
        /duplicate[^\n]*key\s+["']?version\b/i,
      ],
    ]);
  });

  await t.test("reports the numeric version as an invalid version value", () => {
    assertCargoTomlRejected(mod, dir, [
      [
        "numeric-after-implicit-parent",
        manifestPrefix + "package.version = 321\n",
        /invalid version value[^\n]*version must be a (?:TOML )?string/i,
      ],
    ]);
  });

  await t.test("reports the later explicit workspace.package header as a reopened table", () => {
    assertCargoTomlRejected(mod, dir, [
      [
        "header-after-implicit-parent-and-dotted-version",
        manifestPrefix + 'package.version = "3.2.1"\n[workspace.package]\nedition = "2024"\n',
        /(?:duplicate|reopened)[^\n]*\[workspace\.package\][^\n]*table header/i,
      ],
    ]);
  });
});

test("readCargoWorkspaceVersion rejects explicit redefinition, missing, duplicate, and invalid dotted versions", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-parent-controls-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  assertCargoTomlRejected(mod, dir, [
    [
      "explicit-parent-even-without-version",
      '[workspace.package]\nedition = "2024"\n[workspace]\npackage.version = "3.2.1"\n',
      /reopen|already defined|redefin|conflict/i,
    ],
    [
      "missing-version-despite-descendant",
      '[workspace.package.metadata]\nversion = "9.9.9"\n[workspace]\nmembers = []\n',
      /missing version/i,
    ],
    [
      "duplicate-dotted-version",
      '[workspace]\npackage.version = "3.2.1"\npackage."version" = "3.2.1"\n',
      /duplicate|already defined|redefin/i,
    ],
    [
      "non-string-dotted-version",
      "[workspace]\npackage.version = 321\n",
      /must be a (?:TOML )?string/i,
    ],
  ]);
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
      /duplicate|reopen|already defined|redefin/i,
    ],
    ["integer-version", "[workspace.package]\nversion = 123\n"],
    ["boolean-version", "[workspace.package]\nversion = true\n"],
    ["array-version", '[workspace.package]\nversion = ["1.2.3"]\n'],
    ["empty-basic-version", '[workspace.package]\nversion = ""\n', /single-line|non-empty|invalid/i],
    ["empty-literal-version", "[workspace.package]\nversion = ''\n", /single-line|non-empty|invalid/i],
    [
      "empty-multiline-basic-version",
      '[workspace.package]\nversion = """\n"""\n',
      /single-line|non-empty|invalid/i,
    ],
    [
      "empty-multiline-literal-version",
      "[workspace.package]\nversion = '''\n'''\n",
      /single-line|non-empty|invalid/i,
    ],
    [
      "whitespace-single-line-version",
      '[workspace.package]\nversion = "   "\n',
      /single-line|non-empty|invalid/i,
    ],
    [
      "whitespace-multiline-basic-version",
      '[workspace.package]\nversion = """\n   """\n',
      /single-line|non-empty|invalid/i,
    ],
    [
      "decoded-multiline-basic-version",
      '[workspace.package]\nversion = """1.0.0\n2.0.0"""\n',
      /single-line|non-empty|invalid/i,
    ],
    [
      "decoded-multiline-literal-version",
      "[workspace.package]\nversion = '''1.0.0\n2.0.0'''\n",
      /single-line|non-empty|invalid/i,
    ],
    [
      "escaped-lf-version",
      '[workspace.package]\nversion = "1.0.0\\n2.0.0"\n',
      /single-line|non-empty|invalid/i,
    ],
    [
      "escaped-cr-version",
      '[workspace.package]\nversion = "1.0.0\\r2.0.0"\n',
      /single-line|non-empty|invalid/i,
    ],
    [
      "escaped-unicode-lf-version",
      '[workspace.package]\nversion = "1.0.0\\u000a2.0.0"\n',
      /single-line|non-empty|invalid/i,
    ],
    ["unclosed-version-string", '[workspace.package]\nversion = "1.2.3\n'],
    ["trailing-tokens", '[workspace.package]\nversion = "1.2.3" extra\n'],
  ];

  assertCargoTomlRejected(mod, dir, invalidCases);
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
  "CLI packages repo fixture when Cargo.toml uses multiline version string",
  { skip: POSIX_SKIP },
  (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-cli-multiline-ver-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = "2.3.5";
    const tag = `v${version}`;
    const { scriptPath } = createTempRepoFixture(dir, {
      cargoVersion: version,
      sdkVersion: version,
      cargoTomlContent: [
        "[workspace]",
        'resolver = "2"',
        'members = ["crates/orno-core", "crates/orno-cli"]',
        "",
        "[workspace.package]",
        'version = """',
        `${version}"""`,
        'edition = "2024"',
        "",
      ].join("\n"),
    });
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");

    const result = runPackager(scriptPath, tag, releaseDir, outputDir);
    assert.equal(
      result.status,
      0,
      `expected CLI packaging with multiline Cargo.toml version to succeed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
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

test(
  "packageBinaries runs npm pack in a private directory and exposes failure diagnostics on both streams",
  { skip: POSIX_SKIP },
  (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-isolated-pack-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");
    const customStageRoot = join(dir, "custom-stage-root");
    const callerCwd = realpathSync(dir);
    const binDir = join(dir, "npm-fail-bin");
    mkdirSync(binDir, { recursive: true });
    const probeReport = join(dir, "npm-pack-probe.json");

    const probeScriptPath = join(dir, "npm-pack-probe.mjs");
    writeFileSync(
      probeScriptPath,
      `${runNpmPackProbeShim.toString()}\nawait runNpmPackProbeShim();\n`,
      { mode: 0o644 },
    );
    const shimNpm = join(binDir, "npm");
    writeFileSync(
      shimNpm,
      [
        "#!/bin/sh",
        `ORNO_NPM_PACK_PROBE_REPORT=${shellSingleQuote(probeReport)} \\`,
        `exec ${shellSingleQuote(process.execPath)} ${shellSingleQuote(probeScriptPath)} "$@"`,
        "",
      ].join("\n"),
      { mode: 0o755 },
    );
    chmodSync(shimNpm, 0o755);

    const options = {
      tag,
      releaseDir,
      outputDir,
      stageRoot: customStageRoot,
      hostPlatform: "freebsd",
      hostArch: "x64",
    };
    const result = spawnSync(
      process.execPath,
      [
        "--input-type=module",
        "-e",
        `import assert from "node:assert/strict";
         const mod = await import(${JSON.stringify(pathToFileURL(REAL_SCRIPT).href)});
         assert.throws(() => mod.packageBinaries({ ...${JSON.stringify(options)}, warn: () => {} }), (error) => {
           assert.ok(error instanceof Error);
           assert.match(error.message, /exited with status 1/);
           assert.ok(error.cause instanceof Error, "expected npm pack failure to preserve cause");
           assert.equal(error.cause.status, 1);
           return true;
         });`,
      ],
      {
        cwd: callerCwd,
        env: { ...process.env, PATH: `${binDir}${delimiter}${process.env.PATH ?? ""}` },
        encoding: "utf8",
      },
    );
    assert.ifError(result.error);
    assert.equal(result.status, 0, result.stderr);

    const resolvedStageRoot = realpathSync(customStageRoot);
    const report = JSON.parse(readFileSync(probeReport, "utf8"));
    assert.notEqual(report.cwd, callerCwd, "npm pack must run in private packDir, not caller cwd");
    assert.ok(
      isPathInside(report.cwd, resolvedStageRoot),
      `npm pack cwd (${report.cwd}) must be strictly inside staging root (${resolvedStageRoot})`,
    );
    assert.equal(report.cwdMode, 0o700, "npm pack working directory must be mode 0o700");
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
    assert.deepEqual(
      { stdout: result.stdout, stderr: result.stderr },
      {
        stdout: "simulated npm pack stdout diagnostic\n",
        stderr: "simulated npm pack failure diagnostic\n",
      },
    );
  },
);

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
  "rejects Windows .zip archive whose orno.exe member is a Unix symlink before extraction and packing",
  { skip: POSIX_SKIP },
  (t) => {
    const winTarget = RELEASE_TARGETS.find((entry) => entry.os === "win32");
    assert.ok(winTarget, "expected Windows release target");

    const dir = mkdtempSync(join(tmpdir(), "orno-npm-zip-symlink-bin-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const tag = `v${readRepoVersion()}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag, {
      payloadOverrides: { [winTarget.target]: { symlinkTarget: "decoy-target" } },
    });
    const winAsset = assets.get(winTarget.target);

    // Self-check that the generated .zip records a Unix symlink (S_IFLNK) with non-empty target bytes.
    const zipBytes = readFileSync(winAsset.archivePath);
    const eocdOffset = zipBytes.lastIndexOf(Buffer.from([0x50, 0x4b, 0x05, 0x06]));
    assert.notEqual(eocdOffset, -1, "expected EOCD signature in test zip");
    const cdOffset = zipBytes.readUInt32LE(eocdOffset + 16);
    assert.equal(zipBytes.readUInt32LE(cdOffset), 0x02014b50, "expected ZIP central directory entry");
    const versionMadeBy = zipBytes.readUInt16LE(cdOffset + 4);
    const externalAttr = zipBytes.readUInt32LE(cdOffset + 38);
    assert.equal(versionMadeBy >>> 8, 3, "expected Unix creator system in test zip");
    assert.equal((externalAttr >>> 16) & 0o170000, 0o120000, "expected S_IFLNK mode in test zip");
    assert.equal(
      execFileSync(REAL_UNZIP, ["-p", winAsset.archivePath, winTarget.binary], { encoding: "utf8" }),
      "decoy-target",
    );

    const outputDir = join(dir, "packages");
    const probe = createExtractorProbe(dir);
    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
    assert.notEqual(result.status, 0, "expected Unix symlink orno.exe in .zip to be rejected");
    assert.ok(
      `${result.stderr}${result.stdout}`.trim().length > 0,
      "expected diagnostic output when .zip contains symlink binary member",
    );
    assert.deepEqual(
      probe.readInvocations().filter((call) => call.tool === "unzip"),
      [],
      "unzip must not be invoked when .zip central directory contains non-regular orno.exe",
    );
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
  },
);

test(
  "rejects Windows .zip archive containing duplicate orno.exe central directory entries before extraction",
  { skip: POSIX_SKIP },
  (t) => {
    const winTarget = RELEASE_TARGETS.find((entry) => entry.os === "win32");
    assert.ok(winTarget, "expected Windows release target");

    const dir = mkdtempSync(join(tmpdir(), "orno-npm-zip-dup-bin-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const tag = `v${readRepoVersion()}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const winAsset = assets.get(winTarget.target);

    const dupZip = createStoredZipBuffer([
      { name: winTarget.binary, data: "first-win-exe\n" },
      { name: winTarget.binary, data: "second-win-exe\n" },
    ]);
    writeFileSync(winAsset.archivePath, dupZip);
    const newDigest = sha256File(winAsset.archivePath);
    writeFileSync(
      join(releaseDir, `${winAsset.archiveBase}.sha256`),
      `${newDigest}  ${winAsset.archiveName}\n`,
    );

    // Self-check that unzip treats the synthetic archive as valid and concatenates duplicate entries.
    assert.equal(
      execFileSync(REAL_UNZIP, ["-p", winAsset.archivePath, winTarget.binary], { encoding: "utf8" }),
      "first-win-exe\nsecond-win-exe\n",
    );

    const outputDir = join(dir, "packages");
    const probe = createExtractorProbe(dir);
    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
    assert.notEqual(result.status, 0, "expected duplicate orno.exe in .zip to be rejected");
    assert.ok(
      `${result.stderr}${result.stdout}`.trim().length > 0,
      "expected diagnostic output when .zip contains duplicate orno.exe entries",
    );
    assert.deepEqual(
      probe.readInvocations().filter((call) => call.tool === "unzip"),
      [],
      "unzip must not be invoked when .zip central directory contains duplicate orno.exe",
    );
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
  },
);

test(
  "rejects Windows .zip archive whose orno.exe member is a directory entry before extraction",
  { skip: POSIX_SKIP },
  (t) => {
    const winTarget = RELEASE_TARGETS.find((entry) => entry.os === "win32");
    assert.ok(winTarget, "expected Windows release target");

    const dirCases = [
      {
        label: "trailing-slash",
        zipEntry: {
          name: `${winTarget.binary}/`,
          data: Buffer.alloc(0),
          versionMadeBy: 20,
          externalAttributes: 0,
        },
      },
      {
        label: "dos-dir-attr",
        zipEntry: {
          name: winTarget.binary,
          data: "decoy-dir-bytes",
          versionMadeBy: 20,
          externalAttributes: 0x10,
        },
      },
    ];

    for (const { label, zipEntry } of dirCases) {
      const dir = mkdtempSync(join(tmpdir(), `orno-npm-zip-dir-${label}-`));
      t.after(() => rmSync(dir, { recursive: true, force: true }));

      const tag = `v${readRepoVersion()}`;
      const { releaseDir, assets } = createReleaseAssets(dir, tag);
      const winAsset = assets.get(winTarget.target);

      writeFileSync(winAsset.archivePath, createStoredZipBuffer([zipEntry]));
      const newDigest = sha256File(winAsset.archivePath);
      writeFileSync(
        join(releaseDir, `${winAsset.archiveBase}.sha256`),
        `${newDigest}  ${winAsset.archiveName}\n`,
      );

      // Self-check that the crafted archive is structurally valid for unzip.
      execFileSync(REAL_UNZIP, ["-t", winAsset.archivePath], { stdio: "ignore" });

      const outputDir = join(dir, "packages");
      const probe = createExtractorProbe(dir);
      const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);
      assert.notEqual(
        result.status,
        0,
        `expected directory entry (${label}) for orno.exe in .zip to be rejected`,
      );
      assert.ok(
        `${result.stderr}${result.stdout}`.trim().length > 0,
        `expected diagnostic output for .zip directory entry (${label})`,
      );
      assert.deepEqual(
        probe.readInvocations().filter((call) => call.tool === "unzip"),
        [],
        `unzip must not be invoked when .zip central directory has directory entry (${label})`,
      );
      assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
    }
  },
);

test(
  "rejects .tar.gz archive containing duplicate orno members rather than concatenating payloads",
  { skip: POSIX_SKIP },
  (t) => {
    const nonHostUnix = RELEASE_TARGETS.find(
      (entry) => entry.binary === "orno" && (!HOST_TARGET || entry.target !== HOST_TARGET.target),
    );
    assert.ok(nonHostUnix, "expected a non-host unix target");

    const dir = mkdtempSync(join(tmpdir(), "orno-npm-dup-tar-member-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const tag = `v${readRepoVersion()}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const asset = assets.get(nonHostUnix.target);

    const payloadDir1 = join(dir, "dup-payload-1");
    const payloadDir2 = join(dir, "dup-payload-2");
    mkdirSync(payloadDir1, { recursive: true });
    mkdirSync(payloadDir2, { recursive: true });
    writeFileSync(join(payloadDir1, nonHostUnix.binary), "first-orno-payload\n", { mode: 0o755 });
    writeFileSync(join(payloadDir2, nonHostUnix.binary), "second-orno-payload\n", { mode: 0o755 });

    const rawTarPath = join(dir, "duplicate-member.tar");
    execFileSync(REAL_TAR, ["-cf", rawTarPath, "-C", payloadDir1, nonHostUnix.binary]);
    execFileSync(REAL_TAR, ["-rf", rawTarPath, "-C", payloadDir2, nonHostUnix.binary]);
    writeFileSync(asset.archivePath, gzipSync(readFileSync(rawTarPath)));

    const newDigest = sha256File(asset.archivePath);
    writeFileSync(
      join(releaseDir, `${asset.archiveBase}.sha256`),
      `${newDigest}  ${asset.archiveName}\n`,
    );

    const outputDir = join(dir, "packages");
    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir);
    assert.notEqual(result.status, 0, "expected duplicate orno member in .tar.gz to be rejected");
    assert.ok(
      `${result.stderr}${result.stdout}`.trim().length > 0,
      "expected diagnostic output when .tar.gz contains duplicate orno members",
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
      mod.packageBinaries({
        tag,
        releaseDir,
        outputDir,
        stageRoot: customStageRoot,
      });
    } finally {
      if (prevPath === undefined) delete process.env.PATH;
      else process.env.PATH = prevPath;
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
  const observedStageNames = [];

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
      const name = basename(filePath);
      if (dirname(filePath) === outputDir && STAGE_TEMP_NAME_RE.test(name)) {
        observedStageNames.push(name);
        if (observedStageNames.length === 3) {
          thirdStageFds.add(fd);
        }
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

  assert.ok(observedStageNames.length > 0, "expected EXDEV staging temp files to be created");
  for (const stageName of observedStageNames) {
    assert.match(stageName, STAGE_TEMP_NAME_RE, `expected short staged temp name, got ${stageName}`);
    assert.equal(stageName.endsWith(".tmp"), true, `expected staged name ${stageName} to end with .tmp`);
    assert.equal(stageName.endsWith(".tgz"), false, `expected staged name ${stageName} not to end with .tgz`);
  }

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
    "outputDir must contain zero .orno-pub-* or .orno-publish.lock leftovers",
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

  const observedStageNames = [];
  const observedBackupNames = [];
  const fsOps = {
    renameSync(from, to) {
      const fromName = basename(from);
      const toName = basename(to);
      if (dirname(to) === outputDir && STAGE_TEMP_NAME_RE.test(toName)) {
        observedStageNames.push(toName);
      }
      if (dirname(to) === outputDir && BACKUP_TEMP_NAME_RE.test(toName)) {
        observedBackupNames.push(toName);
      }
      if (
        dirname(from) === outputDir &&
        STAGE_TEMP_NAME_RE.test(fromName) &&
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

  assert.ok(observedStageNames.length > 0, "expected staged temp filenames");
  for (const name of observedStageNames) {
    assert.match(name, STAGE_TEMP_NAME_RE, `expected short staged temp name, got ${name}`);
    assert.equal(name.endsWith(".tmp"), true, `expected ${name} to end with .tmp`);
    assert.equal(name.endsWith(".tgz"), false, `expected ${name} not to end with .tgz`);
  }
  assert.ok(observedBackupNames.length > 0, "expected backup temp filenames");
  for (const name of observedBackupNames) {
    assert.match(name, BACKUP_TEMP_NAME_RE, `expected short backup temp name, got ${name}`);
    assert.equal(name.endsWith(".bak"), true, `expected ${name} to end with .bak`);
    assert.equal(name.endsWith(".tgz"), false, `expected ${name} not to end with .tgz`);
  }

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
    "outputDir must contain zero .orno-pub-* or .orno-publish.lock leftovers after rollback",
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
    "outputDir must contain zero .orno-pub-* or .orno-publish.lock leftovers",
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
    "outputDir must contain zero .orno-pub-* or .orno-publish.lock leftovers",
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

test("publishPackedTarballs retains unrestored backup and reports backup path when both commit and restore fail with EIO", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-double-eio-"));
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

  const prior0 = Buffer.from("prior-tarball-0-must-survive");
  const prior1 = Buffer.from("prior-tarball-1-restorable");
  const prior2 = Buffer.from("prior-tarball-2-untouched");
  const unrelatedBytes = Buffer.from("keep-unrelated");
  writeFileSync(join(outputDir, expectedNames[0]), prior0);
  writeFileSync(join(outputDir, expectedNames[1]), prior1);
  writeFileSync(join(outputDir, expectedNames[2]), prior2);
  writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

  let retainedBackupPath0 = null;
  const observedStageNames = [];
  const fsOps = {
    renameSync(from, to) {
      if (dirname(to) === outputDir && STAGE_TEMP_NAME_RE.test(basename(to))) {
        observedStageNames.push(basename(to));
      }
      if (from === join(outputDir, expectedNames[0]) && BACKUP_TEMP_NAME_RE.test(basename(to))) {
        retainedBackupPath0 = to;
      }
      if (
        dirname(from) === outputDir &&
        STAGE_TEMP_NAME_RE.test(basename(from)) &&
        to === join(outputDir, expectedNames[1])
      ) {
        throw Object.assign(new Error("EIO: simulated commit failure on target 2"), {
          code: "EIO",
        });
      }
      if (
        retainedBackupPath0 &&
        from === retainedBackupPath0 &&
        to === join(outputDir, expectedNames[0])
      ) {
        throw Object.assign(new Error("EIO: simulated restore failure on target 1"), {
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
      assert.ok(retainedBackupPath0, "expected target 1 backup path to be created before commit");
      assert.ok(
        error.message.includes("EIO: simulated commit failure on target 2"),
        `expected error message to include commit failure, got: ${error.message}`,
      );
      assert.ok(
        error.message.includes(join(outputDir, expectedNames[0])),
        `expected error message to include destination path ${join(outputDir, expectedNames[0])}, got: ${error.message}`,
      );
      assert.ok(
        error.message.includes("EIO: simulated restore failure on target 1"),
        `expected error message to include restore failure, got: ${error.message}`,
      );
      assert.ok(
        error.message.includes(retainedBackupPath0),
        `expected error message to include retained backup path ${retainedBackupPath0}, got: ${error.message}`,
      );
      assert.match(error.message, /\.orno-pub-[^/]+-\d+\.bak/);
      assert.ok(error.cause instanceof Error, "expected error to preserve commit cause");
      assert.equal(error.cause.code, "EIO");
      assert.equal(error.cause.message, "EIO: simulated commit failure on target 2");
      return true;
    },
  );

  assert.ok(retainedBackupPath0);
  assert.match(basename(retainedBackupPath0), BACKUP_TEMP_NAME_RE);
  assert.equal(
    basename(retainedBackupPath0).endsWith(".bak"),
    true,
    `expected retained backup ${retainedBackupPath0} to end with .bak`,
  );
  assert.equal(
    basename(retainedBackupPath0).endsWith(".tgz"),
    false,
    `expected retained backup ${retainedBackupPath0} not to end with .tgz`,
  );
  for (const stageName of observedStageNames) {
    assert.match(stageName, STAGE_TEMP_NAME_RE, `expected short staged temp name, got ${stageName}`);
    assert.equal(stageName.endsWith(".tmp"), true, `expected ${stageName} to end with .tmp`);
  }
  assert.equal(existsSync(retainedBackupPath0), true, "unrestored backup file must remain on disk");
  assert.ok(
    readFileSync(retainedBackupPath0).equals(prior0),
    "retained backup file must preserve exact original bytes",
  );
  assert.ok(
    readFileSync(join(outputDir, expectedNames[1])).equals(prior1),
    "target 2 backup must still be restored",
  );
  assert.ok(
    readFileSync(join(outputDir, expectedNames[2])).equals(prior2),
    "uncommitted target 3 must remain untouched",
  );
  assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes));
  assert.deepEqual(
    readdirSync(outputDir).filter((name) => STAGE_TEMP_NAME_RE.test(name)),
    [],
    "no .orno-pub-*.tmp temp files may remain after rollback",
  );
  assert.deepEqual(
    readdirSync(outputDir).filter((name) => name.startsWith(".orno-")),
    [basename(retainedBackupPath0)],
    "only the unrestored backup may remain in outputDir (lock and temp files must be removed)",
  );
});

test("publishPackedTarballs rejects pre-existing non-regular directory destination upfront without modifying files or leaving temps", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-nonregular-dir-"));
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

  const prior0 = Buffer.from("prior-regular-0");
  writeFileSync(join(outputDir, expectedNames[0]), prior0);
  const existingDirDest = join(outputDir, expectedNames[1]);
  mkdirSync(existingDirDest);
  writeFileSync(join(existingDirDest, "keep.txt"), "keep-dir-content");
  const unrelatedBytes = Buffer.from("keep-unrelated");
  writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

  await assert.rejects(
    async () => await mod.publishPackedTarballs(packDir, outputDir, expectedNames),
    (error) => {
      assert.ok(error instanceof Error);
      assert.ok(
        error.message.includes("non-regular"),
        `expected non-regular destination error, got: ${error.message}`,
      );
      return true;
    },
  );

  assert.ok(
    readFileSync(join(outputDir, expectedNames[0])).equals(prior0),
    "pre-existing regular destination must not be modified",
  );
  assert.equal(lstatSync(existingDirDest).isDirectory(), true, "existing directory must remain intact");
  assert.equal(readFileSync(join(existingDirDest, "keep.txt"), "utf8"), "keep-dir-content");
  assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes));
  assert.deepEqual(
    readdirSync(outputDir).filter((name) => name.startsWith(".orno-")),
    [],
    "zero .orno-pub-* or .orno-publish.lock entries may remain on upfront rejection",
  );
  assert.deepEqual(readdirSync(packDir).sort(), [...expectedNames].sort());
});

test(
  "publishPackedTarballs rejects pre-existing symlink destination upfront without modifying files",
  { skip: POSIX_SKIP },
  async (t) => {
    const mod = await import("./package-binaries.mjs");
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-nonregular-symlink-"));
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

    const prior0 = Buffer.from("prior-regular-0");
    writeFileSync(join(outputDir, expectedNames[0]), prior0);
    const decoyTarget = join(dir, "decoy-target.tgz");
    writeFileSync(decoyTarget, "decoy");
    symlinkSync(decoyTarget, join(outputDir, expectedNames[1]));

    await assert.rejects(
      async () => await mod.publishPackedTarballs(packDir, outputDir, expectedNames),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(
          error.message.includes("non-regular"),
          `expected non-regular destination error, got: ${error.message}`,
        );
        return true;
      },
    );

    assert.ok(readFileSync(join(outputDir, expectedNames[0])).equals(prior0));
    assert.equal(lstatSync(join(outputDir, expectedNames[1])).isSymbolicLink(), true);
    assert.deepEqual(
      readdirSync(outputDir).filter((name) => name.startsWith(".orno-")),
      [],
    );
    assert.deepEqual(readdirSync(packDir).sort(), [...expectedNames].sort());
  },
);

test("publishPackedTarballs deletes remaining backups and EXDEV copies when first backup deletion fails", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-cleanup-partial-fail-"));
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
  const newPayloads = expectedNames.map((_, i) => Buffer.from(`fresh-cleanup-${i}`));
  for (let i = 0; i < expectedNames.length; i++) {
    writeFileSync(join(packDir, expectedNames[i]), newPayloads[i]);
    writeFileSync(join(outputDir, expectedNames[i]), Buffer.from(`stale-cleanup-${i}`));
  }

  const failedCleanupPaths = [];
  const observedStageNames = [];
  const backupPathByTarget = new Map();
  const maybeFailBackupCleanup = (targetPath) => {
    if (dirname(targetPath) !== outputDir || !BACKUP_TEMP_NAME_RE.test(basename(targetPath))) {
      return;
    }
    if (targetPath === backupPathByTarget.get(expectedNames[0])) {
      failedCleanupPaths.push(targetPath);
      throw Object.assign(new Error("EIO: simulated backup cleanup failure on target 1"), {
        code: "EIO",
      });
    }
    if (targetPath === backupPathByTarget.get(expectedNames[1])) {
      failedCleanupPaths.push(targetPath);
      throw Object.assign(new Error("EIO: simulated backup cleanup failure on target 2"), {
        code: "EIO",
      });
    }
  };

  const fsOps = {
    renameSync(from, to) {
      if (dirname(from) === packDir) {
        throw Object.assign(new Error("EXDEV: cross-device link not permitted"), {
          code: "EXDEV",
        });
      }
      if (dirname(from) === outputDir && BACKUP_TEMP_NAME_RE.test(basename(to))) {
        backupPathByTarget.set(basename(from), to);
      }
      if (dirname(from) === outputDir && STAGE_TEMP_NAME_RE.test(basename(from))) {
        observedStageNames.push(basename(from));
      }
      return renameSync(from, to);
    },
    rmSync(targetPath, ...rest) {
      maybeFailBackupCleanup(targetPath);
      return rmSync(targetPath, ...rest);
    },
  };

  await assert.rejects(
    async () => await mod.publishPackedTarballs(packDir, outputDir, expectedNames, fsOps),
    (error) => {
      assert.ok(error instanceof Error);
      assert.equal(error.code, "EIO");
      assert.match(error.message, /Published tarballs to .*failed to remove temporary files/i);
      assert.match(error.message, /simulated backup cleanup failure on target 1/);
      assert.equal(failedCleanupPaths.length, 2, "expected both failing backup cleanup paths");
      for (const failedPath of failedCleanupPaths) {
        assert.ok(
          error.message.includes(failedPath),
          `expected error message to include failed cleanup path ${failedPath}, got: ${error.message}`,
        );
      }
      assert.ok(error.cause instanceof Error, "expected error to preserve first cleanup cause");
      assert.equal(error.cause.code, "EIO");
      assert.match(error.cause.message, /simulated backup cleanup failure on target 1/);
      return true;
    },
  );

  for (let i = 0; i < expectedNames.length; i++) {
    assert.ok(
      readFileSync(join(outputDir, expectedNames[i])).equals(newPayloads[i]),
      `committed ${expectedNames[i]} must match new payload`,
    );
  }
  assert.deepEqual(
    listTgzFiles(outputDir),
    [...expectedNames].sort(),
    "outputDir must contain only the 4 committed .tgz tarballs (retained backups must not end in .tgz)",
  );
  const remainingBackups = readdirSync(outputDir)
    .filter((name) => BACKUP_TEMP_NAME_RE.test(name))
    .sort();
  assert.equal(
    remainingBackups.length,
    2,
    `expected only the failing target 1 and target 2 backups to remain, got ${JSON.stringify(remainingBackups)}`,
  );
  for (const backupName of remainingBackups) {
    assert.match(backupName, BACKUP_TEMP_NAME_RE);
    assert.equal(backupName.endsWith(".bak"), true, `expected ${backupName} to end with .bak`);
    assert.equal(backupName.endsWith(".tgz"), false, `expected ${backupName} not to end with .tgz`);
  }
  for (const stageName of observedStageNames) {
    assert.match(stageName, STAGE_TEMP_NAME_RE);
    assert.equal(stageName.endsWith(".tmp"), true, `expected ${stageName} to end with .tmp`);
  }
  const backup0Name = basename(backupPathByTarget.get(expectedNames[0]));
  const backup1Name = basename(backupPathByTarget.get(expectedNames[1]));
  assert.deepEqual(
    remainingBackups,
    [backup0Name, backup1Name].sort(),
    `expected only target 1 and target 2 backups to remain, got ${JSON.stringify(remainingBackups)}`,
  );
  assert.deepEqual(
    readdirSync(outputDir).filter((name) => name.startsWith(".orno-")).sort(),
    [backup0Name, backup1Name].sort(),
    "no .orno-pub-*.tmp or .orno-publish.lock entries may remain",
  );
  assert.deepEqual(
    readdirSync(packDir),
    [],
    "EXDEV source copies in packDir must still be deleted after backup cleanup failure",
  );
});

test(
  "publishPackedTarballs rejects symlink-aliased packDir and outputDir upfront without creating temps or mutating files",
  { skip: POSIX_SKIP },
  async (t) => {
    const mod = await import("./package-binaries.mjs");
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-symlink-alias-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const realDir = join(dir, "real-dir");
    mkdirSync(realDir, { recursive: true });
    const payload = Buffer.from("symlink-alias-tarball");
    writeFileSync(join(realDir, "a.tgz"), payload);

    const assertSymlinkAliasRejected = (srcDir, destDir, label) => {
      assert.throws(
        () => mod.publishPackedTarballs(srcDir, destDir, ["a.tgz"]),
        (error) => {
          assert.ok(error instanceof Error, `${label}: expected Error`);
          assert.match(
            error.message,
            /packDir|outputDir|same directory|identical|distinct/i,
            `${label}: unexpected error message: ${error.message}`,
          );
          return true;
        },
      );
    };

    const outputAlias = join(dir, "output-alias");
    symlinkSync(realDir, outputAlias);

    assertSymlinkAliasRejected(realDir, outputAlias, "outputDir symlink pointing to packDir");
    assert.ok(readFileSync(join(realDir, "a.tgz")).equals(payload));
    assert.deepEqual(readdirSync(realDir), ["a.tgz"]);

    const packAlias = join(dir, "pack-alias");
    symlinkSync(realDir, packAlias);
    assertSymlinkAliasRejected(packAlias, realDir, "packDir symlink pointing to outputDir");
    assert.ok(readFileSync(join(realDir, "a.tgz")).equals(payload));
    assert.deepEqual(readdirSync(realDir), ["a.tgz"]);
  },
);

test("verifyHostBinaryVersion rejects non-integer, non-positive, and non-finite timeoutMs values with RangeError", async () => {
  const mod = await import("./package-binaries.mjs");
  const dummyExecutable = join(tmpdir(), "orno-invalid-timeout-probe");

  for (const invalidTimeout of [0.5, 1.5, 0, -1, NaN, Infinity, -Infinity, "500"]) {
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

test("verifyHostBinaryVersion defaults nullish timeoutMs (null and undefined) to 10_000ms", async () => {
  const mod = await import("./package-binaries.mjs");
  const executable = join(tmpdir(), "orno-nullish-timeout-probe");
  const resolvedExecutable = resolve(executable);

  for (const timeoutMs of [null, undefined]) {
    const calls = [];
    await mod.verifyHostBinaryVersion(executable, "1.0.0", {
      timeoutMs,
      execFile(file, args, opts) {
        calls.push({ file, args, opts });
        return "orno 1.0.0\n";
      },
    });
    assert.equal(calls.length, 1);
    assert.equal(calls[0].file, resolvedExecutable);
    assert.deepEqual(calls[0].args, ["--version"]);
    assert.equal(calls[0].opts.timeout, 10_000);
  }
});

test(
  "verifyHostBinaryVersion resolves relative executable path and runs it with cwd equal to its directory",
  { skip: POSIX_SKIP },
  async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-rel-exec-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const subDir = join(dir, "subdir");
    mkdirSync(subDir, { recursive: true });
    const absExecutable = join(subDir, "orno");
    const cwdReport = join(dir, "reported-cwd.txt");
    writeFileSync(
      absExecutable,
      [
        "#!/bin/sh",
        `pwd -P > ${shellSingleQuote(cwdReport)}`,
        "printf 'orno 1.2.3\\n'",
        "",
      ].join("\n"),
      { mode: 0o755 },
    );
    chmodSync(absExecutable, 0o755);

    const relExecutable = relative(process.cwd(), absExecutable);
    assert.equal(isAbsolute(relExecutable), false, "expected a relative executable path");

    const mod = await import("./package-binaries.mjs");
    await mod.verifyHostBinaryVersion(relExecutable, "1.2.3");
    assert.equal(readFileSync(cwdReport, "utf8").trim(), realpathSync(subDir));
  },
);

test("verifyHostBinaryVersion resolves relative executable path via execFile seam", async () => {
  const mod = await import("./package-binaries.mjs");
  const relExecutable = join("subdir", "orno");
  const expectedResolved = resolve(relExecutable);
  let recordedCall = null;

  await mod.verifyHostBinaryVersion(relExecutable, "1.2.3", {
    execFile(file, args, opts) {
      recordedCall = { file, args, opts };
      return "orno 1.2.3\n";
    },
  });

  assert.ok(recordedCall);
  assert.equal(recordedCall.file, expectedResolved);
  assert.deepEqual(recordedCall.args, ["--version"]);
  assert.equal(recordedCall.opts.cwd, dirname(expectedResolved));
});

test("verifyHostBinaryVersion reports ENOBUFS rather than external signal termination when both code and signal are set", async () => {
  const mod = await import("./package-binaries.mjs");
  const executable = join(tmpdir(), "orno-enobufs-probe");
  const resolvedExecutable = resolve(executable);
  const enobufsCause = Object.assign(new Error("spawnSync orno ENOBUFS"), {
    code: "ENOBUFS",
    signal: "SIGKILL",
  });

  await assert.rejects(
    async () =>
      await mod.verifyHostBinaryVersion(executable, "1.0.0", {
        execFile() {
          throw enobufsCause;
        },
      }),
    (error) => {
      assert.ok(error instanceof Error);
      assert.ok(
        error.message.includes(resolvedExecutable),
        `expected error to name executable, got: ${error.message}`,
      );
      assert.match(error.message, /ENOBUFS/);
      assert.doesNotMatch(
        error.message,
        /terminated by signal/i,
        `ENOBUFS must not be misclassified as external signal termination: ${error.message}`,
      );
      assert.equal(error.cause, enobufsCause);
      return true;
    },
  );
});

test("verifyHostBinaryVersion preserves head and tail of oversized stderr within 8192 characters via execFile seam", async () => {
  const mod = await import("./package-binaries.mjs");
  const executable = join(tmpdir(), "orno-stderr-cap-probe");
  const resolvedExecutable = resolve(executable);

  const cases = [
    {
      label: "string-stderr",
      stderr: `HEAD_SENTINEL:${"A".repeat(8192)}MIDDLE_NOISE_SENTINEL${"B".repeat(12_000)}:END_TAIL_SENTINEL`,
      headMarker: "HEAD_SENTINEL",
      tailMarker: "END_TAIL_SENTINEL",
      forbiddenMarker: "MIDDLE_NOISE_SENTINEL",
    },
    {
      label: "buffer-stderr",
      stderr: Buffer.from(
        `HEAD_SENTINEL:${"C".repeat(8192)}MIDDLE_NOISE_SENTINEL${"D".repeat(12_000)}:END_TAIL_SENTINEL`,
      ),
      headMarker: "HEAD_SENTINEL",
      tailMarker: "END_TAIL_SENTINEL",
      forbiddenMarker: "MIDDLE_NOISE_SENTINEL",
    },
  ];

  for (const { label, stderr, headMarker, tailMarker, forbiddenMarker } of cases) {
    const cause = Object.assign(new Error(`spawnSync orno failed (${label})`), {
      status: 1,
      stderr,
    });
    const startMs = Date.now();

    await assert.rejects(
      async () =>
        await mod.verifyHostBinaryVersion(executable, "1.0.0", {
          execFile() {
            throw cause;
          },
        }),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(
          error.message.includes(resolvedExecutable),
          `expected error to name executable (${label}), got: ${error.message}`,
        );
        assert.ok(
          error.message.includes(headMarker),
          `expected error to preserve leading stderr (${label})`,
        );
        assert.ok(
          error.message.includes(tailMarker),
          `expected error to preserve trailing stderr (${label})`,
        );
        assert.ok(
          error.message.includes("...[truncated]..."),
          `expected error to include truncation marker (${label})`,
        );
        assert.equal(
          error.message.includes(forbiddenMarker),
          false,
          `expected formatted stderr (${label}) to omit middle noise`,
        );
        const stderrMatch = /\(stderr:\s*([\s\S]*?)\)/.exec(error.message);
        assert.ok(stderrMatch, `expected formatted stderr wrapper (${label}), got: ${error.message}`);
        assert.ok(
          stderrMatch[1].length <= 8192,
          `expected formatted stderr excerpt <= 8192 chars (${label}), got ${stderrMatch[1].length}`,
        );
        assert.ok(
          error.message.length < 9000,
          `expected bounded error length < 9000 (${label}), got ${error.message.length}`,
        );
        assert.equal(error.cause, cause);
        return true;
      },
    );

    const elapsedMs = Date.now() - startMs;
    assert.ok(elapsedMs < 1_000, `expected instant seam check (${label}), elapsed ${elapsedMs}ms`);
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
    const targetFixture = HOST_TARGET ?? RELEASE_TARGETS.find((entry) => entry.os !== "win32");
    assert.ok(targetFixture, "expected at least one POSIX release target");
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-pkg-sigkill-timeout-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir } = createReleaseAssets(dir, tag, {
      hostPayload: "#!/bin/sh\ntrap '' TERM\nexec sleep 10\n",
      hostTarget: targetFixture,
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
          hostPlatform: targetFixture.os,
          hostArch: targetFixture.cpu,
        }),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(
          error.message.includes(targetFixture.binary),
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
      mod.packageBinaries({
        tag,
        releaseDir,
        outputDir,
        stageRoot: null,
      });
    } finally {
      if (prevPath === undefined) delete process.env.PATH;
      else process.env.PATH = prevPath;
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
      mod.packageBinaries({
        tag,
        releaseDir,
        outputDir,
        stageRoot: null,
      });
    } finally {
      if (prevPath === undefined) delete process.env.PATH;
      else process.env.PATH = prevPath;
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

test(
  "trims whitespace-only ORNO_PACK_STAGE_DIR and falls back to tmpdir()",
  { skip: POSIX_SKIP },
  (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-whitespace-stage-env-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");
    const callerCwd = join(dir, "caller-cwd");
    mkdirSync(callerCwd, { recursive: true });

    const probe = createExtractorProbe(dir);
    const result = runPackager(
      REAL_SCRIPT,
      tag,
      releaseDir,
      outputDir,
      {
        ...probe.env,
        ORNO_PACK_STAGE_DIR: "   ",
      },
      { cwd: callerCwd },
    );
    assert.equal(
      result.status,
      0,
      `expected packaging with whitespace ORNO_PACK_STAGE_DIR to fall back cleanly:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
    );
    assert.deepEqual(
      readdirSync(callerCwd),
      [],
      "whitespace ORNO_PACK_STAGE_DIR must not create directories under caller cwd",
    );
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

    // Verify whitespace-padded valid ORNO_PACK_STAGE_DIR trims and stages inside customStageDir.
    const paddedRootDir = mkdtempSync(join(tmpdir(), "orno-npm-padded-stage-env-"));
    t.after(() => rmSync(paddedRootDir, { recursive: true, force: true }));

    const customStageDir = join(paddedRootDir, "custom-padded-stage", "nested");
    const paddedOutputDir = join(paddedRootDir, "packages");
    const paddedCallerCwd = join(paddedRootDir, "caller-cwd");
    mkdirSync(paddedCallerCwd, { recursive: true });

    const paddedProbe = createExtractorProbe(paddedRootDir, { stageRoot: customStageDir });
    const paddedResult = runPackager(
      REAL_SCRIPT,
      tag,
      releaseDir,
      paddedOutputDir,
      {
        ...paddedProbe.env,
        ORNO_PACK_STAGE_DIR: `  ${customStageDir}  `,
      },
      { cwd: paddedCallerCwd },
    );
    assert.equal(
      paddedResult.status,
      0,
      `expected packaging with whitespace-padded ORNO_PACK_STAGE_DIR to succeed:\nstdout: ${paddedResult.stdout}\nstderr: ${paddedResult.stderr}`,
    );
    assert.deepEqual(
      readdirSync(paddedCallerCwd),
      [],
      "whitespace-padded ORNO_PACK_STAGE_DIR must not create directories under caller cwd",
    );
    assert.equal(
      existsSync(customStageDir),
      true,
      `expected trimmed ORNO_PACK_STAGE_DIR ${customStageDir} to be created and used`,
    );
    const paddedInvocations = paddedProbe.readInvocations();
    assert.equal(paddedInvocations.length, RELEASE_TARGETS.length);
    for (const call of paddedInvocations) {
      const privateStagingDir = call.ancestorModes.find((entry) => entry.mode === 0o700);
      assert.ok(
        privateStagingDir,
        `expected 0o700 staging dir strictly inside ${customStageDir}, got ${JSON.stringify(call)}`,
      );
      assert.equal(existsSync(privateStagingDir.dir), false, "staging root temp dir must be cleaned up");
    }
    assert.deepEqual(readdirSync(customStageDir), []);
    assertPackedPackagesValid(
      paddedOutputDir,
      version,
      assets,
      join(paddedRootDir, "extracted-host"),
    );
  },
);

test("readCargoWorkspaceVersion decodes single-line multiline version strings and rejects multiline or escaped-newline values", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-multiline-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const acceptedCases = [
    ["multiline-basic-single-line", '[workspace.package]\nversion = """3.0.0"""\n', "3.0.0"],
    ["multiline-literal-single-line", "[workspace.package]\nversion = '''3.0.0'''\n", "3.0.0"],
    [
      "multiline-basic-leading-newline-and-backslash",
      '[workspace.package]\nversion = """\n5.6.\\\n   7"""\n',
      "5.6.7",
    ],
    ["multiline-literal-leading-newline", "[workspace.package]\nversion = '''\n6.7.8'''\n", "6.7.8"],
    [
      "crlf-multiline-basic-leading-newline-and-backslash",
      '[workspace.package]\r\nversion = """\r\n7.8.\\\r\n  9"""\r\n[[other]]\r\nversion = "9.9.9"\r\n',
      "7.8.9",
    ],
    ["dotted-multiline-basic", '[workspace]\npackage.version = """3.0.0"""\n', "3.0.0"],
    ["dotted-multiline-literal", "[workspace]\npackage.version = '''3.0.0'''\n", "3.0.0"],
    [
      "dotted-multiline-basic-leading-newline-and-backslash",
      '[workspace]\npackage.version = """\n5.6.\\\n   7"""\n',
      "5.6.7",
    ],
    ["dotted-multiline-literal-leading-newline", "[workspace]\npackage.version = '''\n6.7.8'''\n", "6.7.8"],
    [
      "dotted-crlf-multiline-basic",
      '[workspace]\r\npackage.version = """\r\n7.8.\\\r\n  9"""\r\n',
      "7.8.9",
    ],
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

  for (const [label, toml, expected] of acceptedCases) {
    const filePath = join(dir, `accept-${label}.toml`);
    writeFileSync(filePath, toml);
    assert.equal(mod.readCargoWorkspaceVersion(filePath), expected, `failed ${label}`);
  }

  const rejectedCases = [
    ["decoded-multiline-basic", '[workspace.package]\nversion = """1.0.0\n2.0.0"""\n'],
    ["decoded-multiline-literal", "[workspace.package]\nversion = '''1.0.0\n2.0.0'''\n"],
    ["dotted-decoded-multiline-basic", '[workspace]\npackage.version = """1.0.0\n2.0.0"""\n'],
    ["dotted-decoded-multiline-literal", "[workspace]\npackage.version = '''1.0.0\n2.0.0'''\n"],
    ["double-leading-newline-basic", '[workspace.package]\nversion = """\n\n1.0.0"""\n'],
    ["double-leading-crlf-literal", "[workspace.package]\nversion = '''\r\n\r\n1.0.0'''\r\n"],
    ["escaped-lf", '[workspace.package]\nversion = "1.0.0\\n2.0.0"\n'],
    ["escaped-cr", '[workspace.package]\nversion = "1.0.0\\r2.0.0"\n'],
    ["escaped-unicode-lf", '[workspace.package]\nversion = "1.0.0\\u000a2.0.0"\n'],
    ["multiline-escaped-lf", '[workspace.package]\nversion = """1.0.0\\n2.0.0"""\n'],
    ["empty-multiline-basic", '[workspace.package]\nversion = """\n"""\n'],
    ["empty-multiline-literal", "[workspace.package]\nversion = '''\n'''\n"],
    ["whitespace-multiline-basic", '[workspace.package]\nversion = """\n   """\n'],
  ];

  assertCargoTomlRejected(mod, dir, rejectedCases, {
    filePrefix: "reject-",
    defaultPattern: /single-line|non-empty|invalid/i,
  });
});

test("readCargoWorkspaceVersion rejects duplicate and reopened workspace table definitions", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-reopen-dup-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const rejectedCases = [
    ["duplicate-workspace-header", '[workspace]\nmembers = []\n[workspace]\npackage.version = "1.2.3"\n'],
    [
      "duplicate-quoted-workspace-header",
      '[workspace]\nmembers = []\n["workspace"]\npackage.version = "1.2.3"\n',
    ],
    [
      "duplicate-workspace-package-header",
      '[workspace.package]\nversion = "1.2.3"\n[workspace.package]\nedition = "2024"\n',
    ],
    [
      "duplicate-quoted-workspace-package-header",
      "[workspace.package]\nversion = \"1.2.3\"\n['workspace'.'package']\nedition = \"2024\"\n",
    ],
    [
      "reopen-inline-package-via-table-header",
      '[workspace]\npackage = { edition = "2024" }\n[workspace.package]\nversion = "1.2.3"\n',
    ],
    [
      "reopen-inline-package-via-dotted-key",
      '[workspace]\npackage = { edition = "2024" }\npackage.version = "1.2.3"\n',
    ],
    [
      "reopen-inline-workspace-via-table-header",
      'workspace = { members = [] }\n[workspace]\npackage.version = "1.2.3"\n',
    ],
    [
      "reopen-inline-nested-package-via-table-header",
      'workspace = { package = { edition = "2024" } }\n[workspace.package]\nversion = "1.2.3"\n',
    ],
    [
      "inline-package-after-workspace-package-header",
      '[workspace.package]\nversion = "1.2.3"\n[workspace]\npackage = { edition = "2024" }\n',
    ],
  ];

  assertCargoTomlRejected(mod, dir, rejectedCases, {
    defaultPattern: /duplicate|reopen|already defined|redefin/i,
  });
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
    ["dotted-outside-workspace", '[other]\npackage.version = "3.0.0"\n', null],
    ["dotted-inside-workspace-package", '[workspace.package]\npackage.version = "3.0.0"\n', null],
    [
      "duplicate-dotted-then-table",
      '[workspace]\npackage.version = "1.0.0"\n[workspace.package]\nversion = "2.0.0"\n',
      /duplicate|reopen|already defined|redefin/i,
    ],
    [
      "duplicate-table-then-dotted",
      '[workspace.package]\nversion = "1.0.0"\n[workspace]\npackage.version = "2.0.0"\n',
      /duplicate|reopen|already defined|redefin/i,
    ],
    [
      "duplicate-quoted-identical-values",
      '[workspace]\n"package".\'version\' = "1.0.0"\n["workspace"."package"]\n"version" = "1.0.0"\n',
      /duplicate|reopen|already defined|redefin/i,
    ],
    [
      "duplicate-dotted-within-workspace",
      '[workspace]\npackage.version = "1.0.0"\n"package".version = "2.0.0"\n',
      /duplicate|reopen|already defined|redefin/i,
    ],
  ];

  assertCargoTomlRejected(mod, dir, invalidCases, { filePrefix: "invalid-" });
});

test("readCargoWorkspaceVersion supports workspace inline tables and rejects inline-table duplicates and invalid values", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-inline-table-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const validCases = [
    ["workspace-table-inline-package", '[workspace]\npackage = { version = "3.0.0" }\n', "3.0.0"],
    [
      "root-inline-workspace-and-package",
      'workspace = { package = { version = "3.0.0" } }\n',
      "3.0.0",
    ],
    [
      "workspace-table-inline-package-with-siblings",
      '[workspace]\npackage = { edition = "2024", version = "3.1.0", license = "AGPL-3.0-only" }\n',
      "3.1.0",
    ],
    [
      "root-inline-workspace-with-siblings-and-quoted-version",
      'workspace = { resolver = "2", package = { edition = "2024", "version" = \'3.2.0\' } }\n',
      "3.2.0",
    ],
    [
      "workspace-inline-with-decoy-nested-inline-table",
      '[workspace]\ndependencies = { foo = { version = "9.9.9" } }\npackage = { version = "3.3.0" }\n',
      "3.3.0",
    ],
    [
      "quoted-package-inline-with-comment",
      '[workspace]\n"package" = { version = "3.4.0" } # inline table version\n',
      "3.4.0",
    ],
    [
      "non-root-inline-workspace-scoping",
      '[other]\nworkspace = { package = { version = "9.9.9" } }\n[workspace.package]\nversion = "3.5.0"\n',
      "3.5.0",
    ],
    ["inline-multiline-basic-version", '[workspace]\npackage = { version = """3.0.0""" }\n', "3.0.0"],
    ["inline-multiline-literal-version", "[workspace]\npackage = { version = '''3.0.0''' }\n", "3.0.0"],
    [
      "inline-multiline-basic-backslash",
      '[workspace]\npackage = { version = """\n5.6.\\\n   7""" }\n',
      "5.6.7",
    ],
    ["inline-multiline-literal-leading-newline", "[workspace]\npackage = { version = '''\n6.7.8''' }\n", "6.7.8"],
    [
      "inline-crlf-multiline-basic",
      '[workspace]\r\npackage = { version = """\r\n7.8.\\\r\n  9""" }\r\n',
      "7.8.9",
    ],
  ];

  for (const [label, toml, expected] of validCases) {
    const filePath = join(dir, `valid-${label}.toml`);
    writeFileSync(filePath, toml);
    assert.equal(mod.readCargoWorkspaceVersion(filePath), expected, `failed ${label}`);
  }

  const duplicateCases = [
    [
      "inline-package-then-table-header",
      '[workspace]\npackage = { version = "1.0.0" }\n[workspace.package]\nversion = "2.0.0"\n',
    ],
    [
      "table-header-then-inline-package",
      '[workspace.package]\nversion = "1.0.0"\n[workspace]\npackage = { version = "2.0.0" }\n',
    ],
    [
      "root-inline-then-table-header",
      'workspace = { package = { version = "1.0.0" } }\n[workspace.package]\nversion = "2.0.0"\n',
    ],
    [
      "inline-package-then-dotted-package-version",
      '[workspace]\npackage = { version = "1.0.0" }\npackage.version = "2.0.0"\n',
    ],
    [
      "duplicate-keys-inside-inline-package",
      '[workspace]\npackage = { version = "1.0.0", "version" = "2.0.0" }\n',
    ],
  ];

  assertCargoTomlRejected(mod, dir, duplicateCases, {
    filePrefix: "dup-",
    defaultPattern: /duplicate/i,
  });

  const invalidValueCases = [
    ["inline-empty-version", '[workspace]\npackage = { version = "" }\n', /single-line|non-empty|invalid/i],
    ["inline-integer-version", "[workspace]\npackage = { version = 123 }\n", null],
    [
      "inline-decoded-multiline-basic",
      '[workspace]\npackage = { version = """1.0.0\n2.0.0""" }\n',
      /single-line|non-empty|invalid/i,
    ],
    [
      "inline-decoded-multiline-literal",
      "[workspace]\npackage = { version = '''1.0.0\n2.0.0''' }\n",
      /single-line|non-empty|invalid/i,
    ],
    [
      "inline-double-leading-newline-basic",
      '[workspace]\npackage = { version = """\n\n1.0.0""" }\n',
      /single-line|non-empty|invalid/i,
    ],
    [
      "inline-double-leading-crlf-literal",
      "[workspace]\npackage = { version = '''\r\n\r\n1.0.0''' }\r\n",
      /single-line|non-empty|invalid/i,
    ],
    [
      "inline-escaped-lf",
      '[workspace]\npackage = { version = "1.0.0\\n2.0.0" }\n',
      /single-line|non-empty|invalid/i,
    ],
    [
      "inline-empty-multiline",
      '[workspace]\npackage = { version = """\n""" }\n',
      /single-line|non-empty|invalid/i,
    ],
    [
      "inline-whitespace-multiline",
      '[workspace]\npackage = { version = """\n   """ }\n',
      /single-line|non-empty|invalid/i,
    ],
  ];

  assertCargoTomlRejected(mod, dir, invalidValueCases, { filePrefix: "invalid-" });
});

test("readCargoWorkspaceVersion accepts valid array-of-tables descendants under [workspace.package] and rejects array-of-tables on workspace, workspace.package, or workspace.package.version", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-workspace-aot-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const validCases = [
    [
      "table-then-aot-workspace-package-extra",
      '[workspace.package]\nversion = "1.2.3"\n[[workspace.package.extra]]\nname = "ok"\n',
      "1.2.3",
    ],
    [
      "aot-workspace-package-extra-then-table",
      '[[workspace.package.extra]]\nname = "ok"\n[workspace.package]\nversion = "1.2.3"\n',
      "1.2.3",
    ],
    [
      "table-then-multiple-aot-workspace-package-extra",
      '[workspace.package]\nversion = "1.2.3"\n[[workspace.package.extra]]\nname = "first"\n[[workspace.package.extra]]\nname = "second"\n',
      "1.2.3",
    ],
    [
      "aot-workspace-package-extra-with-subtable",
      '[[workspace.package.extra]]\nname = "a"\n[workspace.package.extra.meta]\nkey = "v"\n[workspace.package]\nversion = "1.2.3"\n',
      "1.2.3",
    ],
  ];

  for (const [label, toml, expected] of validCases) {
    const filePath = join(dir, `valid-${label}.toml`);
    writeFileSync(filePath, toml);
    assert.equal(mod.readCargoWorkspaceVersion(filePath), expected, `failed ${label}`);
  }

  const conflictCases = [
    ["aot-workspace-then-table", '[[workspace]]\n[workspace.package]\nversion = "3.0.0"\n'],
    ["table-then-aot-workspace", '[workspace.package]\nversion = "3.0.0"\n[[workspace]]\n'],
    [
      "aot-workspace-with-inline-package",
      '[[workspace]]\npackage = { version = "3.0.0" }\n',
    ],
    ["aot-workspace-package-only", '[[workspace.package]]\nversion = "3.0.0"\n'],
    [
      "aot-workspace-package-then-table",
      '[[workspace.package]]\n[workspace.package]\nversion = "3.0.0"\n',
    ],
    [
      "table-then-aot-workspace-package",
      '[workspace.package]\nversion = "3.0.0"\n[[workspace.package]]\n',
    ],
    [
      "aot-workspace-package-version-only",
      '[[workspace.package.version]]\nmajor = 1\n',
    ],
    [
      "aot-workspace-package-version-then-table",
      '[[workspace.package.version]]\nmajor = 1\n[workspace.package]\nversion = "3.0.0"\n',
    ],
    [
      "table-then-aot-workspace-package-version",
      '[workspace.package]\nversion = "3.0.0"\n[[workspace.package.version]]\nmajor = 1\n',
    ],
  ];

  for (const [label, toml] of conflictCases) {
    const filePath = join(dir, `${label}.toml`);
    writeFileSync(filePath, toml);
    assert.throws(
      () => mod.readCargoWorkspaceVersion(filePath),
      (error) => {
        assert.ok(error instanceof Error);
        assert.equal(
          error instanceof TypeError || error instanceof ReferenceError || error instanceof SyntaxError,
          false,
          `${label}: unexpected ${error?.constructor?.name}: ${error?.message}`,
        );
        assert.match(
          error.message,
          /array-of-tables|conflict|duplicate|reopen|already defined|table|invalid|missing/i,
          `expected array-of-tables conflict error for ${label}: ${error.message}`,
        );
        return true;
      },
    );
  }
});

test("readCargoWorkspaceVersion rejects scalar or array overwrites of defined tables and cross-scope dotted table reopening", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-overwrite-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const validCases = [
    [
      "workspace-sibling-scalar-and-subtable",
      '[workspace]\nresolver = "2"\n[workspace.package]\nversion = "3.0.0"\n',
      "3.0.0",
    ],
    [
      "same-scope-dotted-siblings",
      '[workspace]\npackage.edition = "2024"\npackage.version = "3.0.0"\n',
      "3.0.0",
    ],
  ];

  for (const [label, toml, expected] of validCases) {
    const filePath = join(dir, `valid-${label}.toml`);
    writeFileSync(filePath, toml);
    assert.equal(mod.readCargoWorkspaceVersion(filePath), expected, `failed ${label}`);
  }

  const invalidCases = [
    [
      "dotted-package-overwritten-by-boolean",
      '[workspace]\npackage.version = "3.0.0"\npackage = false\n',
    ],
    [
      "dotted-package-overwritten-by-array",
      '[workspace]\npackage.version = "3.0.0"\npackage = ["bad"]\n',
    ],
    [
      "header-package-overwritten-by-string-under-workspace",
      '[workspace.package]\nversion = "3.0.0"\n[workspace]\npackage = "oops"\n',
    ],
    [
      "root-dotted-workspace-overwritten-by-string",
      'workspace.package.version = "3.0.0"\nworkspace = "oops"\n',
    ],
    [
      "cross-scope-dotted-package-reopening",
      '[workspace.package]\nversion = "3.0.0"\n[workspace]\npackage.extra = 1\n',
    ],
    [
      "header-package-overwritten-by-array-under-workspace",
      '[workspace.package]\nversion = "3.0.0"\n[workspace]\npackage = ["oops"]\n',
    ],
  ];

  assertCargoTomlRejectedDiagnostic(mod, dir, invalidCases, {
    filePrefix: "invalid-",
    defaultPattern: /duplicate|reopen|already defined|redefin|conflict|table|scalar|array|dotted|overwrite|invalid/i,
  });
});

test(
  "verifyHostBinaryVersion and CLI preserve head and tail of bounded oversized stderr on real non-zero exit",
  { skip: POSIX_SKIP },
  async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-real-stderr-cap-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    // Flush the full >20 KiB stderr payload before exiting so parent pipes observe both head and tail bytes.
    const hostPayload = [
      "#!/bin/sh",
      `exec ${shellSingleQuote(process.execPath)} -e 'process.stderr.write("HEAD_SENTINEL:" + "X".repeat(8192) + "MIDDLE_NOISE_SENTINEL" + "Y".repeat(12000) + ":END_TAIL_SENTINEL", () => process.exit(7))'`,
      "",
    ].join("\n");

    const executable = join(dir, "orno");
    const resolvedExecutable = resolve(executable);
    writeFileSync(executable, hostPayload, { mode: 0o755 });
    chmodSync(executable, 0o755);

    const mod = await import("./package-binaries.mjs");
    await assert.rejects(
      async () => await mod.verifyHostBinaryVersion(executable, "1.0.0"),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(
          error.message.includes("exited with status 7"),
          `expected numeric exit status in error message, got: ${error.message}`,
        );
        assert.ok(
          error.message.includes(resolvedExecutable),
          `expected executable path in error message, got: ${error.message}`,
        );
        assert.ok(
          error.message.includes("HEAD_SENTINEL"),
          "expected leading stderr sentinel to be preserved",
        );
        assert.ok(
          error.message.includes("END_TAIL_SENTINEL"),
          "expected trailing stderr sentinel to be preserved",
        );
        assert.ok(
          error.message.includes("...[truncated]..."),
          "expected truncation marker in bounded stderr excerpt",
        );
        assert.equal(
          error.message.includes("MIDDLE_NOISE_SENTINEL"),
          false,
          "expected middle stderr noise to be omitted",
        );
        const stderrMatch = /\(stderr:\s*([\s\S]*?)\)/.exec(error.message);
        assert.ok(stderrMatch, `expected formatted stderr wrapper, got: ${error.message}`);
        assert.ok(
          stderrMatch[1].length <= 8192,
          `expected formatted stderr excerpt <= 8192 chars, got ${stderrMatch[1].length}`,
        );
        assert.ok(
          error.message.length < 9500,
          `expected bounded error message < 9500 chars, got ${error.message.length}`,
        );
        assert.ok(error.cause instanceof Error, "expected error to preserve cause");
        assert.equal(error.cause.status, 7);
        return true;
      },
    );

    if (HOST_TARGET) {
      const cliDir = join(dir, "cli-run");
      mkdirSync(cliDir, { recursive: true });
      const tag = `v${readRepoVersion()}`;
      const { releaseDir } = createReleaseAssets(cliDir, tag, { hostPayload });
      const outputDir = join(cliDir, "packages");

      const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir);
      assert.equal(result.error, undefined);
      assert.equal(result.signal, null);
      assert.notEqual(
        result.status,
        0,
        `expected non-zero CLI exit status, got 0\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
      );
      assert.ok(
        result.stderr.includes("exited with status 7"),
        `expected CLI stderr to report exit status 7, got: ${result.stderr}`,
      );
      assert.ok(
        result.stderr.includes("HEAD_SENTINEL"),
        "expected CLI stderr to preserve leading stderr sentinel",
      );
      assert.ok(
        result.stderr.includes("END_TAIL_SENTINEL"),
        "expected CLI stderr to preserve trailing stderr sentinel",
      );
      assert.ok(
        result.stderr.includes("...[truncated]..."),
        "expected CLI stderr to include truncation marker",
      );
      assert.equal(
        result.stderr.includes("MIDDLE_NOISE_SENTINEL"),
        false,
        "expected CLI stderr to omit middle noise",
      );
      const cliStderrMatch = /\(stderr:\s*([\s\S]*?)\)/.exec(result.stderr);
      assert.ok(cliStderrMatch, `expected CLI stderr wrapper, got: ${result.stderr}`);
      assert.ok(
        cliStderrMatch[1].length <= 8192,
        `expected CLI formatted stderr excerpt <= 8192 chars, got ${cliStderrMatch[1].length}`,
      );
      assert.ok(
        result.stderr.length < 9500,
        `expected bounded CLI stderr < 9500 chars, got ${result.stderr.length}`,
      );
      assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
    }
  },
);

test("verifyHostBinaryVersion preserves head and tail of bounded generic error reason when execFile fails without status, code, or signal", async () => {
  const mod = await import("./package-binaries.mjs");
  const executable = join(tmpdir(), "orno-generic-error-probe");
  const resolvedExecutable = resolve(executable);
  const cause = new Error(
    `HEAD_SENTINEL:${"X".repeat(8192)}MIDDLE_NOISE_SENTINEL${"Y".repeat(12_000)}:END_TAIL_SENTINEL`,
  );

  await assert.rejects(
    async () =>
      await mod.verifyHostBinaryVersion(executable, "1.0.0", {
        execFile() {
          throw cause;
        },
      }),
    (error) => {
      assert.ok(error instanceof Error);
      assert.ok(error.message.includes("Host binary --version check failed for "));
      assert.ok(error.message.includes(resolvedExecutable));
      assert.ok(error.message.includes("HEAD_SENTINEL"));
      assert.ok(error.message.includes("END_TAIL_SENTINEL"));
      assert.ok(error.message.includes("...[truncated]..."));
      assert.equal(error.message.includes("MIDDLE_NOISE_SENTINEL"), false);
      const headIdx = error.message.indexOf("HEAD_SENTINEL");
      const tailEnd = "END_TAIL_SENTINEL";
      const tailIdx = error.message.indexOf(tailEnd, headIdx);
      assert.ok(headIdx !== -1 && tailIdx !== -1);
      const reasonExcerpt = error.message.slice(headIdx, tailIdx + tailEnd.length);
      assert.ok(
        reasonExcerpt.length <= 8192,
        `expected bounded reason excerpt <= 8192 chars, got ${reasonExcerpt.length}`,
      );
      assert.ok(
        error.message.length < 9500,
        `expected bounded error length < 9500, got ${error.message.length}`,
      );
      assert.equal(error.cause, cause);
      return true;
    },
  );
});

test("publishPackedTarballs restores source tarballs in packDir on same-FS commit and staging failures", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const expectedNames = [
    "doctormozg-orno-linux-x64-1.0.0.tgz",
    "doctormozg-orno-linux-arm64-1.0.0.tgz",
  ];
  const sourcePayloads = [
    Buffer.from("samefs-source-0"),
    Buffer.from("samefs-source-1"),
  ];

  // Commit failure on 2nd tarball with pre-existing destination files.
  {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-samefs-commit-prior-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const packDir = join(dir, "packed");
    const outputDir = join(dir, "output");
    mkdirSync(packDir, { recursive: true });
    mkdirSync(outputDir, { recursive: true });

    const priorPayloads = [Buffer.from("prior-0"), Buffer.from("prior-1")];
    const unrelatedBytes = Buffer.from("keep-unrelated");
    for (let i = 0; i < expectedNames.length; i++) {
      writeFileSync(join(packDir, expectedNames[i]), sourcePayloads[i]);
      writeFileSync(join(outputDir, expectedNames[i]), priorPayloads[i]);
    }
    writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

    const observedStageNames = [];
    const observedBackupNames = [];
    const fsOps = {
      renameSync(from, to) {
        if (dirname(to) === outputDir && STAGE_TEMP_NAME_RE.test(basename(to))) {
          observedStageNames.push(basename(to));
        }
        if (dirname(to) === outputDir && BACKUP_TEMP_NAME_RE.test(basename(to))) {
          observedBackupNames.push(basename(to));
        }
        if (
          dirname(from) === outputDir &&
          STAGE_TEMP_NAME_RE.test(basename(from)) &&
          to === join(outputDir, expectedNames[1])
        ) {
          throw Object.assign(new Error("EIO: simulated commit failure on target 2"), {
            code: "EIO",
          });
        }
        return renameSync(from, to);
      },
    };

    await assert.rejects(
      async () => await mod.publishPackedTarballs(packDir, outputDir, expectedNames, fsOps),
      (error) => error instanceof Error && error.code === "EIO",
    );

    assert.ok(observedStageNames.length > 0, "expected staged temp filenames");
    for (const name of observedStageNames) {
      assert.match(name, STAGE_TEMP_NAME_RE);
      assert.equal(name.endsWith(".tmp"), true, `expected ${name} to end with .tmp`);
    }
    assert.ok(observedBackupNames.length > 0, "expected backup temp filenames");
    for (const name of observedBackupNames) {
      assert.match(name, BACKUP_TEMP_NAME_RE);
      assert.equal(name.endsWith(".bak"), true, `expected ${name} to end with .bak`);
    }

    for (let i = 0; i < expectedNames.length; i++) {
      assert.ok(
        readFileSync(join(packDir, expectedNames[i])).equals(sourcePayloads[i]),
        `source tarball ${expectedNames[i]} in packDir must be restored intact`,
      );
      assert.ok(
        readFileSync(join(outputDir, expectedNames[i])).equals(priorPayloads[i]),
        `pre-existing tarball ${expectedNames[i]} in outputDir must remain unchanged`,
      );
    }
    assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes));
    assert.deepEqual(readdirSync(packDir).sort(), [...expectedNames].sort());
    assert.deepEqual(
      readdirSync(outputDir).sort(),
      [...expectedNames, "unrelated.txt"].sort(),
    );
  }

  // Commit failure on 2nd tarball when outputDir has no pre-existing tarballs.
  {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-samefs-commit-empty-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const packDir = join(dir, "packed");
    const outputDir = join(dir, "output");
    mkdirSync(packDir, { recursive: true });
    mkdirSync(outputDir, { recursive: true });

    const unrelatedBytes = Buffer.from("keep-unrelated");
    for (let i = 0; i < expectedNames.length; i++) {
      writeFileSync(join(packDir, expectedNames[i]), sourcePayloads[i]);
    }
    writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

    const observedStageNames = [];
    const observedBackupNames = [];
    const fsOps = {
      renameSync(from, to) {
        if (dirname(to) === outputDir && STAGE_TEMP_NAME_RE.test(basename(to))) {
          observedStageNames.push(basename(to));
        }
        if (dirname(to) === outputDir && BACKUP_TEMP_NAME_RE.test(basename(to))) {
          observedBackupNames.push(basename(to));
        }
        if (
          dirname(from) === outputDir &&
          STAGE_TEMP_NAME_RE.test(basename(from)) &&
          to === join(outputDir, expectedNames[1])
        ) {
          throw Object.assign(new Error("EIO: simulated commit failure on target 2"), {
            code: "EIO",
          });
        }
        return renameSync(from, to);
      },
    };

    await assert.rejects(
      async () => await mod.publishPackedTarballs(packDir, outputDir, expectedNames, fsOps),
      (error) => error instanceof Error && error.code === "EIO",
    );

    assert.ok(observedStageNames.length > 0, "expected staged temp filenames");
    for (const name of observedStageNames) {
      assert.match(name, STAGE_TEMP_NAME_RE);
      assert.equal(name.endsWith(".tmp"), true, `expected ${name} to end with .tmp`);
    }
    assert.deepEqual(observedBackupNames, [], "no backup files needed when outputDir has no prior tarballs");

    for (let i = 0; i < expectedNames.length; i++) {
      assert.ok(
        readFileSync(join(packDir, expectedNames[i])).equals(sourcePayloads[i]),
        `source tarball ${expectedNames[i]} in packDir must be restored intact`,
      );
    }
    assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes));
    assert.deepEqual(readdirSync(packDir).sort(), [...expectedNames].sort());
    assert.deepEqual(readdirSync(outputDir), ["unrelated.txt"]);
  }

  // Staging failure on 2nd tarball must restore the 1st tarball back to packDir.
  {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-samefs-stage-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const packDir = join(dir, "packed");
    const outputDir = join(dir, "output");
    mkdirSync(packDir, { recursive: true });
    mkdirSync(outputDir, { recursive: true });

    const unrelatedBytes = Buffer.from("keep-unrelated");
    for (let i = 0; i < expectedNames.length; i++) {
      writeFileSync(join(packDir, expectedNames[i]), sourcePayloads[i]);
    }
    writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

    const fsOps = {
      renameSync(from, to) {
        if (from === join(packDir, expectedNames[1])) {
          throw Object.assign(new Error("EACCES: simulated staging failure on target 2"), {
            code: "EACCES",
          });
        }
        return renameSync(from, to);
      },
    };

    await assert.rejects(
      async () => await mod.publishPackedTarballs(packDir, outputDir, expectedNames, fsOps),
      (error) => error instanceof Error && error.code === "EACCES",
    );

    for (let i = 0; i < expectedNames.length; i++) {
      assert.ok(
        readFileSync(join(packDir, expectedNames[i])).equals(sourcePayloads[i]),
        `source tarball ${expectedNames[i]} in packDir must be restored intact after staging failure`,
      );
    }
    assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes));
    assert.deepEqual(readdirSync(packDir).sort(), [...expectedNames].sort());
    assert.deepEqual(readdirSync(outputDir), ["unrelated.txt"]);
  }
});

test("publishPackedTarballs reports unremoved partial output path and preserves cause when commit and rollback fail", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-unremoved-partial-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const packDir = join(dir, "packed");
  const outputDir = join(dir, "output");
  mkdirSync(packDir, { recursive: true });
  mkdirSync(outputDir, { recursive: true });

  const expectedNames = [
    "doctormozg-orno-linux-x64-1.0.0.tgz",
    "doctormozg-orno-linux-arm64-1.0.0.tgz",
  ];
  const source0 = Buffer.from("new-tarball-0");
  const source1 = Buffer.from("new-tarball-1");
  const firstSrc = join(packDir, expectedNames[0]);
  const secondSrc = join(packDir, expectedNames[1]);
  const firstDest = join(outputDir, expectedNames[0]);
  const secondDest = join(outputDir, expectedNames[1]);
  const unrelatedBytes = Buffer.from("keep-unrelated");

  writeFileSync(firstSrc, source0);
  writeFileSync(secondSrc, source1);
  writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

  const observedStageNames = [];
  const fsOps = {
    renameSync(from, to) {
      if (dirname(to) === outputDir && STAGE_TEMP_NAME_RE.test(basename(to))) {
        observedStageNames.push(basename(to));
      }
      if (
        dirname(from) === outputDir &&
        STAGE_TEMP_NAME_RE.test(basename(from)) &&
        to === secondDest
      ) {
        throw Object.assign(new Error("EIO: simulated commit failure on target 2"), {
          code: "EIO",
        });
      }
      if (from === firstDest && to === firstSrc) {
        throw Object.assign(new Error("EIO: simulated rollback rename failure on target 1"), {
          code: "EIO",
        });
      }
      return renameSync(from, to);
    },
    rmSync(targetPath, ...rest) {
      if (targetPath === firstDest) {
        throw Object.assign(new Error("EIO: simulated rollback rm failure on target 1"), {
          code: "EIO",
        });
      }
      return rmSync(targetPath, ...rest);
    },
  };

  await assert.rejects(
    async () => await mod.publishPackedTarballs(packDir, outputDir, expectedNames, fsOps),
    (error) => {
      assert.ok(error instanceof Error);
      assert.match(error.message, /unremoved partial outputs/i);
      assert.ok(
        error.message.includes(firstDest),
        `expected error to name unremoved partial output ${firstDest}, got: ${error.message}`,
      );
      assert.ok(error.message.includes("EIO: simulated commit failure on target 2"));
      assert.ok(error.message.includes("EIO: simulated rollback rm failure on target 1"));
      assert.ok(error.cause instanceof Error, "expected error to preserve commit cause");
      assert.equal(error.cause.code, "EIO");
      assert.equal(error.cause.message, "EIO: simulated commit failure on target 2");
      return true;
    },
  );

  assert.ok(observedStageNames.length > 0, "expected staged temp filenames");
  for (const name of observedStageNames) {
    assert.match(name, STAGE_TEMP_NAME_RE);
    assert.equal(name.endsWith(".tmp"), true, `expected ${name} to end with .tmp`);
  }

  assert.ok(readFileSync(firstDest).equals(source0), "unremoved partial output remains at dest1");
  assert.equal(existsSync(secondDest), false, "2nd tarball must not remain in outputDir");
  assert.ok(readFileSync(secondSrc).equals(source1), "2nd tarball source must be restored in packDir");
  assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes));
  assert.deepEqual(
    readdirSync(outputDir).filter((name) => name.startsWith(".orno-")),
    [],
    "no .orno-pub-* temp/backup files or .orno-publish.lock may remain",
  );
});

test("publishPackedTarballs rejects identical dirs, blank paths, non-array, duplicate, traversal, nested, and empty expectedNames upfront", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-upfront-invalid-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const packDir = join(dir, "packed");
  mkdirSync(packDir, { recursive: true });
  writeFileSync(join(packDir, "a.tgz"), Buffer.from("tarball-a"));

  const nonexistentOut = join(dir, "never-created-output");
  const sharedDir = join(dir, "shared-dir");
  mkdirSync(sharedDir, { recursive: true });
  writeFileSync(join(sharedDir, "a.tgz"), Buffer.from("shared-a"));

  const invalidCalls = [
    ["identical-string", sharedDir, sharedDir, ["a.tgz"]],
    ["identical-url-vs-string", pathToFileURL(sharedDir), sharedDir, ["a.tgz"]],
    ["identical-dot-normalized", sharedDir, join(sharedDir, "."), ["a.tgz"]],
    ["blank-packDir", "   ", nonexistentOut, ["a.tgz"]],
    ["blank-outputDir", packDir, "   ", ["a.tgz"]],
    ["non-array-null", packDir, nonexistentOut, null],
    ["non-array-string", packDir, nonexistentOut, "a.tgz"],
    ["duplicate-names", packDir, nonexistentOut, ["a.tgz", "a.tgz"]],
    ["parent-traversal", packDir, nonexistentOut, ["../a.tgz"]],
    ["nested-slash", packDir, nonexistentOut, ["sub/a.tgz"]],
    ["nested-backslash", packDir, nonexistentOut, ["sub\\a.tgz"]],
    ["dot-entry", packDir, nonexistentOut, ["."]],
    ["dotdot-entry", packDir, nonexistentOut, [".."]],
    ["empty-entry", packDir, nonexistentOut, [""]],
    ["whitespace-entry", packDir, nonexistentOut, ["   "]],
  ];

  for (const [label, srcArg, destArg, namesArg] of invalidCalls) {
    await assert.rejects(
      async () => await mod.publishPackedTarballs(srcArg, destArg, namesArg),
      Error,
      `expected publishPackedTarballs to reject ${label}`,
    );
    assert.equal(
      existsSync(nonexistentOut),
      false,
      `outputDir must not be created on upfront rejection (${label})`,
    );
  }

  assert.ok(readFileSync(join(sharedDir, "a.tgz")).equals(Buffer.from("shared-a")));
  assert.deepEqual(readdirSync(sharedDir), ["a.tgz"]);

  // Verify mixed valid+invalid entries do not stage earlier entries before rejecting.
  const existingOut = join(dir, "existing-out");
  mkdirSync(existingOut, { recursive: true });
  writeFileSync(join(existingOut, "a.tgz"), Buffer.from("prior-a"));
  writeFileSync(join(existingOut, "unrelated.txt"), Buffer.from("keep"));

  await assert.rejects(
    async () => await mod.publishPackedTarballs(packDir, existingOut, ["a.tgz", "../a.tgz"]),
    Error,
  );
  assert.ok(readFileSync(join(packDir, "a.tgz")).equals(Buffer.from("tarball-a")));
  assert.ok(readFileSync(join(existingOut, "a.tgz")).equals(Buffer.from("prior-a")));
  assert.deepEqual(readdirSync(existingOut).sort(), ["a.tgz", "unrelated.txt"]);
});

test("publishPackedTarballs accepts file: URL arguments for packDir and outputDir", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-url-args-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const packDir = join(dir, "packed");
  const outputDir = join(dir, "nested", "output");
  mkdirSync(packDir, { recursive: true });

  const expectedNames = [
    "doctormozg-orno-linux-x64-1.0.0.tgz",
    "doctormozg-orno-win32-x64-1.0.0.tgz",
  ];
  const payloads = [Buffer.from("url-tarball-0"), Buffer.from("url-tarball-1")];
  for (let i = 0; i < expectedNames.length; i++) {
    writeFileSync(join(packDir, expectedNames[i]), payloads[i]);
  }

  await mod.publishPackedTarballs(
    pathToFileURL(packDir),
    pathToFileURL(outputDir),
    expectedNames,
  );

  for (let i = 0; i < expectedNames.length; i++) {
    assert.ok(readFileSync(join(outputDir, expectedNames[i])).equals(payloads[i]));
  }
  assert.deepEqual(readdirSync(packDir), []);
  assert.deepEqual(readdirSync(outputDir).sort(), [...expectedNames].sort());

  const updatedPayloads = [Buffer.from("url-tarball-0-v2"), Buffer.from("url-tarball-1-v2")];
  for (let i = 0; i < expectedNames.length; i++) {
    writeFileSync(join(packDir, expectedNames[i]), updatedPayloads[i]);
  }
  writeFileSync(join(outputDir, "unrelated.txt"), Buffer.from("keep"));

  await mod.publishPackedTarballs(
    pathToFileURL(packDir),
    pathToFileURL(outputDir),
    expectedNames,
  );

  for (let i = 0; i < expectedNames.length; i++) {
    assert.ok(readFileSync(join(outputDir, expectedNames[i])).equals(updatedPayloads[i]));
  }
  assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(Buffer.from("keep")));
  assert.deepEqual(readdirSync(packDir), []);
  assert.deepEqual(
    readdirSync(outputDir).sort(),
    [...expectedNames, "unrelated.txt"].sort(),
  );
});

function assertZipRejectionError(error, pattern, context) {
  assert.ok(
    error instanceof Error,
    `${context}: expected Error, got ${error?.constructor?.name}`,
  );
  assert.equal(
    error instanceof TypeError || error instanceof ReferenceError || error instanceof SyntaxError,
    false,
    `${context}: unexpected ${error?.constructor?.name}: ${error?.message}`,
  );
  assert.match(
    error.message,
    pattern,
    `${context}: expected diagnostic matching ${pattern}, got: ${error.message}`,
  );
  return true;
}

test(
  "rejects Windows .zip archive whose orno.exe member has Darwin creator OS 19 or DOS creator OS 0 Unix symlink mode before extraction",
  { skip: POSIX_SKIP },
  async (t) => {
    const winTarget = RELEASE_TARGETS.find((entry) => entry.os === "win32");
    assert.ok(winTarget, "expected Windows release target");

    const mod = await import("./package-binaries.mjs");
    const tag = `v${readRepoVersion()}`;
    const symlinkModeCases = [
      ["darwin-os19-symlink", (19 << 8) | 20, (0o120777 << 16) >>> 0],
      ["dos-os0-unix-symlink", (0 << 8) | 20, (0o120777 << 16) >>> 0],
    ];

    for (const [label, versionMadeBy, externalAttributes] of symlinkModeCases) {
      const dir = mkdtempSync(join(tmpdir(), `orno-npm-zip-${label}-`));
      t.after(() => rmSync(dir, { recursive: true, force: true }));

      const { releaseDir, assets } = createReleaseAssets(dir, tag);
      const winAsset = assets.get(winTarget.target);

      const craftedZip = createStoredZipBuffer([
        {
          name: winTarget.binary,
          data: "decoy-target",
          versionMadeBy,
          externalAttributes,
        },
      ]);
      writeFileSync(winAsset.archivePath, craftedZip);
      writeFileSync(
        join(releaseDir, `${winAsset.archiveBase}.sha256`),
        `${sha256File(winAsset.archivePath)}  ${winAsset.archiveName}\n`,
      );

      const outputDir = join(dir, "packages");
      const probe = createExtractorProbe(dir);
      const prevPath = process.env.PATH;
      process.env.PATH = probe.env.PATH;
      try {
        assert.throws(
          () => mod.packageBinaries({ tag, releaseDir, outputDir, warn: () => {} }),
          (error) =>
            assertZipRejectionError(
              error,
              /not a regular file|non-regular|symlink/i,
              label,
            ),
        );
      } finally {
        if (prevPath === undefined) delete process.env.PATH;
        else process.env.PATH = prevPath;
      }

      assert.deepEqual(
        probe.readInvocations().filter((call) => call.tool === "unzip"),
        [],
        `unzip must not be invoked when .zip entry has ${label}`,
      );
      assert.deepEqual(listTgzFiles(outputDir), [], `no .tgz packages may be written on ${label}`);
    }
  },
);

test(
  "rejects Windows .zip archive whose orno.exe member has Windows reparse attribute 0x0400 before extraction",
  { skip: POSIX_SKIP },
  async (t) => {
    const winTarget = RELEASE_TARGETS.find((entry) => entry.os === "win32");
    assert.ok(winTarget, "expected Windows release target");

    const dir = mkdtempSync(join(tmpdir(), "orno-npm-zip-reparse-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const tag = `v${readRepoVersion()}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const winAsset = assets.get(winTarget.target);

    const craftedZip = createStoredZipBuffer([
      {
        name: winTarget.binary,
        data: "reparse-decoy",
        versionMadeBy: 20,
        externalAttributes: 0x0400,
      },
    ]);
    writeFileSync(winAsset.archivePath, craftedZip);
    writeFileSync(
      join(releaseDir, `${winAsset.archiveBase}.sha256`),
      `${sha256File(winAsset.archivePath)}  ${winAsset.archiveName}\n`,
    );

    const outputDir = join(dir, "packages");
    const probe = createExtractorProbe(dir);
    const mod = await import("./package-binaries.mjs");
    const prevPath = process.env.PATH;
    process.env.PATH = probe.env.PATH;
    try {
      assert.throws(
        () => mod.packageBinaries({ tag, releaseDir, outputDir, warn: () => {} }),
        (error) => assertZipRejectionError(error, /reparse/i, "windows-reparse-point"),
      );
    } finally {
      if (prevPath === undefined) delete process.env.PATH;
      else process.env.PATH = prevPath;
    }

    assert.deepEqual(
      probe.readInvocations().filter((call) => call.tool === "unzip"),
      [],
      "unzip must not be invoked when .zip entry carries FILE_ATTRIBUTE_REPARSE_POINT (0x0400)",
    );
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
  },
);

test(
  "rejects Windows .zip archive when Local File Header filename mismatches Central Directory filename before extraction",
  { skip: POSIX_SKIP },
  async (t) => {
    const winTarget = RELEASE_TARGETS.find((entry) => entry.os === "win32");
    assert.ok(winTarget, "expected Windows release target");

    const dir = mkdtempSync(join(tmpdir(), "orno-npm-zip-lfh-mismatch-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const tag = `v${readRepoVersion()}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const winAsset = assets.get(winTarget.target);

    const craftedZip = createStoredZipBuffer([
      {
        name: winTarget.binary,
        localName: "decoy.exe",
        data: "windows binary",
        versionMadeBy: 20,
        externalAttributes: 0,
      },
    ]);
    writeFileSync(winAsset.archivePath, craftedZip);
    writeFileSync(
      join(releaseDir, `${winAsset.archiveBase}.sha256`),
      `${sha256File(winAsset.archivePath)}  ${winAsset.archiveName}\n`,
    );

    const outputDir = join(dir, "packages");
    const probe = createExtractorProbe(dir);
    const mod = await import("./package-binaries.mjs");
    const prevPath = process.env.PATH;
    process.env.PATH = probe.env.PATH;
    try {
      assert.throws(
        () => mod.packageBinaries({ tag, releaseDir, outputDir, warn: () => {} }),
        (error) => assertZipRejectionError(error, /local file header/i, "lfh-cd-name-mismatch"),
      );
    } finally {
      if (prevPath === undefined) delete process.env.PATH;
      else process.env.PATH = prevPath;
    }

    assert.deepEqual(
      probe.readInvocations().filter((call) => call.tool === "unzip"),
      [],
      "unzip must not be invoked when Local File Header filename disagrees with Central Directory",
    );
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
  },
);

test(
  "rejects Windows .zip archive with slack bytes between Central Directory and EOCD before extraction",
  { skip: POSIX_SKIP },
  async (t) => {
    const winTarget = RELEASE_TARGETS.find((entry) => entry.os === "win32");
    assert.ok(winTarget, "expected Windows release target");

    const dir = mkdtempSync(join(tmpdir(), "orno-npm-zip-cd-slack-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const tag = `v${readRepoVersion()}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const winAsset = assets.get(winTarget.target);

    const craftedZip = createStoredZipBuffer(
      [
        {
          name: winTarget.binary,
          data: "windows binary",
          versionMadeBy: 20,
          externalAttributes: 0,
        },
      ],
      { cdSlackBytes: Buffer.alloc(16, 0xaa) },
    );
    writeFileSync(winAsset.archivePath, craftedZip);
    writeFileSync(
      join(releaseDir, `${winAsset.archiveBase}.sha256`),
      `${sha256File(winAsset.archivePath)}  ${winAsset.archiveName}\n`,
    );

    const outputDir = join(dir, "packages");
    const probe = createExtractorProbe(dir);
    const mod = await import("./package-binaries.mjs");
    const prevPath = process.env.PATH;
    process.env.PATH = probe.env.PATH;
    try {
      assert.throws(
        () => mod.packageBinaries({ tag, releaseDir, outputDir, warn: () => {} }),
        (error) => assertZipRejectionError(error, /central directory/i, "cd-eocd-slack-bytes"),
      );
    } finally {
      if (prevPath === undefined) delete process.env.PATH;
      else process.env.PATH = prevPath;
    }

    assert.deepEqual(
      probe.readInvocations().filter((call) => call.tool === "unzip"),
      [],
      "unzip must not be invoked when slack bytes appear between Central Directory and EOCD",
    );
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
  },
);

test(
  "rejects Windows .zip archive with Central Directory trailing bytes or anomalous Local File Header before extraction",
  { skip: POSIX_SKIP },
  async (t) => {
    const winTarget = RELEASE_TARGETS.find((entry) => entry.os === "win32");
    assert.ok(winTarget, "expected Windows release target");

    const mod = await import("./package-binaries.mjs");
    const tag = `v${readRepoVersion()}`;

    const anomalyCases = [
      [
        "cd-trailing-bytes",
        /central directory/i,
        () =>
          createStoredZipBuffer(
            [{ name: winTarget.binary, data: "windows binary", versionMadeBy: 20, externalAttributes: 0 }],
            { cdTrailingBytes: Buffer.alloc(8, 0x00) },
          ),
      ],
      [
        "lfh-encrypted-flag",
        /local file header|encrypted/i,
        () =>
          createStoredZipBuffer([
            {
              name: winTarget.binary,
              data: "windows binary",
              versionMadeBy: 20,
              externalAttributes: 0,
              lfhFlags: 0x0001,
            },
          ]),
      ],
      [
        "lfh-bad-signature",
        /local file header/i,
        () =>
          createStoredZipBuffer([
            {
              name: winTarget.binary,
              data: "windows binary",
              versionMadeBy: 20,
              externalAttributes: 0,
              lfhSignature: 0xdeadbeef,
            },
          ]),
      ],
      [
        "lfh-oob-offset",
        /local file header/i,
        () =>
          createStoredZipBuffer([
            {
              name: winTarget.binary,
              data: "windows binary",
              versionMadeBy: 20,
              externalAttributes: 0,
              localHeaderOffset: 9999,
            },
          ]),
      ],
    ];

    for (const [label, expectedPattern, buildZip] of anomalyCases) {
      const dir = mkdtempSync(join(tmpdir(), `orno-npm-zip-${label}-`));
      t.after(() => rmSync(dir, { recursive: true, force: true }));

      const { releaseDir, assets } = createReleaseAssets(dir, tag);
      const winAsset = assets.get(winTarget.target);
      writeFileSync(winAsset.archivePath, buildZip());
      writeFileSync(
        join(releaseDir, `${winAsset.archiveBase}.sha256`),
        `${sha256File(winAsset.archivePath)}  ${winAsset.archiveName}\n`,
      );

      const outputDir = join(dir, "packages");
      const probe = createExtractorProbe(dir);
      const prevPath = process.env.PATH;
      process.env.PATH = probe.env.PATH;
      try {
        assert.throws(
          () => mod.packageBinaries({ tag, releaseDir, outputDir, warn: () => {} }),
          (error) => assertZipRejectionError(error, expectedPattern, label),
          `expected ${label} .zip archive to be rejected`,
        );
      } finally {
        if (prevPath === undefined) delete process.env.PATH;
        else process.env.PATH = prevPath;
      }

      assert.deepEqual(
        probe.readInvocations().filter((call) => call.tool === "unzip"),
        [],
        `unzip must not be invoked for ${label}`,
      );
      assert.deepEqual(listTgzFiles(outputDir), [], `no .tgz packages may be written for ${label}`);
    }
  },
);

test(
  "rejects Windows .zip archive with 0x7075 Info-ZIP Unicode Path or malformed extra fields before unzip",
  { skip: POSIX_SKIP },
  async (t) => {
    const winTarget = RELEASE_TARGETS.find((entry) => entry.os === "win32");
    assert.ok(winTarget, "expected Windows release target");

    const mod = await import("./package-binaries.mjs");
    const tag = `v${readRepoVersion()}`;

    const extraFieldCases = [
      [
        "cd-0x7075-unicode-path",
        /0x7075|unicode path|extra field/i,
        () =>
          createStoredZipBuffer([
            {
              name: winTarget.binary,
              data: "windows binary",
              extraField: createInfoZipUnicodePathExtraField(winTarget.binary, "evil-cd.exe"),
            },
          ]),
      ],
      [
        "cd-sibling-0x7075-after-0x5455",
        /0x7075|unicode path|extra field/i,
        () =>
          createStoredZipBuffer([
            {
              name: winTarget.binary,
              data: "windows binary",
              extraField: createExtendedTimestampExtraField(),
            },
            {
              name: "extra.txt",
              data: "sibling",
              extraField: Buffer.concat([
                createExtendedTimestampExtraField(),
                createInfoZipUnicodePathExtraField("extra.txt", "evil-sibling.exe"),
              ]),
            },
          ]),
      ],
      [
        "lfh-0x7075-unicode-path",
        /0x7075|unicode path|extra field/i,
        () =>
          createStoredZipBuffer([
            {
              name: winTarget.binary,
              data: "windows binary",
              localExtraField: createInfoZipUnicodePathExtraField(winTarget.binary, "evil-lfh.exe"),
            },
          ]),
      ],
      [
        "cd-truncated-extra-header",
        /extra field|truncated|malformed/i,
        () =>
          createStoredZipBuffer([
            {
              name: winTarget.binary,
              data: "windows binary",
              extraField: Buffer.from([0x55, 0x54]),
            },
          ]),
      ],
      [
        "cd-truncated-extra-data",
        /extra field|truncated|malformed/i,
        () =>
          createStoredZipBuffer([
            {
              name: winTarget.binary,
              data: "windows binary",
              extraField: Buffer.from([0x55, 0x54, 0x08, 0x00, 0x01, 0x02]),
            },
          ]),
      ],
      [
        "lfh-truncated-extra-header",
        /extra field|truncated|malformed/i,
        () =>
          createStoredZipBuffer([
            {
              name: winTarget.binary,
              data: "windows binary",
              localExtraField: Buffer.from([0x55, 0x54, 0x01]),
            },
          ]),
      ],
      [
        "lfh-truncated-extra-data",
        /extra field|truncated|malformed/i,
        () =>
          createStoredZipBuffer([
            {
              name: winTarget.binary,
              data: "windows binary",
              localExtraField: Buffer.from([0x55, 0x54, 0x08, 0x00, 0x01, 0x02]),
            },
          ]),
      ],
    ];

    for (const [label, expectedPattern, buildZip] of extraFieldCases) {
      const dir = mkdtempSync(join(tmpdir(), `orno-npm-zip-${label}-`));
      t.after(() => rmSync(dir, { recursive: true, force: true }));

      const { releaseDir, assets } = createReleaseAssets(dir, tag);
      const winAsset = assets.get(winTarget.target);
      writeFileSync(winAsset.archivePath, buildZip());
      writeFileSync(
        join(releaseDir, `${winAsset.archiveBase}.sha256`),
        `${sha256File(winAsset.archivePath)}  ${winAsset.archiveName}\n`,
      );

      const outputDir = join(dir, "packages");
      const probe = createExtractorProbe(dir);
      const prevPath = process.env.PATH;
      process.env.PATH = probe.env.PATH;
      try {
        assert.throws(
          () => mod.packageBinaries({ tag, releaseDir, outputDir, warn: () => {} }),
          (error) => assertZipRejectionError(error, expectedPattern, label),
          `expected ${label} .zip archive to be rejected`,
        );
      } finally {
        if (prevPath === undefined) delete process.env.PATH;
        else process.env.PATH = prevPath;
      }

      assert.deepEqual(
        probe.readInvocations().filter((call) => call.tool === "unzip"),
        [],
        `unzip must not be invoked for ${label}`,
      );
      assert.deepEqual(listTgzFiles(outputDir), [], `no .tgz packages may be written for ${label}`);
    }
  },
);

test(
  "accepts Windows .zip archive with benign 0x5455 Extended Timestamp extra fields",
  { skip: POSIX_SKIP },
  async (t) => {
    const winTarget = RELEASE_TARGETS.find((entry) => entry.os === "win32");
    assert.ok(winTarget, "expected Windows release target");

    const dir = mkdtempSync(join(tmpdir(), "orno-npm-zip-benign-extra-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const winAsset = assets.get(winTarget.target);

    const craftedZip = createStoredZipBuffer([
      {
        name: winTarget.binary,
        data: "windows binary",
        extraField: createExtendedTimestampExtraField(),
        localExtraField: createExtendedTimestampExtraField(),
      },
    ]);
    writeFileSync(winAsset.archivePath, craftedZip);
    writeFileSync(
      join(releaseDir, `${winAsset.archiveBase}.sha256`),
      `${sha256File(winAsset.archivePath)}  ${winAsset.archiveName}\n`,
    );

    const outputDir = join(dir, "packages");
    const probe = createExtractorProbe(dir);
    const mod = await import("./package-binaries.mjs");
    const prevPath = process.env.PATH;
    process.env.PATH = probe.env.PATH;
    try {
      mod.packageBinaries({ tag, releaseDir, outputDir, warn: () => {} });
    } finally {
      if (prevPath === undefined) delete process.env.PATH;
      else process.env.PATH = prevPath;
    }

    assert.equal(
      probe.readInvocations().filter((call) => call.tool === "unzip").length,
      1,
      "expected unzip to be invoked once for valid benign extra-field zip",
    );
    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

test(
  "packageBinaries reports structured subprocess failures and includes captured extractor diagnostics",
  { skip: POSIX_SKIP },
  async (t) => {
    const mod = await import("./package-binaries.mjs");
    const version = readRepoVersion();
    const tag = `v${version}`;

    const runShimmedFailureCase = (toolName, shimOptions, validateError) => {
      const dir = mkdtempSync(join(tmpdir(), `orno-npm-${toolName}-diag-`));
      t.after(() => rmSync(dir, { recursive: true, force: true }));
      const { releaseDir } = createReleaseAssets(dir, tag);
      const outputDir = join(dir, "packages");
      const binDir = join(dir, "shim-bin");
      installSubprocessExitShim(binDir, toolName, shimOptions);

      const prevPath = process.env.PATH;
      process.env.PATH = `${binDir}${delimiter}${prevPath ?? ""}`;
      try {
        assert.throws(
          () =>
            mod.packageBinaries({
              tag,
              releaseDir,
              outputDir,
              hostPlatform: "freebsd",
              hostArch: "x64",
              warn: () => {},
            }),
          (error) => {
            validateError(error);
            return true;
          },
        );
      } finally {
        if (prevPath === undefined) delete process.env.PATH;
        else process.env.PATH = prevPath;
      }
      assert.deepEqual(listTgzFiles(outputDir), []);
    };

    // npm pack exits non-zero with empty stderr and empty stdout.
    runShimmedFailureCase("npm", { stdout: "", stderr: "", exitCode: 42 }, (error) => {
      assert.ok(error instanceof Error);
      assert.match(error.message, /exited with status 42/);
      assert.doesNotMatch(error.message, /\((?:stderr|stdout):/);
      assert.ok(error.cause instanceof Error, "expected error to preserve cause");
      assert.equal(error.cause.status, 42);
    });

    // Extractors capture stdout as a diagnostic when stderr is empty.
    for (const [toolName, exitCode] of [
      ["tar", 23],
      ["unzip", 19],
    ]) {
      const marker = `simulated ${toolName} stdout diagnostic`;
      runShimmedFailureCase(
        toolName,
        { stdout: `${marker}\n`, stderr: "", exitCode },
        (error) => {
          assert.ok(error instanceof Error);
          assert.match(error.message, new RegExp(`exited with status ${exitCode}`));
          assert.match(error.message, new RegExp(`\\(stdout:\\s*${marker}\\)`));
          assert.doesNotMatch(error.message, /\(stderr:/);
          assert.ok(error.cause instanceof Error, "expected error to preserve cause");
          assert.equal(error.cause.status, exitCode);
        },
      );
    }

    runShimmedFailureCase("tar", { stderr: "simulated tar stderr diagnostic\n", exitCode: 29 }, (error) => {
      assert.ok(error instanceof Error);
      assert.match(error.message, /exited with status 29/);
      assert.match(error.message, /\(stderr:\s*simulated tar stderr diagnostic\)/);
      assert.doesNotMatch(error.message, /\(stdout:/);
      assert.ok(error.cause instanceof Error, "expected error to preserve cause");
      assert.equal(error.cause.status, 29);
    });

    // Signal termination with empty stderr and empty stdout for tar, unzip, and npm pack.
    for (const toolName of ["tar", "unzip", "npm"]) {
      runShimmedFailureCase(toolName, { stdout: "", stderr: "", signal: "SIGTERM" }, (error) => {
        assert.ok(error instanceof Error);
        assert.match(error.message, /terminated by signal SIGTERM/);
        assert.doesNotMatch(error.message, /\((?:stderr|stdout):/);
        assert.ok(error.cause instanceof Error, "expected error to preserve cause");
        assert.equal(error.cause.signal, "SIGTERM");
      });
    }

    // tar missing from PATH triggers ENOENT classification.
    {
      const dir = mkdtempSync(join(tmpdir(), "orno-npm-tar-enoent-"));
      t.after(() => rmSync(dir, { recursive: true, force: true }));
      const { releaseDir } = createReleaseAssets(dir, tag);
      const outputDir = join(dir, "packages");
      const emptyBinDir = join(dir, "empty-path-bin");
      mkdirSync(emptyBinDir, { recursive: true });

      const prevPath = process.env.PATH;
      process.env.PATH = emptyBinDir;
      try {
        assert.throws(
          () =>
            mod.packageBinaries({
              tag,
              releaseDir,
              outputDir,
              hostPlatform: "freebsd",
              hostArch: "x64",
              warn: () => {},
            }),
          (error) => {
            assert.ok(error instanceof Error);
            assert.match(error.message, /failed \(ENOENT\)/);
            assert.ok(error.cause instanceof Error, "expected error to preserve cause");
            assert.equal(error.cause.code, "ENOENT");
            return true;
          },
        );
      } finally {
        if (prevPath === undefined) delete process.env.PATH;
        else process.env.PATH = prevPath;
      }
      assert.deepEqual(listTgzFiles(outputDir), []);
    }
  },
);

test("verifyHostBinaryVersion labels stdout when stderr is empty via execFile seam", async () => {
  const mod = await import("./package-binaries.mjs");
  const executable = join(tmpdir(), "orno-stdout-fallback-probe");
  const cause = Object.assign(new Error("spawnSync orno failed"), {
    status: 5,
    stderr: "",
    stdout: "host stdout diagnostic\n",
  });

  await assert.rejects(
    async () =>
      await mod.verifyHostBinaryVersion(executable, "1.0.0", {
        execFile() {
          throw cause;
        },
      }),
    (error) => {
      assert.ok(error instanceof Error);
      assert.match(error.message, /exited with status 5/);
      assert.match(error.message, /\(stdout:\s*host stdout diagnostic\)/);
      assert.doesNotMatch(error.message, /\(stderr:/);
      assert.equal(error.cause, cause);
      return true;
    },
  );
});

test("packageBinaries validates hostVersionTimeoutMs upfront with RangeError even on unmatched hosts", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-upfront-timeout-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const skewedTag = readRepoVersion() === "9.9.9" ? "v8.8.8" : "v9.9.9";
  const missingReleaseDir = join(dir, "missing-release");
  const missingOutputDir = join(dir, "missing-output");

  for (const invalidTimeout of [0, -1, NaN, 0.5, Infinity, -Infinity]) {
    assert.throws(
      () =>
        mod.packageBinaries({
          tag: skewedTag,
          releaseDir: missingReleaseDir,
          outputDir: missingOutputDir,
          hostVersionTimeoutMs: invalidTimeout,
          hostPlatform: "darwin",
          hostArch: "x64",
        }),
      (error) => {
        assert.ok(
          error instanceof RangeError,
          `expected upfront RangeError for hostVersionTimeoutMs=${String(invalidTimeout)}, got ${error?.constructor?.name}: ${error?.message}`,
        );
        return true;
      },
    );
    assert.equal(existsSync(missingOutputDir), false);
  }
});

test("packageBinaries rejects empty or whitespace-only tag, releaseDir, and outputDir upfront with Usage", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-usage-blank-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const skewedTag = readRepoVersion() === "9.9.9" ? "v8.8.8" : "v9.9.9";
  const releaseDir = join(dir, "missing-release");
  const outputDir = join(dir, "missing-output");

  const blankCases = [
    ["blank-tag", { tag: "   ", releaseDir, outputDir }],
    ["empty-tag", { tag: "", releaseDir, outputDir }],
    ["blank-releaseDir", { tag: skewedTag, releaseDir: "   ", outputDir }],
    ["empty-releaseDir", { tag: skewedTag, releaseDir: "", outputDir }],
    ["blank-outputDir", { tag: skewedTag, releaseDir, outputDir: "   " }],
    ["empty-outputDir", { tag: skewedTag, releaseDir, outputDir: "" }],
  ];

  for (const [label, args] of blankCases) {
    assert.throws(
      () => mod.packageBinaries(args),
      (error) => {
        assert.ok(error instanceof Error);
        assert.match(
          error.message,
          /Usage: node npm\/package-binaries\.mjs <release tag> <release archives> <output>/,
          `expected Usage error for ${label}, got: ${error.message}`,
        );
        return true;
      },
    );
    assert.equal(existsSync(outputDir), false);
  }
});

test(
  "packageBinaries and verifyHostBinaryVersion accept file: URL arguments",
  { skip: POSIX_SKIP },
  async (t) => {
    const mod = await import("./package-binaries.mjs");
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-pkg-url-args-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const executable = join(dir, "orno");
    writeFileSync(executable, `#!/bin/sh\nprintf 'orno ${version}\\n'\n`, { mode: 0o755 });
    chmodSync(executable, 0o755);

    await mod.verifyHostBinaryVersion(pathToFileURL(executable), version);

    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");

    await mod.packageBinaries({
      tag,
      releaseDir: pathToFileURL(releaseDir),
      outputDir: pathToFileURL(outputDir),
    });

    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

test("readCargoWorkspaceVersion accepts TOML 1.1 multiline, commented, trailing-comma inline tables and rejects invalid inline-table syntax", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-11-inline-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const validCases = [
    [
      "multiline-commented-trailing-comma",
      [
        "[workspace]",
        "package = {",
        "  # comment",
        '  version = "3.1.0",',
        "}",
        "",
      ].join("\n"),
      "3.1.0",
    ],
    [
      "crlf-multiline-siblings-and-inline-comments",
      [
        "[workspace]",
        "package = {",
        "  # package edition",
        '  edition = "2024", # edition value',
        "  # package version",
        "  'version' = '3.2.0', # trailing comma comment",
        "}",
        "",
      ].join("\r\n"),
      "3.2.0",
    ],
    [
      "root-multiline-nested-inline-tables",
      [
        "workspace = {",
        "  # workspace settings",
        '  resolver = "2",',
        "  package = {",
        "    # version entry",
        '    "version" = "3.3.0",',
        "  },",
        "}",
        "",
      ].join("\n"),
      "3.3.0",
    ],
    [
      "decoy-multiline-dependencies-before-package",
      [
        "[workspace]",
        "dependencies = {",
        "  # decoy nested inline table",
        '  foo = { version = "9.9.9", },',
        "}",
        "package = {",
        "  # real version",
        '  version = "3.4.0",',
        "}",
        "",
      ].join("\n"),
      "3.4.0",
    ],
    [
      "multiline-basic-version-in-multiline-inline-table",
      '[workspace]\npackage = {\n  version = """3.1.0""",\n}\n',
      "3.1.0",
    ],
    [
      "multiline-literal-version-in-multiline-inline-table",
      "[workspace]\npackage = {\n  version = '''\n3.1.0''',\n}\n",
      "3.1.0",
    ],
    [
      "multiline-basic-backslash-in-multiline-inline-table",
      '[workspace]\npackage = {\n  version = """\n5.6.\\\n   7""",\n}\n',
      "5.6.7",
    ],
    [
      "crlf-multiline-basic-in-multiline-inline-table",
      '[workspace]\r\npackage = {\r\n  version = """\r\n7.8.\\\r\n  9""",\r\n}\r\n',
      "7.8.9",
    ],
  ];

  for (const [label, toml, expected] of validCases) {
    const filePath = join(dir, `valid-${label}.toml`);
    writeFileSync(filePath, toml);
    assert.equal(mod.readCargoWorkspaceVersion(filePath), expected, `failed TOML 1.1 case ${label}`);
  }

  const invalidCases = [
    [
      "decoded-multiline-basic-in-multiline-inline-table",
      '[workspace]\npackage = {\n  version = """1.0.0\n2.0.0""",\n}\n',
      /single-line|non-empty|invalid/i,
    ],
    [
      "decoded-multiline-literal-in-multiline-inline-table",
      "[workspace]\npackage = {\n  version = '''1.0.0\n2.0.0''',\n}\n",
      /single-line|non-empty|invalid/i,
    ],
    [
      "escaped-newline-in-multiline-inline-table",
      '[workspace]\npackage = {\n  version = "1.0.0\\n2.0.0",\n}\n',
      /single-line|non-empty|invalid/i,
    ],
    [
      "missing-comma-between-multiline-inline-entries",
      '[workspace]\npackage = {\n  edition = "2024"\n  version = "3.1.0"\n}\n',
      null,
    ],
    [
      "duplicate-multiline-inline-and-table-header",
      '[workspace]\npackage = {\n  # comment\n  version = "3.1.0",\n}\n[workspace.package]\nversion = "3.2.0"\n',
      /duplicate|reopen|already defined|redefin/i,
    ],
  ];

  assertCargoTomlRejected(mod, dir, invalidCases, { filePrefix: "invalid-" });
});

test(
  "CLI neutralizes ambient dry-run/userconfig/workspace/secret npm env vars and passes exact npm pack args",
  { skip: POSIX_SKIP },
  (t) => {
    const version = readRepoVersion();
    const tag = `v${version}`;

    const stripProbeEnvKeys = new Set([
      "npm_config_dry_run",
      "npm_config_userconfig",
      "npm_config_workspaces",
      "gh_token",
      "github_token",
      "npm_token",
      "node_auth_token",
    ]);
    const buildProbeEnv = (extraEnv) => {
      const cleaned = {};
      for (const [key, value] of Object.entries(process.env)) {
        if (!stripProbeEnvKeys.has(key.toLowerCase())) {
          cleaned[key] = value;
        }
      }
      return { ...cleaned, ...extraEnv };
    };

    const userConfigDir = mkdtempSync(join(tmpdir(), "orno-npm-dryrun-npmrc-"));
    t.after(() => rmSync(userConfigDir, { recursive: true, force: true }));
    const userNpmrc = join(userConfigDir, ".npmrc");
    writeFileSync(userNpmrc, "dry-run=true\n");

    // Real npm respects ambient dry-run settings by skipping tarball generation unless overridden.
    for (const [label, dryRunVars] of [
      ["lowercase", { npm_config_dry_run: "true" }],
      ["upper-and-mixed-case", { NPM_CONFIG_DRY_RUN: "true", Npm_Config_Dry_Run: "true" }],
      ["userconfig-dry-run", { NPM_CONFIG_USERCONFIG: userNpmrc }],
    ]) {
      const dir = mkdtempSync(join(tmpdir(), `orno-npm-dryrun-${label}-`));
      t.after(() => rmSync(dir, { recursive: true, force: true }));

      const { releaseDir, assets } = createReleaseAssets(dir, tag);
      const outputDir = join(dir, "packages");

      const result = runPackager(
        REAL_SCRIPT,
        tag,
        releaseDir,
        outputDir,
        buildProbeEnv(dryRunVars),
      );
      assert.equal(
        result.status,
        0,
        `expected packaging with ${label} dry-run setting to succeed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
      );
      assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
    }

    // Verify exact npm pack arguments, forced npm_config_dry_run=false, and scrubbed env via wrapper around real npm.
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-dryrun-probe-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const realNpm = findExecutableInPath("npm");
    const binDir = join(dir, "npm-probe-bin");
    mkdirSync(binDir, { recursive: true });
    const logFile = join(dir, "npm-invocations.jsonl");
    const probeScript = join(binDir, "npm-probe.mjs");
    writeFileSync(
      probeScript,
      `${runNpmEnvProbeShim.toString()}\nawait runNpmEnvProbeShim();\n`,
      { mode: 0o644 },
    );
    const shimNpm = join(binDir, "npm");
    writeFileSync(
      shimNpm,
      [
        "#!/bin/sh",
        `ORNO_NPM_PROBE_REAL_NPM=${shellSingleQuote(realNpm)} \\`,
        `ORNO_NPM_PROBE_LOG_FILE=${shellSingleQuote(logFile)} \\`,
        `exec ${shellSingleQuote(process.execPath)} ${shellSingleQuote(probeScript)} "$@"`,
        "",
      ].join("\n"),
      { mode: 0o755 },
    );
    chmodSync(shimNpm, 0o755);

    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");
    const result = runPackager(
      REAL_SCRIPT,
      tag,
      releaseDir,
      outputDir,
      buildProbeEnv({
        PATH: `${binDir}${delimiter}${process.env.PATH ?? ""}`,
        NPM_CONFIG_USERCONFIG: userNpmrc,
        npm_config_dry_run: "true",
        NPM_CONFIG_DRY_RUN: "true",
        Npm_Config_Dry_Run: "true",
        GH_TOKEN: "ghp_probe_secret",
        gh_token: "ghp_probe_secret_lower",
        GITHUB_TOKEN: "ghs_probe_secret",
        Github_Token: "ghs_probe_secret_mixed",
        NPM_TOKEN: "npm_probe_secret",
        npm_token: "npm_probe_secret_lower",
        NODE_AUTH_TOKEN: "node_auth_probe_secret",
        Node_Auth_Token: "node_auth_probe_secret_mixed",
        npm_config_workspaces: "true",
        NPM_CONFIG_WORKSPACES: "true",
        Npm_Config_Workspaces: "true",
      }),
    );
    assert.equal(
      result.status,
      0,
      `expected packaging through npm probe to succeed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
    );

    const invocations = readFileSync(logFile, "utf8")
      .split(/\r?\n/)
      .filter(Boolean)
      .map((line) => JSON.parse(line));
    assert.equal(invocations.length, RELEASE_TARGETS.length);
    for (const call of invocations) {
      assert.deepEqual(
        call.forbiddenKeys,
        [],
        "secret and workspace env keys must be deleted from npm pack env",
      );
      assert.deepEqual(
        call.dryRunEntries,
        [["npm_config_dry_run", "false"]],
        "npm pack env must contain exact single lowercase npm_config_dry_run=false entry",
      );
      assert.equal(call.argv.length, 5);
      assert.equal(call.argv[0], "pack");
      assert.equal(isAbsolute(call.argv[1]), true);
      assert.equal(call.argv[2], "--ignore-scripts");
      assert.equal(call.argv[3], "--pack-destination");
      assert.equal(isAbsolute(call.argv[4]), true);
      assert.notEqual(call.argv[4], call.argv[1]);
    }
    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

test(
  "packageBinaries accommodates > 1 MiB stderr output from tar, unzip, and npm pack",
  { skip: POSIX_SKIP },
  (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-maxbuffer-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");
    const realNpm = findExecutableInPath("npm");

    const binDir = join(dir, "noisy-tools-bin");
    mkdirSync(binDir, { recursive: true });
    const logFile = join(dir, "noisy-tools.jsonl");
    const wrapperScript = join(binDir, "noisy-stderr-wrapper.mjs");
    writeFileSync(
      wrapperScript,
      `${runNoisyStderrWrapperShim.toString()}\nawait runNoisyStderrWrapperShim();\n`,
      { mode: 0o644 },
    );

    const installNoisyWrapper = (tool, realBin) => {
      const wrapperPath = join(binDir, tool);
      writeFileSync(
        wrapperPath,
        [
          "#!/bin/sh",
          `ORNO_WRAPPER_TOOL=${shellSingleQuote(tool)} \\`,
          `ORNO_WRAPPER_REAL_BIN=${shellSingleQuote(realBin)} \\`,
          `ORNO_WRAPPER_LOG_FILE=${shellSingleQuote(logFile)} \\`,
          `exec ${shellSingleQuote(process.execPath)} ${shellSingleQuote(wrapperScript)} "$@"`,
          "",
        ].join("\n"),
        { mode: 0o755 },
      );
      chmodSync(wrapperPath, 0o755);
    };

    installNoisyWrapper("tar", REAL_TAR);
    installNoisyWrapper("unzip", REAL_UNZIP);
    installNoisyWrapper("npm", realNpm);

    // Keep inherited npm stderr in a real file so the test runner never receives the payload.
    const stderrPath = join(dir, "packager.stderr");
    const stderr = openSync(stderrPath, "w");
    let result;
    try {
      result = runPackager(
        REAL_SCRIPT,
        tag,
        releaseDir,
        outputDir,
        { ...process.env, PATH: `${binDir}${delimiter}${process.env.PATH ?? ""}` },
        { stdio: ["ignore", "pipe", stderr] },
      );
    } finally {
      closeSync(stderr);
    }
    assert.ifError(result.error);
    if (result.status !== 0) {
      assert.fail(`packager failed (${result.signal ?? result.status}): ${readFileSync(stderrPath, "utf8").slice(-1024)}`);
    }
    assert.ok(
      statSync(stderrPath).size >= RELEASE_TARGETS.length * 2 * 1024 * 1024,
      "expected the caller to receive every noisy npm stderr payload",
    );

    const calls = readFileSync(logFile, "utf8")
      .split(/\r?\n/)
      .filter(Boolean)
      .map((line) => JSON.parse(line));
    assert.equal(
      calls.filter((call) => call.tool === "tar").length,
      RELEASE_TARGETS.filter((entry) => entry.ext === "tar.gz").length,
      "expected noisy tar wrapper to be invoked for every .tar.gz target",
    );
    assert.equal(
      calls.filter((call) => call.tool === "unzip").length,
      RELEASE_TARGETS.filter((entry) => entry.ext === "zip").length,
      "expected noisy unzip wrapper to be invoked for the .zip target",
    );
    assert.equal(
      calls.filter((call) => call.tool === "npm").length,
      RELEASE_TARGETS.length,
      "expected noisy npm wrapper to be invoked for every package",
    );

    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

test(
  "packageBinaries validates packed .tgz artifacts in packDir before creating or mutating outputDir",
  { skip: POSIX_SKIP },
  async (t) => {
    const mod = await import("./package-binaries.mjs");
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-packdir-validate-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir } = createReleaseAssets(dir, tag);
    const realNpm = findExecutableInPath("npm");

    const outsideSymlinkTarget = join(dir, "outside-symlink-target.tgz");
    writeFileSync(outsideSymlinkTarget, "non-empty-symlink-target\n");

    const binDir = join(dir, "npm-packdir-shim-bin");
    mkdirSync(binDir, { recursive: true });
    const modeFile = join(dir, "packdir-shim-mode.txt");
    const logFile = join(dir, "packdir-shim-calls.jsonl");
    const shimScript = join(binDir, "npm-packdir-shim.mjs");
    writeFileSync(
      shimScript,
      `${runNpmPackdirShim.toString()}\nawait runNpmPackdirShim();\n`,
      { mode: 0o644 },
    );

    const shimNpm = join(binDir, "npm");
    writeFileSync(
      shimNpm,
      [
        "#!/bin/sh",
        `ORNO_PACK_SHIM_REAL_NPM=${shellSingleQuote(realNpm)} \\`,
        `ORNO_PACK_SHIM_MODE_FILE=${shellSingleQuote(modeFile)} \\`,
        `ORNO_PACK_SHIM_SYMLINK_TARGET=${shellSingleQuote(outsideSymlinkTarget)} \\`,
        `ORNO_PACK_SHIM_LOG_FILE=${shellSingleQuote(logFile)} \\`,
        `exec ${shellSingleQuote(process.execPath)} ${shellSingleQuote(shimScript)} "$@"`,
        "",
      ].join("\n"),
      { mode: 0o755 },
    );
    chmodSync(shimNpm, 0o755);

    const winTgzName = `doctormozg-orno-win32-x64-${version}.tgz`;
    const linuxTgzName = `doctormozg-orno-linux-x64-${version}.tgz`;
    const invalidPackModes = [
      ["missing", /missing/i, winTgzName],
      ["zero-byte", /non-empty|empty|regular file/i, winTgzName],
      ["symlink", /non-empty|symlink|non-regular|regular file/i, winTgzName],
      ["extra-file", /unexpected/i, "unexpected-extra.txt"],
    ];

    const assertPackDirRejection = (error, expectedPattern, expectedName, context) => {
      assert.ok(error instanceof Error, `${context}: expected Error`);
      assert.equal(
        error instanceof TypeError || error instanceof ReferenceError || error instanceof SyntaxError,
        false,
        `${context}: unexpected ${error?.constructor?.name}: ${error?.message}`,
      );
      assert.match(error.message, expectedPattern, `${context}: ${error.message}`);
      assert.ok(
        error.message.includes(expectedName),
        `${context}: expected error to mention ${expectedName}, got: ${error.message}`,
      );
      return true;
    };

    const prevPath = process.env.PATH;
    process.env.PATH = `${binDir}${delimiter}${prevPath ?? ""}`;
    try {
      for (const [mode, expectedPattern, expectedName] of invalidPackModes) {
        writeFileSync(modeFile, `${mode}\n`);

        const missingOutputDir = join(dir, `missing-output-${mode}`);
        assert.throws(
          () =>
            mod.packageBinaries({
              tag,
              releaseDir,
              outputDir: missingOutputDir,
              warn: () => {},
            }),
          (error) => assertPackDirRejection(error, expectedPattern, expectedName, mode),
        );
        assert.equal(
          existsSync(missingOutputDir),
          false,
          `${mode}: non-existent outputDir must not be created`,
        );

        const existingOutputDir = join(dir, `existing-output-${mode}`);
        mkdirSync(existingOutputDir, { recursive: true });
        const unrelatedBytes = Buffer.from(`keep-unrelated-${mode}`);
        const priorTgzBytes = Buffer.from(`keep-prior-tgz-${mode}`);
        writeFileSync(join(existingOutputDir, "keep-unrelated.txt"), unrelatedBytes);
        writeFileSync(join(existingOutputDir, linuxTgzName), priorTgzBytes);

        assert.throws(
          () =>
            mod.packageBinaries({
              tag,
              releaseDir,
              outputDir: existingOutputDir,
              warn: () => {},
            }),
          (error) =>
            assertPackDirRejection(error, expectedPattern, expectedName, `${mode}-existing`),
        );
        assert.deepEqual(
          readdirSync(existingOutputDir).sort(),
          [linuxTgzName, "keep-unrelated.txt"].sort(),
          `${mode}: existing outputDir entries must not be mutated`,
        );
        assert.ok(
          readFileSync(join(existingOutputDir, "keep-unrelated.txt")).equals(unrelatedBytes),
          `${mode}: pre-existing unrelated file must stay untouched`,
        );
        assert.ok(
          readFileSync(join(existingOutputDir, linuxTgzName)).equals(priorTgzBytes),
          `${mode}: pre-existing tarball must stay untouched`,
        );
      }
    } finally {
      if (prevPath === undefined) delete process.env.PATH;
      else process.env.PATH = prevPath;
    }

    const shimCalls = readFileSync(logFile, "utf8")
      .split(/\r?\n/)
      .filter(Boolean)
      .map((line) => JSON.parse(line));
    for (const [mode] of invalidPackModes) {
      assert.equal(
        shimCalls.filter((call) => call.mode === mode).length,
        RELEASE_TARGETS.length * 2,
        `expected npm pack shim to run for all targets in both runs of mode ${mode}`,
      );
    }
  },
);

function writeTarOctal(buf, offset, length, value) {
  const octal = value.toString(8).padStart(length - 1, "0");
  buf.write(octal, offset, length - 1, "ascii");
  buf[offset + length - 1] = 0;
}

function createTarHeader(entry) {
  const header = Buffer.alloc(512, 0);
  const name = entry.name ?? "";
  const prefix = entry.prefix ?? "";
  const linkname = entry.linkname ?? "";
  const typeflag = entry.typeflag ?? "0";
  const size = entry.size ?? 0;
  const mode = entry.mode ?? (typeflag === "5" ? 0o755 : 0o644);
  const magic = entry.magic === undefined ? "ustar\0" : entry.magic;
  const version = entry.version === undefined ? "00" : entry.version;

  header.write(name, 0, Math.min(Buffer.byteLength(name, "utf8"), 100), "utf8");
  writeTarOctal(header, 100, 8, mode);
  writeTarOctal(header, 108, 8, 0);
  writeTarOctal(header, 116, 8, 0);
  if (entry.rawSizeField !== undefined) {
    header.write(entry.rawSizeField, 124, Math.min(entry.rawSizeField.length, 12), "ascii");
  } else {
    writeTarOctal(header, 124, 12, size);
  }
  writeTarOctal(header, 136, 12, 0);
  header.fill(0x20, 148, 156);
  header[156] = typeof typeflag === "number" ? typeflag : typeflag.charCodeAt(0);
  header.write(linkname, 157, Math.min(Buffer.byteLength(linkname, "utf8"), 100), "utf8");
  if (magic) {
    header.write(magic, 257, Math.min(magic.length, 6), "ascii");
  }
  if (version) {
    header.write(version, 263, Math.min(version.length, 2), "ascii");
  }
  if (prefix) {
    header.write(prefix, 345, Math.min(Buffer.byteLength(prefix, "utf8"), 155), "utf8");
  }

  let checksum = 0;
  for (let i = 0; i < 512; i++) {
    checksum += header[i];
  }
  header.write(checksum.toString(8).padStart(6, "0"), 148, 6, "ascii");
  header[154] = 0;
  header[155] = 0x20;
  return header;
}

function createPaxRecord(keyword, value) {
  const body = ` ${keyword}=${value}\n`;
  let totalLen = Buffer.byteLength(body, "utf8") + 1;
  while (true) {
    const line = `${totalLen}${body}`;
    const byteLen = Buffer.byteLength(line, "utf8");
    if (byteLen === totalLen) {
      return Buffer.from(line, "utf8");
    }
    totalLen = byteLen;
  }
}

function createPaxPayload(records) {
  return Buffer.concat(
    Object.entries(records).map(([k, v]) => createPaxRecord(k, v)),
  );
}

function createTarBuffer(entries, options = {}) {
  const { eofBlocks = 2 } = options;
  const parts = [];
  for (const entry of entries) {
    if (entry.globalPaxRecords) {
      const globalPaxPayload = createPaxPayload(entry.globalPaxRecords);
      parts.push(
        createTarHeader({
          name: "pax_global_header",
          typeflag: "g",
          size: globalPaxPayload.length,
          mode: 0o644,
        }),
      );
      parts.push(globalPaxPayload);
      const globalPaxPad = (512 - (globalPaxPayload.length % 512)) % 512;
      if (globalPaxPad > 0) parts.push(Buffer.alloc(globalPaxPad, 0));
    }
    if (entry.paxRecords) {
      const paxPayload = createPaxPayload(entry.paxRecords);
      parts.push(
        createTarHeader({
          name: `PaxHeaders/${entry.name ?? "entry"}`,
          typeflag: "x",
          size: paxPayload.length,
          mode: 0o644,
        }),
      );
      parts.push(paxPayload);
      const paxPad = (512 - (paxPayload.length % 512)) % 512;
      if (paxPad > 0) parts.push(Buffer.alloc(paxPad, 0));
    }
    if (entry.gnuLongName !== undefined) {
      const longNamePayload = Buffer.from(
        entry.gnuLongNameNull === false ? entry.gnuLongName : `${entry.gnuLongName}\0`,
        "utf8",
      );
      parts.push(
        createTarHeader({
          name: "././@LongLink",
          typeflag: "L",
          size: longNamePayload.length,
          mode: 0o644,
          magic: "ustar ",
          version: " \0",
        }),
      );
      parts.push(longNamePayload);
      const longPad = (512 - (longNamePayload.length % 512)) % 512;
      if (longPad > 0) parts.push(Buffer.alloc(longPad, 0));
    }

    const data =
      entry.data !== undefined
        ? Buffer.isBuffer(entry.data)
          ? entry.data
          : Buffer.from(entry.data, "utf8")
        : Buffer.alloc(0);
    const declaredSize = entry.declaredSize ?? data.length;
    parts.push(
      createTarHeader({
        name: entry.name ?? "",
        prefix: entry.prefix ?? "",
        linkname: entry.linkname ?? "",
        typeflag: entry.typeflag ?? "0",
        mode: entry.mode,
        size: declaredSize,
        rawSizeField: entry.rawSizeField,
        magic: entry.magic,
        version: entry.version,
      }),
    );
    if (data.length > 0) {
      parts.push(data);
      const dataPad = (512 - (data.length % 512)) % 512;
      if (dataPad > 0) parts.push(Buffer.alloc(dataPad, 0));
    }
  }
  if (eofBlocks > 0) {
    parts.push(Buffer.alloc(eofBlocks * 512, 0));
  }
  return Buffer.concat(parts);
}

function createTarGzBuffer(entries, options = {}) {
  return gzipSync(createTarBuffer(entries, options));
}

function createArchiveLimitFixture(t) {
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-tar-limit-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const version = readRepoVersion();
  const tag = `v${version}`;
  const { repoDir, scriptPath } = createTempRepoFixture(dir, {
    cargoVersion: version,
    sdkVersion: version,
  });
  const { releaseDir, assets } = createReleaseAssets(dir, tag);
  const outputDir = join(dir, "packages");
  const stageRoot = join(dir, "stage");
  mkdirSync(stageRoot);
  return { dir, version, tag, repoDir, scriptPath, releaseDir, assets, outputDir, stageRoot };
}

function setFixtureTarLimit(scriptPath, maxBytes) {
  const source = readFileSync(scriptPath, "utf8");
  const releaseLimit = "256 * 1024 * 1024";
  assert.ok(source.includes(releaseLimit), "expected a 256 MiB release TAR limit in the fixture");
  // Scale only the copied script so the same release workflow runs on small archives.
  writeFileSync(scriptPath, source.replaceAll(releaseLimit, String(maxBytes)));
}

function writeFixtureTarArchive(releaseDir, asset, archive) {
  writeFileSync(asset.archivePath, archive);
  const digest = sha256File(asset.archivePath);
  writeFileSync(join(releaseDir, `${asset.archiveBase}.sha256`), `${digest}  ${asset.archiveName}\n`);
}

test(
  "packageBinaries bounds the actual private TAR copy when a release archive grows during staging",
  { skip: POSIX_SKIP },
  async (t) => {
    const fixture = createArchiveLimitFixture(t);
    const asset = fixture.assets.get(RELEASE_TARGETS[0].target);
    const limit = 96 * 1024;
    setFixtureTarLimit(fixture.scriptPath, limit);

    const archive = createTarGzBuffer([
      { name: "orno", data: asset.payload, mode: 0o755 },
      { name: "release-notes.dat", data: deterministicIncompressibleBuffer(256 * 1024) },
    ]);
    writeFixtureTarArchive(fixture.releaseDir, asset, archive);
    const originalLength = 80 * 1024;
    assert.ok(originalLength < limit && archive.length > 2 * limit);
    writeFileSync(asset.archivePath, archive.subarray(0, originalLength));
    const source = statSync(asset.archivePath);
    const { packageBinaries } = await import(pathToFileURL(fixture.scriptPath).href);

    let sourceBytesRead = 0;
    let stagedPath;
    let stagedFd;
    let stagedBeforeGrowth;
    let stagedBeforeCleanup;
    const { readSync, writeSync: write, closeSync: close } = fs;
    t.mock.method(fs, "readSync", (fd, ...args) => {
      const count = readSync(fd, ...args);
      const opened = fs.fstatSync(fd);
      if (opened.dev === source.dev && opened.ino === source.ino) sourceBytesRead += count;
      return count;
    });
    t.mock.method(fs, "writeSync", (fd, ...args) => {
      const count = write(fd, ...args);
      if (!stagedBeforeGrowth && count > 0) {
        const [privateStage] = readdirSync(fixture.stageRoot);
        if (!privateStage) return count;
        const candidate = join(fixture.stageRoot, privateStage, "archives", asset.archiveName);
        if (!existsSync(candidate)) return count;
        const opened = fs.fstatSync(fd);
        const staged = statSync(candidate);
        if (opened.dev === staged.dev && opened.ino === staged.ino) {
          stagedPath = candidate;
          stagedFd = fd;
          stagedBeforeGrowth = readFileSync(stagedPath);
          assert.equal(statSync(asset.archivePath).size, originalLength);
          fs.appendFileSync(asset.archivePath, archive.subarray(originalLength));
        }
      }
      return count;
    });
    t.mock.method(fs, "closeSync", (fd) => {
      if (fd === stagedFd) {
        stagedBeforeCleanup = readFileSync(stagedPath);
        stagedFd = undefined;
      }
      close(fd);
    });
    syncBuiltinESMExports();
    try {
      assert.throws(
        () => packageBinaries({
          tag: fixture.tag,
          releaseDir: fixture.releaseDir,
          outputDir: fixture.outputDir,
          repoRoot: fixture.repoDir,
          stageRoot: fixture.stageRoot,
        }),
        /exceeds maximum allowed size/i,
      );
    } finally {
      t.mock.restoreAll();
      syncBuiltinESMExports();
    }

    assert.equal(statSync(asset.archivePath).size, archive.length, "source grew to the full archive");
    assert.ok(stagedBeforeGrowth, "copy wrote real staged bytes before the source grew");
    assert.ok(stagedBeforeGrowth.length > 0 && stagedBeforeGrowth.length <= originalLength);
    assert.deepEqual(stagedBeforeGrowth, archive.subarray(0, stagedBeforeGrowth.length));
    assert.ok(stagedBeforeCleanup, "read the real staged archive before its cleanup");
    assert.ok(stagedBeforeCleanup.length >= stagedBeforeGrowth.length);
    assert.ok(
      stagedBeforeCleanup.length <= limit,
      `staged ${stagedBeforeCleanup.length} bytes, limit is ${limit}`,
    );
    assert.deepEqual(stagedBeforeCleanup, archive.subarray(0, stagedBeforeCleanup.length));
    assert.ok(
      sourceBytesRead <= limit + 1,
      `copy read ${sourceBytesRead} bytes, maximum including overflow probe is ${limit + 1}`,
    );
    assert.deepEqual(readdirSync(fixture.stageRoot), [], "private staging was cleaned up");
    assert.equal(existsSync(fixture.outputDir), false, "publication never created the output directory");
  },
);

test(
  "packageBinaries extracts PAX and GNU LongLink releases with a TAR at the compressed size limit",
  { skip: POSIX_SKIP },
  (t) => {
    const fixture = createArchiveLimitFixture(t);
    const paxAsset = fixture.assets.get(RELEASE_TARGETS[0].target);
    const gnuAsset = fixture.assets.get(RELEASE_TARGETS[1].target);
    const paxArchive = gzipSync(
      createTarBuffer([
        { name: "release-notes.dat", data: Buffer.alloc(100 * 1024) },
        { name: "placeholder", data: paxAsset.payload, mode: 0o755, paxRecords: { path: "orno" } },
      ]),
      { level: 0 },
    );
    const gnuArchive = createTarGzBuffer([
      { name: "placeholder", data: gnuAsset.payload, mode: 0o755, gnuLongName: "orno" },
    ]);
    setFixtureTarLimit(fixture.scriptPath, paxArchive.length);
    writeFixtureTarArchive(fixture.releaseDir, paxAsset, paxArchive);
    writeFixtureTarArchive(fixture.releaseDir, gnuAsset, gnuArchive);

    const result = runPackager(fixture.scriptPath, fixture.tag, fixture.releaseDir, fixture.outputDir, {
      ...process.env,
      ORNO_PACK_STAGE_DIR: fixture.stageRoot,
    });
    assert.equal(result.status, 0, `expected TAR and ZIP packaging to succeed:\n${result.stderr}`);
    assertPackedPackagesValid(
      fixture.outputDir,
      fixture.version,
      fixture.assets,
      join(fixture.dir, "extracted-host"),
    );
  },
);

test(
  "packageBinaries bounds compressed TAR memory before decompression",
  { skip: POSIX_SKIP },
  (t) => {
    const fixture = createArchiveLimitFixture(t);
    const asset = fixture.assets.get(RELEASE_TARGETS[0].target);
    const archive = gzipSync(
      createTarBuffer([
        { name: "orno", data: asset.payload, mode: 0o755 },
        { name: "release-notes.dat", data: Buffer.alloc(1024 * 1024) },
      ]),
      { level: 0 },
    );
    writeFixtureTarArchive(fixture.releaseDir, asset, archive);

    const reportPath = join(fixture.dir, "preflight-memory.json");
    const packageOptions = {
      tag: fixture.tag,
      releaseDir: fixture.releaseDir,
      outputDir: fixture.outputDir,
      repoRoot: fixture.repoDir,
      stageRoot: realpathSync(fixture.stageRoot),
    };
    const probe = `
      import fs from "node:fs";
      import { syncBuiltinESMExports } from "node:module";
      import { basename, sep } from "node:path";
      import zlib from "node:zlib";

      const options = ${JSON.stringify(packageOptions)};
      const { openSync, constants } = fs;
      const { gunzipSync } = zlib;
      let beforeRead;
      let preflightBytes;
      fs.openSync = (path, flags, ...args) => {
        if (beforeRead === undefined && typeof path === "string" &&
            path.startsWith(options.stageRoot + sep) &&
            basename(path) === ${JSON.stringify(asset.archiveName)} &&
            (flags === "r" || (typeof flags === "number" &&
              (flags & (constants.O_WRONLY | constants.O_RDWR)) === 0))) {
          // Collect staging buffers before counting storage used by TAR preflight.
          globalThis.gc();
          beforeRead = process.memoryUsage().arrayBuffers;
        }
        return openSync(path, flags, ...args);
      };
      zlib.gunzipSync = (...args) => {
        if (beforeRead !== undefined && preflightBytes === undefined) {
          preflightBytes = process.memoryUsage().arrayBuffers - beforeRead;
        }
        return gunzipSync(...args);
      };
      syncBuiltinESMExports();

      const { packageBinaries } = await import(${JSON.stringify(pathToFileURL(fixture.scriptPath).href)});
      packageBinaries(options);
      fs.writeFileSync(${JSON.stringify(reportPath)}, JSON.stringify({ preflightBytes }));
    `;
    // Finish sweeping staging buffers before the first sample on all tested Node versions.
    const result = spawnSync(
      process.execPath,
      ["--expose-gc", "--no-concurrent-array-buffer-sweeping", "--input-type=module", "-e", probe],
      { encoding: "utf8" },
    );
    assert.ifError(result.error);
    assert.equal(result.status, 0, `expected packaging to succeed:\n${result.stderr}`);
    const { preflightBytes } = JSON.parse(readFileSync(reportPath, "utf8"));
    assert.ok(Number.isInteger(preflightBytes), "measured staged TAR preflight before decompression");
    // Leave room for scratch buffers while excluding a second archive-sized allocation.
    const budget = Math.floor(archive.length * 1.5);
    assert.ok(
      preflightBytes <= budget,
      `preflight allocated ${preflightBytes} ArrayBuffer bytes for a ${archive.length}-byte TAR; budget is ${budget}`,
    );
  },
);

test(
  "packageBinaries rejects a gzip within the compressed limit when the expanded TAR exceeds its limit",
  { skip: POSIX_SKIP },
  (t) => {
    const fixture = createArchiveLimitFixture(t);
    const asset = fixture.assets.get(RELEASE_TARGETS[0].target);
    const limit = 96 * 1024;
    setFixtureTarLimit(fixture.scriptPath, limit);
    const tar = createTarBuffer([
      { name: "orno", data: asset.payload },
      { name: "release-notes.dat", data: Buffer.alloc(2 * limit) },
    ]);
    const archive = gzipSync(tar);
    assert.ok(archive.length < limit && tar.length > limit);
    writeFixtureTarArchive(fixture.releaseDir, asset, archive);

    const probe = createExtractorProbe(fixture.dir);
    const result = runPackager(fixture.scriptPath, fixture.tag, fixture.releaseDir, fixture.outputDir, {
      ...probe.env,
      ORNO_PACK_STAGE_DIR: fixture.stageRoot,
    });
    assertRejectedBeforeExtraction(result, probe, fixture.outputDir);
    assert.match(result.stderr, /(?:decompress|expanded|uncompressed).*?(?:larger|limit|exceeds)/i);
  },
);

function forceWritableTree(rootPath) {
  if (!existsSync(rootPath)) return;
  const stat = lstatSync(rootPath);
  if (stat.isSymbolicLink()) return;
  if (stat.isDirectory()) {
    try {
      chmodSync(rootPath, 0o700);
    } catch {
      // Ignore chmod error during cleanup.
    }
    for (const entry of readdirSync(rootPath)) {
      forceWritableTree(join(rootPath, entry));
    }
  } else {
    try {
      chmodSync(rootPath, 0o600);
    } catch {
      // Ignore chmod error during cleanup.
    }
  }
}

async function runExtractorIsolationShim() {
  const { spawnSync } = await import("node:child_process");
  const { appendFileSync, existsSync, realpathSync, statSync } = await import("node:fs");
  const { join } = await import("node:path");
  const tool = process.env.ORNO_ISO_TOOL;
  const realBin = process.env.ORNO_ISO_REAL_BIN;
  const logFile = process.env.ORNO_ISO_LOG_FILE;
  const args = process.argv.slice(2);
  const cwd = realpathSync(process.cwd());
  const cwdMode = statSync(process.cwd()).mode & 0o777;
  const env = Object.fromEntries(
    Object.entries(process.env).filter(([key]) => !key.startsWith("ORNO_ISO_")),
  );
  const pwdReal = Object.hasOwn(env, "PWD") ? realpathSync(env.PWD) : null;
  const result = spawnSync(realBin, args, { stdio: "inherit" });
  if (result.error) throw result.error;
  const expectedBinary = tool === "tar" ? "orno" : "orno.exe";
  const extractedInCwd = (result.status ?? 1) === 0 && existsSync(join(cwd, expectedBinary));
  appendFileSync(
    logFile,
    `${JSON.stringify({
      tool,
      args,
      cwd,
      cwdMode,
      env,
      pwdReal,
      extractedInCwd,
      status: result.status,
    })}\n`,
  );
  process.exit(result.status ?? 1);
}

async function runReadonlySubdirTarShim() {
  const { spawnSync } = await import("node:child_process");
  const { appendFileSync, chmodSync, mkdirSync, writeFileSync } = await import("node:fs");
  const { join } = await import("node:path");
  const realBin = process.env.ORNO_RO_REAL_BIN;
  const mode = process.env.ORNO_RO_MODE;
  const logFile = process.env.ORNO_RO_LOG_FILE;
  const lockedStageRoot = process.env.ORNO_RO_STAGE_ROOT;
  const args = process.argv.slice(2);

  function findExtractDir(argv) {
    for (let i = 0; i < argv.length; i++) {
      const arg = argv[i];
      if (arg === "-C" || arg === "--directory") return argv[i + 1] ?? null;
      if (arg.startsWith("--directory=")) return arg.slice("--directory=".length);
      if (/^-[^-]*C$/.test(arg)) return argv[i + 1] ?? null;
    }
    return null;
  }

  const targetDir = findExtractDir(args) ?? process.cwd();
  appendFileSync(logFile, `${JSON.stringify({ mode, targetDir })}\n`);

  if (mode === "fail") {
    const roDir = join(targetDir, "readonly-subdir");
    mkdirSync(roDir, { recursive: true });
    writeFileSync(join(roDir, "locked.txt"), "locked-content\n", { mode: 0o400 });
    chmodSync(roDir, 0o500);
    chmodSync(targetDir, 0o500);
    process.stderr.write("simulated tar failure with readonly subdir\n", () => {
      process.exit(17);
    });
    return;
  }

  if (mode === "unrecoverable-fail") {
    if (!lockedStageRoot) {
      throw new Error("missing ORNO_RO_STAGE_ROOT for unrecoverable-fail mode");
    }
    chmodSync(lockedStageRoot, 0o500);
    process.stderr.write("simulated tar failure with locked stageRoot\n", () => {
      process.exit(17);
    });
    return;
  }

  const result = spawnSync(realBin, args, { stdio: "inherit" });
  if (result.error) throw result.error;
  if ((result.status ?? 1) !== 0) process.exit(result.status ?? 1);

  const roDir = join(targetDir, "readonly-subdir");
  mkdirSync(roDir, { recursive: true });
  writeFileSync(join(roDir, "locked.txt"), "locked-content\n", { mode: 0o400 });
  chmodSync(roDir, 0o500);
  process.exit(0);
}

async function runNpmAllowlistProbeShim(
  realNpm = process.env.ORNO_NPM_ALLOW_REAL_NPM,
  logFile = process.env.ORNO_NPM_ALLOW_LOG_FILE,
) {
  const { spawnSync } = await import("node:child_process");
  const {
    appendFileSync,
    existsSync,
    lstatSync,
    readdirSync,
    readFileSync,
    realpathSync,
  } = await import("node:fs");
  const argv = process.argv.slice(2);
  const env = Object.fromEntries(
    Object.entries(process.env).filter(([key]) => !key.startsWith("ORNO_NPM_ALLOW_")),
  );

  function inspectRc(targetLowerKey) {
    return Object.entries(env)
      .filter(([key]) => key.toLowerCase() === targetLowerKey)
      .map(([key, value]) => {
        const present = typeof value === "string" && value.length > 0 && existsSync(value);
        if (!present) {
          return { key, value, exists: false };
        }
        const stat = lstatSync(value);
        return {
          key,
          value,
          exists: true,
          isFile: stat.isFile(),
          isSymbolicLink: stat.isSymbolicLink(),
          mode: stat.mode & 0o777,
          realPath: realpathSync(value),
          content: stat.isFile() ? readFileSync(value, "utf8") : null,
        };
      });
  }

  const userconfigMatches = inspectRc("npm_config_userconfig");
  const globalconfigMatches = inspectRc("npm_config_globalconfig");

  const result = spawnSync(realNpm, argv, { stdio: "inherit" });
  if (result.error) throw result.error;

  const destIdx = argv.indexOf("--pack-destination");
  const packDir = destIdx !== -1 ? argv[destIdx + 1] : null;
  const packDirEntries = packDir && existsSync(packDir) ? readdirSync(packDir).sort() : null;

  appendFileSync(
    logFile,
    `${JSON.stringify({
      argv,
      env,
      userconfigMatches,
      globalconfigMatches,
      packDirEntries,
      status: result.status,
    })}\n`,
  );
  process.exit(result.status ?? 1);
}

test(
  "packageBinaries isolates tar and unzip cwd in 0o700 extractDir inside stageRoot and scrubs secrets and extractor override env vars",
  { skip: POSIX_SKIP },
  (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-extractor-iso-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");
    const customStageRoot = join(dir, "custom-stage-root");
    mkdirSync(customStageRoot, { recursive: true });
    const customTmpDir = join(dir, "custom-tmpdir");
    const customTemp = join(dir, "custom-temp");
    const customTmp = join(dir, "custom-tmp");
    mkdirSync(customTmpDir, { recursive: true });
    mkdirSync(customTemp, { recursive: true });
    mkdirSync(customTmp, { recursive: true });
    const callerCwd = join(dir, "caller-cwd");
    mkdirSync(callerCwd, { recursive: true });
    const resolvedCallerCwd = realpathSync(callerCwd);
    const resolvedStageRoot = realpathSync(customStageRoot);

    const binDir = join(dir, "extractor-iso-bin");
    mkdirSync(binDir, { recursive: true });
    const logFile = join(dir, "extractor-iso.jsonl");
    const shimScript = join(binDir, "extractor-iso-shim.mjs");
    writeFileSync(
      shimScript,
      `${runExtractorIsolationShim.toString()}\nawait runExtractorIsolationShim();\n`,
      { mode: 0o644 },
    );

    const installWrapper = (tool, realBin) => {
      const wrapperPath = join(binDir, tool);
      writeFileSync(
        wrapperPath,
        [
          "#!/bin/sh",
          `ORNO_ISO_TOOL=${shellSingleQuote(tool)} \\`,
          `ORNO_ISO_REAL_BIN=${shellSingleQuote(realBin)} \\`,
          `ORNO_ISO_LOG_FILE=${shellSingleQuote(logFile)} \\`,
          `exec ${shellSingleQuote(process.execPath)} ${shellSingleQuote(shimScript)} "$@"`,
          "",
        ].join("\n"),
        { mode: 0o755 },
      );
      chmodSync(wrapperPath, 0o755);
    };
    installWrapper("tar", REAL_TAR);
    installWrapper("unzip", REAL_UNZIP);

    const allowlistedValues = {
      LANG: "C.UTF-8",
      LC_ALL: "C",
      TZ: "UTC",
      TMPDIR: customTmpDir,
      TEMP: customTemp,
      TMP: customTmp,
    };
    const allowedExtractorKeys = new Set(["PATH", ...Object.keys(allowlistedValues)]);
    const shellInjectedKeys = new Set(["PWD", "SHLVL", "_"]);

    const forbiddenKeysLower = new Set([
      "tar_options",
      "unzip",
      "unzipopt",
      "gh_token",
      "github_token",
      "npm_token",
      "node_auth_token",
      "cargo_registry_token",
      "custom_extractor_secret",
      "aws_secret_access_key",
      "orno_pack_stage_dir",
    ]);

    const cleanBaseEnv = Object.fromEntries(
      Object.entries(process.env).filter(
        ([key]) =>
          !forbiddenKeysLower.has(key.toLowerCase()) &&
          key.toLowerCase() !== "unrelated_parent_var",
      ),
    );

    const result = runPackager(
      REAL_SCRIPT,
      tag,
      releaseDir,
      outputDir,
      {
        ...cleanBaseEnv,
        ...allowlistedValues,
        PATH: `${binDir}${delimiter}${process.env.PATH ?? ""}`,
        ORNO_PACK_STAGE_DIR: customStageRoot,
        TAR_OPTIONS: "--invalid-orno-tar-option",
        UNZIP: "-nonexistent-orno-unzip-option",
        UNZIPOPT: "-nonexistent-orno-unzipopt",
        GH_TOKEN: "ghp_extractor_secret",
        GITHUB_TOKEN: "ghs_extractor_secret",
        NPM_TOKEN: "npm_extractor_secret",
        NODE_AUTH_TOKEN: "node_auth_extractor_secret",
        CARGO_REGISTRY_TOKEN: "cargo_registry_canary_secret",
        CUSTOM_EXTRACTOR_SECRET: "custom_secret",
        AWS_SECRET_ACCESS_KEY: "aws_secret",
        UNRELATED_PARENT_VAR: "should_not_pass",
      },
      { cwd: callerCwd },
    );

    assert.equal(
      result.status,
      0,
      `expected packaging with scrubbed extractor env to succeed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
    );

    const calls = readFileSync(logFile, "utf8")
      .split(/\r?\n/)
      .filter(Boolean)
      .map((line) => JSON.parse(line));
    assert.equal(calls.length, RELEASE_TARGETS.length);
    assert.equal(calls.filter((call) => call.tool === "tar").length, 3);
    assert.equal(calls.filter((call) => call.tool === "unzip").length, 1);

    for (const call of calls) {
      assert.notEqual(
        call.cwd,
        resolvedCallerCwd,
        `${call.tool} cwd must not inherit caller cwd (${resolvedCallerCwd})`,
      );
      assert.ok(
        isPathInside(call.cwd, resolvedStageRoot),
        `${call.tool} cwd (${call.cwd}) must be strictly inside stageRoot (${resolvedStageRoot})`,
      );
      assert.equal(call.cwdMode, 0o700, `${call.tool} extractDir cwd must have mode 0o700`);
      assert.equal(
        call.extractedInCwd,
        true,
        `${call.tool} must extract target binary directly inside its cwd (${call.cwd})`,
      );
      const leakedKeys = Object.keys(call.env).filter((key) =>
        forbiddenKeysLower.has(key.toLowerCase()),
      );
      assert.deepEqual(
        leakedKeys,
        [],
        `${call.tool} received forbidden env keys: ${JSON.stringify(leakedKeys)}`,
      );
      assert.equal(
        Object.hasOwn(call.env, "UNRELATED_PARENT_VAR"),
        false,
        `${call.tool} must not inherit non-allowlisted UNRELATED_PARENT_VAR`,
      );
      const unexpectedKeys = Object.keys(call.env).filter(
        (key) => !allowedExtractorKeys.has(key) && !shellInjectedKeys.has(key),
      );
      assert.deepEqual(
        unexpectedKeys,
        [],
        `${call.tool} received non-allowlisted env keys: ${JSON.stringify(unexpectedKeys)}`,
      );
      if (Object.hasOwn(call.env, "PWD")) {
        assert.notEqual(
          call.env.PWD,
          resolvedCallerCwd,
          `${call.tool} PWD must not inherit resolved caller cwd`,
        );
        assert.notEqual(
          call.env.PWD,
          callerCwd,
          `${call.tool} PWD must not inherit caller cwd`,
        );
        assert.equal(
          call.pwdReal,
          call.cwd,
          `${call.tool} PWD must resolve to extractDir (${call.cwd})`,
        );
      }
      assert.ok(
        typeof call.env.PATH === "string" && call.env.PATH.includes(binDir),
        `${call.tool} must still receive PATH`,
      );
      for (const [key, expectedValue] of Object.entries(allowlistedValues)) {
        assert.equal(
          call.env[key],
          expectedValue,
          `${call.tool} must preserve allowlisted ${key}`,
        );
      }
    }

    assert.deepEqual(readdirSync(customStageRoot), [], "stageRoot must be clean after packaging");
    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

test("verifyTarGzRegularMember validates ustar, PAX, and GNU LongLink regular members and rejects non-gzip, malformed, or non-regular entries", async (t) => {
  const mod = await import("./package-binaries.mjs");
  assert.equal(
    typeof mod.verifyTarGzRegularMember,
    "function",
    "package-binaries.mjs must export verifyTarGzRegularMember",
  );

  const dir = mkdtempSync(join(tmpdir(), "orno-npm-targz-unit-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const label = "orno-v1.0.0-x86_64-unknown-linux-musl.tar.gz";

  const validArchives = [
    [
      "single-regular-with-sibling",
      createTarGzBuffer([
        { name: "README.md", typeflag: "0", data: "docs\n" },
        { name: "orno", typeflag: "0", data: "elf-binary-bytes\n", mode: 0o755 },
      ]),
    ],
    [
      "legacy-nul-typeflag",
      createTarGzBuffer([{ name: "orno", typeflag: 0, data: "legacy-regular\n", mode: 0o755 }]),
    ],
    [
      "dot-slash-normalized-path",
      createTarGzBuffer([{ name: "./orno", typeflag: "0", data: "normalized-path\n", mode: 0o755 }]),
    ],
    [
      "ustar-dot-prefix",
      createTarGzBuffer([
        { name: "orno", prefix: ".", typeflag: "0", data: "prefixed-regular\n", mode: 0o755 },
      ]),
    ],
    [
      "pax-path-override",
      createTarGzBuffer([
        {
          name: "decoy-name-overridden-by-pax",
          typeflag: "0",
          data: "pax-binary\n",
          paxRecords: { path: "orno" },
        },
      ]),
    ],
    [
      "pax-override-decoy-orno-alongside-real-orno",
      createTarGzBuffer([
        {
          name: "orno",
          typeflag: "0",
          data: "actually-other-file\n",
          paxRecords: { path: "other.txt" },
        },
        { name: "orno", typeflag: "0", data: "real-orno-binary\n", mode: 0o755 },
      ]),
    ],
    [
      "gnu-longlink-name",
      createTarGzBuffer([
        {
          name: "short-placeholder",
          typeflag: "0",
          data: "gnu-longlink-binary\n",
          gnuLongName: "./orno",
        },
      ]),
    ],
    [
      "ustar-bin-prefix-ignored-sibling",
      createTarGzBuffer([
        {
          name: "orno",
          prefix: "bin",
          typeflag: "2",
          linkname: "decoy",
          data: Buffer.alloc(0),
        },
        { name: "orno", typeflag: "0", data: "prefixed-sibling-ignored\n", mode: 0o755 },
      ]),
    ],
    [
      "non-ustar-ignores-prefix",
      createTarGzBuffer([
        {
          name: "orno",
          prefix: "ignored",
          magic: "",
          version: "",
          typeflag: "0",
          data: "non-ustar-ignores-prefix\n",
          mode: 0o755,
        },
      ]),
    ],
  ];

  for (const [caseName, bytes] of validArchives) {
    const filePath = join(dir, `valid-${caseName}.tar.gz`);
    writeFileSync(filePath, bytes);
    assert.doesNotThrow(
      () => mod.verifyTarGzRegularMember(filePath, "orno", label),
      `expected valid archive ${caseName} to pass`,
    );
  }

  const nonGzipCases = [
    ["empty-file", Buffer.alloc(0)],
    ["one-byte-file", Buffer.from([0x1f])],
    ["two-byte-non-gzip", Buffer.from([0x1f, 0x00])],
    ["mock-tar-placeholder", Buffer.from("synthetic-mock-tar-placeholder")],
  ];

  for (const [caseName, bytes] of nonGzipCases) {
    const filePath = join(dir, `nongzip-${caseName}.tar.gz`);
    writeFileSync(filePath, bytes);
    assert.throws(
      () => mod.verifyTarGzRegularMember(filePath, "orno", label),
      (error) => {
        assert.ok(error instanceof Error, `${caseName}: expected Error`);
        assert.match(
          error.message,
          /missing or invalid gzip header/i,
          `${caseName}: expected missing or invalid gzip header error, got: ${error.message}`,
        );
        return true;
      },
      `expected non-gzip input ${caseName} to throw missing or invalid gzip header`,
    );
  }

  const validGzBytes = createTarGzBuffer([
    { name: "orno", typeflag: "0", data: "valid-content-for-truncation-test\n" },
  ]);

  const invalidCases = [
    [
      "duplicate-exact",
      /duplicate|multiple/i,
      createTarGzBuffer([
        { name: "orno", typeflag: "0", data: "first\n" },
        { name: "orno", typeflag: "0", data: "second\n" },
      ]),
    ],
    [
      "duplicate-dot-slash",
      /duplicate|multiple/i,
      createTarGzBuffer([
        { name: "orno", typeflag: "0", data: "first\n" },
        { name: "./orno", typeflag: "0", data: "second\n" },
      ]),
    ],
    [
      "symlink-member",
      /symlink|non-regular|regular|not a regular/i,
      createTarGzBuffer([
        { name: "decoy", typeflag: "0", data: "decoy\n" },
        { name: "orno", typeflag: "2", linkname: "decoy", data: Buffer.alloc(0) },
      ]),
    ],
    [
      "hardlink-member",
      /hardlink|hard link|link|non-regular|regular|not a regular/i,
      createTarGzBuffer([
        { name: "decoy", typeflag: "0", data: "decoy\n" },
        { name: "orno", typeflag: "1", linkname: "decoy", data: Buffer.alloc(0) },
      ]),
    ],
    [
      "directory-member-plain",
      /directory|non-regular|regular|not a regular/i,
      createTarGzBuffer([{ name: "orno", typeflag: "5", data: Buffer.alloc(0) }]),
    ],
    [
      "directory-member-trailing-slash",
      /directory|non-regular|regular|not a regular/i,
      createTarGzBuffer([{ name: "orno/", typeflag: "5", data: Buffer.alloc(0) }]),
    ],
    [
      "zero-byte-member",
      /empty|zero|size|0-byte|0 byte/i,
      createTarGzBuffer([{ name: "orno", typeflag: "0", data: Buffer.alloc(0) }]),
    ],
    [
      "missing-member",
      /missing|not found|did not contain|no regular|no .* entry/i,
      createTarGzBuffer([{ name: "README.md", typeflag: "0", data: "not orno\n" }]),
    ],
    [
      "truncated-gzip-stream",
      /truncated|unexpected|end|gzip|zlib|corrupt|invalid|eof/i,
      validGzBytes.subarray(0, validGzBytes.length - 4),
    ],
    [
      "truncated-tar-header",
      /truncated|header|512|short|unexpected|incomplete|invalid|eof/i,
      gzipSync(Buffer.alloc(256, 0x41)),
    ],
    [
      "truncated-tar-payload",
      /truncated|payload|eof|unexpected|short|incomplete|size|invalid/i,
      createTarGzBuffer(
        [{ name: "orno", typeflag: "0", data: Buffer.from("short"), declaredSize: 1024 }],
        { eofBlocks: 0 },
      ),
    ],
    [
      "invalid-octal-size",
      /octal|size|invalid|parse|header/i,
      createTarGzBuffer([
        {
          name: "orno",
          typeflag: "0",
          data: Buffer.alloc(0),
          rawSizeField: "notoctal\0\0\0\0",
        },
      ]),
    ],
    [
      "prefix-bin-not-matching-orno",
      /missing|not found|did not contain|no regular|no .* entry/i,
      createTarGzBuffer([
        { name: "orno", prefix: "bin", typeflag: "0", data: "under-bin\n", mode: 0o755 },
      ]),
    ],
    [
      "nested-under-member-alone",
      /nested|directory|regular|conflict|missing|not found|invalid/i,
      createTarGzBuffer([
        { name: "orno/nested", typeflag: "0", data: "nested", mode: 0o755 },
      ]),
    ],
    [
      "nested-under-member-alongside-orno",
      /duplicate|nested|directory|regular|conflict|invalid/i,
      createTarGzBuffer([
        { name: "orno", typeflag: "0", data: "real-orno\n", mode: 0o755 },
        { name: "orno/nested", typeflag: "0", data: "nested", mode: 0o755 },
      ]),
    ],
  ];

  for (const [caseName, pattern, bytes] of invalidCases) {
    const filePath = join(dir, `invalid-${caseName}.tar.gz`);
    writeFileSync(filePath, bytes);
    assert.throws(
      () => mod.verifyTarGzRegularMember(filePath, "orno", label),
      (error) => {
        assert.ok(error instanceof Error, `${caseName}: expected Error`);
        assert.equal(
          error instanceof TypeError || error instanceof ReferenceError || error instanceof SyntaxError,
          false,
          `${caseName}: unexpected ${error?.constructor?.name}: ${error?.message}`,
        );
        assert.match(
          error.message,
          pattern,
          `${caseName}: expected diagnostic matching ${pattern}, got: ${error.message}`,
        );
        return true;
      },
      `expected invalid archive ${caseName} to be rejected`,
    );
  }
});

test("verifyTarGzRegularMember enforces 0x67 PAX global extended header path tracking and precedence", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-targz-global-pax-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const label = "orno-v1.0.0-x86_64-unknown-linux-musl.tar.gz";

  const validArchives = [
    [
      "global-pax-path-single-regular",
      createTarGzBuffer([
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ path: "orno" }) },
        { name: "decoy", typeflag: "0", data: "global-pax-binary\n", mode: 0o755 },
      ]),
    ],
    [
      "global-pax-overridden-by-per-entry-x-then-inherited",
      createTarGzBuffer([
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ path: "orno" }) },
        {
          name: "decoy-symlink",
          typeflag: "2",
          linkname: "target",
          data: Buffer.alloc(0),
          paxRecords: { path: "other" },
        },
        { name: "decoy-regular", typeflag: "0", data: "real-binary\n", mode: 0o755 },
      ]),
    ],
    [
      "global-pax-other-overridden-by-per-entry-x-orno",
      createTarGzBuffer([
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ path: "other" }) },
        {
          name: "decoy",
          typeflag: "0",
          data: "real-binary\n",
          mode: 0o755,
          paxRecords: { path: "orno" },
        },
      ]),
    ],
    [
      "global-pax-superseded-by-later-global-pax",
      createTarGzBuffer([
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ path: "other" }) },
        { name: "decoy1", typeflag: "0", data: "ignored\n" },
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ path: "./orno" }) },
        { name: "decoy2", typeflag: "0", data: "real-binary\n", mode: 0o755 },
      ]),
    ],
    [
      "global-pax-non-path-record-preserves-ustar",
      createTarGzBuffer([
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ comment: "build" }) },
        { name: "orno", typeflag: "0", data: "real-binary\n", mode: 0o755 },
      ]),
    ],
  ];

  for (const [caseName, bytes] of validArchives) {
    const filePath = join(dir, `valid-${caseName}.tar.gz`);
    writeFileSync(filePath, bytes);
    assert.doesNotThrow(
      () => mod.verifyTarGzRegularMember(filePath, "orno", label),
      `expected valid global PAX archive ${caseName} to pass`,
    );
  }

  const invalidArchives = [
    [
      "global-pax-symlink-member",
      /symlink|non-regular|regular|not a regular/i,
      createTarGzBuffer([
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ path: "orno" }) },
        { name: "decoy", typeflag: "2", linkname: "target", data: Buffer.alloc(0) },
      ]),
    ],
    [
      "global-pax-hardlink-member",
      /hardlink|hard link|link|non-regular|regular|not a regular/i,
      createTarGzBuffer([
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ path: "orno" }) },
        { name: "decoy", typeflag: "1", linkname: "target", data: Buffer.alloc(0) },
      ]),
    ],
    [
      "global-pax-directory-member",
      /directory|non-regular|regular|not a regular/i,
      createTarGzBuffer([
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ path: "orno" }) },
        { name: "decoy", typeflag: "5", data: Buffer.alloc(0) },
      ]),
    ],
    [
      "global-pax-zero-byte-member",
      /empty|zero|size|0-byte|0 byte/i,
      createTarGzBuffer([
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ path: "orno" }) },
        { name: "decoy", typeflag: "0", data: Buffer.alloc(0) },
      ]),
    ],
    [
      "global-pax-duplicate-regular-members",
      /duplicate|multiple/i,
      createTarGzBuffer([
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ path: "orno" }) },
        { name: "decoy1", typeflag: "0", data: "first\n" },
        { name: "decoy2", typeflag: "0", data: "second\n" },
      ]),
    ],
    [
      "global-pax-nested-path-alone",
      /nested|directory|regular|conflict|missing|not found|invalid/i,
      createTarGzBuffer([
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ path: "orno/sub" }) },
        { name: "decoy", typeflag: "0", data: "nested\n" },
      ]),
    ],
    [
      "global-pax-nested-path-alongside-orno",
      /duplicate|nested|directory|regular|conflict|invalid/i,
      createTarGzBuffer([
        { name: "orno", typeflag: "0", data: "real\n", mode: 0o755 },
        { name: "pax_global_header", typeflag: "g", data: createPaxPayload({ path: "orno/sub" }) },
        { name: "decoy", typeflag: "0", data: "nested\n" },
      ]),
    ],
  ];

  for (const [caseName, pattern, bytes] of invalidArchives) {
    const filePath = join(dir, `invalid-${caseName}.tar.gz`);
    writeFileSync(filePath, bytes);
    assert.throws(
      () => mod.verifyTarGzRegularMember(filePath, "orno", label),
      (error) => {
        assert.ok(error instanceof Error, `${caseName}: expected Error`);
        assert.equal(
          error instanceof TypeError || error instanceof ReferenceError || error instanceof SyntaxError,
          false,
          `${caseName}: unexpected ${error?.constructor?.name}: ${error?.message}`,
        );
        assert.match(
          error.message,
          pattern,
          `${caseName}: expected diagnostic matching ${pattern}, got: ${error.message}`,
        );
        return true;
      },
      `expected invalid global PAX archive ${caseName} to be rejected`,
    );
  }
});

test(
  "packageBinaries rejects .tar.gz archive with duplicate regular orno entries before invoking tar",
  { skip: POSIX_SKIP },
  (t) => {
    const nonHostUnix = RELEASE_TARGETS.find(
      (entry) => entry.binary === "orno" && (!HOST_TARGET || entry.target !== HOST_TARGET.target),
    );
    assert.ok(nonHostUnix, "expected a non-host unix target");

    const dir = mkdtempSync(join(tmpdir(), "orno-npm-dup-tar-precheck-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const tag = `v${readRepoVersion()}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const asset = assets.get(nonHostUnix.target);

    const dupTarGz = createTarGzBuffer([
      { name: nonHostUnix.binary, typeflag: "0", data: "first-orno-payload\n", mode: 0o755 },
      { name: `./${nonHostUnix.binary}`, typeflag: "0", data: "second-orno-payload\n", mode: 0o755 },
    ]);
    writeFileSync(asset.archivePath, dupTarGz);
    const dupDigest = sha256File(asset.archivePath);
    writeFileSync(
      join(releaseDir, `${asset.archiveBase}.sha256`),
      `${dupDigest}  ${asset.archiveName}\n`,
    );

    const outputDir = join(dir, "packages");
    const probe = createExtractorProbe(dir);
    const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, probe.env);

    assert.equal(result.error, undefined);
    assert.equal(result.signal, null);
    assert.notEqual(
      result.status,
      0,
      `expected duplicate orno .tar.gz archive to fail:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
    );
    assert.ok(
      `${result.stderr}${result.stdout}`.trim().length > 0,
      "expected diagnostic output for duplicate .tar.gz member",
    );
    assert.deepEqual(
      probe.readInvocations().filter((call) => call.archiveSha256 === dupDigest),
      [],
      "tar must never be invoked for a .tar.gz archive containing duplicate regular orno entries",
    );
    assert.deepEqual(listTgzFiles(outputDir), [], "no .tgz packages may be written on failure");
  },
);

test(
  "packageBinaries cleans up 0o500 extracted subdirectories in finally without masking primary extraction failure",
  { skip: POSIX_SKIP },
  async (t) => {
    const mod = await import("./package-binaries.mjs");
    const version = readRepoVersion();
    const tag = `v${version}`;

    const dir = mkdtempSync(join(tmpdir(), "orno-npm-readonly-cleanup-"));
    t.after(() => {
      forceWritableTree(dir);
      rmSync(dir, { recursive: true, force: true });
    });

    const binDir = join(dir, "ro-tar-bin");
    mkdirSync(binDir, { recursive: true });
    const modeFile = join(dir, "ro-mode.txt");
    const logFile = join(dir, "ro-tar-log.jsonl");
    const unrecoverableStageRoot = join(dir, "stage-unrecoverable");
    mkdirSync(unrecoverableStageRoot, { recursive: true });
    const resolvedUnrecoverableStageRoot = realpathSync(unrecoverableStageRoot);
    const shimScript = join(binDir, "ro-tar-shim.mjs");
    writeFileSync(
      shimScript,
      `${runReadonlySubdirTarShim.toString()}\nawait runReadonlySubdirTarShim();\n`,
      { mode: 0o644 },
    );
    const shimTar = join(binDir, "tar");
    writeFileSync(
      shimTar,
      [
        "#!/bin/sh",
        `ORNO_RO_REAL_BIN=${shellSingleQuote(REAL_TAR)} \\`,
        `ORNO_RO_MODE="$(cat ${shellSingleQuote(modeFile)})" \\`,
        `ORNO_RO_STAGE_ROOT=${shellSingleQuote(unrecoverableStageRoot)} \\`,
        `ORNO_RO_LOG_FILE=${shellSingleQuote(logFile)} \\`,
        `exec ${shellSingleQuote(process.execPath)} ${shellSingleQuote(shimScript)} "$@"`,
        "",
      ].join("\n"),
      { mode: 0o755 },
    );
    chmodSync(shimTar, 0o755);

    const { releaseDir, assets } = createReleaseAssets(dir, tag);

    const failStageRoot = join(dir, "stage-fail");
    const failOutputDir = join(dir, "packages-fail");
    mkdirSync(failStageRoot, { recursive: true });
    const resolvedFailStageRoot = realpathSync(failStageRoot);

    const okStageRoot = join(dir, "stage-ok");
    const okOutputDir = join(dir, "packages-ok");
    mkdirSync(okStageRoot, { recursive: true });
    const resolvedOkStageRoot = realpathSync(okStageRoot);

    const unrecoverableOutputDir = join(dir, "packages-unrecoverable");

    const prevPath = process.env.PATH;
    process.env.PATH = `${binDir}${delimiter}${prevPath ?? ""}`;
    try {
      writeFileSync(modeFile, "fail\n");

      assert.throws(
        () =>
          mod.packageBinaries({
            tag,
            releaseDir,
            outputDir: failOutputDir,
            stageRoot: failStageRoot,
            warn: () => {},
          }),
        (error) => {
          assert.ok(error instanceof Error);
          assert.match(error.message, /exited with status 17/);
          assert.match(error.message, /simulated tar failure with readonly subdir/);
          assert.doesNotMatch(error.message, /EACCES|EPERM/i);
          return true;
        },
      );
      assert.deepEqual(
        readdirSync(failStageRoot),
        [],
        "stageRoot must have zero leftover orno-platform-pack-* directories after primary failure",
      );
      assert.deepEqual(listTgzFiles(failOutputDir), []);

      writeFileSync(modeFile, "succeed\n");

      mod.packageBinaries({
        tag,
        releaseDir,
        outputDir: okOutputDir,
        stageRoot: okStageRoot,
        warn: () => {},
      });
      assert.deepEqual(
        readdirSync(okStageRoot),
        [],
        "stageRoot must have zero leftover orno-platform-pack-* directories after success",
      );
      assertPackedPackagesValid(okOutputDir, version, assets, join(dir, "extracted-ok"));

      writeFileSync(modeFile, "unrecoverable-fail\n");

      assert.throws(
        () =>
          mod.packageBinaries({
            tag,
            releaseDir,
            outputDir: unrecoverableOutputDir,
            stageRoot: unrecoverableStageRoot,
            warn: () => {},
          }),
        (error) => {
          assert.ok(error instanceof Error);
          assert.match(error.message, /exited with status 17/);
          assert.match(error.message, /simulated tar failure with locked stageRoot/);
          assert.doesNotMatch(error.message, /EACCES|EPERM/i);
          return true;
        },
      );
      assert.equal(
        statSync(unrecoverableStageRoot).mode & 0o777,
        0o500,
        "unrecoverableStageRoot must have been locked to 0o500 by tar shim",
      );
      forceWritableTree(dir);
      const remainingUnrecoverable = readdirSync(unrecoverableStageRoot);
      if (process.getuid?.() !== 0) {
        assert.equal(
          remainingUnrecoverable.length,
          1,
          `expected locked stageRoot to retain unremovable temp dir, got: ${JSON.stringify(remainingUnrecoverable)}`,
        );
        assert.match(remainingUnrecoverable[0], /^orno-platform-pack-/);
      }
      rmSync(unrecoverableStageRoot, { recursive: true, force: true });
      assert.deepEqual(listTgzFiles(unrecoverableOutputDir), []);
    } finally {
      if (prevPath === undefined) delete process.env.PATH;
      else process.env.PATH = prevPath;
    }

    const logEntries = readFileSync(logFile, "utf8")
      .split(/\r?\n/)
      .filter(Boolean)
      .map((line) => JSON.parse(line));
    const failCalls = logEntries.filter((entry) => entry.mode === "fail");
    const succeedCalls = logEntries.filter((entry) => entry.mode === "succeed");
    const unrecoverableCalls = logEntries.filter((entry) => entry.mode === "unrecoverable-fail");
    const expectedTarTargets = RELEASE_TARGETS.filter((entry) => entry.ext === "tar.gz").length;

    assert.equal(failCalls.length, 1, "expected tar shim to be intercepted once in fail phase");
    assert.equal(
      succeedCalls.length,
      expectedTarTargets,
      "expected tar shim to be intercepted for every .tar.gz target in succeed phase",
    );
    assert.equal(
      unrecoverableCalls.length,
      1,
      "expected tar shim to be intercepted once in unrecoverable-fail phase",
    );
    assert.equal(
      logEntries.length,
      failCalls.length + succeedCalls.length + unrecoverableCalls.length,
      "unexpected mode logged in ro-tar-log.jsonl",
    );
    assert.ok(
      isPathInside(failCalls[0].targetDir, resolvedFailStageRoot) ||
        isPathInside(failCalls[0].targetDir, failStageRoot),
      `fail tar targetDir (${failCalls[0].targetDir}) must sit inside failStageRoot`,
    );
    for (const call of succeedCalls) {
      assert.ok(
        isPathInside(call.targetDir, resolvedOkStageRoot) ||
          isPathInside(call.targetDir, okStageRoot),
        `succeed tar targetDir (${call.targetDir}) must sit inside okStageRoot`,
      );
    }
    assert.ok(
      isPathInside(unrecoverableCalls[0].targetDir, resolvedUnrecoverableStageRoot) ||
        isPathInside(unrecoverableCalls[0].targetDir, unrecoverableStageRoot),
      `unrecoverable-fail tar targetDir (${unrecoverableCalls[0].targetDir}) must sit inside unrecoverableStageRoot`,
    );
  },
);

test(
  "packageBinaries builds npm pack env from explicit allowlist, preserves toolchain/linker vars, strips secrets and non-cache npm_config_*, preserves case-insensitive npm_config_cache, isolates empty .npmrc files, and forwards npm pack stdout",
  { skip: POSIX_SKIP },
  (t) => {
    const version = readRepoVersion();
    const tag = `v${version}`;
    const expectedTgzNames = RELEASE_TARGETS.map(
      ({ os, cpu }) => `doctormozg-orno-${os}-${cpu}-${version}.tgz`,
    ).sort();

    for (const [label, cacheEnvKey, cacheMode] of [
      ["uppercase-cache-key", "NPM_CONFIG_CACHE", "custom"],
      ["mixedcase-cache-key", "Npm_Config_Cache", "custom"],
      ["empty-cache-key", "NPM_CONFIG_CACHE", "whitespace"],
    ]) {
      const dir = mkdtempSync(join(tmpdir(), `orno-npm-allowlist-${label}-`));
      t.after(() => rmSync(dir, { recursive: true, force: true }));

      const { releaseDir, assets } = createReleaseAssets(dir, tag);
      const outputDir = join(dir, "packages");
      const customStageRoot = join(dir, "stage-root");
      mkdirSync(customStageRoot, { recursive: true });
      const resolvedStageRoot = realpathSync(customStageRoot);

      const fakeHome = join(dir, "fake-home");
      mkdirSync(fakeHome, { recursive: true });
      const homeNpmrc = join(fakeHome, ".npmrc");
      writeFileSync(
        homeNpmrc,
        "workspaces=true\ndry-run=true\n//registry.npmjs.org/:_authToken=leaked_home_token\n",
        { mode: 0o600 },
      );
      const resolvedHomeNpmrc = realpathSync(homeNpmrc);

      const customCacheDir = join(dir, "custom-npm-cache");
      mkdirSync(customCacheDir, { recursive: true });

      const customTmpDir = join(dir, "allow-tmpdir");
      const customTemp = join(dir, "allow-temp");
      const customTmp = join(dir, "allow-tmp");
      const fakeUserProfile = join(dir, "allow-userprofile");
      const fakeAppData = join(dir, "allow-appdata");
      const fakeLocalAppData = join(dir, "allow-localappdata");
      const fakeVoltaHome = join(dir, "allow-volta-home");
      const fakeCorepackHome = join(dir, "allow-corepack-home");
      const fakeNvmDir = join(dir, "allow-nvm-dir");
      const fakeNvmBin = join(dir, "allow-nvm-bin");
      const fakeFnmDir = join(dir, "allow-fnm-dir");
      const fakeFnmMultishellPath = join(dir, "allow-fnm-multishell");
      const fakeAsdfDir = join(dir, "allow-asdf-dir");
      const fakeAsdfDataDir = join(dir, "allow-asdf-data-dir");
      const fakeMiseDataDir = join(dir, "allow-mise-data-dir");
      const fakeNPrefix = join(dir, "allow-n-prefix");
      const fakeLdLibraryPath = join(dir, "allow-ld-library-path");
      const fakeDyldLibraryPath = join(dir, "allow-dyld-library-path");
      for (const dirPath of [
        customTmpDir,
        customTemp,
        customTmp,
        fakeUserProfile,
        fakeAppData,
        fakeLocalAppData,
        fakeVoltaHome,
        fakeCorepackHome,
        fakeNvmDir,
        fakeNvmBin,
        fakeFnmDir,
        fakeFnmMultishellPath,
        fakeAsdfDir,
        fakeAsdfDataDir,
        fakeMiseDataDir,
        fakeNPrefix,
        fakeLdLibraryPath,
        fakeDyldLibraryPath,
      ]) {
        mkdirSync(dirPath, { recursive: true });
      }

      const realNpm = findExecutableInPath("npm");
      const binDir = join(dir, "npm-allow-bin");
      mkdirSync(binDir, { recursive: true });
      const logFile = join(dir, "npm-allow.jsonl");
      const shebangTarget =
        !process.execPath.includes(" ") && Buffer.byteLength(process.execPath, "utf8") <= 120
          ? process.execPath
          : (() => {
              const nodeLink = join(binDir, "node-runtime");
              symlinkSync(process.execPath, nodeLink);
              return nodeLink;
            })();
      const shimNpm = join(binDir, "npm");
      writeFileSync(
        shimNpm,
        [
          `#!${shebangTarget}`,
          runNpmAllowlistProbeShim.toString(),
          `runNpmAllowlistProbeShim(${JSON.stringify(realNpm)}, ${JSON.stringify(logFile)}).catch((err) => {`,
          "  console.error(err);",
          "  process.exit(1);",
          "});",
          "",
        ].join("\n"),
        { mode: 0o755 },
      );
      chmodSync(shimNpm, 0o755);

      const allowlistedOsValues = {
        LANG: "C.UTF-8",
        LC_ALL: "C",
        TZ: "UTC",
        USERPROFILE: fakeUserProfile,
        APPDATA: fakeAppData,
        LOCALAPPDATA: fakeLocalAppData,
        TMPDIR: customTmpDir,
        TEMP: customTemp,
        TMP: customTmp,
        VOLTA_HOME: fakeVoltaHome,
        COREPACK_HOME: fakeCorepackHome,
        NVM_DIR: fakeNvmDir,
        NVM_BIN: fakeNvmBin,
        FNM_DIR: fakeFnmDir,
        FNM_MULTISHELL_PATH: fakeFnmMultishellPath,
        ASDF_DIR: fakeAsdfDir,
        ASDF_DATA_DIR: fakeAsdfDataDir,
        MISE_DATA_DIR: fakeMiseDataDir,
        N_PREFIX: fakeNPrefix,
        LD_LIBRARY_PATH: fakeLdLibraryPath,
        DYLD_LIBRARY_PATH: fakeDyldLibraryPath,
      };
      const expectCachePreserved = cacheMode === "custom";
      const allowedNpmPackKeys = new Set([
        "PATH",
        "HOME",
        ...Object.keys(allowlistedOsValues),
        ...(expectCachePreserved ? ["npm_config_cache"] : []),
        "npm_config_dry_run",
        "npm_config_userconfig",
        "npm_config_globalconfig",
      ]);

      const secretKeysLower = new Set([
        "cargo_registry_token",
        "actions_id_token_request_token",
        "aws_secret_access_key",
        "custom_release_secret",
        "gh_token",
        "github_token",
        "npm_token",
        "node_auth_token",
        "orno_pack_stage_dir",
      ]);
      const allowlistedKeysLower = new Set(
        Object.keys(allowlistedOsValues).map((key) => key.toLowerCase()),
      );

      const cleanedEnv = Object.fromEntries(
        Object.entries(process.env).filter(
          ([key]) =>
            !key.toLowerCase().startsWith("npm_config_") &&
            !secretKeysLower.has(key.toLowerCase()) &&
            !allowlistedKeysLower.has(key.toLowerCase()) &&
            key.toLowerCase() !== "unrelated_parent_var",
        ),
      );

      const strippedNpmConfigVars = {
        NPM_CONFIG_WORKSPACE: "foo",
        NPM_CONFIG_WORKSPACES: "true",
        npm_config_workspaces: "true",
        NPM_CONFIG_GLOBALCONFIG: "/nonexistent/global.npmrc",
        NPM_CONFIG_USERCONFIG: "/nonexistent/user.npmrc",
        npm_config_registry_authToken: "secret_tok",
        "npm_config_//registry.npmjs.org/:_authToken": "scoped_url_auth_tok",
        "npm_config_foo:_authToken": "scoped_foo_auth_tok",
      };

      const result = runPackager(REAL_SCRIPT, tag, releaseDir, outputDir, {
        ...cleanedEnv,
        ...allowlistedOsValues,
        PATH: `${binDir}${delimiter}${process.env.PATH ?? ""}`,
        HOME: fakeHome,
        ORNO_PACK_STAGE_DIR: customStageRoot,
        [cacheEnvKey]: expectCachePreserved ? customCacheDir : "   ",
        CARGO_REGISTRY_TOKEN: "cargo_secret_tok",
        ACTIONS_ID_TOKEN_REQUEST_TOKEN: "oidc_secret_tok",
        AWS_SECRET_ACCESS_KEY: "aws_secret_tok",
        CUSTOM_RELEASE_SECRET: "custom_release_secret_tok",
        GH_TOKEN: "gh_secret_tok",
        GITHUB_TOKEN: "github_secret_tok",
        NPM_TOKEN: "npm_secret_tok",
        NODE_AUTH_TOKEN: "node_auth_secret_tok",
        UNRELATED_PARENT_VAR: "should_not_pass",
        ...strippedNpmConfigVars,
      });

      assert.equal(
        result.status,
        0,
        `expected packaging (${label}) to succeed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
      );
      for (const tgzName of expectedTgzNames) {
        assert.ok(
          result.stdout.includes(tgzName),
          `${label}: expected CLI stdout to include emitted tarball name ${tgzName}, got:\n${result.stdout}`,
        );
      }

      const calls = readFileSync(logFile, "utf8")
        .split(/\r?\n/)
        .filter(Boolean)
        .map((line) => JSON.parse(line));
      assert.equal(calls.length, RELEASE_TARGETS.length);

      for (const call of calls) {
        const leakedSecrets = Object.keys(call.env).filter((key) =>
          secretKeysLower.has(key.toLowerCase()),
        );
        assert.deepEqual(
          leakedSecrets,
          [],
          `${label}: secret env vars leaked to npm: ${JSON.stringify(leakedSecrets)}`,
        );
        assert.equal(
          Object.hasOwn(call.env, "UNRELATED_PARENT_VAR"),
          false,
          `${label}: UNRELATED_PARENT_VAR must not pass to npm pack`,
        );
        for (const strippedKey of Object.keys(strippedNpmConfigVars)) {
          assert.equal(
            Object.hasOwn(call.env, strippedKey),
            false,
            `${label}: ${strippedKey} must be stripped from npm pack env`,
          );
        }
        assert.deepEqual(
          Object.keys(call.env).sort(),
          [...allowedNpmPackKeys].sort(),
          `${label}: npm pack env keys must match exact allowlist`,
        );

        assert.ok(
          typeof call.env.PATH === "string" && call.env.PATH.includes(binDir),
          `${label}: npm pack must preserve PATH`,
        );
        assert.equal(call.env.HOME, fakeHome, `${label}: npm pack must preserve HOME`);
        for (const [key, expectedValue] of Object.entries(allowlistedOsValues)) {
          assert.equal(
            call.env[key],
            expectedValue,
            `${label}: npm pack must preserve allowlisted ${key}`,
          );
        }

        const npmConfigKeys = Object.keys(call.env)
          .filter((key) => key.toLowerCase().startsWith("npm_config_"))
          .sort();
        assert.deepEqual(
          npmConfigKeys,
          expectCachePreserved
            ? [
                "npm_config_cache",
                "npm_config_dry_run",
                "npm_config_globalconfig",
                "npm_config_userconfig",
              ]
            : ["npm_config_dry_run", "npm_config_globalconfig", "npm_config_userconfig"],
          `${label}: unexpected npm_config_* keys seen by npm`,
        );

        if (expectCachePreserved) {
          assert.equal(call.env.npm_config_cache, customCacheDir);
        } else {
          assert.equal(
            Object.hasOwn(call.env, "npm_config_cache"),
            false,
            `${label}: whitespace-only NPM_CONFIG_CACHE must omit npm_config_cache`,
          );
          assert.equal(
            Object.hasOwn(call.env, "NPM_CONFIG_CACHE"),
            false,
            `${label}: whitespace-only NPM_CONFIG_CACHE must not be forwarded`,
          );
        }
        assert.equal(call.env.npm_config_dry_run, "false");

        assert.equal(call.userconfigMatches.length, 1);
        assert.equal(call.globalconfigMatches.length, 1);
        const [userCfg] = call.userconfigMatches;
        const [globalCfg] = call.globalconfigMatches;

        assert.equal(userCfg.exists, true, `${label}: userconfig .npmrc must exist`);
        assert.equal(userCfg.isFile, true, `${label}: userconfig .npmrc must be regular file`);
        assert.equal(userCfg.isSymbolicLink, false);
        assert.equal(userCfg.mode, 0o600, `${label}: userconfig .npmrc must be mode 0o600`);
        assert.equal(userCfg.content, "", `${label}: userconfig .npmrc must be empty`);
        assert.ok(
          isPathInside(userCfg.realPath, resolvedStageRoot),
          `${label}: userconfig ${userCfg.realPath} must be inside stageRoot ${resolvedStageRoot}`,
        );
        assert.notEqual(userCfg.realPath, resolvedHomeNpmrc);
        assert.notEqual(userCfg.value, "/nonexistent/user.npmrc");

        assert.equal(globalCfg.exists, true, `${label}: globalconfig .npmrc must exist`);
        assert.equal(globalCfg.isFile, true, `${label}: globalconfig .npmrc must be regular file`);
        assert.equal(globalCfg.isSymbolicLink, false);
        assert.equal(globalCfg.mode, 0o600, `${label}: globalconfig .npmrc must be mode 0o600`);
        assert.equal(globalCfg.content, "", `${label}: globalconfig .npmrc must be empty`);
        assert.ok(
          isPathInside(globalCfg.realPath, resolvedStageRoot),
          `${label}: globalconfig ${globalCfg.realPath} must be inside stageRoot ${resolvedStageRoot}`,
        );
        assert.notEqual(globalCfg.realPath, resolvedHomeNpmrc);
        assert.notEqual(globalCfg.value, "/nonexistent/global.npmrc");
        assert.notEqual(
          userCfg.realPath,
          globalCfg.realPath,
          `${label}: userconfig and globalconfig must be distinct files`,
        );
      }

      const lastCall = calls[calls.length - 1];
      assert.deepEqual(
        lastCall.packDirEntries,
        expectedTgzNames,
        `${label}: packDir must contain only the 4 expected .tgz tarballs`,
      );
      assert.deepEqual(readdirSync(customStageRoot), []);
      assertPackedPackagesValid(outputDir, version, assets, join(dir, `extracted-${label}`));
    }
  },
);

test("publishPackedTarballs removes newly committed EXDEV destination when backup restore fails while keeping backup intact", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-exdev-restore-rm-ok-"));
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
  const newPayloads = expectedNames.map((_, i) => Buffer.from(`exdev-new-tarball-${i}`));
  for (let i = 0; i < expectedNames.length; i++) {
    writeFileSync(join(packDir, expectedNames[i]), newPayloads[i]);
  }

  const prior0 = Buffer.from("exdev-prior-0-must-stay-in-backup");
  const prior1 = Buffer.from("exdev-prior-1-restorable");
  const prior2 = Buffer.from("exdev-prior-2-untouched");
  const unrelatedBytes = Buffer.from("keep-unrelated");
  const dest0 = join(outputDir, expectedNames[0]);
  const dest1 = join(outputDir, expectedNames[1]);
  const dest2 = join(outputDir, expectedNames[2]);
  writeFileSync(dest0, prior0);
  writeFileSync(dest1, prior1);
  writeFileSync(dest2, prior2);
  writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

  const commitError = Object.assign(new Error("EIO: simulated cross-fs commit failure on target 2"), {
    code: "EIO",
  });
  const restoreError = Object.assign(
    new Error("EIO: simulated cross-fs backup restore failure on target 1"),
    { code: "EIO" },
  );

  let retainedBackupPath0 = null;
  const fsOps = {
    renameSync(from, to) {
      if (dirname(from) === packDir) {
        throw Object.assign(new Error("EXDEV: cross-device link not permitted"), {
          code: "EXDEV",
        });
      }
      if (from === dest0 && BACKUP_TEMP_NAME_RE.test(basename(to))) {
        retainedBackupPath0 = to;
      }
      if (dirname(from) === outputDir && STAGE_TEMP_NAME_RE.test(basename(from)) && to === dest1) {
        throw commitError;
      }
      if (retainedBackupPath0 && from === retainedBackupPath0 && to === dest0) {
        throw restoreError;
      }
      return renameSync(from, to);
    },
  };

  await assert.rejects(
    async () => await mod.publishPackedTarballs(packDir, outputDir, expectedNames, fsOps),
    (error) => {
      assert.ok(error instanceof Error);
      assert.ok(retainedBackupPath0, "expected target 1 backup path to be created");
      assert.ok(
        error.message.includes(commitError.message),
        `expected commit error in message, got: ${error.message}`,
      );
      assert.ok(
        error.message.includes(retainedBackupPath0),
        `expected preserved backup path ${retainedBackupPath0} in message, got: ${error.message}`,
      );
      assert.ok(
        error.message.includes(restoreError.message),
        `expected restore error in message, got: ${error.message}`,
      );
      assert.equal(error.cause, commitError, "expected error.cause to preserve commitError");
      return true;
    },
  );

  assert.ok(retainedBackupPath0);
  assert.match(basename(retainedBackupPath0), BACKUP_TEMP_NAME_RE);
  assert.equal(existsSync(retainedBackupPath0), true, "preserved backup must remain on disk");
  assert.ok(
    readFileSync(retainedBackupPath0).equals(prior0),
    "preserved backup must retain exact original bytes",
  );
  assert.equal(
    existsSync(dest0),
    false,
    "newly committed EXDEV tarball at destPath must be removed when backup restore fails",
  );
  assert.ok(readFileSync(dest1).equals(prior1), "target 2 backup must be restored");
  assert.ok(readFileSync(dest2).equals(prior2), "target 3 must remain untouched");
  assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes));
  assert.deepEqual(
    readdirSync(outputDir).filter((name) => STAGE_TEMP_NAME_RE.test(name)),
    [],
  );
  assert.deepEqual(
    readdirSync(outputDir).filter((name) => name.startsWith(".orno-")),
    [basename(retainedBackupPath0)],
  );
  for (let i = 0; i < expectedNames.length; i++) {
    assert.ok(readFileSync(join(packDir, expectedNames[i])).equals(newPayloads[i]));
  }
});

test("publishPackedTarballs reports both retained backup and unremoved EXDEV destination when backup restore and rmSync both fail", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-exdev-restore-rm-fail-"));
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
  const newPayloads = expectedNames.map((_, i) => Buffer.from(`exdev-double-fail-new-${i}`));
  for (let i = 0; i < expectedNames.length; i++) {
    writeFileSync(join(packDir, expectedNames[i]), newPayloads[i]);
  }

  const prior0 = Buffer.from("exdev-double-fail-prior-0");
  const prior1 = Buffer.from("exdev-double-fail-prior-1");
  const prior2 = Buffer.from("exdev-double-fail-prior-2");
  const unrelatedBytes = Buffer.from("keep-unrelated");
  const dest0 = join(outputDir, expectedNames[0]);
  const dest1 = join(outputDir, expectedNames[1]);
  const dest2 = join(outputDir, expectedNames[2]);
  writeFileSync(dest0, prior0);
  writeFileSync(dest1, prior1);
  writeFileSync(dest2, prior2);
  writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

  const commitError = Object.assign(new Error("EIO: simulated cross-fs commit failure on target 2"), {
    code: "EIO",
  });
  const restoreError = Object.assign(
    new Error("EIO: simulated cross-fs backup restore failure on target 1"),
    { code: "EIO" },
  );
  const removeError = Object.assign(
    new Error("EIO: simulated cross-fs destination rm failure on target 1"),
    { code: "EIO" },
  );

  let retainedBackupPath0 = null;
  const fsOps = {
    renameSync(from, to) {
      if (dirname(from) === packDir) {
        throw Object.assign(new Error("EXDEV: cross-device link not permitted"), {
          code: "EXDEV",
        });
      }
      if (from === dest0 && BACKUP_TEMP_NAME_RE.test(basename(to))) {
        retainedBackupPath0 = to;
      }
      if (dirname(from) === outputDir && STAGE_TEMP_NAME_RE.test(basename(from)) && to === dest1) {
        throw commitError;
      }
      if (retainedBackupPath0 && from === retainedBackupPath0 && to === dest0) {
        throw restoreError;
      }
      return renameSync(from, to);
    },
    rmSync(targetPath, ...rest) {
      if (targetPath === dest0) {
        throw removeError;
      }
      return rmSync(targetPath, ...rest);
    },
  };

  await assert.rejects(
    async () => await mod.publishPackedTarballs(packDir, outputDir, expectedNames, fsOps),
    (error) => {
      assert.ok(error instanceof Error);
      assert.ok(retainedBackupPath0, "expected target 1 backup path to be created");
      assert.ok(
        error.message.includes(commitError.message),
        `expected commit error in message, got: ${error.message}`,
      );
      assert.ok(
        error.message.includes(retainedBackupPath0),
        `expected preserved backup path ${retainedBackupPath0} in message, got: ${error.message}`,
      );
      assert.ok(
        error.message.includes(restoreError.message),
        `expected restore error in message, got: ${error.message}`,
      );
      assert.ok(
        error.message.includes(dest0),
        `expected unremoved destination path ${dest0} in message, got: ${error.message}`,
      );
      assert.ok(
        error.message.includes(removeError.message),
        `expected removal error in message, got: ${error.message}`,
      );
      assert.equal(error.cause, commitError, "expected error.cause to preserve commitError");
      return true;
    },
  );

  assert.ok(retainedBackupPath0);
  assert.match(basename(retainedBackupPath0), BACKUP_TEMP_NAME_RE);
  assert.equal(existsSync(retainedBackupPath0), true, "preserved backup must remain untouched");
  assert.ok(readFileSync(retainedBackupPath0).equals(prior0));
  assert.equal(existsSync(dest0), true, "unremoved destination remains when rmSync fails");
  assert.ok(readFileSync(dest0).equals(newPayloads[0]));
  assert.ok(readFileSync(dest1).equals(prior1));
  assert.ok(readFileSync(dest2).equals(prior2));
  assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes));
  assert.deepEqual(
    readdirSync(outputDir).filter((name) => STAGE_TEMP_NAME_RE.test(name)),
    [],
  );
  assert.deepEqual(
    readdirSync(outputDir).filter((name) => name.startsWith(".orno-")),
    [basename(retainedBackupPath0)],
  );
  for (let i = 0; i < expectedNames.length; i++) {
    assert.ok(readFileSync(join(packDir, expectedNames[i])).equals(newPayloads[i]));
  }
});

test("publishPackedTarballs reports EXDEV packDir source cleanup errors by default and routes them to onSourceCleanupError when provided", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-src-cleanup-cb-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const expectedNames = [
    "doctormozg-orno-linux-x64-1.0.0.tgz",
    "doctormozg-orno-linux-arm64-1.0.0.tgz",
    "doctormozg-orno-darwin-arm64-1.0.0.tgz",
    "doctormozg-orno-win32-x64-1.0.0.tgz",
  ];

  function setupExdevCase(subDirName) {
    const caseDir = join(dir, subDirName);
    const packDir = join(caseDir, "packed");
    const outputDir = join(caseDir, "output");
    mkdirSync(packDir, { recursive: true });
    mkdirSync(outputDir, { recursive: true });

    const newPayloads = expectedNames.map((_, i) => Buffer.from(`${subDirName}-new-${i}`));
    const priorPayloads = expectedNames.map((_, i) => Buffer.from(`${subDirName}-prior-${i}`));
    const unrelatedBytes = Buffer.from(`${subDirName}-keep-unrelated`);

    for (let i = 0; i < expectedNames.length; i++) {
      writeFileSync(join(packDir, expectedNames[i]), newPayloads[i]);
      writeFileSync(join(outputDir, expectedNames[i]), priorPayloads[i]);
    }
    writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

    return { packDir, outputDir, newPayloads, unrelatedBytes };
  }

  function assertCommittedOutputs(outputDir, newPayloads, unrelatedBytes) {
    for (let i = 0; i < expectedNames.length; i++) {
      assert.ok(
        readFileSync(join(outputDir, expectedNames[i])).equals(newPayloads[i]),
        `committed ${expectedNames[i]} must match new payload`,
      );
    }
    assert.deepEqual(listTgzFiles(outputDir), [...expectedNames].sort());
    assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes));
    assert.deepEqual(
      readdirSync(outputDir).filter((name) => STAGE_TEMP_NAME_RE.test(name)),
      [],
    );
    assert.equal(
      existsSync(join(outputDir, ".orno-publish.lock")),
      false,
      "publish lock must be removed after commit",
    );
  }

  {
    const caseA = setupExdevCase("without-callback");
    const srcPath0 = join(caseA.packDir, expectedNames[0]);
    const srcPath2 = join(caseA.packDir, expectedNames[2]);
    const srcError0 = Object.assign(new Error("EIO: simulated packDir source unlink failure 0"), {
      code: "EIO",
    });
    const srcError2 = Object.assign(new Error("EIO: simulated packDir source unlink failure 2"), {
      code: "EIO",
    });

    const fsOps = {
      renameSync(from, to) {
        if (dirname(from) === caseA.packDir) {
          throw Object.assign(new Error("EXDEV: cross-device link not permitted"), {
            code: "EXDEV",
          });
        }
        return renameSync(from, to);
      },
      rmSync(targetPath, ...rest) {
        if (targetPath === srcPath0) throw srcError0;
        if (targetPath === srcPath2) throw srcError2;
        return rmSync(targetPath, ...rest);
      },
    };

    await assert.rejects(
      async () =>
        await mod.publishPackedTarballs(caseA.packDir, caseA.outputDir, expectedNames, fsOps),
      (error) => {
        assert.ok(error instanceof Error);
        assert.equal(error.code, "EIO");
        assert.ok(
          error.message.includes(srcPath0),
          `expected failed source path ${srcPath0} in error, got: ${error.message}`,
        );
        assert.ok(
          error.message.includes(srcPath2),
          `expected failed source path ${srcPath2} in error, got: ${error.message}`,
        );
        assert.ok(
          error.message.includes(srcError0.message),
          `expected underlying EIO error message in error, got: ${error.message}`,
        );
        assert.equal(error.cause, srcError0, "expected error.cause to preserve first EIO error");
        return true;
      },
    );

    assertCommittedOutputs(caseA.outputDir, caseA.newPayloads, caseA.unrelatedBytes);
    assert.deepEqual(
      readdirSync(caseA.outputDir).filter((name) => name.startsWith(".orno-")),
      [],
    );
    assert.deepEqual(
      readdirSync(caseA.packDir).sort(),
      [expectedNames[0], expectedNames[2]].sort(),
    );
  }

  {
    const caseB = setupExdevCase("with-callback-success");
    const srcPath0 = join(caseB.packDir, expectedNames[0]);
    const srcPath2 = join(caseB.packDir, expectedNames[2]);
    const srcError0 = Object.assign(new Error("EIO: simulated packDir source unlink failure 0"), {
      code: "EIO",
    });
    const srcError2 = Object.assign(new Error("EIO: simulated packDir source unlink failure 2"), {
      code: "EIO",
    });
    const sourceWarnings = [];

    const fsOps = {
      renameSync(from, to) {
        if (dirname(from) === caseB.packDir) {
          throw Object.assign(new Error("EXDEV: cross-device link not permitted"), {
            code: "EXDEV",
          });
        }
        return renameSync(from, to);
      },
      rmSync(targetPath, ...rest) {
        if (targetPath === srcPath0) throw srcError0;
        if (targetPath === srcPath2) throw srcError2;
        return rmSync(targetPath, ...rest);
      },
      onSourceCleanupError(message, error) {
        sourceWarnings.push({ message, error });
      },
    };

    await mod.publishPackedTarballs(caseB.packDir, caseB.outputDir, expectedNames, fsOps);

    assertCommittedOutputs(caseB.outputDir, caseB.newPayloads, caseB.unrelatedBytes);
    assert.deepEqual(
      readdirSync(caseB.outputDir).filter((name) => name.startsWith(".orno-")),
      [],
      "all outputDir backups and lock directory must be removed when only packDir source cleanup fails",
    );
    assert.deepEqual(
      readdirSync(caseB.packDir).sort(),
      [expectedNames[0], expectedNames[2]].sort(),
    );
    assert.equal(
      sourceWarnings.length,
      2,
      `expected 2 source cleanup warnings, got ${JSON.stringify(sourceWarnings)}`,
    );
    for (const [failedPath, expectedErr] of [
      [srcPath0, srcError0],
      [srcPath2, srcError2],
    ]) {
      const warning = sourceWarnings.find((entry) => entry.error === expectedErr);
      assert.ok(
        warning,
        `expected onSourceCleanupError to receive error for ${failedPath}, got ${JSON.stringify(sourceWarnings)}`,
      );
      assert.equal(typeof warning.message, "string");
      assert.ok(
        warning.message.includes(failedPath),
        `expected warning message to include ${failedPath}, got: ${warning.message}`,
      );
      assert.ok(
        warning.message.includes(expectedErr.message),
        `expected warning message to include ${expectedErr.message}, got: ${warning.message}`,
      );
      assert.equal(warning.error.code, "EIO");
    }
  }

  {
    const caseC = setupExdevCase("with-callback-and-backup-fail");
    const srcPath1 = join(caseC.packDir, expectedNames[1]);
    const srcError1 = Object.assign(new Error("EIO: simulated packDir source unlink failure 1"), {
      code: "EIO",
    });
    const backupError0 = Object.assign(
      new Error("EIO: simulated outputDir backup unlink failure 0"),
      { code: "EIO" },
    );
    let backupPath0 = null;
    let failedBackupPath = null;
    const sourceWarnings = [];

    const fsOps = {
      renameSync(from, to) {
        if (
          from === join(caseC.outputDir, expectedNames[0]) &&
          BACKUP_TEMP_NAME_RE.test(basename(to))
        ) {
          backupPath0 = to;
        }
        if (dirname(from) === caseC.packDir) {
          throw Object.assign(new Error("EXDEV: cross-device link not permitted"), {
            code: "EXDEV",
          });
        }
        return renameSync(from, to);
      },
      rmSync(targetPath, ...rest) {
        if (targetPath === srcPath1) {
          throw srcError1;
        }
        if (backupPath0 && targetPath === backupPath0) {
          failedBackupPath = targetPath;
          throw backupError0;
        }
        return rmSync(targetPath, ...rest);
      },
      onSourceCleanupError(message, error) {
        sourceWarnings.push({ message, error });
      },
    };

    await assert.rejects(
      async () =>
        await mod.publishPackedTarballs(caseC.packDir, caseC.outputDir, expectedNames, fsOps),
      (error) => {
        assert.ok(error instanceof Error);
        assert.equal(error.code, "EIO");
        assert.ok(failedBackupPath, "expected failing outputDir backup path to be captured");
        assert.ok(
          error.message.includes(failedBackupPath),
          `expected failed backup path ${failedBackupPath} in error, got: ${error.message}`,
        );
        assert.ok(
          error.message.includes(backupError0.message),
          `expected backup cleanup error message in error, got: ${error.message}`,
        );
        assert.equal(
          error.message.includes(srcPath1),
          false,
          `source cleanup failure ${srcPath1} must be routed to callback, not fatal error: ${error.message}`,
        );
        assert.equal(
          error.message.includes(srcError1.message),
          false,
          `source cleanup error message must not be reported as fatal error: ${error.message}`,
        );
        assert.equal(error.cause, backupError0, "expected error.cause to preserve backupError0");
        return true;
      },
    );

    assertCommittedOutputs(caseC.outputDir, caseC.newPayloads, caseC.unrelatedBytes);
    assert.deepEqual(
      readdirSync(caseC.outputDir).filter((name) => name.startsWith(".orno-")),
      [basename(failedBackupPath)],
    );
    assert.deepEqual(readdirSync(caseC.packDir), [expectedNames[1]]);
    assert.equal(sourceWarnings.length, 1);
    assert.equal(typeof sourceWarnings[0].message, "string");
    assert.ok(
      sourceWarnings[0].message.includes(srcPath1),
      `expected warning message to include ${srcPath1}, got: ${sourceWarnings[0].message}`,
    );
    assert.ok(
      sourceWarnings[0].message.includes(srcError1.message),
      `expected warning message to include ${srcError1.message}, got: ${sourceWarnings[0].message}`,
    );
    assert.equal(sourceWarnings[0].error, srcError1);
    assert.equal(sourceWarnings[0].error.code, "EIO");
  }
});

test("publishPackedTarballs publishes and overwrites 240-byte tarball filenames using short temp and backup basenames", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-long-name-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const packDir = join(dir, "packed");
  const outputDir = join(dir, "output");
  mkdirSync(packDir, { recursive: true });
  mkdirSync(outputDir, { recursive: true });

  const longName0 = `${"a".repeat(236)}.tgz`;
  const longName1 = `${"b".repeat(236)}.tgz`;
  assert.equal(Buffer.byteLength(longName0, "utf8"), 240);
  assert.equal(Buffer.byteLength(longName1, "utf8"), 240);
  const expectedNames = [longName0, longName1];

  const initialPayloads = [Buffer.from("long-initial-0"), Buffer.from("long-initial-1")];
  for (let i = 0; i < expectedNames.length; i++) {
    writeFileSync(join(packDir, expectedNames[i]), initialPayloads[i]);
  }

  const initialStageNames = [];
  const initialBackupNames = [];
  await mod.publishPackedTarballs(packDir, outputDir, expectedNames, {
    renameSync(from, to) {
      if (dirname(to) === outputDir && STAGE_TEMP_NAME_RE.test(basename(to))) {
        initialStageNames.push(basename(to));
      }
      if (dirname(to) === outputDir && BACKUP_TEMP_NAME_RE.test(basename(to))) {
        initialBackupNames.push(basename(to));
      }
      return renameSync(from, to);
    },
  });

  assert.equal(initialStageNames.length, expectedNames.length);
  assert.deepEqual(initialBackupNames, []);
  for (const name of initialStageNames) {
    assert.match(name, STAGE_TEMP_NAME_RE);
    assert.ok(Buffer.byteLength(name, "utf8") < 64, `expected short stage name < 64 bytes: ${name}`);
    assert.equal(name.includes("a".repeat(32)), false);
    assert.equal(name.includes("b".repeat(32)), false);
  }
  for (let i = 0; i < expectedNames.length; i++) {
    assert.ok(readFileSync(join(outputDir, expectedNames[i])).equals(initialPayloads[i]));
  }
  assert.deepEqual(readdirSync(packDir), []);
  assert.deepEqual(readdirSync(outputDir).sort(), [...expectedNames].sort());

  const updatedPayloads = [Buffer.from("long-updated-0"), Buffer.from("long-updated-1")];
  for (let i = 0; i < expectedNames.length; i++) {
    writeFileSync(join(packDir, expectedNames[i]), updatedPayloads[i]);
  }

  const overwriteOpenStageNames = [];
  const overwriteBackupNames = [];
  await mod.publishPackedTarballs(packDir, outputDir, expectedNames, {
    renameSync(from, to) {
      if (dirname(from) === packDir) {
        throw Object.assign(new Error("EXDEV: cross-device link not permitted"), {
          code: "EXDEV",
        });
      }
      if (dirname(to) === outputDir && BACKUP_TEMP_NAME_RE.test(basename(to))) {
        overwriteBackupNames.push(basename(to));
      }
      return renameSync(from, to);
    },
    openSync(filePath, ...rest) {
      if (dirname(filePath) === outputDir && STAGE_TEMP_NAME_RE.test(basename(filePath))) {
        overwriteOpenStageNames.push(basename(filePath));
      }
      return openSync(filePath, ...rest);
    },
  });

  assert.equal(overwriteOpenStageNames.length, expectedNames.length);
  assert.equal(overwriteBackupNames.length, expectedNames.length);
  for (const name of overwriteOpenStageNames) {
    assert.match(name, STAGE_TEMP_NAME_RE);
    assert.ok(Buffer.byteLength(name, "utf8") < 64, `expected short stage name < 64 bytes: ${name}`);
    assert.equal(name.includes("a".repeat(32)), false);
    assert.equal(name.includes("b".repeat(32)), false);
  }
  for (const name of overwriteBackupNames) {
    assert.match(name, BACKUP_TEMP_NAME_RE);
    assert.ok(Buffer.byteLength(name, "utf8") < 64, `expected short backup name < 64 bytes: ${name}`);
    assert.equal(name.includes("a".repeat(32)), false);
    assert.equal(name.includes("b".repeat(32)), false);
  }
  for (let i = 0; i < expectedNames.length; i++) {
    assert.ok(readFileSync(join(outputDir, expectedNames[i])).equals(updatedPayloads[i]));
  }
  assert.deepEqual(readdirSync(packDir), []);
  assert.deepEqual(readdirSync(outputDir).sort(), [...expectedNames].sort());
});

test("publishPackedTarballs enforces exclusive .orno-publish.lock directory and cleans up lock on success and rollback", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-pub-lock-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const expectedNames = [
    "doctormozg-orno-linux-x64-1.0.0.tgz",
    "doctormozg-orno-linux-arm64-1.0.0.tgz",
  ];

  // Pre-existing .orno-publish.lock rejects without mutating files or deleting existing lock.
  {
    const packDir = join(dir, "locked-pack");
    const outputDir = join(dir, "locked-out");
    mkdirSync(packDir, { recursive: true });
    mkdirSync(outputDir, { recursive: true });

    const newPayloads = [Buffer.from("locked-new-0"), Buffer.from("locked-new-1")];
    const prior0 = Buffer.from("locked-prior-0");
    const unrelatedBytes = Buffer.from("keep-unrelated");
    writeFileSync(join(packDir, expectedNames[0]), newPayloads[0]);
    writeFileSync(join(packDir, expectedNames[1]), newPayloads[1]);
    writeFileSync(join(outputDir, expectedNames[0]), prior0);
    writeFileSync(join(outputDir, "unrelated.txt"), unrelatedBytes);

    const lockDir = join(outputDir, ".orno-publish.lock");
    mkdirSync(lockDir);
    writeFileSync(join(lockDir, "holder.txt"), "external-holder");

    await assert.rejects(
      async () => await mod.publishPackedTarballs(packDir, outputDir, expectedNames),
      (error) => {
        assert.ok(error instanceof Error);
        assert.match(
          error.message,
          /lock|concurrent|already in progress|EEXIST/i,
          `expected concurrent publication lock error, got: ${error.message}`,
        );
        return true;
      },
    );

    assert.ok(readFileSync(join(outputDir, expectedNames[0])).equals(prior0));
    assert.equal(existsSync(join(outputDir, expectedNames[1])), false);
    assert.ok(readFileSync(join(outputDir, "unrelated.txt")).equals(unrelatedBytes));
    assert.ok(readFileSync(join(packDir, expectedNames[0])).equals(newPayloads[0]));
    assert.ok(readFileSync(join(packDir, expectedNames[1])).equals(newPayloads[1]));
    assert.equal(lstatSync(lockDir).isDirectory(), true, "pre-existing lock directory must remain");
    assert.equal(readFileSync(join(lockDir, "holder.txt"), "utf8"), "external-holder");
    assert.deepEqual(
      readdirSync(outputDir).filter((name) => name.startsWith(".orno-pub-")),
      [],
      "zero .orno-pub-* files may be created when lock is held",
    );
  }

  // Lock is acquired during commit and removed after both rollback failure and normal success.
  {
    const packDir = join(dir, "lifecycle-pack");
    const outputDir = join(dir, "lifecycle-out");
    mkdirSync(packDir, { recursive: true });
    mkdirSync(outputDir, { recursive: true });

    const lockDir = join(outputDir, ".orno-publish.lock");
    const payloads = [Buffer.from("lifecycle-0"), Buffer.from("lifecycle-1")];
    const prior0 = Buffer.from("lifecycle-prior-0");
    writeFileSync(join(packDir, expectedNames[0]), payloads[0]);
    writeFileSync(join(packDir, expectedNames[1]), payloads[1]);
    writeFileSync(join(outputDir, expectedNames[0]), prior0);

    let sawLockOnRollbackRun = false;
    await assert.rejects(
      async () =>
        await mod.publishPackedTarballs(packDir, outputDir, expectedNames, {
          renameSync(from, to) {
            if (existsSync(lockDir) && lstatSync(lockDir).isDirectory()) {
              sawLockOnRollbackRun = true;
            }
            if (
              dirname(from) === outputDir &&
              STAGE_TEMP_NAME_RE.test(basename(from)) &&
              to === join(outputDir, expectedNames[1])
            ) {
              throw Object.assign(new Error("EIO: simulated commit failure under lock"), {
                code: "EIO",
              });
            }
            return renameSync(from, to);
          },
        }),
      (error) => error instanceof Error && error.code === "EIO",
    );

    assert.equal(sawLockOnRollbackRun, true, "expected .orno-publish.lock to exist during publish");
    assert.equal(
      existsSync(lockDir),
      false,
      ".orno-publish.lock must be removed after rollback failure",
    );
    assert.ok(readFileSync(join(outputDir, expectedNames[0])).equals(prior0));
    assert.equal(existsSync(join(outputDir, expectedNames[1])), false);
    assert.ok(readFileSync(join(packDir, expectedNames[0])).equals(payloads[0]));
    assert.ok(readFileSync(join(packDir, expectedNames[1])).equals(payloads[1]));

    let sawLockOnSuccessRun = false;
    await mod.publishPackedTarballs(packDir, outputDir, expectedNames, {
      renameSync(from, to) {
        if (existsSync(lockDir) && lstatSync(lockDir).isDirectory()) {
          sawLockOnSuccessRun = true;
        }
        return renameSync(from, to);
      },
    });

    assert.equal(sawLockOnSuccessRun, true, "expected .orno-publish.lock to exist during retry");
    assert.equal(existsSync(lockDir), false, ".orno-publish.lock must be removed after success");
    assert.ok(readFileSync(join(outputDir, expectedNames[0])).equals(payloads[0]));
    assert.ok(readFileSync(join(outputDir, expectedNames[1])).equals(payloads[1]));
    assert.deepEqual(readdirSync(packDir), []);
    assert.deepEqual(readdirSync(outputDir).sort(), [...expectedNames].sort());
  }
});

function assertCargoTomlRejectedDiagnostic(mod, dir, cases, options = {}) {
  const { filePrefix = "", defaultPattern } = options;
  for (const [label, toml, casePattern] of cases) {
    const expectedPattern = casePattern === undefined ? defaultPattern : casePattern;
    assert.ok(expectedPattern instanceof RegExp, `expected RegExp pattern for ${label}`);
    const filePath = join(dir, `${filePrefix}${label}.toml`);
    writeFileSync(filePath, toml);
    assert.throws(
      () => mod.readCargoWorkspaceVersion(filePath),
      (error) => {
        assert.ok(error instanceof Error, `${label}: expected Error`);
        assert.equal(
          error instanceof TypeError || error instanceof ReferenceError || error instanceof SyntaxError,
          false,
          `${label}: unexpected ${error?.constructor?.name}: ${error?.message}`,
        );
        assert.match(
          error.message,
          expectedPattern,
          `${label}: expected diagnostic matching ${expectedPattern}, got: ${error.message}`,
        );
        return true;
      },
    );
  }
}

test("readCargoWorkspaceVersion rejects [workspace.package.version] and subtable headers in any order", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-ver-header-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const cases = [
    ["version-table-alone", "[workspace.package.version]\nmajor = 1\n"],
    ["version-subtable-alone", "[workspace.package.version.sub]\nx = 1\n"],
    [
      "version-table-before-workspace-package",
      '[workspace.package.version]\nmajor = 1\n[workspace.package]\nversion = "1.2.3"\n',
    ],
    [
      "version-subtable-before-workspace-package",
      '[workspace.package.version.sub]\nx = 1\n[workspace.package]\nversion = "1.2.3"\n',
    ],
    [
      "version-table-after-workspace-package",
      '[workspace.package]\nversion = "1.2.3"\n[workspace.package.version]\nmajor = 1\n',
    ],
    [
      "version-subtable-after-workspace-package",
      '[workspace.package]\nversion = "1.2.3"\n[workspace.package.version.sub]\nx = 1\n',
    ],
    [
      "quoted-version-table-after-workspace-package",
      '[workspace.package]\nversion = "1.2.3"\n["workspace"."package"."version"]\nmajor = 1\n',
    ],
  ];

  assertCargoTomlRejectedDiagnostic(mod, dir, cases, {
    defaultPattern: /duplicate|reopen|already defined|redefin|table|conflict|invalid|missing version/i,
  });
});

test("readCargoWorkspaceVersion rejects dotted version subkeys and inline-table version definitions under workspace.package", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-ver-dotted-inline-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const cases = [
    ["dotted-version-major-alone", "[workspace.package]\nversion.major = 1\n"],
    [
      "dotted-version-major-before-string",
      '[workspace.package]\nversion.major = 1\nversion = "1.2.3"\n',
    ],
    [
      "dotted-version-major-after-string",
      '[workspace.package]\nversion = "1.2.3"\nversion.major = 1\n',
    ],
    ["workspace-dotted-package-version-major-alone", "[workspace]\npackage.version.major = 1\n"],
    [
      "workspace-dotted-package-version-major-before",
      '[workspace]\npackage.version.major = 1\npackage.version = "1.2.3"\n',
    ],
    [
      "workspace-dotted-package-version-major-after",
      '[workspace]\npackage.version = "1.2.3"\npackage.version.major = 1\n',
    ],
    [
      "workspace-dotted-major-then-workspace-package",
      '[workspace]\npackage.version.major = 1\n[workspace.package]\nversion = "1.2.3"\n',
    ],
    ["root-dotted-version-major-alone", "workspace.package.version.major = 1\n"],
    [
      "root-dotted-version-major-before-root-version",
      'workspace.package.version.major = 1\nworkspace.package.version = "1.2.3"\n',
    ],
    [
      "root-dotted-version-major-after-root-version",
      'workspace.package.version = "1.2.3"\nworkspace.package.version.major = 1\n',
    ],
    [
      "root-dotted-version-major-before-workspace-package",
      'workspace.package.version.major = 1\n[workspace.package]\nversion = "1.2.3"\n',
    ],
    [
      "inline-version-table-in-workspace-package",
      "[workspace.package]\nversion = { workspace = true }\n",
    ],
    [
      "inline-version-table-before-string-version",
      '[workspace.package]\nversion = { workspace = true }\nversion = "1.2.3"\n',
    ],
    [
      "inline-version-table-after-string-version",
      '[workspace.package]\nversion = "1.2.3"\nversion = { workspace = true }\n',
    ],
    [
      "inline-version-table-inside-inline-package",
      "[workspace]\npackage = { version = { workspace = true } }\n",
    ],
    [
      "inline-version-table-in-package-before-workspace-package",
      '[workspace]\npackage = { version = { workspace = true } }\n[workspace.package]\nversion = "1.2.3"\n',
    ],
    [
      "workspace-package-string-before-inline-version-table-in-package",
      '[workspace.package]\nversion = "1.2.3"\n[workspace]\npackage = { version = { workspace = true } }\n',
    ],
    [
      "inline-package-inline-version-before-quoted-string-version",
      '[workspace]\npackage = { version = { workspace = true }, "version" = "1.2.3" }\n',
    ],
    [
      "inline-package-quoted-string-version-before-inline-version",
      '[workspace]\npackage = { "version" = "1.2.3", version = { workspace = true } }\n',
    ],
    [
      "inline-version-table-inside-root-inline-workspace",
      "workspace = { package = { version = { workspace = true } } }\n",
    ],
  ];

  assertCargoTomlRejectedDiagnostic(mod, dir, cases, {
    defaultPattern:
      /duplicate|reopen|already defined|redefin|must be a (?:TOML )?string|table|dotted|conflict|invalid|missing version/i,
  });
});

test("readCargoWorkspaceVersion rejects implicit super-table reopening of workspace.package via inline tables", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-implicit-reopen-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const cases = [
    [
      "metadata-subtable-then-workspace-inline-package",
      '[workspace.package.metadata]\nfoo = "bar"\n[workspace]\npackage = { version = "1.2.3" }\n',
    ],
    [
      "metadata-subtable-then-workspace-root-inline-syntax",
      '[workspace.package.metadata]\nfoo = "bar"\nworkspace = { package = { version = "1.2.3" } }\n',
    ],
    [
      "root-inline-workspace-then-metadata-subtable",
      'workspace = { package = { version = "1.2.3" } }\n[workspace.package.metadata]\nfoo = "bar"\n',
    ],
    [
      "metadata-subtable-then-inline-package-then-workspace-package",
      '[workspace.package.metadata]\nfoo = "bar"\n[workspace]\npackage = { edition = "2024" }\n[workspace.package]\nversion = "1.2.3"\n',
    ],
  ];

  assertCargoTomlRejectedDiagnostic(mod, dir, cases, {
    defaultPattern: /duplicate|reopen|already defined|redefin|conflict|super-?table|implicit|invalid/i,
  });
});

test("readCargoWorkspaceVersion accepts TOML 1.1 \\e and \\xHH escapes in basic strings while rejecting malformed \\x escapes and control characters in version", async (t) => {
  const mod = await import("./package-binaries.mjs");
  const dir = mkdtempSync(join(tmpdir(), "orno-npm-toml-11-escapes-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const validCases = [
    [
      "escape-e-in-workspace-metadata",
      '[workspace.metadata]\nansi = "\\e[32mok\\e[0m"\n[workspace.package]\nversion = "1.2.3"\n',
      "1.2.3",
    ],
    [
      "literal-string-backslash-x4-and-e-in-workspace-metadata",
      "[workspace.metadata]\nraw_x = '\\x4'\nraw_e = '\\e[0m'\nmulti = '''\n\\x4 \\xZZ \\e\n'''\n[workspace.package]\nversion = \"1.2.3\"\n",
      "1.2.3",
    ],
    [
      "escape-x41-and-x1b-in-description",
      '[workspace.package]\ndescription = "prefix \\x41\\x1b[0m suffix"\nversion = "2.3.4"\n',
      "2.3.4",
    ],
    [
      "escape-e-and-xhh-in-multiline-notes",
      '[workspace.package]\nnotes = """\nline with \\e and \\x1b and \\x41\n"""\nversion = "3.4.5"\n',
      "3.4.5",
    ],
    [
      "escape-e-and-xhh-in-inline-table-sibling",
      '[workspace]\npackage = { description = "\\e\\x1b\\x41", version = "4.5.6" }\n',
      "4.5.6",
    ],
  ];

  for (const [label, toml, expected] of validCases) {
    const filePath = join(dir, `valid-${label}.toml`);
    writeFileSync(filePath, toml);
    assert.equal(mod.readCargoWorkspaceVersion(filePath), expected, `failed valid case ${label}`);
  }

  const invalidCases = [
    [
      "malformed-short-hex-in-metadata",
      '[workspace.metadata]\nbad = "\\x4"\n[workspace.package]\nversion = "1.2.3"\n',
      /escape|hex|\\x|invalid/i,
    ],
    [
      "malformed-non-hex-in-metadata",
      '[workspace.metadata]\nbad = "\\xZZ"\n[workspace.package]\nversion = "1.2.3"\n',
      /escape|hex|\\x|invalid/i,
    ],
    [
      "malformed-bare-x-in-description",
      '[workspace.package]\ndescription = "\\x"\nversion = "1.2.3"\n',
      /escape|hex|\\x|invalid/i,
    ],
    [
      "malformed-short-hex-in-multiline-description",
      '[workspace.package]\ndescription = """\n\\x4\n"""\nversion = "1.2.3"\n',
      /escape|hex|\\x|invalid/i,
    ],
    [
      "malformed-short-hex-in-version",
      '[workspace.package]\nversion = "1.2.3\\x4"\n',
      /escape|hex|\\x|invalid/i,
    ],
    [
      "malformed-non-hex-in-version",
      '[workspace.package]\nversion = "1.2.3\\xZZ"\n',
      /escape|hex|\\x|invalid/i,
    ],
    [
      "control-escape-e-in-version",
      '[workspace.package]\nversion = "1.2.3\\e"\n',
      /control|single-line|non-empty|printable|character|invalid/i,
    ],
    [
      "control-escape-x1b-in-version",
      '[workspace.package]\nversion = "1.2.3\\x1b"\n',
      /control|single-line|non-empty|printable|character|invalid/i,
    ],
    [
      "control-escape-u001b-in-version",
      '[workspace.package]\nversion = "1.2.3\\u001b"\n',
      /control|single-line|non-empty|printable|character|invalid/i,
    ],
    [
      "control-escape-e-in-multiline-version",
      '[workspace.package]\nversion = """1.2.3\\e"""\n',
      /control|single-line|non-empty|printable|character|invalid/i,
    ],
    [
      "control-escape-x1b-in-inline-version",
      '[workspace]\npackage = { version = "1.2.3\\x1b" }\n',
      /control|single-line|non-empty|printable|character|invalid/i,
    ],
  ];

  assertCargoTomlRejectedDiagnostic(mod, dir, invalidCases, { filePrefix: "invalid-" });
});

test(
  "CLI resolves DEFAULT_REPO_ROOT from canonical realpath when invoked via external symlink with --preserve-symlinks-main",
  { skip: POSIX_SKIP },
  (t) => {
    const dir = mkdtempSync(join(tmpdir(), "orno-npm-ext-symlink-main-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));

    const externalLinkDir = join(dir, "external-bin");
    mkdirSync(externalLinkDir, { recursive: true });
    const externalSymlink = join(externalLinkDir, "package-binaries-link.mjs");
    symlinkSync(REAL_SCRIPT, externalSymlink);

    const version = readRepoVersion();
    const tag = `v${version}`;
    const { releaseDir, assets } = createReleaseAssets(dir, tag);
    const outputDir = join(dir, "packages");

    const result = spawnSync(
      process.execPath,
      ["--preserve-symlinks-main", externalSymlink, tag, releaseDir, outputDir],
      {
        cwd: externalLinkDir,
        encoding: "utf8",
      },
    );
    assert.equal(
      result.status,
      0,
      `expected --preserve-symlinks-main via external symlink to succeed:\nstdout: ${result.stdout}\nstderr: ${result.stderr}`,
    );

    assertPackedPackagesValid(outputDir, version, assets, join(dir, "extracted-host"));
  },
);

test("verifyHostBinaryVersion applies platform-specific env allowlist and EACCES/EPERM guidance via injected platform and env options", async () => {
  const mod = await import("./package-binaries.mjs");
  const winExecutable = join(tmpdir(), "orno-win32-probe.exe");
  const resolvedWinExecutable = resolve(winExecutable);
  const linuxExecutable = join(tmpdir(), "orno-linux-probe");
  const resolvedLinuxExecutable = resolve(linuxExecutable);

  for (const pathKey of ["PATH", "Path"]) {
    const recorded = [];
    await mod.verifyHostBinaryVersion(winExecutable, "1.2.3", {
      platform: "win32",
      env: {
        [pathKey]: "C:\\Windows\\System32;C:\\Tools",
        LANG: "en_US.UTF-8",
        LC_ALL: "C.UTF-8",
        TZ: "UTC",
        SystemRoot: "C:\\Windows",
        WINDIR: "C:\\Windows",
        COMSPEC: "C:\\Windows\\System32\\cmd.exe",
        PATHEXT: ".COM;.EXE;.BAT;.CMD",
        GH_TOKEN: "ghp_win_secret",
        GITHUB_TOKEN: "ghs_win_secret",
        NPM_TOKEN: "npm_win_secret",
        NODE_AUTH_TOKEN: "node_win_secret",
        CARGO_REGISTRY_TOKEN: "cargo_win_secret",
        CUSTOM_ARBITRARY_SECRET: "arbitrary_win_secret",
      },
      execFile(file, args, opts) {
        recorded.push({ file, args, opts });
        return "orno 1.2.3\n";
      },
    });

    assert.equal(recorded.length, 1);
    assert.equal(recorded[0].file, resolvedWinExecutable);
    assert.deepEqual(recorded[0].args, ["--version"]);
    const passedEnv = recorded[0].opts.env;
    assert.deepEqual(
      Object.keys(passedEnv)
        .map((key) => key.toLowerCase())
        .sort(),
      ["comspec", "lang", "lc_all", "path", "pathext", "systemroot", "tz", "windir"],
      `win32 allowlist (${pathKey}) must match exact expected keyset without leaking ambient env`,
    );
    assert.equal(
      passedEnv[pathKey] ?? passedEnv.PATH,
      "C:\\Windows\\System32;C:\\Tools",
      `win32 allowlist must preserve ${pathKey}`,
    );
    assert.equal(passedEnv.LANG, "en_US.UTF-8");
    assert.equal(passedEnv.LC_ALL, "C.UTF-8");
    assert.equal(passedEnv.TZ, "UTC");
    assert.equal(passedEnv.SystemRoot, "C:\\Windows");
    assert.equal(passedEnv.WINDIR, "C:\\Windows");
    assert.equal(passedEnv.COMSPEC, "C:\\Windows\\System32\\cmd.exe");
    assert.equal(passedEnv.PATHEXT, ".COM;.EXE;.BAT;.CMD");
    for (const secretKey of [
      "GH_TOKEN",
      "GITHUB_TOKEN",
      "NPM_TOKEN",
      "NODE_AUTH_TOKEN",
      "CARGO_REGISTRY_TOKEN",
      "CUSTOM_ARBITRARY_SECRET",
    ]) {
      assert.equal(
        Object.hasOwn(passedEnv, secretKey),
        false,
        `win32 allowlist must strip ${secretKey}`,
      );
    }
  }

  {
    const recorded = [];
    await mod.verifyHostBinaryVersion(linuxExecutable, "1.2.3", {
      platform: "linux",
      env: {
        PATH: "/orno-custom-linux/bin",
        LANG: "en_GB.UTF-8",
        LC_ALL: "C.UTF-8",
        TZ: "Asia/Tokyo",
        SystemRoot: "C:\\Windows",
        WINDIR: "C:\\Windows",
        COMSPEC: "C:\\Windows\\System32\\cmd.exe",
        PATHEXT: ".COM;.EXE",
        GH_TOKEN: "ghp_linux_secret",
        GITHUB_TOKEN: "ghs_linux_secret",
        NPM_TOKEN: "npm_linux_secret",
        NODE_AUTH_TOKEN: "node_linux_secret",
        CUSTOM_ARBITRARY_SECRET: "arbitrary_linux_secret",
      },
      execFile(file, args, opts) {
        recorded.push({ file, args, opts });
        return "orno 1.2.3\n";
      },
    });

    assert.equal(recorded.length, 1);
    assert.equal(recorded[0].file, resolvedLinuxExecutable);
    assert.deepEqual(recorded[0].opts.env, {
      PATH: "/orno-custom-linux/bin",
      LANG: "en_GB.UTF-8",
      LC_ALL: "C.UTF-8",
      TZ: "Asia/Tokyo",
    });
  }

  for (const code of ["EACCES", "EPERM"]) {
    const winCause = Object.assign(new Error(`spawnSync orno.exe ${code}`), { code });
    await assert.rejects(
      async () =>
        await mod.verifyHostBinaryVersion(winExecutable, "1.2.3", {
          platform: "win32",
          env: { PATH: "C:\\Tools" },
          execFile() {
            throw winCause;
          },
        }),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(error.message.includes(resolvedWinExecutable));
        assert.match(error.message, /Windows/i);
        assert.match(error.message, /policy/i);
        assert.match(error.message, /ORNO_PACK_STAGE_DIR/);
        assert.doesNotMatch(error.message, /\bnoexec\b/i);
        assert.equal(error.cause, winCause);
        return true;
      },
    );

    const linuxCause = Object.assign(new Error(`spawnSync orno ${code}`), { code });
    await assert.rejects(
      async () =>
        await mod.verifyHostBinaryVersion(linuxExecutable, "1.2.3", {
          platform: "linux",
          env: { PATH: "/usr/bin" },
          execFile() {
            throw linuxCause;
          },
        }),
      (error) => {
        assert.ok(error instanceof Error);
        assert.ok(error.message.includes(resolvedLinuxExecutable));
        assert.match(error.message, /\bnoexec\b/i);
        assert.match(error.message, /ORNO_PACK_STAGE_DIR/);
        assert.match(error.message, /TMPDIR/);
        assert.equal(error.cause, linuxCause);
        return true;
      },
    );
  }
});

test("verifyZipRegularMember validates regular orno.exe and rejects duplicate, symlink, and 0x7075 extra-field entries directly", async (t) => {
  const mod = await import("./package-binaries.mjs");
  assert.equal(
    typeof mod.verifyZipRegularMember,
    "function",
    "package-binaries.mjs must export verifyZipRegularMember",
  );

  const dir = mkdtempSync(join(tmpdir(), "orno-npm-zip-unit-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const label = "orno-v1.0.0-x86_64-pc-windows-msvc.zip";

  const validCases = [
    [
      "dos-regular",
      createStoredZipBuffer([
        { name: "orno.exe", data: "windows binary", versionMadeBy: 20, externalAttributes: 0 },
      ]),
    ],
    [
      "benign-extended-timestamp-extra",
      createStoredZipBuffer([
        {
          name: "orno.exe",
          data: "windows binary",
          extraField: createExtendedTimestampExtraField(),
          localExtraField: createExtendedTimestampExtraField(),
        },
      ]),
    ],
    [
      "unix-regular-mode-with-sibling",
      createStoredZipBuffer([
        { name: "README.txt", data: "readme", versionMadeBy: 20, externalAttributes: 0 },
        {
          name: "orno.exe",
          data: "windows binary",
          versionMadeBy: (3 << 8) | 20,
          externalAttributes: (0o100755 << 16) >>> 0,
        },
      ]),
    ],
  ];

  for (const [caseName, zipBytes] of validCases) {
    const filePath = join(dir, `valid-${caseName}.zip`);
    writeFileSync(filePath, zipBytes);
    assert.doesNotThrow(
      () => mod.verifyZipRegularMember(filePath, "orno.exe", label),
      `expected valid zip ${caseName} to pass`,
    );
  }

  const invalidCases = [
    [
      "duplicate-orno-exe",
      /duplicate/i,
      createStoredZipBuffer([
        { name: "orno.exe", data: "first-exe" },
        { name: "orno.exe", data: "second-exe" },
      ]),
    ],
    [
      "unix-symlink-member",
      /not a regular file|non-regular|symlink/i,
      createStoredZipBuffer([
        {
          name: "orno.exe",
          data: "decoy-target",
          versionMadeBy: (3 << 8) | 20,
          externalAttributes: (0o120777 << 16) >>> 0,
        },
      ]),
    ],
    [
      "darwin-symlink-member",
      /not a regular file|non-regular|symlink/i,
      createStoredZipBuffer([
        {
          name: "orno.exe",
          data: "decoy-target",
          versionMadeBy: (19 << 8) | 20,
          externalAttributes: (0o120777 << 16) >>> 0,
        },
      ]),
    ],
    [
      "windows-reparse-member",
      /reparse/i,
      createStoredZipBuffer([
        {
          name: "orno.exe",
          data: "reparse-decoy",
          versionMadeBy: 20,
          externalAttributes: 0x0400,
        },
      ]),
    ],
    [
      "cd-0x7075-unicode-path",
      /0x7075|unicode path|extra field/i,
      createStoredZipBuffer([
        {
          name: "orno.exe",
          data: "windows binary",
          extraField: createInfoZipUnicodePathExtraField("orno.exe", "evil-cd.exe"),
        },
      ]),
    ],
    [
      "lfh-0x7075-unicode-path",
      /0x7075|unicode path|extra field/i,
      createStoredZipBuffer([
        {
          name: "orno.exe",
          data: "windows binary",
          localExtraField: createInfoZipUnicodePathExtraField("orno.exe", "evil-lfh.exe"),
        },
      ]),
    ],
    [
      "sibling-0x7075-unicode-path",
      /0x7075|unicode path|extra field/i,
      createStoredZipBuffer([
        { name: "orno.exe", data: "windows binary" },
        {
          name: "extra.txt",
          data: "sibling",
          extraField: Buffer.concat([
            createExtendedTimestampExtraField(),
            createInfoZipUnicodePathExtraField("extra.txt", "evil-sibling.exe"),
          ]),
        },
      ]),
    ],
  ];

  for (const [caseName, pattern, zipBytes] of invalidCases) {
    const filePath = join(dir, `invalid-${caseName}.zip`);
    writeFileSync(filePath, zipBytes);
    assert.throws(
      () => mod.verifyZipRegularMember(filePath, "orno.exe", label),
      (error) => assertZipRejectionError(error, pattern, caseName),
      `expected invalid zip ${caseName} to be rejected`,
    );
  }
});
