import { execFileSync } from "node:child_process";
import { createHash, timingSafeEqual } from "node:crypto";
import {
  chmodSync,
  closeSync,
  copyFileSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

// Linux binaries are static musl builds, so they carry no libc selector.
const releaseTargets = [
  { target: "x86_64-unknown-linux-musl", os: "linux", cpu: "x64" },
  { target: "aarch64-unknown-linux-musl", os: "linux", cpu: "arm64" },
  { target: "aarch64-apple-darwin", os: "darwin", cpu: "arm64" },
  { target: "x86_64-pc-windows-msvc", os: "win32", cpu: "x64" },
];

// Platform packages are installed through the SDK's optionalDependencies, so
// their npm page should point readers at the SDK.
function platformReadme(packageName, os, cpu) {
  return `# ${packageName}

The Orno executable for ${os} ${cpu}. [\`@doctormozg/orno\`](https://www.npmjs.com/package/@doctormozg/orno) installs it for you, so install that package instead.

\`\`\`sh
npm install @doctormozg/orno
\`\`\`

Orno runs strict agentic loops in CI. Documentation and releases are in the [repository](https://github.com/DoctorMozg/orno).
`;
}

function stripTomlComment(line) {
  let inDouble = false;
  let inSingle = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (ch === "\\" && inDouble) {
      i++;
      continue;
    }
    if (ch === '"' && !inSingle) inDouble = !inDouble;
    else if (ch === "'" && !inDouble) inSingle = !inSingle;
    else if (ch === "#" && !inDouble && !inSingle) return line.slice(0, i);
  }
  return line;
}

function readCargoWorkspaceVersion(cargoTomlUrl) {
  const text = readFileSync(cargoTomlUrl, "utf8");
  let inWorkspacePackage = false;
  let foundVersion = null;
  for (const rawLine of text.split(/\r?\n/)) {
    const trimmed = stripTomlComment(rawLine).trim();
    if (!trimmed) continue;
    if (trimmed.startsWith("[")) {
      const header = /^\[\s*([^\[\]]+?)\s*\]$/.exec(trimmed);
      inWorkspacePackage =
        header !== null && header[1].replace(/\s*\.\s*/g, ".") === "workspace.package";
      continue;
    }
    if (!inWorkspacePackage) continue;
    const keyMatch = /^version\s*=\s*(.+)$/.exec(trimmed);
    if (!keyMatch) continue;
    if (foundVersion !== null) {
      throw new Error("Duplicate version entry in Cargo.toml [workspace.package]");
    }
    const valueMatch = /^(?:"([^"\\]+)"|'([^']+)')$/.exec(keyMatch[1].trim());
    if (!valueMatch) {
      throw new Error("Invalid version value in Cargo.toml [workspace.package]");
    }
    foundVersion = valueMatch[1] ?? valueMatch[2];
  }
  if (foundVersion === null) {
    throw new Error("Missing version in Cargo.toml [workspace.package]");
  }
  return foundVersion;
}

function verifyRepoManifests(expectedVersion) {
  const cargoVersion = readCargoWorkspaceVersion(new URL("../Cargo.toml", import.meta.url));
  if (cargoVersion !== expectedVersion) {
    throw new Error(
      `Release tag version ${expectedVersion} does not match Cargo.toml [workspace.package].version (${cargoVersion})`,
    );
  }

  const sdkManifest = JSON.parse(
    readFileSync(new URL("./orno/package.json", import.meta.url), "utf8"),
  );
  if (sdkManifest.version !== expectedVersion) {
    throw new Error(
      `Release tag version ${expectedVersion} does not match npm/orno/package.json version (${sdkManifest.version})`,
    );
  }

  const optDeps = sdkManifest.optionalDependencies;
  if (!optDeps || typeof optDeps !== "object" || Array.isArray(optDeps)) {
    throw new Error("npm/orno/package.json must define optionalDependencies as an object");
  }

  const expectedPackages = new Set(
    releaseTargets.map(({ os, cpu }) => `@doctormozg/orno-${os}-${cpu}`),
  );
  for (const pkg of expectedPackages) {
    if (!Object.hasOwn(optDeps, pkg)) {
      throw new Error(`npm/orno/package.json optionalDependencies is missing ${pkg}`);
    }
    if (optDeps[pkg] !== expectedVersion) {
      throw new Error(
        `npm/orno/package.json optionalDependencies["${pkg}"] is "${optDeps[pkg]}", expected "${expectedVersion}"`,
      );
    }
  }
  for (const pkg of Object.keys(optDeps)) {
    if (!expectedPackages.has(pkg)) {
      throw new Error(`npm/orno/package.json optionalDependencies contains unexpected package ${pkg}`);
    }
  }
}

function parseSha256Sidecar(content, expectedArchiveName, sidecarName) {
  const lines = content.split(/\r?\n/);
  while (lines.length > 0 && lines[lines.length - 1] === "") {
    lines.pop();
  }
  if (lines.length !== 1) {
    throw new Error(
      `Invalid SHA-256 sidecar ${sidecarName}: expected 1 entry, found ${lines.length}`,
    );
  }
  const match = /^([0-9a-fA-F]{64}) [ *](.+)$/.exec(lines[0]);
  if (!match) {
    throw new Error(`Malformed SHA-256 sidecar ${sidecarName}`);
  }
  const [, digestHex, archiveName] = match;
  if (archiveName !== expectedArchiveName) {
    throw new Error(
      `SHA-256 sidecar ${sidecarName} references "${archiveName}", expected "${expectedArchiveName}"`,
    );
  }
  return digestHex;
}

function stageAndVerifyArchives(tag, releaseDir, archiveStageDir) {
  // Stage every archive into the private temp dir and verify its SHA-256 before
  // extracting anything so bad inputs fail early and extraction never reopens
  // the external release directory.
  const verified = [];
  for (const { target, os, cpu } of releaseTargets) {
    const windows = os === "win32";
    const binary = windows ? "orno.exe" : "orno";
    const base = `orno-${tag}-${target}`;
    const archiveName = `${base}.${windows ? "zip" : "tar.gz"}`;
    const sidecarName = `${base}.sha256`;

    let sidecarContent;
    try {
      sidecarContent = readFileSync(join(releaseDir, sidecarName), "utf8");
    } catch (error) {
      throw new Error(`Failed to read SHA-256 sidecar ${sidecarName}: ${error.message}`, {
        cause: error,
      });
    }
    const expectedHex = parseSha256Sidecar(sidecarContent, archiveName, sidecarName);

    const stagedArchive = join(archiveStageDir, archiveName);
    copyFileSync(join(releaseDir, archiveName), stagedArchive);
    chmodSync(stagedArchive, 0o600);

    const actualDigest = createHash("sha256").update(readFileSync(stagedArchive)).digest();
    const expectedDigest = Buffer.from(expectedHex, "hex");
    if (!timingSafeEqual(actualDigest, expectedDigest)) {
      throw new Error(
        `SHA-256 mismatch for ${archiveName}: expected ${expectedHex.toLowerCase()}, got ${actualDigest.toString("hex")}`,
      );
    }

    verified.push({
      os,
      cpu,
      windows,
      binary,
      name: `orno-${os}-${cpu}`,
      stagedArchive,
    });
  }
  return verified;
}

function verifyHostBinaryVersion(executable, expectedVersion) {
  let stdout;
  try {
    stdout = execFileSync(executable, ["--version"], { encoding: "utf8" });
  } catch (error) {
    throw new Error(`Host binary --version check failed for ${executable}: ${error.message}`, {
      cause: error,
    });
  }
  const actual = stdout.replace(/\r?\n$/, "");
  const expected = `orno ${expectedVersion}`;
  if (actual !== expected) {
    throw new Error(`Host binary --version mismatch: expected "${expected}", got "${actual}"`);
  }
}

const [tag, releaseDir, outputDir] = process.argv.slice(2);
if (!/^v\d+\.\d+\.\d+(?:-[\da-zA-Z.-]+)?$/.test(tag ?? "") || !releaseDir || !outputDir) {
  throw new Error("Usage: node npm/package-binaries.mjs <release tag> <release archives> <output>");
}

const version = tag.slice(1);
verifyRepoManifests(version);

const output = resolve(outputDir);
const temp = mkdtempSync(join(tmpdir(), "orno-platform-pack-"));
try {
  chmodSync(temp, 0o700);
  const archiveStageDir = join(temp, "archives");
  mkdirSync(archiveStageDir, { mode: 0o700 });
  chmodSync(archiveStageDir, 0o700);

  const verifiedTargets = stageAndVerifyArchives(tag, releaseDir, archiveStageDir);
  const stagedPackages = [];

  for (const { os, cpu, windows, binary, name, stagedArchive } of verifiedTargets) {
    const stage = join(temp, name);
    mkdirSync(stage, { mode: 0o700 });
    const executable = join(stage, binary);
    const fd = openSync(executable, "w");
    try {
      const command = windows ? "unzip" : "tar";
      const args = [windows ? "-p" : "-xOzf", stagedArchive, binary];
      execFileSync(command, args, { stdio: ["ignore", fd, "inherit"] });
    } finally {
      closeSync(fd);
    }
    chmodSync(executable, 0o755);

    if (os === process.platform && cpu === process.arch) {
      verifyHostBinaryVersion(executable, version);
    }

    copyFileSync(new URL("../LICENSE", import.meta.url), join(stage, "LICENSE"));
    writeFileSync(join(stage, "README.md"), platformReadme(`@doctormozg/${name}`, os, cpu));
    const manifest = {
      name: `@doctormozg/${name}`,
      version,
      description: `Orno executable for ${os} ${cpu}`,
      license: "AGPL-3.0-only",
      repository: { type: "git", url: "git+https://github.com/DoctorMozg/orno.git" },
      os: [os],
      cpu: [cpu],
      files: [binary],
      publishConfig: { access: "public" },
    };
    writeFileSync(join(stage, "package.json"), `${JSON.stringify(manifest, null, 2)}\n`);
    stagedPackages.push(stage);
  }

  mkdirSync(output, { recursive: true });
  for (const stage of stagedPackages) {
    execFileSync("npm", ["pack", stage, "--ignore-scripts", "--pack-destination", output], {
      stdio: "inherit",
    });
  }
} finally {
  rmSync(temp, { recursive: true, force: true });
}
