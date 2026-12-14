import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  chmodSync,
  closeSync,
  copyFileSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

// Linux binaries are static musl builds, so they carry no libc selector.
export const releaseTargets = [
  { target: "x86_64-unknown-linux-musl", os: "linux", cpu: "x64" },
  { target: "aarch64-unknown-linux-musl", os: "linux", cpu: "arm64" },
  { target: "aarch64-apple-darwin", os: "darwin", cpu: "arm64" },
  { target: "x86_64-pc-windows-msvc", os: "win32", cpu: "x64" },
];

const MAX_ARCHIVE_BYTES = 256 * 1024 * 1024;
const VERSION_TIMEOUT_MS = 10_000;
const SUBPROCESS_TIMEOUT_MS = 120_000;
const DEFAULT_REPO_ROOT = fileURLToPath(new URL("..", import.meta.url));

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

export function readCargoWorkspaceVersion(cargoToml) {
  const section = cargoToml.split(/^\[workspace\.package\]\s*$/m)[1]?.split(/^\[/m)[0];
  const version = section?.match(/^version\s*=\s*"([^"]+)"\s*$/m)?.[1];
  if (!version) {
    throw new Error("Cargo.toml has no [workspace.package] version");
  }
  return version;
}

// The tag, the crate and the SDK must agree, or the SDK would pin binaries that were never released.
export function verifyRepoManifests(version, repoRoot) {
  const cargoVersion = readCargoWorkspaceVersion(readFileSync(join(repoRoot, "Cargo.toml"), "utf8"));
  if (cargoVersion !== version) {
    throw new Error(`Cargo.toml version ${cargoVersion} does not match tag version ${version}`);
  }
  const sdk = JSON.parse(readFileSync(join(repoRoot, "npm/orno/package.json"), "utf8"));
  if (sdk.version !== version) {
    throw new Error(`npm/orno/package.json version ${sdk.version} does not match tag version ${version}`);
  }
  for (const { os, cpu } of releaseTargets) {
    const name = `@doctormozg/orno-${os}-${cpu}`;
    const pinned = sdk.optionalDependencies?.[name];
    if (pinned !== version) {
      throw new Error(`npm/orno/package.json pins ${name} at ${pinned}, expected ${version}`);
    }
  }
}

export function parseSha256Sidecar(content, archiveName) {
  const match = content.trim().match(/^([0-9a-fA-F]{64}) [ *](\S+)$/);
  if (!match) {
    throw new Error(`malformed SHA-256 sidecar for ${archiveName}`);
  }
  if (match[2] !== archiveName) {
    throw new Error(`SHA-256 sidecar refers to ${match[2]}, expected ${archiveName}`);
  }
  return match[1].toLowerCase();
}

// Hashing and extracting the same private copy means a swapped release file cannot slip in between.
function stageVerifiedArchive(releaseDir, archiveName, sidecarName, stageDir) {
  const expected = parseSha256Sidecar(readFileSync(join(releaseDir, sidecarName), "utf8"), archiveName);
  const source = join(releaseDir, archiveName);
  const { size } = statSync(source);
  if (size > MAX_ARCHIVE_BYTES) {
    throw new Error(`${archiveName} is ${size} bytes, over the ${MAX_ARCHIVE_BYTES} byte limit`);
  }
  const staged = join(stageDir, archiveName);
  copyFileSync(source, staged);
  const actual = createHash("sha256").update(readFileSync(staged)).digest("hex");
  if (actual !== expected) {
    throw new Error(`${archiveName} has SHA-256 ${actual}, sidecar expects ${expected}`);
  }
  return staged;
}

function extractMember(archive, member, destination, windows) {
  const fd = openSync(destination, "wx", 0o755);
  try {
    const command = windows ? "unzip" : "tar";
    const args = [windows ? "-p" : "-xOzf", archive, member];
    execFileSync(command, args, { stdio: ["ignore", fd, "inherit"], timeout: SUBPROCESS_TIMEOUT_MS });
  } finally {
    closeSync(fd);
  }
  chmodSync(destination, 0o755);
}

export function verifyHostBinaryVersion(executable, version) {
  const output = execFileSync(executable, ["--version"], {
    encoding: "utf8",
    timeout: VERSION_TIMEOUT_MS,
  }).trim();
  if (output !== `orno ${version}`) {
    throw new Error(`${executable} --version printed "${output}", expected "orno ${version}"`);
  }
}

export function packageBinaries({ tag, releaseDir, outputDir, repoRoot = DEFAULT_REPO_ROOT }) {
  if (!/^v\d+\.\d+\.\d+(?:-[\da-zA-Z.-]+)?$/.test(tag ?? "") || !releaseDir || !outputDir) {
    throw new Error("Usage: node npm/package-binaries.mjs <release tag> <release archives> <output>");
  }
  const version = tag.slice(1);
  verifyRepoManifests(version, repoRoot);

  const output = resolve(outputDir);
  const temp = mkdtempSync(join(tmpdir(), "orno-platform-pack-"));
  try {
    const archives = join(temp, "archives");
    mkdirSync(archives);
    // Verify every archive before packing any, so a bad release leaves no partial output.
    const verified = releaseTargets.map((release) => {
      const base = `orno-${tag}-${release.target}`;
      const archiveName = `${base}.${release.os === "win32" ? "zip" : "tar.gz"}`;
      const archive = stageVerifiedArchive(releaseDir, archiveName, `${base}.sha256`, archives);
      return { ...release, archive };
    });

    mkdirSync(output, { recursive: true });
    for (const { os, cpu, archive } of verified) {
      const name = `orno-${os}-${cpu}`;
      const stage = join(temp, name);
      mkdirSync(stage);
      const windows = os === "win32";
      const binary = windows ? "orno.exe" : "orno";
      const executable = join(stage, binary);
      extractMember(archive, binary, executable, windows);
      if (os === process.platform && cpu === process.arch) {
        verifyHostBinaryVersion(executable, version);
      }
      copyFileSync(join(repoRoot, "LICENSE"), join(stage, "LICENSE"));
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
      execFileSync("npm", ["pack", stage, "--ignore-scripts", "--pack-destination", output], {
        stdio: "inherit",
        timeout: SUBPROCESS_TIMEOUT_MS,
      });
    }
  } finally {
    rmSync(temp, { recursive: true, force: true });
  }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [tag, releaseDir, outputDir] = process.argv.slice(2);
  packageBinaries({ tag, releaseDir, outputDir });
}
