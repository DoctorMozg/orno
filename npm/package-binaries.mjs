import { execFileSync } from "node:child_process";
import {
  chmodSync,
  closeSync,
  copyFileSync,
  mkdirSync,
  mkdtempSync,
  openSync,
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

const [tag, releaseDir, outputDir] = process.argv.slice(2);
if (!/^v\d+\.\d+\.\d+(?:-[\da-zA-Z.-]+)?$/.test(tag ?? "") || !releaseDir || !outputDir) {
  throw new Error("Usage: node npm/package-binaries.mjs <release tag> <release archives> <output>");
}

const version = tag.slice(1);
const output = resolve(outputDir);
const temp = mkdtempSync(join(tmpdir(), "orno-platform-pack-"));
try {
  mkdirSync(output, { recursive: true });
  for (const { target, os, cpu } of releaseTargets) {
    const name = `orno-${os}-${cpu}`;
    const stage = join(temp, name);
    mkdirSync(stage);
    const windows = os === "win32";
    const binary = windows ? "orno.exe" : "orno";
    const archive = join(releaseDir, `orno-${tag}-${target}.${windows ? "zip" : "tar.gz"}`);
    const executable = join(stage, binary);
    const fd = openSync(executable, "w");
    try {
      const command = windows ? "unzip" : "tar";
      const args = [windows ? "-p" : "-xOzf", archive, binary];
      execFileSync(command, args, { stdio: ["ignore", fd, "inherit"] });
    } finally {
      closeSync(fd);
    }
    chmodSync(executable, 0o755);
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
    execFileSync("npm", ["pack", stage, "--ignore-scripts", "--pack-destination", output], {
      stdio: "inherit",
    });
  }
} finally {
  rmSync(temp, { recursive: true, force: true });
}
