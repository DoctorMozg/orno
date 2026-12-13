import { execFileSync } from "node:child_process";
import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
import {
  chmodSync,
  closeSync,
  constants,
  copyFileSync,
  fstatSync,
  fsyncSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readdirSync,
  readFileSync,
  readSync,
  realpathSync,
  renameSync,
  rmSync,
  unlinkSync,
  writeFileSync,
  writeSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const DEFAULT_REPO_ROOT = fileURLToPath(new URL("..", import.meta.url));
const DEFAULT_HOST_VERSION_TIMEOUT_MS = 10_000;
const HOST_VERSION_MAX_BUFFER_BYTES = 1024 * 1024;
const SUBPROCESS_TIMEOUT_MS = 120_000;
const SUBPROCESS_MAX_BUFFER_BYTES = 16 * 1024 * 1024;
const STDERR_LIMIT = 8192;
const IO_CHUNK_BYTES = 64 * 1024;
const MAX_SIDECAR_BYTES = 1024 * 1024;
const MAX_ZIP_CD_BYTES = 16 * 1024 * 1024;
const ZIP_EOCD_SIGNATURE = 0x06054b50;
const ZIP_CDFH_SIGNATURE = 0x02014b50;
const ZIP_LFH_SIGNATURE = 0x04034b50;
const ZIP_EOCD_MIN_BYTES = 22;
const ZIP_MAX_COMMENT_BYTES = 65535;
const ZIP_CDFH_FIXED_BYTES = 46;
const ZIP_LFH_FIXED_BYTES = 30;
const ZIP_ENCRYPTED_FLAG = 0x0001;
const ZIP_DOS_DIR_ATTR = 0x10;
const ZIP_DOS_REPARSE_POINT_ATTR = 0x0400;
const ZIP_MADE_BY_UNIX = 3;
const ZIP_MADE_BY_OSX = 19;
const ZIP_UNIX_TYPE_MASK = 0o170000;
const ZIP_UNIX_REGULAR_FILE = 0o100000;
const ZIP_INFOZIP_UNICODE_PATH_TAG = 0x7075;
const HOST_ENV_ALLOWLIST = ["PATH", "LANG", "LC_ALL", "TZ"];
const HOST_WIN32_ENV_ALLOWLIST = ["SystemRoot", "WINDIR", "COMSPEC", "PATHEXT"];
const NPM_PACK_SCRUBBED_ENV_KEYS = new Set([
  "gh_token",
  "github_token",
  "npm_token",
  "node_auth_token",
  "npm_config_workspaces",
  "npm_config_dry_run",
]);

// Linux binaries are static musl builds, so they carry no libc selector.
export const releaseTargets = [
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

function resolvePathArg(pathLike, name) {
  if (pathLike instanceof URL) {
    return resolve(fileURLToPath(pathLike));
  }
  if (typeof pathLike === "string" && pathLike.trim().length > 0) {
    return resolve(pathLike);
  }
  throw new TypeError(`${name} must be a non-empty path string or file URL`);
}

function isBareKeyChar(code) {
  return (
    (code >= 0x41 && code <= 0x5a) ||
    (code >= 0x61 && code <= 0x7a) ||
    (code >= 0x30 && code <= 0x39) ||
    code === 0x5f ||
    code === 0x2d
  );
}

/**
 * Parses `[workspace.package].version` (or `[workspace]` `package.version`)
 * from a Cargo.toml file using a stateful TOML scanner so multiline strings,
 * multiline arrays, inline tables, comments, and quoted keys/table segments
 * are tracked accurately across line boundaries.
 */
export function readCargoWorkspaceVersion(cargoTomlPath) {
  let text = readFileSync(cargoTomlPath, "utf8");
  if (text.startsWith("\uFEFF")) {
    text = text.slice(1);
  }

  let pos = 0;

  function skipHorizontalWhitespace() {
    while (pos < text.length && (text[pos] === " " || text[pos] === "\t")) {
      pos++;
    }
  }

  function skipComment() {
    while (pos < text.length && text[pos] !== "\n" && text[pos] !== "\r") {
      pos++;
    }
  }

  function consumeEndOfStatement() {
    skipHorizontalWhitespace();
    if (pos < text.length && text[pos] === "#") {
      skipComment();
    }
    if (pos >= text.length) {
      return;
    }
    if (text[pos] === "\r" && text[pos + 1] === "\n") {
      pos += 2;
      return;
    }
    if (text[pos] === "\n") {
      pos += 1;
      return;
    }
    throw new Error(`Unexpected trailing token in Cargo.toml: ${JSON.stringify(text[pos])}`);
  }

  function readUnicodeEscape(digits) {
    if (pos + digits > text.length) {
      throw new Error("Incomplete Unicode escape sequence in TOML basic string");
    }
    const hex = text.slice(pos, pos + digits);
    if (!/^[0-9a-fA-F]+$/.test(hex)) {
      throw new Error(`Invalid Unicode escape sequence in TOML basic string: ${hex}`);
    }
    pos += digits;
    const codePoint = Number.parseInt(hex, 16);
    if (codePoint > 0x10ffff || (codePoint >= 0xd800 && codePoint <= 0xdfff)) {
      throw new Error(`Invalid Unicode scalar value in TOML basic string: ${hex}`);
    }
    return String.fromCodePoint(codePoint);
  }

  function readBasicEscape() {
    pos++;
    if (pos >= text.length) {
      throw new Error("Unterminated escape sequence in TOML basic string");
    }
    const esc = text[pos++];
    switch (esc) {
      case '"':
        return '"';
      case "\\":
        return "\\";
      case "b":
        return "\b";
      case "f":
        return "\f";
      case "n":
        return "\n";
      case "r":
        return "\r";
      case "t":
        return "\t";
      case "u":
        return readUnicodeEscape(4);
      case "U":
        return readUnicodeEscape(8);
      default:
        throw new Error(`Invalid escape sequence \\${esc} in TOML basic string`);
    }
  }

  function readBasicString() {
    pos++;
    let out = "";
    while (pos < text.length) {
      const ch = text[pos];
      if (ch === '"') {
        pos++;
        return out;
      }
      if (ch === "\n" || ch === "\r") {
        throw new Error("Unclosed TOML basic string");
      }
      if (ch === "\\") {
        out += readBasicEscape();
        continue;
      }
      out += ch;
      pos++;
    }
    throw new Error("Unclosed TOML basic string");
  }

  function readMultilineBasicString() {
    pos += 3;
    // TOML trims one immediate newline after the opening delimiter.
    if (text.startsWith("\r\n", pos)) {
      pos += 2;
    } else if (text[pos] === "\n") {
      pos += 1;
    }

    let out = "";
    while (pos < text.length) {
      const ch = text[pos];
      if (ch === '"') {
        let run = 0;
        while (text[pos + run] === '"') {
          run++;
        }
        if (run >= 3) {
          if (run > 5) {
            throw new Error("Invalid closing quotes in TOML multiline basic string");
          }
          out += '"'.repeat(run - 3);
          pos += run;
          return out;
        }
        out += '"'.repeat(run);
        pos += run;
        continue;
      }
      if (ch === "\\") {
        let look = pos + 1;
        while (text[look] === " " || text[look] === "\t") {
          look++;
        }
        if (text[look] === "\n" || (text[look] === "\r" && text[look + 1] === "\n")) {
          pos = look;
          while (
            pos < text.length &&
            (text[pos] === " " || text[pos] === "\t" || text[pos] === "\r" || text[pos] === "\n")
          ) {
            pos++;
          }
          continue;
        }
        out += readBasicEscape();
        continue;
      }
      out += ch;
      pos++;
    }
    throw new Error("Unclosed TOML multiline basic string");
  }

  function readLiteralString() {
    pos++;
    let out = "";
    while (pos < text.length) {
      const ch = text[pos];
      if (ch === "'") {
        pos++;
        return out;
      }
      if (ch === "\n" || ch === "\r") {
        throw new Error("Unclosed TOML literal string");
      }
      out += ch;
      pos++;
    }
    throw new Error("Unclosed TOML literal string");
  }

  function readMultilineLiteralString() {
    pos += 3;
    if (text.startsWith("\r\n", pos)) {
      pos += 2;
    } else if (text[pos] === "\n") {
      pos += 1;
    }

    let out = "";
    while (pos < text.length) {
      if (text[pos] === "'") {
        let run = 0;
        while (text[pos + run] === "'") {
          run++;
        }
        if (run >= 3) {
          if (run > 5) {
            throw new Error("Invalid closing quotes in TOML multiline literal string");
          }
          out += "'".repeat(run - 3);
          pos += run;
          return out;
        }
        out += "'".repeat(run);
        pos += run;
        continue;
      }
      out += text[pos++];
    }
    throw new Error("Unclosed TOML multiline literal string");
  }

  function readKeySegment() {
    if (text.startsWith('"""', pos) || text.startsWith("'''", pos)) {
      throw new Error("Multiline strings cannot be used as TOML keys");
    }
    if (text[pos] === '"') {
      return readBasicString();
    }
    if (text[pos] === "'") {
      return readLiteralString();
    }
    const start = pos;
    while (pos < text.length && isBareKeyChar(text.charCodeAt(pos))) {
      pos++;
    }
    if (pos === start) {
      throw new Error("Expected TOML key segment");
    }
    return text.slice(start, pos);
  }

  function parseDottedKey() {
    const segments = [readKeySegment()];
    while (true) {
      skipHorizontalWhitespace();
      if (text[pos] !== ".") {
        break;
      }
      pos++;
      skipHorizontalWhitespace();
      segments.push(readKeySegment());
    }
    return segments;
  }

  function skipNestedStructure() {
    const stack = [];
    while (pos < text.length) {
      if (text.startsWith('"""', pos)) {
        readMultilineBasicString();
        continue;
      }
      if (text.startsWith("'''", pos)) {
        readMultilineLiteralString();
        continue;
      }
      const ch = text[pos];
      if (ch === '"') {
        readBasicString();
        continue;
      }
      if (ch === "'") {
        readLiteralString();
        continue;
      }
      if (ch === "#") {
        skipComment();
        continue;
      }
      if (ch === "[") {
        stack.push("]");
        pos++;
        continue;
      }
      if (ch === "{") {
        stack.push("}");
        pos++;
        continue;
      }
      if (ch === "]" || ch === "}") {
        if (stack.length === 0 || stack[stack.length - 1] !== ch) {
          throw new Error(`Mismatched delimiter ${ch} in Cargo.toml`);
        }
        stack.pop();
        pos++;
        if (stack.length === 0) {
          return;
        }
        continue;
      }
      pos++;
    }
    throw new Error("Unclosed array or inline table in Cargo.toml");
  }

  function skipTomlValue(inInlineTable = false) {
    if (
      pos >= text.length ||
      text[pos] === "#" ||
      text[pos] === "\n" ||
      text[pos] === "\r" ||
      (inInlineTable && (text[pos] === "," || text[pos] === "}"))
    ) {
      throw new Error("Expected value after '=' in Cargo.toml");
    }
    if (text.startsWith('"""', pos)) {
      readMultilineBasicString();
      return;
    }
    if (text.startsWith("'''", pos)) {
      readMultilineLiteralString();
      return;
    }
    const ch = text[pos];
    if (ch === '"') {
      readBasicString();
      return;
    }
    if (ch === "'") {
      readLiteralString();
      return;
    }
    if (ch === "[" || ch === "{") {
      skipNestedStructure();
      return;
    }
    while (
      pos < text.length &&
      text[pos] !== "#" &&
      text[pos] !== "\n" &&
      text[pos] !== "\r" &&
      (!inInlineTable || (text[pos] !== "," && text[pos] !== "}"))
    ) {
      pos++;
    }
  }

  function readVersionStringValue() {
    let value;
    if (text.startsWith('"""', pos)) {
      value = readMultilineBasicString();
    } else if (text.startsWith("'''", pos)) {
      value = readMultilineLiteralString();
    } else if (text[pos] === '"') {
      value = readBasicString();
    } else if (text[pos] === "'") {
      value = readLiteralString();
    } else {
      throw new Error("version must be a TOML string");
    }
    if (value.trim().length === 0 || /[\r\n]/.test(value)) {
      throw new Error(
        "Invalid Cargo.toml [workspace.package].version: version must be a non-empty single-line string",
      );
    }
    return value;
  }

  function isWorkspaceConflictArrayHeader(segments) {
    return (
      segments[0] === "workspace" &&
      (segments.length === 1 || segments[1] === "package")
    );
  }

  function getTrackedTableKey(segments) {
    if (segments.length === 1 && segments[0] === "workspace") {
      return "workspace";
    }
    if (segments.length === 2 && segments[0] === "workspace" && segments[1] === "package") {
      return "workspace.package";
    }
    return null;
  }

  function isTargetVersionKey(tableSegments, keySegments) {
    if (tableSegments === null || tableSegments.length + keySegments.length !== 3) {
      return false;
    }
    const fullPath = [...tableSegments, ...keySegments];
    return (
      fullPath[0] === "workspace" &&
      fullPath[1] === "package" &&
      fullPath[2] === "version"
    );
  }

  function skipInlineTableTrivia() {
    while (pos < text.length) {
      const ch = text[pos];
      if (ch === " " || ch === "\t" || ch === "\r" || ch === "\n") {
        pos++;
        continue;
      }
      if (ch === "#") {
        skipComment();
        continue;
      }
      break;
    }
  }

  function parseInlineTable(tableSegments) {
    pos += 1;
    skipInlineTableTrivia();
    if (pos < text.length && text[pos] === "}") {
      pos += 1;
      return;
    }

    while (pos < text.length) {
      handleKeyValueAssignment(tableSegments, true);
      skipInlineTableTrivia();
      if (pos >= text.length) {
        break;
      }
      if (text[pos] === ",") {
        pos += 1;
        skipInlineTableTrivia();
        if (pos < text.length && text[pos] === "}") {
          pos += 1;
          return;
        }
        continue;
      }
      if (text[pos] === "}") {
        pos += 1;
        return;
      }
      throw new Error(
        `Expected ',' or '}' in Cargo.toml inline table, got ${JSON.stringify(text[pos])}`,
      );
    }
    throw new Error("Unclosed inline table in Cargo.toml");
  }

  function recordDottedWorkspaceUsage(tableSegments, keySegments, inInlineTable) {
    if (tableSegments === null) {
      return;
    }
    if (tableSegments.length === 0 && keySegments[0] === "workspace" && keySegments.length >= 2) {
      if (!inInlineTable && inlineDefinedTables.has("workspace")) {
        throw new Error(
          "Duplicate or reopened inline-defined [workspace] table via dotted key in Cargo.toml",
        );
      }
      dottedDefinedTables.add("workspace");
      if (keySegments.length >= 3 && keySegments[1] === "package") {
        if (inlineDefinedTables.has("workspace.package")) {
          throw new Error(
            "Duplicate or reopened inline-defined [workspace.package] table via dotted key in Cargo.toml",
          );
        }
        if (openedHeaderTables.has("workspace.package")) {
          throw new Error(
            "Duplicate or reopened [workspace.package] table via dotted key in Cargo.toml",
          );
        }
        dottedDefinedTables.add("workspace.package");
      }
      return;
    }
    if (
      tableSegments.length === 1 &&
      tableSegments[0] === "workspace" &&
      keySegments[0] === "package" &&
      keySegments.length >= 2
    ) {
      if (inlineDefinedTables.has("workspace.package")) {
        throw new Error(
          "Duplicate or reopened inline-defined [workspace.package] table via dotted key in Cargo.toml",
        );
      }
      if (openedHeaderTables.has("workspace.package")) {
        throw new Error(
          "Duplicate or reopened [workspace.package] table via dotted key in Cargo.toml",
        );
      }
      dottedDefinedTables.add("workspace.package");
    }
  }

  function handleKeyValueAssignment(tableSegments, inInlineTable) {
    const keySegments = parseDottedKey();
    skipHorizontalWhitespace();
    if (text[pos] !== "=") {
      throw new Error("Expected '=' after key in Cargo.toml");
    }
    pos += 1;
    skipHorizontalWhitespace();

    recordDottedWorkspaceUsage(tableSegments, keySegments, inInlineTable);

    if (isTargetVersionKey(tableSegments, keySegments)) {
      if (foundVersion !== null) {
        throw new Error("Duplicate version entry in Cargo.toml [workspace.package]");
      }
      let value;
      try {
        value = readVersionStringValue();
      } catch (error) {
        if (error.message.startsWith("Invalid Cargo.toml ")) {
          throw error;
        }
        throw new Error(`Invalid version value in Cargo.toml [workspace.package]: ${error.message}`, {
          cause: error,
        });
      }
      foundVersion = value;
      return;
    }

    if (tableSegments !== null) {
      const fullPath = [...tableSegments, ...keySegments];
      const inlineKey = getTrackedTableKey(fullPath);
      if (text[pos] === "{" && inlineKey !== null) {
        if (inlineKey === "workspace") {
          if (
            openedHeaderTables.has("workspace") ||
            openedHeaderTables.has("workspace.package") ||
            inlineDefinedTables.has("workspace") ||
            dottedDefinedTables.has("workspace") ||
            dottedDefinedTables.has("workspace.package")
          ) {
            throw new Error("Duplicate or reopened [workspace] table definition in Cargo.toml");
          }
          inlineDefinedTables.add("workspace");
          parseInlineTable(fullPath);
          return;
        }
        if (
          (!inInlineTable && inlineDefinedTables.has("workspace")) ||
          openedHeaderTables.has("workspace.package") ||
          inlineDefinedTables.has("workspace.package") ||
          dottedDefinedTables.has("workspace.package")
        ) {
          throw new Error(
            "Duplicate or reopened [workspace.package] table definition in Cargo.toml",
          );
        }
        inlineDefinedTables.add("workspace.package");
        parseInlineTable(fullPath);
        return;
      }
      if (inlineKey !== null) {
        inlineDefinedTables.add(inlineKey);
      }
    }

    skipTomlValue(inInlineTable);
  }

  // `null` indicates we are inside an array-of-tables element rather than a
  // root-anchored table hierarchy.
  let currentTable = [];
  let foundVersion = null;
  const openedHeaderTables = new Set();
  const inlineDefinedTables = new Set();
  const dottedDefinedTables = new Set();

  while (pos < text.length) {
    skipHorizontalWhitespace();
    if (pos >= text.length) {
      break;
    }
    if (text[pos] === "#") {
      skipComment();
    }
    if (pos >= text.length) {
      break;
    }
    if (text[pos] === "\r" && text[pos + 1] === "\n") {
      pos += 2;
      continue;
    }
    if (text[pos] === "\n") {
      pos += 1;
      continue;
    }

    if (text.startsWith("[[", pos)) {
      pos += 2;
      skipHorizontalWhitespace();
      const segments = parseDottedKey();
      skipHorizontalWhitespace();
      if (!text.startsWith("]]", pos)) {
        throw new Error("Malformed TOML array-of-tables header in Cargo.toml");
      }
      pos += 2;
      consumeEndOfStatement();
      if (isWorkspaceConflictArrayHeader(segments)) {
        throw new Error(
          `[[${segments.join(".")}]] array-of-tables conflicts with [workspace.package]`,
        );
      }
      currentTable = null;
      continue;
    }

    if (text[pos] === "[") {
      pos += 1;
      skipHorizontalWhitespace();
      const segments = parseDottedKey();
      skipHorizontalWhitespace();
      if (text[pos] !== "]") {
        throw new Error("Malformed TOML table header in Cargo.toml");
      }
      pos += 1;
      consumeEndOfStatement();
      const tableKey = getTrackedTableKey(segments);
      if (tableKey === "workspace") {
        if (openedHeaderTables.has("workspace")) {
          throw new Error("Duplicate [workspace] table header in Cargo.toml");
        }
        if (inlineDefinedTables.has("workspace") || dottedDefinedTables.has("workspace")) {
          throw new Error("Duplicate or reopened [workspace] table header in Cargo.toml");
        }
        openedHeaderTables.add("workspace");
      } else if (tableKey === "workspace.package") {
        if (openedHeaderTables.has("workspace.package")) {
          throw new Error("Duplicate [workspace.package] table header in Cargo.toml");
        }
        if (
          inlineDefinedTables.has("workspace") ||
          inlineDefinedTables.has("workspace.package") ||
          dottedDefinedTables.has("workspace.package")
        ) {
          throw new Error("Duplicate or reopened [workspace.package] table header in Cargo.toml");
        }
        openedHeaderTables.add("workspace.package");
      }
      currentTable = segments;
      continue;
    }

    handleKeyValueAssignment(currentTable, false);
    consumeEndOfStatement();
  }

  if (foundVersion === null) {
    throw new Error("Missing version in Cargo.toml [workspace.package]");
  }
  return foundVersion;
}

export function verifyRepoManifests(expectedVersion, repoRoot = DEFAULT_REPO_ROOT) {
  const resolvedRepoRoot = resolvePathArg(repoRoot, "repoRoot");
  const cargoVersion = readCargoWorkspaceVersion(join(resolvedRepoRoot, "Cargo.toml"));
  if (cargoVersion !== expectedVersion) {
    throw new Error(
      `Release tag version ${expectedVersion} does not match Cargo.toml [workspace.package].version (${cargoVersion})`,
    );
  }

  const sdkManifest = JSON.parse(
    readFileSync(join(resolvedRepoRoot, "npm", "orno", "package.json"), "utf8"),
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

export function parseSha256Sidecar(content, expectedArchiveName, sidecarName) {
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

function describeNonRegularFile(stat) {
  if (stat.isSymbolicLink()) return "symlink";
  if (stat.isDirectory()) return "directory";
  if (stat.isFIFO()) return "FIFO";
  if (stat.isSocket()) return "socket";
  if (stat.isCharacterDevice() || stat.isBlockDevice()) return "device";
  return "non-regular file";
}

// Reject symlinks and special files before reading external release inputs. On
// POSIX, combine O_NOFOLLOW and O_NONBLOCK with fstatSync so neither a symlink
// nor a swapped FIFO can race or hang openSync.
function openVerifiedRegularFile(filePath, label) {
  let lstat;
  try {
    lstat = lstatSync(filePath);
  } catch (error) {
    throw new Error(`Failed to inspect ${label}: ${error.message}`, { cause: error });
  }
  if (!lstat.isFile()) {
    throw new Error(
      `Refusing ${describeNonRegularFile(lstat)} for ${label}: ${filePath} (expected a regular file)`,
    );
  }

  const openFlags = constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0);
  let fd;
  try {
    fd = openSync(filePath, openFlags);
  } catch (error) {
    if (error?.code === "ELOOP") {
      throw new Error(`Refusing symlink for ${label}: ${filePath} (expected a regular file)`, {
        cause: error,
      });
    }
    throw new Error(`Failed to open ${label}: ${error.message}`, { cause: error });
  }

  try {
    const fstat = fstatSync(fd);
    if (!fstat.isFile()) {
      throw new Error(
        `Refusing non-regular file for ${label}: ${filePath} (expected a regular file)`,
      );
    }
    return fd;
  } catch (error) {
    closeSync(fd);
    throw error;
  }
}

function readRegularTextFile(filePath, label) {
  const fd = openVerifiedRegularFile(filePath, label);
  try {
    const chunks = [];
    const buf = Buffer.allocUnsafe(IO_CHUNK_BYTES);
    let totalBytes = 0;
    while (true) {
      const bytesRead = readSync(fd, buf, 0, buf.length, null);
      if (bytesRead === 0) {
        break;
      }
      totalBytes += bytesRead;
      if (totalBytes > MAX_SIDECAR_BYTES) {
        throw new Error(`${label} exceeds maximum allowed size (${MAX_SIDECAR_BYTES} bytes)`);
      }
      chunks.push(Buffer.from(buf.subarray(0, bytesRead)));
    }
    return Buffer.concat(chunks, totalBytes).toString("utf8");
  } finally {
    closeSync(fd);
  }
}

function copyVerifiedRegularFile(srcPath, destPath, label, mode) {
  const srcFd = openVerifiedRegularFile(srcPath, label);
  const hash = createHash("sha256");
  let destFd;
  let copied = false;
  try {
    destFd = openSync(destPath, "w", mode);
    const buf = Buffer.allocUnsafe(IO_CHUNK_BYTES);
    while (true) {
      const bytesRead = readSync(srcFd, buf, 0, buf.length, null);
      if (bytesRead === 0) {
        break;
      }
      hash.update(buf.subarray(0, bytesRead));
      let offset = 0;
      while (offset < bytesRead) {
        offset += writeSync(destFd, buf, offset, bytesRead - offset);
      }
    }
    copied = true;
  } finally {
    try {
      if (destFd !== undefined) {
        closeSync(destFd);
      }
    } finally {
      closeSync(srcFd);
    }
    if (!copied && destFd !== undefined) {
      try {
        unlinkSync(destPath);
      } catch {
        // Best-effort cleanup of partial staged copy.
      }
    }
  }
  try {
    chmodSync(destPath, mode);
  } catch (error) {
    try {
      unlinkSync(destPath);
    } catch {
      // Best-effort cleanup of staged copy on chmod failure.
    }
    throw error;
  }
  return hash.digest("hex");
}

function readExactAt(fd, buf, offset, label) {
  let total = 0;
  while (total < buf.length) {
    const bytesRead = readSync(fd, buf, total, buf.length - total, offset + total);
    if (bytesRead === 0) {
      throw new Error(`Unexpected EOF while reading ${label}`);
    }
    total += bytesRead;
  }
}

function validateZipExtraFields(buf, offset, length, archiveLabel) {
  let pos = offset;
  const end = offset + length;
  while (pos < end) {
    if (pos + 4 > end) {
      throw new Error(`Invalid ZIP archive ${archiveLabel}: truncated extra field header`);
    }
    const tag = buf.readUInt16LE(pos);
    const dataSize = buf.readUInt16LE(pos + 2);
    if (pos + 4 + dataSize > end) {
      throw new Error(
        `Invalid ZIP archive ${archiveLabel}: truncated extra field data for tag 0x${tag.toString(16).padStart(4, "0")}`,
      );
    }
    if (tag === ZIP_INFOZIP_UNICODE_PATH_TAG) {
      throw new Error(
        `ZIP archive ${archiveLabel} contains forbidden 0x7075 Info-ZIP Unicode Path extra field`,
      );
    }
    pos += 4 + dataSize;
  }
}

// Inspect the ZIP central directory and local file header before running unzip
// because Info-ZIP silently recreates symlinks or ignores duplicate entries under -n.
function verifyZipRegularMember(archivePath, memberName, archiveLabel) {
  const fd = openVerifiedRegularFile(archivePath, `staged ZIP archive ${archiveLabel}`);
  try {
    const stat = fstatSync(fd);
    if (stat.size < ZIP_EOCD_MIN_BYTES) {
      throw new Error(`Invalid ZIP archive ${archiveLabel}: truncated End of Central Directory`);
    }

    const tailLen = Math.min(stat.size, ZIP_EOCD_MIN_BYTES + ZIP_MAX_COMMENT_BYTES);
    const tailStart = stat.size - tailLen;
    const tailBuf = Buffer.allocUnsafe(tailLen);
    readExactAt(fd, tailBuf, tailStart, `ZIP End of Central Directory in ${archiveLabel}`);

    let eocdPos = -1;
    for (let i = tailBuf.length - ZIP_EOCD_MIN_BYTES; i >= 0; i--) {
      if (tailBuf.readUInt32LE(i) === ZIP_EOCD_SIGNATURE) {
        const commentLen = tailBuf.readUInt16LE(i + 20);
        if (i + ZIP_EOCD_MIN_BYTES + commentLen === tailBuf.length) {
          eocdPos = i;
          break;
        }
      }
    }
    if (eocdPos === -1) {
      throw new Error(`Invalid ZIP archive ${archiveLabel}: missing End of Central Directory`);
    }

    const diskNum = tailBuf.readUInt16LE(eocdPos + 4);
    const cdDisk = tailBuf.readUInt16LE(eocdPos + 6);
    const diskEntries = tailBuf.readUInt16LE(eocdPos + 8);
    const totalEntries = tailBuf.readUInt16LE(eocdPos + 10);
    const cdSize = tailBuf.readUInt32LE(eocdPos + 12);
    const cdOffset = tailBuf.readUInt32LE(eocdPos + 16);
    const eocdFileOffset = tailStart + eocdPos;

    if (diskNum !== 0 || cdDisk !== 0 || diskEntries !== totalEntries) {
      throw new Error(`Unsupported multi-disk ZIP archive ${archiveLabel}`);
    }
    if (totalEntries === 0xffff || cdSize === 0xffffffff || cdOffset === 0xffffffff) {
      throw new Error(`Unsupported ZIP64 archive ${archiveLabel}`);
    }
    if (cdSize > MAX_ZIP_CD_BYTES) {
      throw new Error(`ZIP archive ${archiveLabel} Central Directory exceeds size limit`);
    }
    if (cdOffset + cdSize !== eocdFileOffset) {
      throw new Error(`Invalid ZIP archive ${archiveLabel}: Central Directory out of bounds`);
    }

    const cdBuf = Buffer.allocUnsafe(cdSize);
    readExactAt(fd, cdBuf, cdOffset, `ZIP Central Directory in ${archiveLabel}`);

    let pos = 0;
    let matchCount = 0;
    for (let entryIndex = 0; entryIndex < totalEntries; entryIndex++) {
      if (pos + ZIP_CDFH_FIXED_BYTES > cdBuf.length) {
        throw new Error(`Invalid ZIP archive ${archiveLabel}: truncated Central Directory entry`);
      }
      if (cdBuf.readUInt32LE(pos) !== ZIP_CDFH_SIGNATURE) {
        throw new Error(`Invalid ZIP archive ${archiveLabel}: bad Central Directory signature`);
      }

      const entryPos = pos;
      const versionMadeBy = cdBuf.readUInt16LE(entryPos + 4);
      const flags = cdBuf.readUInt16LE(entryPos + 8);
      const nameLen = cdBuf.readUInt16LE(entryPos + 28);
      const extraLen = cdBuf.readUInt16LE(entryPos + 30);
      const commentLen = cdBuf.readUInt16LE(entryPos + 32);
      const externalAttr = cdBuf.readUInt32LE(entryPos + 38);
      const localHeaderOffset = cdBuf.readUInt32LE(entryPos + 42);

      const headerEnd = entryPos + ZIP_CDFH_FIXED_BYTES + nameLen + extraLen + commentLen;
      if (headerEnd > cdBuf.length) {
        throw new Error(
          `Invalid ZIP archive ${archiveLabel}: Central Directory entry overflows buffer`,
        );
      }

      const extraStart = entryPos + ZIP_CDFH_FIXED_BYTES + nameLen;
      validateZipExtraFields(cdBuf, extraStart, extraLen, archiveLabel);

      const entryName = cdBuf
        .subarray(entryPos + ZIP_CDFH_FIXED_BYTES, extraStart)
        .toString("utf8");
      pos = headerEnd;

      if (entryName === `${memberName}/` || entryName === `${memberName}\\`) {
        throw new Error(`ZIP archive ${archiveLabel} contains directory entry for ${memberName}`);
      }
      if (entryName === memberName) {
        if ((flags & ZIP_ENCRYPTED_FLAG) !== 0) {
          throw new Error(`ZIP archive ${archiveLabel} member ${memberName} is encrypted`);
        }
        matchCount += 1;
        if (matchCount > 1) {
          throw new Error(
            `ZIP archive ${archiveLabel} contains duplicate central directory entries for ${memberName}`,
          );
        }
        if ((externalAttr & ZIP_DOS_DIR_ATTR) !== 0) {
          throw new Error(
            `ZIP archive ${archiveLabel} member ${memberName} has DOS directory attribute`,
          );
        }
        if ((externalAttr & ZIP_DOS_REPARSE_POINT_ATTR) !== 0) {
          throw new Error(
            `ZIP archive ${archiveLabel} member ${memberName} has DOS reparse point attribute`,
          );
        }
        const creatorOs = versionMadeBy >>> 8;
        const unixType = (externalAttr >>> 16) & ZIP_UNIX_TYPE_MASK;
        if (creatorOs === ZIP_MADE_BY_UNIX || creatorOs === ZIP_MADE_BY_OSX || unixType !== 0) {
          if (unixType !== ZIP_UNIX_REGULAR_FILE) {
            const unixMode = (externalAttr >>> 16) & 0o177777;
            throw new Error(
              `ZIP archive ${archiveLabel} member ${memberName} is not a regular file (mode 0o${unixMode.toString(8)})`,
            );
          }
        }

        if (localHeaderOffset + ZIP_LFH_FIXED_BYTES > cdOffset) {
          throw new Error(
            `Invalid ZIP archive ${archiveLabel}: Local File Header out of bounds for ${memberName}`,
          );
        }
        const lfhBuf = Buffer.allocUnsafe(ZIP_LFH_FIXED_BYTES);
        readExactAt(
          fd,
          lfhBuf,
          localHeaderOffset,
          `ZIP Local File Header for ${memberName} in ${archiveLabel}`,
        );
        if (lfhBuf.readUInt32LE(0) !== ZIP_LFH_SIGNATURE) {
          throw new Error(
            `Invalid ZIP archive ${archiveLabel}: bad Local File Header signature for ${memberName}`,
          );
        }
        if ((lfhBuf.readUInt16LE(6) & ZIP_ENCRYPTED_FLAG) !== 0) {
          throw new Error(`ZIP archive ${archiveLabel} member ${memberName} is encrypted`);
        }
        const lfhNameLen = lfhBuf.readUInt16LE(26);
        const lfhExtraLen = lfhBuf.readUInt16LE(28);
        if (localHeaderOffset + ZIP_LFH_FIXED_BYTES + lfhNameLen + lfhExtraLen > cdOffset) {
          throw new Error(
            `Invalid ZIP archive ${archiveLabel}: Local File Header overflows Central Directory for ${memberName}`,
          );
        }
        const lfhName = Buffer.allocUnsafe(lfhNameLen);
        readExactAt(
          fd,
          lfhName,
          localHeaderOffset + ZIP_LFH_FIXED_BYTES,
          `ZIP Local File Header filename for ${memberName} in ${archiveLabel}`,
        );
        if (lfhName.toString("utf8") !== memberName) {
          throw new Error(
            `Invalid ZIP archive ${archiveLabel}: Local File Header filename mismatch for ${memberName}`,
          );
        }
        if (lfhExtraLen > 0) {
          const lfhExtra = Buffer.allocUnsafe(lfhExtraLen);
          readExactAt(
            fd,
            lfhExtra,
            localHeaderOffset + ZIP_LFH_FIXED_BYTES + lfhNameLen,
            `ZIP Local File Header extra fields for ${memberName} in ${archiveLabel}`,
          );
          validateZipExtraFields(lfhExtra, 0, lfhExtraLen, archiveLabel);
        }
      }
    }

    if (pos !== cdBuf.length) {
      throw new Error(`Invalid ZIP archive ${archiveLabel}: trailing bytes in Central Directory`);
    }

    if (matchCount !== 1) {
      throw new Error(`ZIP archive ${archiveLabel} is missing regular member ${memberName}`);
    }
  } finally {
    closeSync(fd);
  }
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

    const sidecarPath = join(releaseDir, sidecarName);
    let sidecarContent;
    try {
      sidecarContent = readRegularTextFile(sidecarPath, `SHA-256 sidecar ${sidecarName}`);
    } catch (error) {
      if (error.message.startsWith("Refusing ") || error.message.startsWith("Failed to ")) {
        throw error;
      }
      throw new Error(`Failed to read SHA-256 sidecar ${sidecarName}: ${error.message}`, {
        cause: error,
      });
    }
    const expectedHex = parseSha256Sidecar(sidecarContent, archiveName, sidecarName);

    const stagedArchive = join(archiveStageDir, archiveName);
    const actualHex = copyVerifiedRegularFile(
      join(releaseDir, archiveName),
      stagedArchive,
      `release archive ${archiveName}`,
      0o600,
    );

    const actualDigest = Buffer.from(actualHex, "hex");
    const expectedDigest = Buffer.from(expectedHex, "hex");
    if (!timingSafeEqual(actualDigest, expectedDigest)) {
      try {
        unlinkSync(stagedArchive);
      } catch {
        // Best-effort cleanup of unverified archive before temp dir removal.
      }
      throw new Error(
        `SHA-256 mismatch for ${archiveName}: expected ${expectedHex.toLowerCase()}, got ${actualHex}`,
      );
    }

    verified.push({
      target,
      os,
      cpu,
      windows,
      binary,
      archiveName,
      name: `orno-${os}-${cpu}`,
      stagedArchive,
    });
  }
  return verified;
}

function buildScrubbedHostEnv() {
  // Scrub parent secrets such as GH_TOKEN/NPM_TOKEN so executing the extracted
  // release binary cannot read caller credentials.
  const keys =
    process.platform === "win32"
      ? [...HOST_ENV_ALLOWLIST, ...HOST_WIN32_ENV_ALLOWLIST]
      : HOST_ENV_ALLOWLIST;
  const env = {};
  for (const key of keys) {
    if (process.env[key] !== undefined) {
      env[key] = process.env[key];
    }
  }
  return env;
}

function buildNpmPackEnv() {
  const packEnv = { ...process.env };
  for (const key of Object.keys(packEnv)) {
    if (NPM_PACK_SCRUBBED_ENV_KEYS.has(key.toLowerCase())) {
      delete packEnv[key];
    }
  }
  packEnv.npm_config_dry_run = "false";
  return packEnv;
}

function resolveHostVersionTimeoutMs(timeoutMs) {
  const resolved = timeoutMs ?? DEFAULT_HOST_VERSION_TIMEOUT_MS;
  if (typeof resolved !== "number" || !Number.isInteger(resolved) || resolved <= 0) {
    throw new RangeError(`Invalid hostVersionTimeoutMs: ${resolved}`);
  }
  return resolved;
}

function formatStderr(stderr) {
  let text = "";
  if (typeof stderr === "string") {
    text = stderr.trim();
  } else if (Buffer.isBuffer(stderr)) {
    text = stderr.toString("utf8").trim();
  }
  return text.length > STDERR_LIMIT ? text.slice(0, STDERR_LIMIT) : text;
}

function formatSubprocessOutputSuffix(error) {
  const stderrText = formatStderr(error?.stderr);
  if (stderrText) {
    return ` (stderr: ${stderrText})`;
  }
  const stdoutText = formatStderr(error?.stdout);
  if (stdoutText) {
    return ` (stdout: ${stdoutText})`;
  }
  return "";
}

function formatSubprocessFailureDetail(error, timeoutMs) {
  const outputSuffix = formatSubprocessOutputSuffix(error);
  if (error?.code === "ETIMEDOUT") {
    return `timed out after ${timeoutMs}ms${outputSuffix}`;
  }
  // Check !error?.code because Node also populates signal: "SIGKILL" on ENOBUFS.
  if (!error?.code && error?.signal) {
    return `terminated by signal ${error.signal}${outputSuffix}`;
  }
  if (typeof error?.status === "number") {
    return `exited with status ${error.status}${outputSuffix}`;
  }
  if (typeof error?.code === "string" && error.code.length > 0) {
    return `failed (${error.code})${outputSuffix}`;
  }
  const reason = formatStderr(error?.message ?? String(error)) || "unknown error";
  return `failed: ${reason}${outputSuffix}`;
}

export function verifyHostBinaryVersion(executable, expectedVersion, options = {}) {
  const timeoutMs = resolveHostVersionTimeoutMs(options?.timeoutMs);
  const resolvedExecutable = resolvePathArg(executable, "executable");
  const runExecFile = options?.execFile ?? execFileSync;

  let stdout;
  try {
    stdout = runExecFile(resolvedExecutable, ["--version"], {
      encoding: "utf8",
      timeout: timeoutMs,
      maxBuffer: HOST_VERSION_MAX_BUFFER_BYTES,
      // SIGKILL prevents binaries that trap/ignore SIGTERM from hanging past timeoutMs.
      killSignal: "SIGKILL",
      stdio: ["ignore", "pipe", "pipe"],
      cwd: dirname(resolvedExecutable),
      env: buildScrubbedHostEnv(),
    });
  } catch (error) {
    if (error?.code === "EACCES" || error?.code === "EPERM") {
      const guidance =
        process.platform === "win32"
          ? "execution may be blocked by Windows execute policy or permissions. Set ORNO_PACK_STAGE_DIR to an allowed staging directory."
          : "the staging directory may be mounted noexec or lack execute permission. Set ORNO_PACK_STAGE_DIR (or TMPDIR) to a directory on an executable filesystem.";
      throw new Error(
        `Cannot execute host binary ${resolvedExecutable} (${error.code}): ${guidance}${formatSubprocessOutputSuffix(error)}`,
        { cause: error },
      );
    }
    const detail = formatSubprocessFailureDetail(error, timeoutMs);
    if (detail.startsWith("failed")) {
      throw new Error(
        `Host binary --version check failed for ${resolvedExecutable}${detail.slice("failed".length)}`,
        { cause: error },
      );
    }
    throw new Error(`Host binary --version check for ${resolvedExecutable} ${detail}`, {
      cause: error,
    });
  }
  const actual = stdout.replace(/\r?\n$/, "");
  const expected = `orno ${expectedVersion}`;
  if (actual !== expected) {
    throw new Error(`Host binary --version mismatch: expected "${expected}", got "${actual}"`);
  }
}

function resolveStageRoot(stageRoot) {
  if (stageRoot !== undefined && stageRoot !== null) {
    const resolved = resolvePathArg(stageRoot, "stageRoot");
    mkdirSync(resolved, { recursive: true });
    return resolved;
  }
  const envDir = process.env.ORNO_PACK_STAGE_DIR?.trim();
  if (envDir) {
    const resolved = resolve(envDir);
    mkdirSync(resolved, { recursive: true });
    return resolved;
  }
  return resolve(tmpdir());
}

function copyStagedFileChunked(srcPath, destPath, { open, read, write, fsync, close }) {
  let srcFd;
  let destFd;
  try {
    srcFd = open(srcPath, "r");
    destFd = open(destPath, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL, 0o644);
    const buf = Buffer.allocUnsafe(IO_CHUNK_BYTES);
    while (true) {
      const bytesRead = read(srcFd, buf, 0, buf.length, null);
      if (bytesRead === 0) {
        break;
      }
      let offset = 0;
      while (offset < bytesRead) {
        offset += write(destFd, buf, offset, bytesRead - offset);
      }
    }
    fsync(destFd);
  } finally {
    try {
      if (destFd !== undefined) {
        close(destFd);
      }
    } finally {
      if (srcFd !== undefined) {
        close(srcFd);
      }
    }
  }
}

function rollbackStagedEntry(entry, rename, rm) {
  if (!entry.copiedFromSrc) {
    let restored = false;
    try {
      rename(entry.stagedDest, entry.srcPath);
      restored = true;
    } catch (restoreError) {
      if (restoreError?.code === "ENOENT") {
        restored = true;
      }
    }
    if (restored) {
      return;
    }
  }
  try {
    rm(entry.stagedDest, { force: true });
  } catch {
    // Best-effort cleanup of staged temps; preserve original error.
  }
}

/**
 * Publishes expected tarballs from `packDir` into `outputDir` using staging
 * and backup-restore commit so failures leave pre-existing files intact.
 */
export function publishPackedTarballs(packDir, outputDir, expectedNames, fsOps = {}) {
  const {
    mkdirSync: mkdir = mkdirSync,
    renameSync: rename = renameSync,
    openSync: open = openSync,
    readSync: read = readSync,
    writeSync: write = writeSync,
    fsyncSync: fsync = fsyncSync,
    closeSync: close = closeSync,
    rmSync: rm = rmSync,
    lstatSync: lstat = lstatSync,
  } = fsOps ?? {};

  const resolvedPack = resolvePathArg(packDir, "packDir");
  const resolvedOutput = resolvePathArg(outputDir, "outputDir");
  if (
    resolvedPack === resolvedOutput ||
    canonicalPathOrResolve(resolvedPack) === canonicalPathOrResolve(resolvedOutput)
  ) {
    throw new Error(`packDir and outputDir must not resolve to the same directory: ${resolvedOutput}`);
  }
  if (!Array.isArray(expectedNames)) {
    throw new TypeError("expectedNames must be an array of tarball filenames");
  }
  const seenNames = new Set();
  for (const name of expectedNames) {
    if (
      typeof name !== "string" ||
      name.trim().length === 0 ||
      name === "." ||
      name === ".." ||
      name.includes("/") ||
      name.includes("\\")
    ) {
      throw new Error(`Invalid tarball filename in expectedNames: ${JSON.stringify(name)}`);
    }
    if (seenNames.has(name)) {
      throw new Error(`Duplicate tarball filename in expectedNames: ${name}`);
    }
    seenNames.add(name);
  }

  for (const name of expectedNames) {
    const destPath = join(resolvedOutput, name);
    let stat;
    try {
      stat = lstat(destPath);
    } catch (error) {
      if (error?.code === "ENOENT") {
        continue;
      }
      throw error;
    }
    if (!stat.isFile()) {
      throw new Error(
        `Refusing to overwrite non-regular destination (${describeNonRegularFile(stat)}): ${destPath}`,
      );
    }
  }

  mkdir(resolvedOutput, { recursive: true });

  const nonce = `${Date.now().toString(36)}-${randomBytes(6).toString("hex")}`;
  const staged = [];

  // Stage every tarball onto outputDir's filesystem before touching any live target.
  try {
    for (const name of expectedNames) {
      const srcPath = join(resolvedPack, name);
      const destPath = join(resolvedOutput, name);
      const stagedDest = join(resolvedOutput, `.orno-stage-${process.pid}-${nonce}-${name}.tmp`);
      const backupDest = join(resolvedOutput, `.orno-backup-${process.pid}-${nonce}-${name}.bak`);
      const entry = { name, srcPath, destPath, stagedDest, backupDest, copiedFromSrc: false };
      staged.push(entry);

      try {
        rename(srcPath, stagedDest);
      } catch (error) {
        if (error?.code !== "EXDEV") {
          throw error;
        }
        entry.copiedFromSrc = true;
        copyStagedFileChunked(srcPath, stagedDest, { open, read, write, fsync, close });
      }
    }
  } catch (error) {
    for (let i = staged.length - 1; i >= 0; i--) {
      rollbackStagedEntry(staged[i], rename, rm);
    }
    throw error;
  }

  // Commit staged tarballs within outputDir, backing up existing files for rollback.
  const committed = [];
  const backedUp = [];
  try {
    for (const entry of staged) {
      const record = {
        entry,
        destPath: entry.destPath,
        backupRecord: null,
        placed: false,
      };
      committed.push(record);

      let destExists = false;
      try {
        const destStat = lstat(entry.destPath);
        if (!destStat.isFile()) {
          throw new Error(
            `Refusing to overwrite non-regular destination (${describeNonRegularFile(destStat)}): ${entry.destPath}`,
          );
        }
        destExists = true;
      } catch (error) {
        if (error?.code !== "ENOENT") {
          throw error;
        }
      }

      if (destExists) {
        try {
          rename(entry.destPath, entry.backupDest);
          const backupRecord = {
            destPath: entry.destPath,
            backupDest: entry.backupDest,
            restored: false,
          };
          backedUp.push(backupRecord);
          record.backupRecord = backupRecord;
        } catch (error) {
          if (error?.code !== "ENOENT") {
            throw error;
          }
        }
      }

      rename(entry.stagedDest, entry.destPath);
      record.placed = true;
    }
  } catch (commitError) {
    const retainedBackups = [];
    const unremovedPlaced = [];
    const placedEntries = new Set();
    for (let i = committed.length - 1; i >= 0; i--) {
      const { entry, destPath, backupRecord, placed } = committed[i];
      if (placed) {
        placedEntries.add(entry);
      }
      let destVacated = false;
      if (placed && !entry.copiedFromSrc) {
        try {
          rename(destPath, entry.srcPath);
          destVacated = true;
        } catch {
          // Fall back to backup restoration or removal if moving back to packDir fails.
        }
      }
      if (backupRecord) {
        try {
          rename(backupRecord.backupDest, destPath);
          backupRecord.restored = true;
        } catch (restoreError) {
          retainedBackups.push(
            `${destPath} -> backup retained at ${backupRecord.backupDest} (${restoreError.message})`,
          );
        }
      } else if (placed && !destVacated) {
        try {
          rm(destPath, { force: true });
        } catch (removeError) {
          unremovedPlaced.push(`${destPath} (${removeError.message})`);
        }
      }
    }
    for (let i = staged.length - 1; i >= 0; i--) {
      const entry = staged[i];
      if (!placedEntries.has(entry)) {
        rollbackStagedEntry(entry, rename, rm);
      }
    }
    for (const record of backedUp) {
      if (record.restored) {
        try {
          rm(record.backupDest, { force: true });
        } catch {
          // Best-effort cleanup of restored backup files.
        }
      }
    }
    if (retainedBackups.length > 0 || unremovedPlaced.length > 0) {
      const details = [];
      if (retainedBackups.length > 0) {
        details.push(`unrestored backups retained: ${retainedBackups.join("; ")}`);
      }
      if (unremovedPlaced.length > 0) {
        details.push(`unremoved partial outputs left in destination: ${unremovedPlaced.join("; ")}`);
      }
      throw new Error(`Failed to publish tarballs (${commitError.message}); ${details.join("; ")}`, {
        cause: commitError,
      });
    }
    throw commitError;
  }

  let firstCleanupError;
  const failedCleanups = [];
  for (const record of backedUp) {
    try {
      rm(record.backupDest, { force: true });
    } catch (error) {
      firstCleanupError ??= error;
      failedCleanups.push(`${record.backupDest} (${error?.message ?? String(error)})`);
    }
  }
  for (const entry of staged) {
    if (!entry.copiedFromSrc) {
      continue;
    }
    try {
      rm(entry.srcPath, { force: true });
    } catch (error) {
      firstCleanupError ??= error;
      failedCleanups.push(`${entry.srcPath} (${error?.message ?? String(error)})`);
    }
  }
  if (firstCleanupError !== undefined) {
    throw Object.assign(
      new Error(
        `Published tarballs to ${resolvedOutput}, but failed to remove temporary files (${firstCleanupError.message}): ${failedCleanups.join("; ")}`,
        { cause: firstCleanupError },
      ),
      firstCleanupError?.code ? { code: firstCleanupError.code } : {},
    );
  }
}

export function packageBinaries({
  tag,
  releaseDir,
  outputDir,
  repoRoot = DEFAULT_REPO_ROOT,
  stageRoot,
  hostVersionTimeoutMs,
  warn = console.warn,
  hostPlatform = process.platform,
  hostArch = process.arch,
} = {}) {
  const hasReleaseDir =
    releaseDir instanceof URL || (typeof releaseDir === "string" && releaseDir.trim().length > 0);
  const hasOutputDir =
    outputDir instanceof URL || (typeof outputDir === "string" && outputDir.trim().length > 0);
  if (
    typeof tag !== "string" ||
    !/^v\d+\.\d+\.\d+(?:-[\da-zA-Z.-]+)?$/.test(tag) ||
    !hasReleaseDir ||
    !hasOutputDir
  ) {
    throw new Error("Usage: node npm/package-binaries.mjs <release tag> <release archives> <output>");
  }

  const resolvedHostVersionTimeoutMs = resolveHostVersionTimeoutMs(hostVersionTimeoutMs);
  const resolvedReleaseDir = resolvePathArg(releaseDir, "releaseDir");
  const output = resolvePathArg(outputDir, "outputDir");
  const resolvedRepoRoot = resolvePathArg(repoRoot, "repoRoot");
  const version = tag.slice(1);
  verifyRepoManifests(version, resolvedRepoRoot);

  const resolvedStageRoot = resolveStageRoot(stageRoot);
  const temp = mkdtempSync(join(resolvedStageRoot, "orno-platform-pack-"));
  try {
    // Re-apply explicit modes after directory creation so process umask cannot
    // weaken private staging isolation.
    chmodSync(temp, 0o700);
    const archiveStageDir = join(temp, "archives");
    mkdirSync(archiveStageDir, { mode: 0o700 });
    chmodSync(archiveStageDir, 0o700);

    const verifiedTargets = stageAndVerifyArchives(tag, resolvedReleaseDir, archiveStageDir);
    const stagedPackages = [];
    let verifiedHostBinary = false;

    for (const { target, os, cpu, windows, binary, archiveName, name, stagedArchive } of verifiedTargets) {
      const stage = join(temp, name);
      mkdirSync(stage, { mode: 0o700 });
      chmodSync(stage, 0o700);

      const extractDir = join(temp, `extract-${name}`);
      mkdirSync(extractDir, { mode: 0o700 });
      chmodSync(extractDir, 0o700);

      if (windows) {
        verifyZipRegularMember(stagedArchive, binary, archiveName);
      }

      const command = windows ? "unzip" : "tar";
      const args = windows
        ? ["-q", "-n", stagedArchive, binary, "-d", extractDir]
        : ["-kxzf", stagedArchive, "-C", extractDir, "--", binary];
      try {
        execFileSync(command, args, {
          stdio: ["ignore", "pipe", "pipe"],
          timeout: SUBPROCESS_TIMEOUT_MS,
          maxBuffer: SUBPROCESS_MAX_BUFFER_BYTES,
          killSignal: "SIGKILL",
        });
      } catch (error) {
        throw new Error(
          `Failed to extract ${binary} from ${archiveName} for target ${target} (${name}): ${formatSubprocessFailureDetail(error, SUBPROCESS_TIMEOUT_MS)}`,
          { cause: error },
        );
      }

      const extractedPath = join(extractDir, binary);
      let extractedStat;
      try {
        extractedStat = lstatSync(extractedPath);
      } catch (error) {
        throw new Error(
          `Extracted binary for target ${target} (${name}) is missing, non-regular, or empty: ${extractedPath}`,
          { cause: error },
        );
      }
      if (!extractedStat.isFile() || extractedStat.size <= 0) {
        throw new Error(
          `Extracted binary for target ${target} (${name}) is missing, non-regular, or empty: ${extractedPath}`,
        );
      }

      const executable = join(stage, binary);
      renameSync(extractedPath, executable);
      chmodSync(executable, 0o755);

      if (os === hostPlatform && cpu === hostArch) {
        verifyHostBinaryVersion(executable, version, { timeoutMs: resolvedHostVersionTimeoutMs });
        verifiedHostBinary = true;
      }

      copyFileSync(join(resolvedRepoRoot, "LICENSE"), join(stage, "LICENSE"));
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
      stagedPackages.push({ name, stage });
    }

    if (!verifiedHostBinary) {
      warn(
        `Warning: skipping host binary --version check because no release target matches ${hostPlatform}/${hostArch}`,
      );
    }

    // Pack all targets inside a private staging directory before touching
    // outputDir so a failure on any package never leaves partial tarballs behind.
    const packDir = join(temp, "packed");
    mkdirSync(packDir, { mode: 0o700 });
    chmodSync(packDir, 0o700);
    const packEnv = buildNpmPackEnv();

    for (const { stage } of stagedPackages) {
      try {
        execFileSync("npm", ["pack", stage, "--ignore-scripts", "--pack-destination", packDir], {
          cwd: packDir,
          env: packEnv,
          stdio: ["ignore", "pipe", "pipe"],
          timeout: SUBPROCESS_TIMEOUT_MS,
          maxBuffer: SUBPROCESS_MAX_BUFFER_BYTES,
          killSignal: "SIGKILL",
        });
      } catch (error) {
        throw new Error(
          `npm pack for ${stage} ${formatSubprocessFailureDetail(error, SUBPROCESS_TIMEOUT_MS)}`,
          { cause: error },
        );
      }
    }

    const expectedTarballs = stagedPackages.map(({ name }) => `doctormozg-${name}-${version}.tgz`);
    const expectedSet = new Set(expectedTarballs);
    for (const entryName of readdirSync(packDir)) {
      if (!expectedSet.has(entryName)) {
        throw new Error(`Unexpected packed artifact in staging directory: ${entryName}`);
      }
    }
    for (const tarballName of expectedTarballs) {
      const packedPath = join(packDir, tarballName);
      let packedStat;
      try {
        packedStat = lstatSync(packedPath);
      } catch (error) {
        throw new Error(`Expected packed tarball missing from staging directory: ${tarballName}`, {
          cause: error,
        });
      }
      if (!packedStat.isFile() || packedStat.size <= 0) {
        throw new Error(`Packed tarball is not a non-empty regular file: ${tarballName}`);
      }
    }

    publishPackedTarballs(packDir, output, expectedTarballs);
  } finally {
    rmSync(temp, { recursive: true, force: true });
  }
}

function canonicalPathOrResolve(pathStr) {
  const resolved = resolve(pathStr);
  try {
    return realpathSync(resolved);
  } catch {
    return resolved;
  }
}

function isCliEntrypoint() {
  const selfUrl = new URL(import.meta.url);
  if (selfUrl.search || selfUrl.hash) {
    return false;
  }
  if (!process.argv[1]) {
    return false;
  }
  return (
    canonicalPathOrResolve(process.argv[1]) ===
    canonicalPathOrResolve(fileURLToPath(selfUrl))
  );
}

if (isCliEntrypoint()) {
  const [tag, releaseDir, outputDir] = process.argv.slice(2);
  try {
    packageBinaries({ tag, releaseDir, outputDir });
  } catch (error) {
    process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
    process.exitCode = 1;
  }
}
