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
import { gunzipSync } from "node:zlib";

const SELF_FILE_PATH = canonicalPathOrResolve(fileURLToPath(import.meta.url));
const DEFAULT_REPO_ROOT = resolve(dirname(SELF_FILE_PATH), "..");
const DEFAULT_HOST_VERSION_TIMEOUT_MS = 10_000;
const HOST_VERSION_MAX_BUFFER_BYTES = 1024 * 1024;
const SUBPROCESS_TIMEOUT_MS = 120_000;
const SUBPROCESS_MAX_BUFFER_BYTES = 16 * 1024 * 1024;
const STDERR_LIMIT = 8192;
const IO_CHUNK_BYTES = 64 * 1024;
const MAX_SIDECAR_BYTES = 1024 * 1024;
const MAX_TARGZ_COMPRESSED_BYTES = 256 * 1024 * 1024;
const MAX_TARGZ_UNCOMPRESSED_BYTES = 256 * 1024 * 1024;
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
const EXTRACTOR_ENV_ALLOWLIST = [...HOST_ENV_ALLOWLIST, "TMPDIR", "TEMP", "TMP"];
const NPM_PACK_ENV_ALLOWLIST = [
  ...HOST_ENV_ALLOWLIST,
  "HOME",
  "USERPROFILE",
  "APPDATA",
  "LOCALAPPDATA",
  "TMPDIR",
  "TEMP",
  "TMP",
  "VOLTA_HOME",
  "COREPACK_HOME",
  "NVM_DIR",
  "NVM_BIN",
  "FNM_DIR",
  "FNM_MULTISHELL_PATH",
  "ASDF_DIR",
  "ASDF_DATA_DIR",
  "MISE_DATA_DIR",
  "N_PREFIX",
  "LD_LIBRARY_PATH",
  "DYLD_LIBRARY_PATH",
];
const HOST_WIN32_ENV_ALLOWLIST = ["SystemRoot", "WINDIR", "COMSPEC", "PATHEXT"];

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
      case "e":
        return "\u001b";
      case "f":
        return "\f";
      case "n":
        return "\n";
      case "r":
        return "\r";
      case "t":
        return "\t";
      case "x":
        return readUnicodeEscape(2);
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
    for (let i = 0; i < value.length; i++) {
      const code = value.charCodeAt(i);
      if (code <= 0x1f || code === 0x7f) {
        throw new Error(
          "Invalid Cargo.toml [workspace.package].version: version must not contain control characters",
        );
      }
    }
    return value;
  }

  function createTableNode(origin, scopeId) {
    return {
      kind: "table",
      origin,
      closed: origin === "inline",
      scopeId,
      children: new Map(),
    };
  }

  const root = createTableNode("root", 0);
  let nextScopeId = 1;
  let currentTable = root;
  let currentScopeId = 0;

  function isWorkspacePackageTable(node) {
    const workspaceNode = root.children.get("workspace");
    if (!workspaceNode || workspaceNode.kind !== "table") {
      return false;
    }
    return workspaceNode.children.get("package") === node;
  }

  function walkHeaderParent(segments, headerLabel) {
    let node = root;
    for (let i = 0; i < segments.length - 1; i++) {
      const seg = segments[i];
      let child = node.children.get(seg);
      if (!child) {
        child = createTableNode("implicit", currentScopeId);
        node.children.set(seg, child);
      } else if (child.kind === "table") {
        if (child.closed) {
          throw new Error(
            `Duplicate or reopened closed inline [${segments.slice(0, i + 1).join(".")}] table with ${headerLabel} in Cargo.toml`,
          );
        }
      } else if (child.kind === "array") {
        child = child.items[child.items.length - 1];
      } else {
        throw new Error(
          `${headerLabel} conflicts with existing scalar at "${segments.slice(0, i + 1).join(".")}" in Cargo.toml`,
        );
      }
      node = child;
    }
    return node;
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

  function parseInlineTable(inlineNode, inlineScopeId) {
    pos += 1;
    skipInlineTableTrivia();
    if (pos < text.length && text[pos] === "}") {
      pos += 1;
      return;
    }

    while (pos < text.length) {
      handleKeyValueAssignment(inlineNode, inlineScopeId, true);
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

  function handleKeyValueAssignment(targetTable, targetScopeId, inInlineTable) {
    const keySegments = parseDottedKey();
    skipHorizontalWhitespace();
    if (text[pos] !== "=") {
      throw new Error("Expected '=' after key in Cargo.toml");
    }
    pos += 1;
    skipHorizontalWhitespace();

    let parent = targetTable;
    for (let i = 0; i < keySegments.length - 1; i++) {
      const seg = keySegments[i];
      let child = parent.children.get(seg);
      if (!child) {
        child = createTableNode("dotted", targetScopeId);
        parent.children.set(seg, child);
      } else if (child.kind === "table") {
        if (child.origin === "implicit" && !child.closed) {
          child.origin = "dotted";
          child.scopeId = targetScopeId;
        } else if (child.origin !== "dotted" || child.closed || child.scopeId !== targetScopeId) {
          throw new Error(
            `Duplicate or reopened [${keySegments.slice(0, i + 1).join(".")}] table via dotted key in Cargo.toml`,
          );
        }
      } else {
        throw new Error(
          `Dotted key "${keySegments.slice(0, i + 1).join(".")}" conflicts with existing ${child.kind} in Cargo.toml`,
        );
      }
      parent = child;
    }

    const leafKey = keySegments[keySegments.length - 1];
    if (parent.children.has(leafKey)) {
      const existing = parent.children.get(leafKey);
      throw new Error(
        `Duplicate or conflicting key "${leafKey}" (already defined as ${existing.kind}) in Cargo.toml`,
      );
    }

    if (text[pos] === "{") {
      if (isWorkspacePackageTable(parent) && leafKey === "version") {
        throw new Error(
          "Invalid version value in Cargo.toml [workspace.package]: version must be a TOML string",
        );
      }
      const inlineScopeId = nextScopeId++;
      const inlineNode = createTableNode("inline", inlineScopeId);
      parent.children.set(leafKey, inlineNode);
      parseInlineTable(inlineNode, inlineScopeId);
      return;
    }

    if (isWorkspacePackageTable(parent) && leafKey === "version") {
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
      parent.children.set(leafKey, { kind: "scalar", value });
      return;
    }

    skipTomlValue(inInlineTable);
    parent.children.set(leafKey, { kind: "scalar", value: null });
  }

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
      const headerLabel = `[[${segments.join(".")}]]`;
      const parent = walkHeaderParent(segments, headerLabel);
      const leafKey = segments[segments.length - 1];
      const headerScopeId = nextScopeId++;
      const elementNode = createTableNode("header", headerScopeId);
      const leaf = parent.children.get(leafKey);
      if (!leaf) {
        parent.children.set(leafKey, { kind: "array", items: [elementNode] });
      } else if (leaf.kind === "array") {
        leaf.items.push(elementNode);
      } else {
        throw new Error(`${headerLabel} array-of-tables conflicts with existing ${leaf.kind} in Cargo.toml`);
      }
      currentTable = elementNode;
      currentScopeId = headerScopeId;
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
      const headerLabel = `[${segments.join(".")}]`;
      const parent = walkHeaderParent(segments, headerLabel);
      const leafKey = segments[segments.length - 1];
      const headerScopeId = nextScopeId++;
      let leaf = parent.children.get(leafKey);
      if (!leaf) {
        leaf = createTableNode("header", headerScopeId);
        parent.children.set(leafKey, leaf);
      } else if (leaf.kind === "table" && leaf.origin === "implicit" && !leaf.closed) {
        leaf.origin = "header";
        leaf.scopeId = headerScopeId;
      } else if (leaf.kind === "table") {
        throw new Error(`Duplicate or reopened ${headerLabel} table header in Cargo.toml`);
      } else if (leaf.kind === "array") {
        throw new Error(
          `${headerLabel} table conflicts with [[${segments.join(".")}]] array-of-tables in Cargo.toml`,
        );
      } else {
        throw new Error(`${headerLabel} table conflicts with existing scalar in Cargo.toml`);
      }
      currentTable = leaf;
      currentScopeId = headerScopeId;
      continue;
    }

    handleKeyValueAssignment(currentTable, currentScopeId, false);
    consumeEndOfStatement();
  }

  const workspaceNode = root.children.get("workspace");
  if (!workspaceNode) {
    throw new Error("Invalid Cargo.toml [workspace.package]: missing version");
  }
  if (workspaceNode.kind === "array") {
    throw new Error("[[workspace]] array-of-tables conflicts with [workspace.package]");
  }
  if (workspaceNode.kind !== "table") {
    throw new Error("Invalid Cargo.toml [workspace]: expected table");
  }
  const packageNode = workspaceNode.children.get("package");
  if (!packageNode) {
    throw new Error("Invalid Cargo.toml [workspace.package]: missing version");
  }
  if (packageNode.kind === "array") {
    throw new Error("[[workspace.package]] array-of-tables conflicts with [workspace.package]");
  }
  if (packageNode.kind !== "table") {
    throw new Error("Invalid Cargo.toml [workspace.package]: expected table");
  }
  const versionNode = packageNode.children.get("version");
  if (!versionNode) {
    throw new Error("Invalid Cargo.toml [workspace.package]: missing version");
  }
  if (versionNode.kind === "array") {
    throw new Error(
      "[[workspace.package.version]] array-of-tables conflicts with [workspace.package].version",
    );
  }
  if (versionNode.kind === "table") {
    throw new Error("Invalid Cargo.toml [workspace.package].version: expected string, found table");
  }
  if (typeof versionNode.value !== "string") {
    throw new Error(
      "Invalid version value in Cargo.toml [workspace.package]: version must be a TOML string",
    );
  }
  return versionNode.value;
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

function copyVerifiedRegularFile(srcPath, destPath, label, { mode, maxBytes }) {
  const srcFd = openVerifiedRegularFile(srcPath, label);
  const hash = createHash("sha256");
  let destFd;
  let copied = false;
  try {
    destFd = openSync(destPath, "w", mode);
    const buf = Buffer.allocUnsafe(IO_CHUNK_BYTES);
    let totalBytes = 0;
    while (true) {
      // Read at most one extra byte to distinguish an exact fit from overflow.
      const readLength = Math.min(buf.length, maxBytes - totalBytes + 1);
      const bytesRead = readSync(srcFd, buf, 0, readLength, null);
      if (bytesRead === 0) {
        break;
      }
      totalBytes += bytesRead;
      if (totalBytes > maxBytes) {
        throw new Error(`${label} exceeds maximum allowed size (${maxBytes} bytes)`);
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
export function verifyZipRegularMember(archivePath, memberName, archiveLabel) {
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

function readNullTerminatedUtf8(buf) {
  const nulIdx = buf.indexOf(0);
  return (nulIdx === -1 ? buf : buf.subarray(0, nulIdx)).toString("utf8");
}

function isZeroTarBlock(block) {
  for (let i = 0; i < 512; i++) {
    if (block[i] !== 0) {
      return false;
    }
  }
  return true;
}

function parseTarOctal(field, fieldName, archiveLabel) {
  const str = field.toString("latin1");
  const match = /^[ \0]*([0-7]+)[ \0]*$/.exec(str);
  if (!match) {
    throw new Error(`Invalid tar.gz archive ${archiveLabel}: invalid octal ${fieldName} field`);
  }
  const value = Number.parseInt(match[1], 8);
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error(`Invalid tar.gz archive ${archiveLabel}: out-of-range octal ${fieldName} field`);
  }
  return value;
}

function parsePaxExtendedHeader(payload, archiveLabel) {
  let pos = 0;
  let paxPath = null;
  while (pos < payload.length) {
    const spaceIdx = payload.indexOf(0x20, pos);
    if (spaceIdx === -1) {
      throw new Error(`Invalid tar.gz archive ${archiveLabel}: malformed PAX extended header record`);
    }
    const lenStr = payload.subarray(pos, spaceIdx).toString("ascii");
    if (!/^\d+$/.test(lenStr)) {
      throw new Error(`Invalid tar.gz archive ${archiveLabel}: invalid PAX record length`);
    }
    const recordLen = Number.parseInt(lenStr, 10);
    if (recordLen <= spaceIdx - pos + 1 || pos + recordLen > payload.length) {
      throw new Error(`Invalid tar.gz archive ${archiveLabel}: truncated PAX extended header record`);
    }
    if (payload[pos + recordLen - 1] !== 0x0a) {
      throw new Error(`Invalid tar.gz archive ${archiveLabel}: PAX record missing trailing newline`);
    }
    const body = payload.subarray(spaceIdx + 1, pos + recordLen - 1).toString("utf8");
    const eqIdx = body.indexOf("=");
    if (eqIdx === -1) {
      throw new Error(`Invalid tar.gz archive ${archiveLabel}: PAX record missing '='`);
    }
    const keyword = body.slice(0, eqIdx);
    const value = body.slice(eqIdx + 1);
    if (keyword === "path") {
      paxPath = value;
    }
    pos += recordLen;
  }
  return paxPath;
}

function describeTarEntryType(typeflag) {
  if (typeflag === 0x31) return "hardlink";
  if (typeflag === 0x32) return "symlink";
  if (typeflag === 0x33) return "character device";
  if (typeflag === 0x34) return "block device";
  if (typeflag === 0x35) return "directory";
  if (typeflag === 0x36) return "FIFO";
  return `non-regular type '${String.fromCharCode(typeflag)}'`;
}

// Walk the tar stream directly before invoking tar so BSD/macOS tar and GNU tar
// reject duplicate, non-regular, empty, or conflicting members identically without
// spawning an extra subprocess.
export function verifyTarGzRegularMember(archivePath, memberName, archiveLabel) {
  const fd = openVerifiedRegularFile(archivePath, `staged tar.gz archive ${archiveLabel}`);
  let tarBytes;
  try {
    const stat = fstatSync(fd);
    if (stat.size > MAX_TARGZ_COMPRESSED_BYTES) {
      throw new Error(
        `tar.gz archive ${archiveLabel} compressed stream exceeds maximum allowed size (${MAX_TARGZ_COMPRESSED_BYTES} bytes)`,
      );
    }
    if (stat.size < 2) {
      throw new Error(`Invalid tar.gz archive ${archiveLabel}: missing or invalid gzip header`);
    }
    const magicBuf = Buffer.allocUnsafe(2);
    readExactAt(fd, magicBuf, 0, `gzip header in ${archiveLabel}`);
    if (magicBuf[0] !== 0x1f || magicBuf[1] !== 0x8b) {
      throw new Error(`Invalid tar.gz archive ${archiveLabel}: missing or invalid gzip header`);
    }

    const compressed = Buffer.allocUnsafe(stat.size);
    magicBuf.copy(compressed);
    for (let offset = magicBuf.length; offset < compressed.length; offset += IO_CHUNK_BYTES) {
      const chunk = compressed.subarray(offset, offset + IO_CHUNK_BYTES);
      readExactAt(fd, chunk, offset, `gzip stream in ${archiveLabel}`);
    }
    if (readSync(fd, magicBuf, 0, 1, stat.size) !== 0) {
      throw new Error(`Invalid tar.gz archive ${archiveLabel}: gzip stream grew during preflight`);
    }
    try {
      tarBytes = gunzipSync(compressed, { maxOutputLength: MAX_TARGZ_UNCOMPRESSED_BYTES });
    } catch (error) {
      throw new Error(
        `Invalid tar.gz archive ${archiveLabel}: failed to decompress gzip stream (${error.message})`,
        { cause: error },
      );
    }
  } finally {
    closeSync(fd);
  }

  let offset = 0;
  let matchCount = 0;
  let sawEof = false;
  let nextPaxPath = null;
  let globalPaxPath = null;
  let nextGnuLongName = null;

  while (offset < tarBytes.length) {
    if (offset + 512 > tarBytes.length) {
      throw new Error(`Invalid tar.gz archive ${archiveLabel}: truncated tar header`);
    }
    const header = tarBytes.subarray(offset, offset + 512);
    offset += 512;

    if (isZeroTarBlock(header)) {
      if (offset + 512 > tarBytes.length) {
        throw new Error(`Invalid tar.gz archive ${archiveLabel}: truncated tar EOF block`);
      }
      const secondEof = tarBytes.subarray(offset, offset + 512);
      if (!isZeroTarBlock(secondEof)) {
        throw new Error(
          `Invalid tar.gz archive ${archiveLabel}: invalid tar EOF (expected two consecutive zero blocks)`,
        );
      }
      sawEof = true;
      break;
    }

    const size = parseTarOctal(header.subarray(124, 136), "size", archiveLabel);
    const paddedSize = Math.ceil(size / 512) * 512;
    if (offset + paddedSize > tarBytes.length) {
      throw new Error(`Invalid tar.gz archive ${archiveLabel}: truncated tar member payload`);
    }
    const payload = tarBytes.subarray(offset, offset + size);
    offset += paddedSize;

    const typeflag = header[156];
    if (typeflag === 0x78) {
      const paxPath = parsePaxExtendedHeader(payload, archiveLabel);
      if (paxPath !== null) {
        nextPaxPath = paxPath;
      }
      continue;
    }
    if (typeflag === 0x67) {
      const globalPath = parsePaxExtendedHeader(payload, archiveLabel);
      if (globalPath !== null) {
        globalPaxPath = globalPath;
      }
      continue;
    }
    if (typeflag === 0x4c) {
      nextGnuLongName = readNullTerminatedUtf8(payload);
      continue;
    }
    if (typeflag === 0x4b) {
      continue;
    }

    const paxPath = nextPaxPath;
    const gnuLongName = nextGnuLongName;
    nextPaxPath = null;
    nextGnuLongName = null;

    let effectiveName;
    if (paxPath !== null) {
      effectiveName = paxPath;
    } else if (gnuLongName !== null) {
      effectiveName = gnuLongName;
    } else if (globalPaxPath !== null) {
      effectiveName = globalPaxPath;
    } else {
      const rawName = readNullTerminatedUtf8(header.subarray(0, 100));
      const ustarMagic = header.subarray(257, 263).toString("latin1");
      if (ustarMagic.startsWith("ustar")) {
        const rawPrefix = readNullTerminatedUtf8(header.subarray(345, 500));
        effectiveName = rawPrefix.length > 0 ? `${rawPrefix}/${rawName}` : rawName;
      } else {
        effectiveName = rawName;
      }
    }

    const normalizedName = effectiveName.replace(/^(?:\.\/)+/, "").replace(/\/+$/, "");
    if (normalizedName.startsWith(`${memberName}/`)) {
      throw new Error(
        `Invalid tar.gz archive ${archiveLabel}: nested member path "${normalizedName}" conflicts with ${memberName}`,
      );
    }
    if (normalizedName === memberName) {
      if (typeflag !== 0x30 && typeflag !== 0x00) {
        throw new Error(
          `tar.gz archive ${archiveLabel} member ${memberName} is not a regular file (${describeTarEntryType(typeflag)})`,
        );
      }
      if (size <= 0) {
        throw new Error(`tar.gz archive ${archiveLabel} member ${memberName} is empty (0 bytes)`);
      }
      matchCount += 1;
      if (matchCount > 1) {
        throw new Error(`Duplicate member ${memberName} in ${archiveLabel}`);
      }
    }
  }

  if (!sawEof) {
    throw new Error(`Invalid tar.gz archive ${archiveLabel}: missing tar EOF blocks`);
  }
  if (matchCount === 0) {
    throw new Error(`Missing member ${memberName} in ${archiveLabel}`);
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
      { mode: 0o600, maxBytes: windows ? Infinity : MAX_TARGZ_COMPRESSED_BYTES },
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

function buildAllowlistedEnv(
  allowlist,
  win32Allowlist,
  sourceEnv = process.env,
  platform = process.platform,
) {
  const env = {};
  const src = sourceEnv ?? {};
  const keys = platform === "win32" ? [...allowlist, ...win32Allowlist] : allowlist;
  if (platform !== "win32") {
    for (const key of keys) {
      if (Object.hasOwn(src, key) && src[key] !== undefined) {
        env[key] = src[key];
      }
    }
    return env;
  }
  const lowerToEntry = new Map();
  for (const [key, value] of Object.entries(src)) {
    if (value !== undefined) {
      const lower = key.toLowerCase();
      if (!lowerToEntry.has(lower)) {
        lowerToEntry.set(lower, [key, value]);
      }
    }
  }
  for (const key of keys) {
    if (Object.hasOwn(src, key) && src[key] !== undefined) {
      env[key] = src[key];
      continue;
    }
    const matched = lowerToEntry.get(key.toLowerCase());
    if (matched !== undefined) {
      env[matched[0]] = matched[1];
    }
  }
  return env;
}

function buildScrubbedHostEnv(sourceEnv = process.env, platform = process.platform) {
  // Release assets are verified against trusted .sha256 sidecars and run under
  // the packaging user's OS permissions; scrubbing env, stdin, and cwd prevents
  // accidental credential inheritance.
  return buildAllowlistedEnv(HOST_ENV_ALLOWLIST, HOST_WIN32_ENV_ALLOWLIST, sourceEnv, platform);
}

function buildScrubbedExtractorEnv(sourceEnv = process.env, platform = process.platform) {
  return buildAllowlistedEnv(EXTRACTOR_ENV_ALLOWLIST, HOST_WIN32_ENV_ALLOWLIST, sourceEnv, platform);
}

function buildNpmPackEnv(
  userNpmrc,
  globalNpmrc,
  sourceEnv = process.env,
  platform = process.platform,
) {
  const src = sourceEnv ?? {};
  const packEnv = buildAllowlistedEnv(NPM_PACK_ENV_ALLOWLIST, HOST_WIN32_ENV_ALLOWLIST, src, platform);
  let cacheValue;
  if (Object.hasOwn(src, "npm_config_cache") && typeof src.npm_config_cache === "string") {
    cacheValue = src.npm_config_cache;
  } else {
    for (const [key, value] of Object.entries(src)) {
      if (key.toLowerCase() === "npm_config_cache" && typeof value === "string") {
        cacheValue = value;
        break;
      }
    }
  }
  if (typeof cacheValue === "string" && cacheValue.trim().length > 0) {
    packEnv.npm_config_cache = cacheValue;
  }
  packEnv.npm_config_dry_run = "false";
  packEnv.npm_config_userconfig = userNpmrc;
  packEnv.npm_config_globalconfig = globalNpmrc;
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
  if (text.length <= STDERR_LIMIT) {
    return text;
  }
  const marker = "\n...[truncated]...\n";
  const headLen = Math.floor((STDERR_LIMIT - marker.length) / 2);
  const tailLen = STDERR_LIMIT - marker.length - headLen;
  return `${text.slice(0, headLen)}${marker}${text.slice(text.length - tailLen)}`;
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
  const platform = options?.platform ?? process.platform;
  const sourceEnv = options?.env ?? process.env;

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
      env: buildScrubbedHostEnv(sourceEnv, platform),
    });
  } catch (error) {
    if (error?.code === "EACCES" || error?.code === "EPERM") {
      const guidance =
        platform === "win32"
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
    onSourceCleanupError,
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

  const lockDir = join(resolvedOutput, ".orno-publish.lock");
  let lockAcquired = false;
  try {
    mkdir(lockDir);
    lockAcquired = true;
  } catch (error) {
    if (error?.code === "EEXIST") {
      throw new Error(
        `Cannot publish tarballs to ${resolvedOutput}: concurrent publication lock already exists at ${lockDir}`,
        { cause: error },
      );
    }
    throw error;
  }

  let primaryError = null;
  try {
    const txId = `${process.pid.toString(36)}-${Date.now().toString(36)}-${randomBytes(4).toString("hex")}`;
    const staged = [];

    // Stage every tarball onto outputDir's filesystem before touching any live target.
    try {
      for (let i = 0; i < expectedNames.length; i++) {
        const name = expectedNames[i];
        const srcPath = join(resolvedPack, name);
        const destPath = join(resolvedOutput, name);
        // Index-based names keep temp/backup basenames short even for 255-byte tarball names.
        const stagedDest = join(resolvedOutput, `.orno-pub-${txId}-${i}.tmp`);
        const backupDest = join(resolvedOutput, `.orno-pub-${txId}-${i}.bak`);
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
        let needRemovePlaced = placed && !destVacated;
        if (backupRecord) {
          try {
            rename(backupRecord.backupDest, destPath);
            backupRecord.restored = true;
            needRemovePlaced = false;
          } catch (restoreError) {
            retainedBackups.push(
              `${destPath} -> backup retained at ${backupRecord.backupDest} (${restoreError.message})`,
            );
          }
        }
        if (needRemovePlaced) {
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
        const reason = error?.message ?? String(error);
        if (typeof onSourceCleanupError === "function") {
          onSourceCleanupError(
            `Warning: failed to remove staged source tarball ${entry.srcPath} after publishing to ${resolvedOutput}: ${reason}`,
            error,
          );
        } else {
          firstCleanupError ??= error;
          failedCleanups.push(`${entry.srcPath} (${reason})`);
        }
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
  } catch (error) {
    primaryError = error;
    throw error;
  } finally {
    if (lockAcquired) {
      try {
        rm(lockDir, { recursive: true, force: true });
      } catch (lockCleanupError) {
        if (primaryError === null) {
          throw lockCleanupError;
        }
      }
    }
  }
}

function makeDirectoriesWritable(rootPath) {
  let stat;
  try {
    stat = lstatSync(rootPath);
  } catch {
    return;
  }
  if (stat.isSymbolicLink() || !stat.isDirectory()) {
    return;
  }
  try {
    chmodSync(rootPath, 0o700);
  } catch {
    // Best-effort chmod before recursive temp cleanup retry.
  }
  let entries;
  try {
    entries = readdirSync(rootPath);
  } catch {
    return;
  }
  for (const entry of entries) {
    makeDirectoriesWritable(join(rootPath, entry));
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
  let primaryError = null;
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
      } else {
        verifyTarGzRegularMember(stagedArchive, binary, archiveName);
      }

      const command = windows ? "unzip" : "tar";
      const args = windows
        ? ["-q", "-n", stagedArchive, binary, "-d", extractDir]
        : ["-kxzf", stagedArchive, "-C", extractDir, "--", binary];
      try {
        execFileSync(command, args, {
          cwd: extractDir,
          env: buildScrubbedExtractorEnv(),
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
    const userNpmrc = join(temp, "user.npmrc");
    const globalNpmrc = join(temp, "global.npmrc");
    writeFileSync(userNpmrc, "", { mode: 0o600 });
    chmodSync(userNpmrc, 0o600);
    writeFileSync(globalNpmrc, "", { mode: 0o600 });
    chmodSync(globalNpmrc, 0o600);
    const packEnv = buildNpmPackEnv(userNpmrc, globalNpmrc);

    for (const { stage } of stagedPackages) {
      try {
        execFileSync(
          "npm",
          ["pack", stage, "--ignore-scripts", "--pack-destination", packDir],
          {
            cwd: packDir,
            env: packEnv,
            stdio: "inherit",
            timeout: SUBPROCESS_TIMEOUT_MS,
            killSignal: "SIGKILL",
          },
        );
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

    publishPackedTarballs(packDir, output, expectedTarballs, {
      onSourceCleanupError: (msg) => warn(msg),
    });
  } catch (error) {
    primaryError = error;
    throw error;
  } finally {
    try {
      rmSync(temp, { recursive: true, force: true });
    } catch (cleanupError) {
      if (cleanupError?.code === "EACCES" || cleanupError?.code === "EPERM") {
        makeDirectoriesWritable(temp);
        try {
          rmSync(temp, { recursive: true, force: true });
        } catch (retryError) {
          if (primaryError === null) {
            throw retryError;
          }
        }
      } else if (primaryError === null) {
        throw cleanupError;
      }
    }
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
