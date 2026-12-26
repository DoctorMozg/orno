import { spawnSync } from "node:child_process";
import { readdirSync } from "node:fs";
import { join } from "node:path";

const testDir = new URL("../test/", import.meta.url);
// `middleware.test.mjs` imports the package export map and runs via `npm run test:middleware`.
const files = readdirSync(testDir)
  .filter((name) => name.endsWith(".test.mjs") && name !== "middleware.test.mjs")
  .sort()
  .map((name) => join("test", name));

if (files.length === 0) {
  console.error("No *.test.mjs files found under test/");
  process.exit(1);
}

const result = spawnSync(process.execPath, ["--test", ...process.argv.slice(2), ...files], {
  stdio: "inherit",
});
if (result.error) throw result.error;
process.exit(result.status ?? 1);
