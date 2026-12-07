// Prompt templates: Markdown files with `${name}` placeholders, filled once.
import { file } from "orno";

// A name with no value throws, so a typo fails the run instead of sending
// "undefined". Inserted values are not scanned again, so a diff that contains
// `${...}` reaches the model as written.
export function render(path, vars = {}) {
  return file(path)
    .trimEnd()
    .replace(/\$\{(\w+)\}/g, (_, name) => {
      if (!(name in vars)) throw new Error(`${path}: no value for \${${name}}`);
      return String(vars[name]);
    });
}

// System prompt = role-specific text followed by the shared rules for its kind.
export function system(rolePath, sharedPath, vars = {}) {
  return `${render(rolePath, vars)}\n\n${render(sharedPath, vars)}`;
}
