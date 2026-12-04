// The host hands its functions over once, then the global is removed so
// only this module's exports can reach them.
const host = globalThis.__orno_host;
delete globalThis.__orno_host;

const readJson = (rel) => {
  try {
    return JSON.parse(host.readFile(rel));
  } catch (e) {
    throw new Error(`file.json(${JSON.stringify(rel)}): ${e.message}`);
  }
};

export const file = Object.assign((rel) => host.readFile(rel), { json: readJson });

export const secret = (name, options = {}) => {
  host.checkSecret(name);
  const { prefix, ...rest } = options;
  const unknown = Object.keys(rest);
  if (unknown.length > 0) {
    throw new TypeError(`secret(${JSON.stringify(name)}): unknown option \`${unknown[0]}\`; only \`prefix\` is accepted`);
  }
  if (prefix === undefined) {
    return Object.freeze({ $secret: name });
  }
  if (typeof prefix !== "string") {
    throw new TypeError(`secret(${JSON.stringify(name)}): \`prefix\` must be a string`);
  }
  return Object.freeze({ $secret: name, prefix });
};

export const fence = (text) => host.fence(text);
