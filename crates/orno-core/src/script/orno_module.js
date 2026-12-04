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

export const secret = (name) => {
  host.checkSecret(name);
  return Object.freeze({ $secret: name });
};

export const fence = (text) => host.fence(text);
