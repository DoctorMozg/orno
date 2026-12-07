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

const optionalField = Symbol("optionalField");

const isPlainObject = (value) => {
  if (value === null || typeof value !== "object") return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
};

const isOptional = (value) => isPlainObject(value) && Object.hasOwn(value, optionalField);

const requireFragment = (value, where) => {
  if (isOptional(value)) {
    throw new TypeError(where + ": schema.optional() is only for object fields");
  }
  if (typeof value !== "boolean" && !isPlainObject(value)) {
    throw new TypeError(where + ": expected a JSON Schema object or boolean");
  }
  return value;
};

export const schema = Object.freeze({
  string: () => ({ type: "string" }),
  number: () => ({ type: "number" }),
  integer: () => ({ type: "integer" }),
  boolean: () => ({ type: "boolean" }),
  null: () => ({ type: "null" }),
  enum(values) {
    if (!Array.isArray(values) || values.length === 0) {
      throw new TypeError("schema.enum(): expected a non-empty array of strings");
    }
    const choices = Array.from(values);
    if (!choices.every((value) => typeof value === "string")) {
      throw new TypeError("schema.enum(): expected an array of strings");
    }
    if (new Set(choices).size !== choices.length) {
      throw new TypeError("schema.enum(): values must be unique");
    }
    return { type: "string", enum: choices };
  },
  array(items) {
    return { type: "array", items: requireFragment(items, "schema.array()") };
  },
  optional(field) {
    return Object.freeze({ [optionalField]: requireFragment(field, "schema.optional()") });
  },
  object(fields) {
    if (!isPlainObject(fields) || isOptional(fields)) {
      throw new TypeError("schema.object(): expected an object of field schemas");
    }
    const properties = Object.create(null);
    const required = [];
    for (const [name, field] of Object.entries(fields)) {
      if (isOptional(field)) {
        properties[name] = field[optionalField];
      } else {
        properties[name] = requireFragment(field, "schema.object() field " + JSON.stringify(name));
        required.push(name);
      }
    }
    return { type: "object", properties, required, additionalProperties: false };
  },
});
