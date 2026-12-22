// The host hands its functions over once, then the global is removed so
// only this module's exports can reach them.
const host = globalThis.__orno_host;
delete globalThis.__orno_host;

const BuiltinObject = Object;
const {
  freeze: objectFreeze,
  assign: objectAssign,
  keys: objectKeys,
  create: objectCreate,
  entries: objectEntries,
  getPrototypeOf: objectGetPrototypeOf,
  hasOwn: objectHasOwn,
  prototype: objectPrototype,
} = BuiltinObject;
const jsonParse = JSON.parse;
const jsonStringify = JSON.stringify;
const arrayIsArray = Array.isArray;
const BuiltinTypeError = TypeError;
const BuiltinError = Error;

const readJson = objectFreeze((rel) => {
  try {
    return jsonParse(host.readFile(rel));
  } catch (e) {
    throw new BuiltinError(`file.json(${jsonStringify(rel)}): ${e.message}`);
  }
});

export const file = objectFreeze(objectAssign((rel) => host.readFile(rel), { json: readJson }));

export const secret = objectFreeze((name, options = {}) => {
  host.checkSecret(name);
  const { prefix, ...rest } = options;
  const unknown = objectKeys(rest);
  if (unknown.length > 0) {
    throw new BuiltinTypeError(`secret(${jsonStringify(name)}): unknown option \`${unknown[0]}\`; only \`prefix\` is accepted`);
  }
  if (prefix === undefined) {
    return objectFreeze({ $secret: name });
  }
  if (typeof prefix !== "string") {
    throw new BuiltinTypeError(`secret(${jsonStringify(name)}): \`prefix\` must be a string`);
  }
  return objectFreeze({ $secret: name, prefix });
});

export const fence = objectFreeze((text) => host.fence(text));

const optionalField = Symbol("optionalField");

const isPlainObject = (value) => {
  if (value === null || typeof value !== "object") return false;
  const prototype = objectGetPrototypeOf(value);
  return prototype === objectPrototype || prototype === null;
};

const isOptional = (value) => isPlainObject(value) && objectHasOwn(value, optionalField);

const requireFragment = (value, where) => {
  if (isOptional(value)) {
    throw new BuiltinTypeError(where + ": schema.optional() is only for object fields");
  }
  if (typeof value !== "boolean" && !isPlainObject(value)) {
    throw new BuiltinTypeError(where + ": expected a JSON Schema object or boolean");
  }
  return value;
};

export const schema = objectFreeze({
  string: objectFreeze(() => ({ type: "string" })),
  number: objectFreeze(() => ({ type: "number" })),
  integer: objectFreeze(() => ({ type: "integer" })),
  boolean: objectFreeze(() => ({ type: "boolean" })),
  null: objectFreeze(() => ({ type: "null" })),
  enum: objectFreeze((values) => {
    if (!arrayIsArray(values) || values.length === 0) {
      throw new BuiltinTypeError("schema.enum(): expected a non-empty array of strings");
    }
    const len = values.length;
    const choices = [];
    const seen = objectCreate(null);
    for (let i = 0; i < len; i++) {
      const value = values[i];
      if (typeof value !== "string") {
        throw new BuiltinTypeError("schema.enum(): expected an array of strings");
      }
      if (objectHasOwn(seen, value)) {
        throw new BuiltinTypeError("schema.enum(): values must be unique");
      }
      seen[value] = true;
      choices[i] = value;
    }
    return { type: "string", enum: choices };
  }),
  array: objectFreeze((items) => {
    return { type: "array", items: requireFragment(items, "schema.array()") };
  }),
  optional: objectFreeze((field) => {
    return objectFreeze({ [optionalField]: requireFragment(field, "schema.optional()") });
  }),
  object: objectFreeze((fields) => {
    if (!isPlainObject(fields) || isOptional(fields)) {
      throw new BuiltinTypeError("schema.object(): expected an object of field schemas");
    }
    const properties = objectCreate(null);
    const required = [];
    const entries = objectEntries(fields);
    for (let i = 0; i < entries.length; i++) {
      const entry = entries[i];
      const name = entry[0];
      const field = entry[1];
      if (isOptional(field)) {
        properties[name] = field[optionalField];
      } else {
        properties[name] = requireFragment(field, "schema.object() field " + jsonStringify(name));
        required[required.length] = name;
      }
    }
    return { type: "object", properties, required, additionalProperties: false };
  }),
});
