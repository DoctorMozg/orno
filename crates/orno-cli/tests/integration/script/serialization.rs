//! Values turned into text by the script runtime.

mod agent_input;
mod console;
mod errors;

use super::*;

const PROXY_SERIALIZATION_FIXTURE: &str = r#"
function observedProxy(hooks, marker, includeHooks = false) {
  let enumerations = 0;
  return new Proxy({ z: null, a: "é" }, {
    getPrototypeOf(target) {
      hooks.push("prototype");
      return Reflect.getPrototypeOf(target);
    },
    ownKeys(target) {
      enumerations++;
      hooks.push("keys");
      return Reflect.ownKeys(target);
    },
    getOwnPropertyDescriptor(target, key) {
      hooks.push(`descriptor:${key}`);
      return Reflect.getOwnPropertyDescriptor(target, key);
    },
    get(target, key, receiver) {
      hooks.push(`get:${String(key)}`);
      if (key === "z") return [enumerations + 1, marker];
      if (key === "a" && includeHooks) return hooks.join(",");
      return Reflect.get(target, key, receiver);
    },
  });
}
"#;

// Native JSON.stringify checks toJSON, collects enumerable keys, then reads each value.
const PROXY_JSON_HOOKS: &str = "get:toJSON,keys,descriptor:z,descriptor:a,get:z,get:a";
