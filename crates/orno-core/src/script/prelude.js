// Evaluated once per VM before any pipeline code. QuickJS ships no fetch,
// timers, fs or process, so this pins the sources of nondeterminism, wires
// console to the host log, and builds the ctx the pipeline's plan() and run()
// receive.
(host, cfg, isProxy) => {
  const stringify = JSON.stringify;
  const apply = Reflect.apply;
  const builtinString = String;
  const isWellFormed = Function.call.bind(String.prototype.isWellFormed);
  const { create, getOwnPropertyDescriptor, getOwnPropertyNames, getPrototypeOf, hasOwn, keys, setPrototypeOf } = Object;
  const objectPrototype = Object.prototype;
  const arrayPrototype = Array.prototype;
  const isArray = Array.isArray;
  const Ancestors = Set;
  const hasAncestor = Function.call.bind(Set.prototype.has);
  const addAncestor = Function.call.bind(Set.prototype.add);
  const deleteAncestor = Function.call.bind(Set.prototype.delete);
  const opaqueSnapshot = Symbol();

  const isArrayIndex = (key) => `${key >>> 0}` === key && (key >>> 0) < 0xffffffff;
  const hasArrayIndex = (prototype) => {
    const names = getOwnPropertyNames(prototype);
    for (let i = 0; i < names.length; i++) {
      if (isArrayIndex(names[i])) return true;
    }
    return false;
  };

  const plainSnapshot = (value, ancestors) => {
    const type = typeof value;
    // Stringify can call toJSON even on function and BigInt leaves.
    if (type === "function" || type === "bigint") throw opaqueSnapshot;
    if (value === null || typeof value !== "object") return value;
    if (isProxy(value)) throw opaqueSnapshot;
    const array = isArray(value);
    const prototype = getPrototypeOf(value);
    if ((array ? prototype !== arrayPrototype : prototype !== objectPrototype && prototype !== null) ||
        getOwnPropertyDescriptor(value, "toJSON") || getOwnPropertyDescriptor(objectPrototype, "toJSON") ||
        (array && getOwnPropertyDescriptor(arrayPrototype, "toJSON")) || hasAncestor(ancestors, value)) {
      throw opaqueSnapshot;
    }
    addAncestor(ancestors, value);
    const copy = array ? setPrototypeOf([], null) : create(null);
    if (array) copy.length = getOwnPropertyDescriptor(value, "length").value;
    const names = keys(value);
    for (let i = 0; i < names.length; i++) {
      const key = names[i];
      const property = getOwnPropertyDescriptor(value, key);
      if (!property || !hasOwn(property, "value") ||
          (array && !(isArrayIndex(key) && (key >>> 0) < copy.length))) {
        throw opaqueSnapshot;
      }
      copy[key] = plainSnapshot(property.value, ancestors);
    }
    deleteAncestor(ancestors, value);
    return copy;
  };

  const jsonSnapshot = (jsonObject, serializer, value) => {
    if (serializer !== stringify) {
      return { json: apply(serializer, jsonObject, [value]), inspectable: false };
    }
    let plain;
    try {
      const copy = plainSnapshot(value, new Ancestors());
      // QuickJS stringify uses an internal Array stack for compound values.
      // Indexed properties on its prototype chain may run inherited setters.
      if (copy === null || typeof copy !== "object" ||
          (getPrototypeOf(arrayPrototype) === objectPrototype &&
           !hasArrayIndex(arrayPrototype) && !hasArrayIndex(objectPrototype))) {
        plain = stringify(copy);
      }
    } catch {
      // Protected consumers must not inspect a replacement produced by user code.
    }
    const json = apply(serializer, jsonObject, [value]);
    return { json, inspectable: json !== undefined && json === plain };
  };

  const snapshot = (v) => {
    if (typeof v === "string") return { kind: "text", value: v };
    try {
      const jsonObject = JSON;
      const { json, inspectable } = jsonSnapshot(jsonObject, jsonObject.stringify, v);
      if (json !== undefined) {
        return { kind: inspectable ? "json" : "opaque", value: json };
      }
      return { kind: "opaque", value: String(v) };
    } catch {
      // Legacy rendering retries conversion if the first String call threw.
      return { kind: "opaque", value: String(v) };
    }
  };

  // Keep deferred snapshots in the VM heap so they count toward its memory limit.
  let pendingConsole = setPrototypeOf([], null);
  const logger = (level) => (...args) => {
    // The legacy map finishes rendering every argument before join coerces any result.
    const snapshots = setPrototypeOf([], null);
    for (let i = 0; i < args.length; i++) snapshots[i] = snapshot(args[i]);
    let record = "[";
    for (let i = 0; i < snapshots.length; i++) {
      const { kind, value } = snapshots[i];
      const text = `${value ?? ""}`;
      if (i > 0) record += ",";
      // Keep an unpaired surrogate from invalidating the entire Rust record.
      record += isWellFormed(text) ? `{"${kind}":${stringify(text)}}` : '"invalid_utf16"';
    }
    record += "]";
    if (pendingConsole) pendingConsole[pendingConsole.length] = [level, record];
    else host.log(level, record);
  };
  const flushConsole = () => {
    const records = pendingConsole;
    pendingConsole = undefined;
    for (let i = 0; i < records.length; i++) {
      const record = records[i];
      host.log(record[0], record[1]);
    }
  };
  globalThis.console = Object.freeze({
    log: logger("log"),
    info: logger("info"),
    warn: logger("warn"),
    error: logger("error"),
    debug: logger("debug"),
  });

  let frozenNow = cfg.clock_ms;
  class FrozenDate extends Date {
    constructor(...args) {
      if (args.length === 0) super(frozenNow);
      else super(...args);
    }
    static now() {
      return frozenNow;
    }
  }
  globalThis.Date = FrozenDate;

  // mulberry32: tiny, seedable, and the same sequence on every platform.
  let state = cfg.rng_seed >>> 0;
  const rand = () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  Math.random = rand;

  // One id space per run. The node id `<name>#<n>` counts per name in call
  // order, which only this single thread decides, so it is deterministic.
  const pending = new Map();
  const seqByName = new Map();
  let nextCall = 0;
  let outcome;
  let activeRun = 0;

  // The run phase pins the clock to the run start, seeds from the run id,
  // and clears per-run call tracking so consecutive runs stay isolated.
  const configure = (clockMs, seed) => {
    activeRun += 1;
    frozenNow = clockMs;
    state = seed >>> 0;
    nextCall = 0;
    seqByName.clear();
    pending.clear();
    outcome = undefined;
  };

  const retireRun = () => {
    activeRun += 1;
    pending.clear();
    outcome = undefined;
  };

  const hex8 = () => Math.floor(rand() * 4294967296).toString(16).padStart(8, "0");
  const fenceTag = () => `untrusted-${hex8()}${hex8()}`;
  const fenceWithTag = (text, tag) => `<${tag}>\n${text}\n</${tag}>`;
  const fence = (text) => {
    if (typeof text !== "string") throw new TypeError("fence(text) needs a string");
    return fenceWithTag(text, fenceTag());
  };

  const makeCtx = (env, runId) => {
    const declared = Object.freeze({ ...env });
    // A typo'd name should fail loudly, not read as undefined.
    const guarded = new Proxy(declared, {
      get(target, key, receiver) {
        if (typeof key === "symbol" || key === "toJSON" || Object.hasOwn(target, key)) {
          return Reflect.get(target, key, receiver);
        }
        throw new ReferenceError(`env var \`${key}\` is not declared in \`export const env\``);
      },
    });
    return Object.freeze({ env: guarded, run: Object.freeze({ id: runId }) });
  };

  class OrnoError extends Error {
    constructor(detail) {
      super(detail.message);
      this.name = "OrnoError";
      for (const [key, value] of Object.entries(detail)) {
        if (key !== "message" && key !== "name" && key !== "stack") this[key] = value;
      }
    }
  }

  const staleContextError = () => new Error("orno: stale run context");

  const known = (runToken, kind, names, make) => {
    const table = Object.freeze(Object.fromEntries(names.map((n) => [n, make(runToken, n)])));
    return new Proxy(table, {
      get(target, key, receiver) {
        if (typeof key === "symbol" || key === "then" || key === "toJSON" || Object.hasOwn(target, key)) {
          return Reflect.get(target, key, receiver);
        }
        const declared = names.length ? names.join(", ") : "none";
        return async () => {
          if (runToken !== activeRun) throw staleContextError();
          throw new TypeError(`unknown ${kind} \`${key}\`; declared: ${declared}`);
        };
      },
    });
  };

  const checkOpts = (where, opts, allowed) => {
    if (opts === undefined) return {};
    if (opts === null || typeof opts !== "object" || Array.isArray(opts)) {
      throw new TypeError(`${where}: options must be an object`);
    }
    const keys = [...allowed, "phase", "label"];
    for (const key of Object.keys(opts)) {
      if (!keys.includes(key)) {
        throw new TypeError(`${where}: unknown option \`${key}\` (allowed: ${keys.join(", ")})`);
      }
    }
    for (const key of ["phase", "label"]) {
      if (opts[key] !== undefined && typeof opts[key] !== "string") {
        throw new TypeError(`${where}: ${key} must be a string`);
      }
    }
    if (opts.timeout_secs !== undefined && !(Number.isInteger(opts.timeout_secs) && opts.timeout_secs > 0)) {
      throw new TypeError(`${where}: timeout_secs must be a positive integer`);
    }
    return opts;
  };

  const dispatch = (runToken, kind, name, payload, { phase, label }, inputJson) => {
    if (runToken !== activeRun) {
      return Promise.reject(staleContextError());
    }
    return new Promise((resolve, reject) => {
      const seq = (seqByName.get(name) ?? 0) + 1;
      seqByName.set(name, seq);
      const id = ++nextCall;
      pending.set(id, { resolve, reject });
      try {
        host.dispatch(id, kind, name, seq, JSON.stringify({ payload, phase, label }), inputJson);
      } catch (e) {
        pending.delete(id);
        reject(e);
      }
    });
  };

  const settle = (id, ok, json) => {
    const entry = pending.get(id);
    if (!entry) return;
    pending.delete(id);
    const value = JSON.parse(json);
    if (ok) entry.resolve(value);
    else entry.reject(new OrnoError(value));
  };

  // Only the shape is checked here; the host decides whether the worktree is
  // one this run made.
  const checkWorkspace = (where, workspace) => {
    if (workspace === undefined) return undefined;
    const ok = workspace !== null && typeof workspace === "object" &&
      typeof workspace.name === "string" && typeof workspace.path === "string";
    if (!ok) throw new TypeError(`${where}: workspace must be the object ctx.worktree.create returned`);
    return { name: workspace.name, path: workspace.path };
  };

  // Shallow on purpose: the host parses every message and names the bad one.
  const chatRoles = ["user", "assistant", "tool_calls", "tool_result"];
  const checkHistory = (where, history) => {
    if (history === undefined) return undefined;
    const ok = Array.isArray(history) &&
      history.every((m) => m !== null && typeof m === "object" && chatRoles.includes(m.role));
    if (!ok) throw new TypeError(`${where}: history must be an array of chat messages with role ${chatRoles.join(", ")}`);
    return history;
  };

  const agentCall = (runToken, name) => async (prompt, opts) => {
    if (runToken !== activeRun) throw staleContextError();
    const where = `ctx.agent.${name}`;
    if (typeof prompt !== "string") throw new TypeError(`${where}: prompt must be a string`);
    const o = checkOpts(where, opts, ["input", "timeout_secs", "workspace", "history"]);
    const workspace = checkWorkspace(where, o.workspace);
    const history = checkHistory(where, o.history);
    let inputJson;
    let text = prompt;
    if (o.input !== undefined) {
      // Resolve the serializer before the second input read, like JSON.stringify(o.input).
      const jsonObject = JSON;
      const { json, inspectable } = jsonSnapshot(jsonObject, jsonObject.stringify, o.input);
      if (json === undefined) throw new TypeError(`${where}: input is not JSON-serializable`);
      if (typeof json !== "string") throw new TypeError("fence(text) needs a string");
      const tag = fenceTag();
      // Serialization hooks see the same fenced prompt as in the legacy payload.
      text = `${prompt}\n\n${fenceWithTag(json, tag)}`;
      inputJson = `{"json":${stringify(json)},"inspectable":${inspectable},"tag":${stringify(tag)},"prompt":${stringify(prompt)}}`;
    }
    // Input serialization can change an option before dispatch.
    const payload = { prompt: text, timeout_secs: o.timeout_secs, workspace, history };
    return dispatch(runToken, "agent", name, payload, o, inputJson);
  };

  const cmdCall = (runToken, name) => async (args, opts) => {
    if (runToken !== activeRun) throw staleContextError();
    const where = `ctx.cmd.${name}`;
    if (args !== undefined && !(Array.isArray(args) && args.every((a) => typeof a === "string"))) {
      throw new TypeError(`${where}: args must be an array of strings`);
    }
    const o = checkOpts(where, opts, ["stdin", "env", "timeout_secs", "workspace"]);
    const workspace = checkWorkspace(where, o.workspace);
    if (o.stdin !== undefined && typeof o.stdin !== "string") {
      throw new TypeError(`${where}: stdin must be a string`);
    }
    if (o.env !== undefined) {
      const ok = o.env !== null && typeof o.env === "object" && Object.values(o.env).every((v) => typeof v === "string");
      if (!ok) throw new TypeError(`${where}: env must be an object of strings`);
    }
    return dispatch(runToken, "cmd", name, {
      args: args ?? [],
      stdin: o.stdin,
      env: o.env,
      timeout_secs: o.timeout_secs,
      workspace,
    }, o);
  };

  // `base` is resolved here so the same call hashes the same on every run.
  const worktreeCreate = (runToken) => async (opts) => {
    if (runToken !== activeRun) throw staleContextError();
    const where = "ctx.worktree.create";
    const o = checkOpts(where, opts, ["name", "base"]);
    if (typeof o.name !== "string") throw new TypeError(`${where}: name must be a string`);
    if (o.base !== undefined && typeof o.base !== "string") {
      throw new TypeError(`${where}: base must be a string`);
    }
    return dispatch(runToken, "worktree", "worktree", { name: o.name, base: o.base ?? "HEAD" }, o);
  };

  // The queue keeps the worktree objects' name, path and base commit; the host
  // checks each against what this run created.
  const mergeCall = (runToken) => async (opts) => {
    if (runToken !== activeRun) throw staleContextError();
    const where = "ctx.merge";
    const o = checkOpts(where, opts, ["into", "branches", "verify", "message"]);
    if (typeof o.into !== "string") throw new TypeError(`${where}: into must be a branch name string`);
    if (!Array.isArray(o.branches) || o.branches.length === 0) {
      throw new TypeError(`${where}: branches must be a non-empty array of worktrees`);
    }
    for (const field of ["verify", "message"]) {
      if (o[field] !== undefined && typeof o[field] !== "string") {
        throw new TypeError(`${where}: ${field} must be a string`);
      }
    }
    const branches = o.branches.map((b) => {
      const ok = b !== null && typeof b === "object" && ["name", "path", "base_sha"].every((k) => typeof b[k] === "string");
      if (!ok) throw new TypeError(`${where}: branches must be the objects ctx.worktree.create returned`);
      return { name: b.name, path: b.path, base_sha: b.base_sha };
    });
    return dispatch(runToken, "merge", "merge", { into: o.into, branches, verify: o.verify, message: o.message }, o);
  };

  const makeRunCtx = (env, runId, agents, commands, worktrees) => {
    const runToken = activeRun;
    const base = makeCtx(env, runId);
    const ctx = {
      env: base.env,
      run: base.run,
      agent: known(runToken, "agent", agents, agentCall),
      cmd: known(runToken, "cmd", commands, cmdCall),
    };
    if (worktrees) {
      ctx.worktree = Object.freeze({ create: worktreeCreate(runToken) });
      ctx.merge = mergeCall(runToken);
    }
    return Object.freeze(ctx);
  };

  const describe = (error) => {
    try {
      if (error instanceof Error) {
        const name = error.name;
        const label = name === "Error" ? name : error.name;
        const prefix = name === "Error" ? "" : `${label}: `;
        const message = error.message;
        const detail = name === "Error" ? message : `${prefix}${message}`;
        // Keep the original String lookup before the potentially observable stack read.
        const asString = String;
        const stack = error.stack;
        const stackText = asString(stack ?? "");
        return {
          message: detail,
          stack: stackText,
          opaque_throw: asString !== builtinString || isProxy(error) || typeof name !== "string" || typeof label !== "string" ||
            typeof message !== "string" || (stack != null && typeof stack !== "string"),
        };
      }
      const { kind, value } = snapshot(error);
      return {
        message: `thrown non-error value: ${value}`,
        stack: "",
        thrown_json: kind === "json" ? value : undefined,
        opaque_throw: kind === "opaque",
      };
    } catch {
      return { message: "unprintable exception", stack: "", opaque_throw: true };
    }
  };

  const finish = (value) => {
    try {
      if (typeof value === "function" || typeof value === "symbol") {
        throw new TypeError(`run() returned a ${typeof value}`);
      }
      return { ok: true, json: value === undefined ? undefined : JSON.stringify(value) };
    } catch (e) {
      return { ok: false, invalid: `not JSON-serializable (${e.message})` };
    }
  };

  const startRun = (runFn, ctx) => {
    const token = activeRun;
    outcome = undefined;
    Promise.resolve()
      .then(() => runFn(ctx))
      .then(
        (value) => { if (token === activeRun) outcome = finish(value); },
        (error) => { if (token === activeRun) outcome = { ok: false, ...describe(error) }; },
      );
  };
  const takeOutcome = () => outcome;

  return { makeCtx, makeRunCtx, configure, retireRun, flushConsole, settle, startRun, takeOutcome, fence };
}
