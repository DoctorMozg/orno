// Evaluated once per VM before any pipeline code. QuickJS ships no fetch,
// timers, fs or process, so this pins the sources of nondeterminism, wires
// console to the host log, and builds the ctx the pipeline's plan() and run()
// receive.
(host, cfg, isProxy, isPromise, promiseState) => {
  const stringify = JSON.stringify;
  const parseJson = JSON.parse;
  const apply = Reflect.apply;
  const reflectDefineProperty = Reflect.defineProperty;
  const reflectGet = Reflect.get;
  const construct = Reflect.construct;
  const builtinString = String;
  const uncurryThis = (fn) => Function.call.bind(fn);
  const isWellFormed = uncurryThis(String.prototype.isWellFormed);
  const toWellFormed = uncurryThis(String.prototype.toWellFormed);
  const numberToString = uncurryThis(Number.prototype.toString);
  const dateToString = uncurryThis(Date.prototype.toString);
  const stringPadStart = uncurryThis(String.prototype.padStart);
  const {
    create,
    defineProperties,
    entries: objectEntries,
    freeze: objectFreeze,
    getOwnPropertyDescriptor,
    getOwnPropertyNames,
    getPrototypeOf,
    hasOwn,
    keys: objectKeys,
    setPrototypeOf,
    values: objectValues,
  } = Object;
  const objectPrototype = Object.prototype;
  const arrayPrototype = Array.prototype;
  const isArray = Array.isArray;
  const isInteger = Number.isInteger;
  const mathImul = Math.imul;
  const mathFloor = Math.floor;
  const BuiltinProxy = Proxy;
  const Ancestors = Set;
  const hasAncestor = uncurryThis(Set.prototype.has);
  const addAncestor = uncurryThis(Set.prototype.add);
  const deleteAncestor = uncurryThis(Set.prototype.delete);
  const BuiltinMap = Map;
  const mapGet = uncurryThis(Map.prototype.get);
  const mapSet = uncurryThis(Map.prototype.set);
  const mapDelete = uncurryThis(Map.prototype.delete);
  const mapClear = uncurryThis(Map.prototype.clear);
  const BuiltinError = Error;
  const BuiltinTypeError = TypeError;
  const BuiltinReferenceError = ReferenceError;
  const BuiltinPromise = Promise;
  const BuiltinPromisePrototype = BuiltinPromise.prototype;
  const builtinPromiseThen = BuiltinPromisePrototype.then;
  const promiseThen = uncurryThis(builtinPromiseThen);
  const BuiltinSymbol = Symbol;
  const promiseSpecies = getOwnPropertyDescriptor(BuiltinPromise, BuiltinSymbol.species).get;
  const BuiltinWeakMap = WeakMap;
  const weakMapSet = uncurryThis(BuiltinWeakMap.prototype.set);
  const weakMapGet = uncurryThis(BuiltinWeakMap.prototype.get);
  const isDraining = host.isDraining;
  const arrayIncludes = uncurryThis(Array.prototype.includes);
  const arrayEvery = uncurryThis(Array.prototype.every);
  const arrayJoin = uncurryThis(Array.prototype.join);
  const opaqueSnapshot = BuiltinSymbol();
  const nativeSettlement = BuiltinSymbol();

  class RunPromise extends BuiltinPromise {
    static get [BuiltinSymbol.species]() { return RunPromise; }
  }

  const rejectBuiltin = (error) => new BuiltinPromise((_, reject) => reject(error));

  const defineData = (target, key, value, writable, enumerable, configurable) => {
    const desc = create(null);
    desc.value = value;
    desc.writable = writable;
    desc.enumerable = enumerable;
    desc.configurable = configurable;
    reflectDefineProperty(target, key, desc);
  };

  const rejections = new BuiltinWeakMap();
  // Format rejection errors in JS so long paths bypass QuickJS's 256-byte C error buffer.
  const makeRejection = (importer, specifier, reason) => {
    const err = new BuiltinReferenceError(
      `Error resolving module '${specifier}' from '${importer}': ${reason}`,
    );
    const meta = create(null);
    meta.importer = importer;
    meta.specifier = specifier;
    meta.reason = reason;
    objectFreeze(meta);
    weakMapSet(rejections, err, meta);
    return err;
  };
  const takeRejection = (val) =>
    val !== null && (typeof val === "object" || typeof val === "function")
      ? weakMapGet(rejections, val)
      : undefined;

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
    const names = objectKeys(value);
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

  const logger = (level) => (...args) => {
    if (isDraining()) return;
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
    host.log(level, record);
  };
  globalThis.console = objectFreeze({
    log: logger("log"),
    info: logger("info"),
    warn: logger("warn"),
    error: logger("error"),
    debug: logger("debug"),
  });

  const planClockMs = cfg.clock_ms;
  let planState = cfg.rng_seed >>> 0;
  let inRun = false;
  let runClockMs = 0;
  let runState = 0;
  const currentClockMs = () => (inRun ? runClockMs : planClockMs);

  // Wrap a plain target with a Proxy instead of subclassing Date: a subclass
  // leaves RealDate reachable as its prototype, and a plain constructor would
  // read newTarget.prototype twice before delegating to Reflect.construct.
  const RealDate = Date;
  const dateTarget = function Date() {};
  const now = () => currentClockMs();
  const method = (value) => ({ value, writable: true, configurable: true });
  defineProperties(dateTarget, {
    length: { value: RealDate.length },
    prototype: { value: RealDate.prototype, writable: false },
    now: method(now),
    parse: method(RealDate.parse),
    UTC: method(RealDate.UTC),
  });
  const dateHandler = create(null);
  dateHandler.apply = () => dateToString(new RealDate(currentClockMs()));
  dateHandler.construct = (_target, args, newTarget) =>
    construct(RealDate, args.length === 0 ? [currentClockMs()] : args, newTarget);
  const FrozenDate = new BuiltinProxy(dateTarget, dateHandler);
  reflectDefineProperty(RealDate.prototype, "constructor", { value: FrozenDate });
  globalThis.Date = FrozenDate;
  globalThis.performance = {
    now: () => 0,
    get timeOrigin() {
      return currentClockMs();
    },
  };

  // mulberry32: tiny, seedable, and the same sequence on every platform.
  const rand = () => {
    const next = ((inRun ? runState : planState) + 0x6d2b79f5) >>> 0;
    if (inRun) runState = next;
    else planState = next;
    let t = next;
    t = mathImul(t ^ (t >>> 15), t | 1);
    t ^= t + mathImul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  Math.random = rand;

  // One id space per run. The node id `<name>#<n>` counts per name in call
  // order, which only this single thread decides, so it is deterministic.
  const pending = new BuiltinMap();
  const seqByName = new BuiltinMap();
  let nextCall = 0;
  let outcome;
  let pendingPromise;
  let pendingToken = 0;
  let activeRun = 0;

  // The run phase pins the clock to the run start, seeds from the run id,
  // and clears per-run call tracking so consecutive runs stay isolated.
  const configure = (clockMs, seed) => {
    activeRun += 1;
    inRun = true;
    runClockMs = clockMs;
    runState = seed >>> 0;
    nextCall = 0;
    mapClear(seqByName);
    mapClear(pending);
    pendingPromise = undefined;
    pendingToken = 0;
    outcome = undefined;
  };

  const retireRun = () => {
    activeRun += 1;
    inRun = false;
    mapClear(pending);
    pendingPromise = undefined;
    pendingToken = 0;
    outcome = undefined;
  };

  const hex8 = () => stringPadStart(numberToString(mathFloor(rand() * 4294967296), 16), 8, "0");
  const fenceTag = () => `untrusted-${hex8()}${hex8()}`;
  const fenceWithTag = (text, tag) => `<${tag}>\n${text}\n</${tag}>`;
  const fence = (text) => {
    if (typeof text !== "string") throw new BuiltinTypeError("fence(text) needs a string");
    return fenceWithTag(text, fenceTag());
  };

  const makeCtx = (env, runId) => {
    const declared = objectFreeze({ ...env });
    // A typo'd name should fail loudly, not read as undefined.
    const guarded = new BuiltinProxy(declared, {
      get(target, key, receiver) {
        if (typeof key === "symbol" || key === "toJSON" || hasOwn(target, key)) {
          return reflectGet(target, key, receiver);
        }
        throw new BuiltinReferenceError(`env var \`${key}\` is not declared in \`export const env\``);
      },
    });
    return objectFreeze({ env: guarded, run: objectFreeze({ id: runId }) });
  };

  class OrnoError extends BuiltinError {
    constructor(detail) {
      super(detail.message);
      this.name = "OrnoError";
      const detailEntries = objectEntries(detail);
      for (let i = 0; i < detailEntries.length; i++) {
        const key = detailEntries[i][0];
        const value = detailEntries[i][1];
        if (key !== "message" && key !== "name" && key !== "stack") this[key] = value;
      }
    }
  }

  const staleContextError = () => new BuiltinError("orno: stale run context");

  const known = (runToken, kind, names, make) => {
    const table = create(null);
    for (let i = 0; i < names.length; i++) {
      const name = names[i];
      defineData(table, name, make(runToken, name), false, true, false);
    }
    objectFreeze(table);
    return new BuiltinProxy(table, {
      get(target, key, receiver) {
        if (typeof key === "symbol" || key === "then" || key === "toJSON" || hasOwn(target, key)) {
          return reflectGet(target, key, receiver);
        }
        const declared = names.length ? arrayJoin(names, ", ") : "none";
        return () => {
          if (runToken !== activeRun) return rejectBuiltin(staleContextError());
          return rejectBuiltin(new BuiltinTypeError(`unknown ${kind} \`${key}\`; declared: ${declared}`));
        };
      },
    });
  };

  const checkOpts = (where, opts, allowed) => {
    if (opts === undefined) return {};
    if (opts === null || typeof opts !== "object" || isArray(opts)) {
      throw new BuiltinTypeError(`${where}: options must be an object`);
    }
    const optKeys = objectKeys(opts);
    for (let i = 0; i < optKeys.length; i++) {
      const key = optKeys[i];
      if (!arrayIncludes(allowed, key) && key !== "phase" && key !== "label") {
        const allowedList = `${arrayJoin(allowed, ", ")}, phase, label`;
        throw new BuiltinTypeError(`${where}: unknown option \`${key}\` (allowed: ${allowedList})`);
      }
    }
    if (opts.phase !== undefined && typeof opts.phase !== "string") {
      throw new BuiltinTypeError(`${where}: phase must be a string`);
    }
    if (opts.label !== undefined && typeof opts.label !== "string") {
      throw new BuiltinTypeError(`${where}: label must be a string`);
    }
    if (opts.timeout_secs !== undefined && !(isInteger(opts.timeout_secs) && opts.timeout_secs > 0)) {
      throw new BuiltinTypeError(`${where}: timeout_secs must be a positive integer`);
    }
    return opts;
  };

  const dispatch = (runToken, kind, name, payload, { phase, label }, inputJson) => {
    if (runToken !== activeRun) {
      return rejectBuiltin(staleContextError());
    }
    return new BuiltinPromise((resolve, reject) => {
      const seq = (mapGet(seqByName, name) ?? 0) + 1;
      mapSet(seqByName, name, seq);
      const id = ++nextCall;
      mapSet(pending, id, { resolve, reject });
      try {
        host.dispatch(id, kind, name, seq, JSON.stringify({ payload, phase, label }), inputJson);
      } catch (e) {
        mapDelete(pending, id);
        reject(e);
      }
    });
  };

  const settle = (id, ok, json) => {
    const entry = mapGet(pending, id);
    if (!entry) return;
    mapDelete(pending, id);
    const value = parseJson(json);
    if (ok) entry.resolve(value);
    else entry.reject(new OrnoError(value));
  };

  // Only the shape is checked here; the host decides whether the worktree is
  // one this run made.
  const checkWorkspace = (where, workspace) => {
    if (workspace === undefined) return undefined;
    const ok = workspace !== null && typeof workspace === "object" &&
      typeof workspace.name === "string" && typeof workspace.path === "string";
    if (!ok) throw new BuiltinTypeError(`${where}: workspace must be the object ctx.worktree.create returned`);
    return { name: workspace.name, path: workspace.path };
  };

  // Shallow on purpose: the host parses every message and names the bad one.
  const chatRoles = ["user", "assistant", "tool_calls", "tool_result"];
  const checkHistory = (where, history) => {
    if (history === undefined) return undefined;
    const ok = isArray(history) &&
      arrayEvery(history, (m) => m !== null && typeof m === "object" && arrayIncludes(chatRoles, m.role));
    if (!ok) throw new BuiltinTypeError(`${where}: history must be an array of chat messages with role ${arrayJoin(chatRoles, ", ")}`);
    return history;
  };

  const agentCall = (runToken, name) => (prompt, opts) => {
    try {
      if (runToken !== activeRun) throw staleContextError();
      const where = `ctx.agent.${name}`;
      if (typeof prompt !== "string") throw new BuiltinTypeError(`${where}: prompt must be a string`);
      const o = checkOpts(where, opts, ["input", "timeout_secs", "workspace", "history"]);
      const workspace = checkWorkspace(where, o.workspace);
      const history = checkHistory(where, o.history);
      let inputJson;
      let text = prompt;
      if (o.input !== undefined) {
        // Resolve the serializer before the second input read, like JSON.stringify(o.input).
        const jsonObject = JSON;
        const { json, inspectable } = jsonSnapshot(jsonObject, jsonObject.stringify, o.input);
        if (json === undefined) throw new BuiltinTypeError(`${where}: input is not JSON-serializable`);
        if (typeof json !== "string") throw new BuiltinTypeError("fence(text) needs a string");
        const tag = fenceTag();
        // Serialization hooks see the same fenced prompt as in the legacy payload.
        text = `${prompt}\n\n${fenceWithTag(json, tag)}`;
        inputJson = `{"json":${stringify(json)},"inspectable":${inspectable},"tag":${stringify(tag)},"prompt":${stringify(prompt)}}`;
      }
      // Input serialization can change an option before dispatch.
      const payload = { prompt: text, timeout_secs: o.timeout_secs, workspace, history };
      return dispatch(runToken, "agent", name, payload, o, inputJson);
    } catch (e) {
      return rejectBuiltin(e);
    }
  };

  const cmdCall = (runToken, name) => (args, opts) => {
    try {
      if (runToken !== activeRun) throw staleContextError();
      const where = `ctx.cmd.${name}`;
      if (args !== undefined && !(isArray(args) && arrayEvery(args, (a) => typeof a === "string"))) {
        throw new BuiltinTypeError(`${where}: args must be an array of strings`);
      }
      const o = checkOpts(where, opts, ["stdin", "env", "timeout_secs", "workspace"]);
      const workspace = checkWorkspace(where, o.workspace);
      if (o.stdin !== undefined && typeof o.stdin !== "string") {
        throw new BuiltinTypeError(`${where}: stdin must be a string`);
      }
      if (o.env !== undefined) {
        const ok = o.env !== null && typeof o.env === "object" && arrayEvery(objectValues(o.env), (v) => typeof v === "string");
        if (!ok) throw new BuiltinTypeError(`${where}: env must be an object of strings`);
      }
      return dispatch(runToken, "cmd", name, {
        args: args ?? [],
        stdin: o.stdin,
        env: o.env,
        timeout_secs: o.timeout_secs,
        workspace,
      }, o);
    } catch (e) {
      return rejectBuiltin(e);
    }
  };

  // `base` is resolved here so the same call hashes the same on every run.
  const worktreeCreate = (runToken) => (opts) => {
    try {
      if (runToken !== activeRun) throw staleContextError();
      const where = "ctx.worktree.create";
      const o = checkOpts(where, opts, ["name", "base"]);
      if (typeof o.name !== "string") throw new BuiltinTypeError(`${where}: name must be a string`);
      if (o.base !== undefined && typeof o.base !== "string") {
        throw new BuiltinTypeError(`${where}: base must be a string`);
      }
      return dispatch(runToken, "worktree", "worktree", { name: o.name, base: o.base ?? "HEAD" }, o);
    } catch (e) {
      return rejectBuiltin(e);
    }
  };

  // The queue keeps the worktree objects' name, path and base commit; the host
  // checks each against what this run created.
  const mergeCall = (runToken) => (opts) => {
    try {
      if (runToken !== activeRun) throw staleContextError();
      const where = "ctx.merge";
      const o = checkOpts(where, opts, ["into", "branches", "verify", "message"]);
      if (typeof o.into !== "string") throw new BuiltinTypeError(`${where}: into must be a branch name string`);
      if (!isArray(o.branches) || o.branches.length === 0) {
        throw new BuiltinTypeError(`${where}: branches must be a non-empty array of worktrees`);
      }
      if (o.verify !== undefined && typeof o.verify !== "string") {
        throw new BuiltinTypeError(`${where}: verify must be a string`);
      }
      if (o.message !== undefined && typeof o.message !== "string") {
        throw new BuiltinTypeError(`${where}: message must be a string`);
      }
      const branches = [];
      for (let i = 0; i < o.branches.length; i++) {
        const b = o.branches[i];
        const ok = b !== null && typeof b === "object" &&
          typeof b.name === "string" && typeof b.path === "string" && typeof b.base_sha === "string";
        if (!ok) throw new BuiltinTypeError(`${where}: branches must be the objects ctx.worktree.create returned`);
        defineData(branches, i, { name: b.name, path: b.path, base_sha: b.base_sha }, true, true, true);
      }
      return dispatch(runToken, "merge", "merge", { into: o.into, branches, verify: o.verify, message: o.message }, o);
    } catch (e) {
      return rejectBuiltin(e);
    }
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
      ctx.worktree = objectFreeze({ create: worktreeCreate(runToken) });
      ctx.merge = mergeCall(runToken);
    }
    return objectFreeze(ctx);
  };

  const describe = (error) => {
    let rejected = null;
    try {
      rejected = takeRejection(error);
      if (error instanceof BuiltinError) {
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
          rejected,
          allocationError: message === "out of memory" ? error : null,
          opaque_throw: asString !== builtinString || isProxy(error) || typeof name !== "string" || typeof label !== "string" ||
            typeof message !== "string" || (stack != null && typeof stack !== "string"),
        };
      }
      const { kind, value } = snapshot(error);
      return {
        message: `thrown non-error value: ${value}`,
        stack: "",
        rejected,
        allocationError: null,
        thrown_json: kind === "json" ? value : undefined,
        opaque_throw: kind === "opaque",
      };
    } catch {
      return { message: "unprintable exception", stack: "", rejected, allocationError: null, opaque_throw: true };
    }
  };

  const finish = (value) => {
    try {
      if (typeof value === "function" || typeof value === "symbol") {
        throw new BuiltinTypeError(`run() returned a ${typeof value}`);
      }
      return { ok: true, json: value === undefined ? undefined : stringify(value) };
    } catch (error) {
      let detail;
      try {
        detail = toWellFormed(builtinString(error?.message ?? error));
      } catch {
        detail = "unprintable exception";
      }
      return { ok: false, invalid: `not JSON-serializable (${detail})` };
    }
  };

  const isPromiseProtoTampered = () => {
    if (getPrototypeOf(BuiltinPromisePrototype) !== objectPrototype) return true;
    const thenDesc = getOwnPropertyDescriptor(BuiltinPromisePrototype, "then");
    if (!thenDesc || !hasOwn(thenDesc, "value") || thenDesc.value !== builtinPromiseThen) {
      return true;
    }
    const ctorDesc = getOwnPropertyDescriptor(BuiltinPromisePrototype, "constructor");
    if (!ctorDesc || !hasOwn(ctorDesc, "value") || ctorDesc.value !== BuiltinPromise) {
      return true;
    }
    const speciesDesc = getOwnPropertyDescriptor(BuiltinPromise, BuiltinSymbol.species);
    return !speciesDesc || !hasOwn(speciesDesc, "get") || speciesDesc.get !== promiseSpecies;
  };

  const hasCustomOwnConstructor = (promise) => {
    const ctorDesc = getOwnPropertyDescriptor(promise, "constructor");
    return ctorDesc !== undefined && (!hasOwn(ctorDesc, "value") || ctorDesc.value !== BuiltinPromise);
  };

  const hasIndependentThen = (promise) => {
    for (let owner = promise; owner !== null && owner !== BuiltinPromisePrototype;
      owner = getPrototypeOf(owner)) {
      if (isProxy(owner)) return true;
      const then = getOwnPropertyDescriptor(owner, "then");
      if (then) return !hasOwn(then, "value") || then.value !== builtinPromiseThen;
    }
    return false;
  };

  const applyPromiseResult = (ps, token) => {
    if (token !== activeRun) return;
    if (ps.state === 1) outcome = finish(ps.value);
    else outcome = { ok: false, ...describe(ps.reason) };
  };

  const startRun = (runFn, ctx) => {
    const token = activeRun;
    outcome = undefined;
    pendingPromise = undefined;
    pendingToken = 0;
    // The first reaction must adopt the result before the serialization reaction runs.
    const turn = new RunPromise((resolve) => resolve());
    const result = promiseThen(turn, () => {
      if (token !== activeRun) return nativeSettlement;
      const value = runFn(ctx);
      if (isPromise(value) && (isPromiseProtoTampered() || hasCustomOwnConstructor(value)) &&
        !hasIndependentThen(value)) {
        pendingPromise = value;
        pendingToken = token;
        return nativeSettlement;
      }
      return value;
    });
    promiseThen(result,
      (value) => {
        if (token === activeRun && value !== nativeSettlement) outcome = finish(value);
      },
      (error) => {
        if (token === activeRun) outcome = { ok: false, ...describe(error) };
      },
    );
  };
  const takeOutcome = () => {
    if (outcome !== undefined) return outcome;
    if (pendingPromise !== undefined && pendingToken === activeRun) {
      const ps = promiseState(pendingPromise);
      if (ps !== null && ps !== 0) {
        const token = pendingToken;
        pendingPromise = undefined;
        pendingToken = 0;
        applyPromiseResult(ps, token);
      }
    }
    return outcome;
  };

  return {
    makeCtx,
    makeRunCtx,
    configure,
    retireRun,
    settle,
    startRun,
    takeOutcome,
    fence,
    makeRejection,
    takeRejection,
  };
}
