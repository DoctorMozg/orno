import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import type { JsonValue } from "./protocol.js";

export type JsonObject = { readonly [key: string]: JsonValue | undefined };

/** One `tool_use` block; `id` defaults to a generated `toolu_fake_<n>`. */
export interface FakeToolCall {
  readonly name: string;
  readonly input: JsonObject;
  readonly id?: string;
}

/** The `usage` block of a reply, passed through to the agent unchanged. */
export interface FakeUsage {
  readonly input_tokens: number;
  readonly output_tokens: number;
  readonly cache_creation_input_tokens?: number;
  readonly cache_read_input_tokens?: number;
  readonly cache_creation?: { readonly [key: string]: number };
}

export interface FakeReply {
  readonly text?: string;
  readonly toolCalls?: readonly FakeToolCall[];
  readonly usage?: FakeUsage;
}

const MESSAGES_PATH = "/v1/messages";
// genai reads usage counts as i32 and turns larger values into 0.
const INT32_MAX = 2 ** 31 - 1;
const REQUIRED_COUNTS = ["input_tokens", "output_tokens"] as const;
const OPTIONAL_COUNTS = ["cache_creation_input_tokens", "cache_read_input_tokens"] as const;
const CACHE_CREATION_COUNTS = ["ephemeral_5m_input_tokens", "ephemeral_1h_input_tokens"] as const;

function apiError(type: string, message: string): JsonObject {
  return { type: "error", error: { type, message } };
}

function isObject(value: unknown): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

// JSON alone would print NaN as null and hide what the caller passed.
function describe(value: unknown): string {
  return typeof value === "number" ? String(value) : String(JSON.stringify(value));
}

function checkCount(name: string, count: unknown): void {
  if (typeof count !== "number" || !Number.isSafeInteger(count) || count < 0 || count > INT32_MAX) {
    throw new TypeError(`FakeLlm usage ${name} must be an integer in 0..${INT32_MAX}, got ${describe(count)}`);
  }
}

/**
 * A loopback Anthropic Messages server that answers with queued replies. Point an
 * `anthropic` agent's `base_url` at `baseUrl`. Streaming requests are not supported.
 */
export class FakeLlm {
  readonly #server: Server;
  readonly #replies: JsonObject[] = [];
  readonly #requests: JsonObject[] = [];
  #toolIds = 0;
  #closed: Promise<void> | undefined;

  /** The value for an agent's `base_url`, such as `http://127.0.0.1:<port>/v1`. */
  readonly baseUrl: string;

  private constructor(server: Server, port: number) {
    this.#server = server;
    this.baseUrl = `http://127.0.0.1:${port}/v1`;
  }

  /** Start a server on a free loopback port. */
  static async start(): Promise<FakeLlm> {
    let fake: FakeLlm | undefined;
    const server = createServer((request, response) => {
      if (fake === undefined) {
        response.writeHead(503).end();
        return;
      }
      fake.#handle(request, response);
    });
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => {
        server.off("error", reject);
        resolve();
      });
    });
    fake = new FakeLlm(server, (server.address() as AddressInfo).port);
    return fake;
  }

  /** The request bodies received so far, oldest first. */
  get requests(): readonly JsonObject[] {
    return [...this.#requests];
  }

  /** Queue one response; replies are served in the order they were queued. */
  reply({ text, toolCalls, usage }: FakeReply): void {
    if (text === undefined && (toolCalls === undefined || toolCalls.length === 0)) {
      throw new TypeError("FakeLlm.reply() needs text, toolCalls, or both");
    }
    if (text !== undefined && typeof text !== "string") {
      throw new TypeError(`FakeLlm.reply() text must be a string, got ${typeof text}`);
    }
    const content: JsonValue[] = [];
    if (text !== undefined) content.push({ type: "text", text });
    for (const call of toolCalls ?? []) content.push(this.#toolUse(call));
    this.#replies.push({
      content,
      stop_reason: toolCalls?.length ? "tool_use" : "end_turn",
      usage: FakeLlm.#usage(usage),
    });
  }

  /** Stop listening and drop open connections; calling it again is harmless. */
  close(): Promise<void> {
    this.#closed ??= new Promise<void>((resolve, reject) => {
      this.#server.close((error) => (error ? reject(error) : resolve()));
      // Node keeps keep-alive sockets open after close(); 18.2+ can drop them.
      this.#server.closeAllConnections?.();
    });
    return this.#closed;
  }

  #toolUse(call: FakeToolCall): JsonObject {
    if (typeof call.name !== "string" || call.name === "") {
      throw new TypeError(`FakeLlm tool call needs a non-empty name, got ${JSON.stringify(call)}`);
    }
    if (!isObject(call.input)) {
      throw new TypeError(`FakeLlm tool call input must be an object, got ${JSON.stringify(call)}`);
    }
    if (call.id !== undefined && typeof call.id !== "string") {
      throw new TypeError(`FakeLlm tool call id must be a string, got ${JSON.stringify(call)}`);
    }
    const id = call.id ?? `toolu_fake_${++this.#toolIds}`;
    return { type: "tool_use", id, name: call.name, input: call.input };
  }

  static #usage(usage: FakeUsage | undefined): JsonObject {
    if (usage === undefined) return { input_tokens: 0, output_tokens: 0 };
    for (const key of REQUIRED_COUNTS) checkCount(key, usage[key]);
    for (const key of OPTIONAL_COUNTS) {
      if (usage[key] !== undefined) checkCount(key, usage[key]);
    }
    const cacheCreation = usage.cache_creation;
    if (cacheCreation !== undefined) {
      if (!isObject(cacheCreation)) {
        throw new TypeError(`FakeLlm usage cache_creation must be an object, got ${describe(cacheCreation)}`);
      }
      for (const key of CACHE_CREATION_COUNTS) {
        if (cacheCreation[key] !== undefined) checkCount(`cache_creation.${key}`, cacheCreation[key]);
      }
    }
    return { ...usage };
  }

  #handle(request: IncomingMessage, response: ServerResponse): void {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => chunks.push(chunk));
    request.on("end", () => {
      const [status, body] = this.#answer(request, Buffer.concat(chunks).toString("utf8"));
      const payload = JSON.stringify(body);
      response.writeHead(status, {
        "content-type": "application/json",
        "content-length": Buffer.byteLength(payload),
      });
      response.end(payload);
    });
  }

  #answer(request: IncomingMessage, raw: string): [number, JsonObject] {
    const route = `${request.method ?? ""} ${(request.url ?? "").split("?")[0] ?? ""}`;
    if (route !== `POST ${MESSAGES_PATH}`) {
      return [404, apiError("not_found_error", `FakeLlm: no route for ${route}; agents call POST ${MESSAGES_PATH}`)];
    }
    let body: unknown;
    try {
      body = JSON.parse(raw);
    } catch (error) {
      return [400, apiError("invalid_request_error", `FakeLlm: invalid JSON body: ${String(error)}`)];
    }
    if (!isObject(body)) {
      return [400, apiError("invalid_request_error", "FakeLlm: body must be a JSON object")];
    }
    this.#requests.push(body);
    const number = this.#requests.length;
    const reply = this.#replies.shift();
    if (reply === undefined) {
      return [500, apiError("api_error", `FakeLlm: no reply queued for request ${number}; call reply() before the agent call`)];
    }
    return [200, {
      id: `msg_fake_${number}`,
      type: "message",
      role: "assistant",
      model: body.model ?? null,
      ...reply,
      stop_sequence: null,
    }];
  }
}
