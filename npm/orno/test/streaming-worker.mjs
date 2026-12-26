// A worker built with `test-transport`, the only build that streams scripted responses.
export const streamingBinary = process.env.ORNO_STREAMING_BINARY;

// CI sets this so that a lost worker build cannot pass as skipped tests.
if (!streamingBinary && process.env.ORNO_REQUIRE_STREAMING_WORKER) {
  throw new Error("ORNO_STREAMING_BINARY names no test-transport worker");
}

export const skipStreaming = streamingBinary
  ? false
  : "set ORNO_STREAMING_BINARY to a worker built with --features test-transport";
