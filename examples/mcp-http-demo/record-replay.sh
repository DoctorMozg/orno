#!/usr/bin/env bash
#
# End-to-end record/replay walkthrough for the MCP-over-HTTP demo.
#
# Scenario: a single agent (`doc_summarizer` in pipeline.js) fetches
# the modelcontextprotocol/python-sdk documentation through a public,
# no-auth GitMCP HTTP server and writes a one-paragraph summary. We
# exercise the same pipeline three ways so the loop closes — live ->
# recorded -> replayed:
#
#   1) Live run     — real OpenRouter LLM call + real GitMCP HTTP
#                     traffic. Costs API tokens.
#   2) Record run   — same live behavior, plus a recording file capturing
#                     every agent call and its MCP exchange. GitMCP needs
#                     no Authorization header, and orno's per-run redactor
#                     strips the OpenRouter key from the recording.
#   3) Replay run   — serves every call from the recording.
#                     No network, no LLM cost, no OPENROUTER_API_KEY
#                     needed. Output should match phase 2 modulo
#                     timestamps.
#
# Requires: cargo on PATH; OPENROUTER_API_KEY in $REPO_ROOT/.env.secrets
# (only for phases 1 and 2).
#
# Usage: bash examples/mcp-http-demo/record-replay.sh

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"

PIPELINE="examples/mcp-http-demo/pipeline.js"
RECORDING_DIR="target/mcp-http-demo"
RECORDING="$RECORDING_DIR/recording.ndjson"
SECRETS=".env.secrets"

if [[ -t 1 ]]; then
  BOLD=$'\033[1m'; CYAN=$'\033[36m'; RED=$'\033[31m'; RESET=$'\033[0m'
else
  BOLD=''; CYAN=''; RED=''; RESET=''
fi

banner() {
  printf '\n%s%s== %s ==%s\n\n' "$BOLD" "$CYAN" "$1" "$RESET"
}

if [[ ! -f "$SECRETS" ]]; then
  printf '%serror: %s not found.%s Phases 1 and 2 need an OPENROUTER_API_KEY.\n' \
    "$RED" "$SECRETS" "$RESET" >&2
  printf 'Create it with:\n    echo "OPENROUTER_API_KEY=sk-or-..." > %s\n' "$SECRETS" >&2
  exit 1
fi

mkdir -p "$RECORDING_DIR"

banner "Phase 1 / 3 — Live run (real LLM + real MCP)"
echo "Streaming NDJSON events on stdout, tracing JSON on stderr."
echo "Ends with run_finished ok:true and a grounded content_excerpt."
cargo run --quiet -p orno -- run "$PIPELINE" --secrets-file "$SECRETS"

banner "Phase 2 / 3 — Record run (live + recording)"
echo "Same execution, but every agent call is captured to"
echo "$RECORDING so the run can be replayed offline."
# --record refuses to overwrite, so drop the previous recording first.
rm -f "$RECORDING"
cargo run --quiet -p orno -- run "$PIPELINE" \
  --secrets-file "$SECRETS" \
  --record "$RECORDING"
printf '\nRecording written: %s (%s lines, %s bytes)\n' \
  "$RECORDING" \
  "$(wc -l <"$RECORDING" | tr -d ' ')" \
  "$(wc -c <"$RECORDING" | tr -d ' ')"

banner "Phase 3 / 3 — Replay (no LLM, no network)"
echo "No OPENROUTER_API_KEY required here. The recording drives the run"
echo "deterministically; events should match phase 2 modulo timestamps."
cargo run --quiet -p orno -- replay "$RECORDING"

banner "Done"
echo "Recording:          $RECORDING"
echo "Re-run replay only: cargo run -p orno -- replay $RECORDING"
echo "Re-run this script: bash examples/mcp-http-demo/record-replay.sh"
