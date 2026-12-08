#!/usr/bin/env bash
set -euo pipefail

# Check Orno's resolved plans with jq. Copy the example so mode changes stay local to the test.
orno_bin=${1:-orno}
pipeline_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
cp -R "$pipeline_dir/." "$tmp/"

plan() {
  PR_REPO="$pipeline_dir" PR_BASE_SHA=HEAD PR_BODY_FILE=/dev/null \
    "$orno_bin" plan "$tmp/pipeline.js"
}

printf 'openrouter\n' > "$tmp/review-mode.txt"
plan | jq -e '
  (.agents | length) == (6 + 3 * 3 + 3) and
  all(.agents[]; .provider == "openrouter" and (.middleware | has("prompt_cache") | not))
' > /dev/null

# Six lenses, three blind roles across three families, and three design agents.
printf 'mixed\n' > "$tmp/review-mode.txt"
plan | jq -e '
  (.agents | length) == (6 + 3 * 3 + 3) and
  all(.agents | to_entries[]; if (.key | startswith("blind_"))
    then .value.provider == "openrouter" else .value.provider == "anthropic" end) and
  all(.agents | to_entries[]; if (.key | startswith("lens_") or . == "questioner" or . == "answerer")
    then .value.middleware.prompt_cache == {} else (.value.middleware | has("prompt_cache") | not) end)
' > /dev/null

# Claude-only mode covers each blind role with one session.
printf 'anthropic\n' > "$tmp/review-mode.txt"
plan | jq -e '
  (.agents | length) == (6 + 3 + 3) and all(.agents[]; .provider == "anthropic") and
  (.agents | keys | map(select(startswith("blind_")))) ==
    ["blind_ops_sonnet", "blind_production_sonnet", "blind_security_sonnet"] and
  .budget.max_agent_calls == (.agents | length)
' > /dev/null

printf 'unexpected\n' > "$tmp/review-mode.txt"
if plan > "$tmp/invalid.stdout" 2> "$tmp/invalid.stderr"; then
  echo "Invalid review mode unexpectedly accepted" >&2
  exit 1
fi
grep -Fq 'pipeline module load failed' "$tmp/invalid.stderr"
