#!/usr/bin/env bash
set -euo pipefail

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
  (.agents | length) == 18 and all(.agents[]; .provider == "openrouter")
' > /dev/null

printf 'mixed\n' > "$tmp/review-mode.txt"
plan | jq -e '
  (.agents | length) == 18 and
  all(.agents | to_entries[]; if (.key | startswith("blind_"))
    then .value.provider == "openrouter" else .value.provider == "anthropic" end) and
  .middleware.defaults.prompt_cache == {}
' > /dev/null

printf 'anthropic\n' > "$tmp/review-mode.txt"
plan | jq -e '
  (.agents | length) == 12 and all(.agents[]; .provider == "anthropic") and
  (.agents | keys | map(select(startswith("blind_")))) ==
    ["blind_ops_sonnet", "blind_production_sonnet", "blind_security_sonnet"] and
  .budget.max_agent_calls == 12
' > /dev/null

printf 'unexpected\n' > "$tmp/review-mode.txt"
if plan > "$tmp/invalid.stdout" 2> "$tmp/invalid.stderr"; then
  echo "Invalid review mode unexpectedly accepted" >&2
  exit 1
fi
grep -Fq 'pipeline plan() failed' "$tmp/invalid.stderr"
