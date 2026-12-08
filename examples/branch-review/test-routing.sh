#!/usr/bin/env bash
set -euo pipefail

# Check Orno's resolved plans with jq.
orno_bin=${1:-orno}
pipeline_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT

plan() {
  PR_REPO="$pipeline_dir" PR_BASE_SHA=HEAD PR_BODY_FILE=/dev/null \
    REVIEW_MODE="$1" ANTHROPIC_REVIEW_MAX_COST_USD="${2:-5}" \
    "$orno_bin" plan "$pipeline_dir/pipeline.js"
}

plan openrouter 12 | jq -e '
  (.agents | length) == (6 + 3 * 3 + 3) and
  .budget.max_cost_usd == 5 and
  all(.agents[]; .provider == "openrouter" and (.middleware | has("prompt_cache") | not))
' > /dev/null

# Six lenses, three blind roles across three families, and three design agents.
plan mixed | jq -e '
  (.agents | length) == (6 + 3 * 3 + 3) and
  .budget.max_cost_usd == 5 and
  all(.agents | to_entries[]; if (.key | startswith("blind_"))
    then .value.provider == "openrouter" and (.value.middleware | has("prompt_cache") | not)
    else .value.provider == "anthropic" and .value.middleware.prompt_cache == {} end) and
  all(.agents | to_entries[] | select(.key | startswith("lens_") or . == "answerer");
    .value.effort == "NONE")
' > /dev/null

# Claude-only mode covers each blind role with one session.
plan anthropic 12 | jq -e '
  (.agents | length) == (6 + 3 + 3) and all(.agents[]; .provider == "anthropic") and
  (.agents | keys | map(select(startswith("blind_")))) ==
    ["blind_ops_sonnet", "blind_production_sonnet", "blind_security_sonnet"] and
  all(.agents | to_entries[] | select(.key | startswith("blind_"));
    (.value.middleware | has("prompt_cache") | not)) and
  .budget.max_cost_usd == 12 and
  .budget.max_agent_calls == (.agents | length)
' > /dev/null

reject_plan() {
  if plan "$@" > "$tmp/invalid.stdout" 2> "$tmp/invalid.stderr"; then
    echo "Invalid review plan unexpectedly accepted" >&2
    exit 1
  fi
  grep -Fq 'pipeline plan() failed' "$tmp/invalid.stderr"
}

reject_plan unexpected
reject_plan constructor
reject_plan anthropic 0
reject_plan anthropic Infinity
