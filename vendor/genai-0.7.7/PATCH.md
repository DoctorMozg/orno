# Genai 0.7.7 workspace patch

Source is the published crates.io archive `genai-0.7.7.crate` from the local
Cargo registry cache. The archive SHA-256 recorded in Orno's original lockfile is
`c0a2a54dbcfb826da78eaf41d7d741108bac31a685755cc1d849b6d89cc40c70`.
The archive records upstream revision `30334a2a173d53707563d903c42177adc84b1bde`
in `.cargo_vcs_info.json`. Upstream licenses are in `LICENSE-APACHE` and
`LICENSE-MIT`.

The library source comes from the archive, with changes in five source files.

- `src/adapter/adapters/anthropic/adapter_shared.rs` checks the prompt/cache
  aggregate and the prompt plus output total.
- `src/adapter/adapters/ollama/adapter_shared.rs` checks the prompt plus output
  total and updates its existing unit tests for the fallible helper.
- `src/adapter/adapters/ollama/adapter_impl.rs` propagates the helper error from
  the synchronous chat and embedding parsers.
- `src/error.rs` defines the typed overflow error with the adapter and
  aggregate names.
- `src/client/client_impl.rs` returns that error directly from the chat entry
  point to keep captured bodies and request payloads out of the error.

The synchronous callers that already delegate to these parsers inherit the
checks. The published manifest retains the version, features, library target,
runtime dependencies, and dependencies for in-source tests. The archive's
examples, integration tests, development tools, standalone lockfile, and
readme are omitted along with their manifest entries. The two files under
`tests/data` are compile-time inputs to in-source tests.

From the Orno workspace root, point `archive` at the cached crate and run the
following to regenerate the source diff. The final command exits with status
1 when it prints the expected changes.

```sh
(
  set -eu
  printf '%s  %s\n' \
    c0a2a54dbcfb826da78eaf41d7d741108bac31a685755cc1d849b6d89cc40c70 \
    "$archive" | sha256sum --check
  upstream=$(mktemp -d)
  tar -xf "$archive" -C "$upstream"
  diff -ru "$upstream/genai-0.7.7/src" vendor/genai-0.7.7/src
)
```

Orno's root `[patch.crates-io]` and lockfile apply the repair to builds
from this workspace. Downstream Cargo workspaces resolve Genai with their own
root manifests and locks. The vendored package is excluded from workspace
tests and lints. If a future SDK upgrade contains an equivalent fix, remove
the patch and regenerate the lockfile.
