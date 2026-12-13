# Release procedure

This page is the operator-facing checklist for cutting an orno release. The release surface is a supply-chain root: a bad release ships RCE to every CI consumer of `DoctorMozg/orno@v0`. Manual approval gates exist on purpose — do not script around them.

## Prerequisites

- Local clone is on `master`, fully up to date.
- CI is green on the head commit, including the npm and Python SDK middleware tests.
- `CHANGELOG.md` has the new version block, written to the [changelog format](#changelog-format) below.
- You have push rights to tags on `DoctorMozg/orno`.
- Publishing is switched on for every registry you expect the release to reach. Run `gh variable list`: `PYPI_PUBLISH_ENABLED`, `NPM_PUBLISH_ENABLED` and `CRATES_PUBLISH_ENABLED` must all be `true`, because `publish-pypi`, `publish-npm` and `publish-crates` are skipped without them and the release still looks green. Every npm package the release publishes must already exist with a trusted publisher (see [Publish to npm](#publish-to-npm)), and both crates need a trusted publisher on crates.io (see [Publish to crates.io](#publish-to-cratesio)).

## Cut a release

1. **Fix source first.** No tag goes out unless the commit it points at is independently green. If you spot a regression after tagging, revert the tag — never rewrite history on a published version.
2. **Push the version tag.**
   ```
   git tag v<X.Y.Z>
   git push origin v<X.Y.Z>
   ```
   Pre-release? Use `v<X.Y.Z>-rc.1` (or similar `-` suffix). The release workflow auto-detects pre-releases via `contains(github.ref, '-')`.
   Match the tag to `workspace.package.version` in the root `Cargo.toml`. Use that same version in `Cargo.lock` (run `cargo update --workspace`), `npm/orno/package.json`, its four optional dependencies, and the npm lockfile. Give the top `CHANGELOG.md` heading the release date (`## X.Y.Z - YYYY-MM-DD`); the release and PyPI jobs fail without it, and the heading must match the tag's version without the leading `v`. Prerelease tags such as `vX.Y.Z-rc.1` skip this check. Also bump the pinned version to the new tag in the README (install command, `uses: DoctorMozg/orno@v<X.Y.Z>` examples and prose) and in the `cargo install` and `ORNO_VERSION` examples in `docs/install.md`. The dated heading's section becomes the GitHub release body, so finish it before tagging.
3. **Wait for the draft release.** The `release` workflow creates the GitHub Release as a **draft** first, then runs the `upload-assets` matrix. If any platform build fails, `fail-fast: true` aborts the rest and the draft stays in place for you to triage. **Do not retry by re-tagging** — fix the source, delete the draft, retag.
4. **Verify all assets attached.** On the draft release page, confirm:
   - `orno-v<X.Y.Z>-x86_64-unknown-linux-gnu.tar.gz` (+ `.sha256`)
   - `orno-v<X.Y.Z>-x86_64-unknown-linux-musl.tar.gz` (+ `.sha256`)
   - `orno-v<X.Y.Z>-aarch64-unknown-linux-musl.tar.gz` (+ `.sha256`)
   - `orno-v<X.Y.Z>-aarch64-apple-darwin.tar.gz` (+ `.sha256`)
   - `orno-v<X.Y.Z>-x86_64-pc-windows-msvc.zip` (+ `.sha256`)
   Ten files total. The glibc tarball stays for older `install.sh` pins; npm, PyPI, and the current `install.sh` use the static musl builds. Anything missing means the matrix didn't complete — investigate before continuing.
5. **Approve publication.** The `publish-release` job flips `draft: false` automatically once `upload-assets` reports green. Only a `v2.*` release may become GitHub's **Latest**: 2.x action refs install whatever Latest points at when `version` is omitted, so do not mark a 3.x release Latest by hand either. There's no manual checkbox today, but the draft window is your verification step. If you spot a problem, delete the draft before the un-draft step lands.
6. **Check the registries.** Once the release is live, `publish-npm`, `publish-pypi` and `publish-crates` run on their own, unless the matching `*_PUBLISH_ENABLED` variable is not `true`; then that job is skipped and you publish by hand (see the sections below). Confirm each registry shows the new version.

## Publish to npm

After the GitHub Release goes live, `package-npm` verifies the checksums and packs those same binaries for npm. It installs the SDK and Linux binary package, checks the CLI version, and verifies email redaction in a command result through the SDK. The five tarballs are available in the `npm-tarballs` workflow artifact.

The `publish-npm` job uses npm trusted publishing and runs only when the repository variable `NPM_PUBLISH_ENABLED` is `true`. It needs a trusted publisher on all five packages: owner `DoctorMozg`, repository `orno`, workflow `release.yml`, and the `npm publish` action allowed. [npm trusted publishing](https://docs.npmjs.com/trusted-publishers/)

npm only lets you configure a trusted publisher on a package that already exists. A package that is new in a release, such as `@doctormozg/orno-linux-arm64` in 2.3.0, therefore needs a first manual publish (a `0.0.0-stage` placeholder published with `--tag stage` is enough, so `latest` never points at it) and its trusted publisher before you push the tag. Without that, `publish-npm` fails on the new package after the platform packages ahead of it have already published, and the SDK is not published. Fix the trusted publisher and rerun the job: it skips packages already on npm with identical contents.

To publish by hand instead, when CI publishing is off or for a package's first release, download the verified tarballs from the `npm-tarballs` artifact and publish the four platform packages first, then `@doctormozg/orno`. Use `npm publish ./<tarball> --access public --tag latest` for a stable release and `--tag next` for a prerelease.

The `publish-npm` job publishes the platform packages before the SDK. If a publish fails midway, rerun the failed job. It checks the tarball integrity of versions that are already on npm before continuing.

## Publish to PyPI

The `package-pypi` jobs verify each GitHub Release archive and build a wheel containing that executable and the Python SDK. Each job installs its wheel on the matching platform, checks the CLI version, and verifies email redaction in a command result through a Python callback. Each static Linux musl executable ships as two wheels, tagged `manylinux_2_17_<arch>` and `musllinux_1_2_<arch>`, after `readelf` confirms it has no interpreter and no shared-library dependencies; Alpine also installs and runs the musllinux wheel. A `py3-none-any` wheel without an executable covers other platforms and uses an `orno` found on `PATH`. The Mac wheel uses the executable's deployment target, rounded up if it requires a minor or patch release. The Python package version comes from Cargo, with prereleases normalized to PEP 440. For example, `v2.1.0-rc.1` becomes `2.1.0rc1` on PyPI. [Platform tags](https://packaging.python.org/en/latest/specifications/platform-compatibility-tags/), [Version specifiers](https://packaging.python.org/en/latest/specifications/version-specifiers/)

PyPI publishes through the Trusted Publisher for the project `orno` (owner `DoctorMozg`, repository `orno`, workflow `release.yml`, environment `pypi`) and runs only when the repository variable `PYPI_PUBLISH_ENABLED` is `true`. A new project needs a pending publisher before its first upload. [PyPI pending publishers](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/)

When the tag's `python/pyproject.toml` declares `[tool.hatch.build.targets.sdist]`, the `any` job also builds the source distribution, `orno-<X.Y.Z>.tar.gz`, and runs `twine check --strict` on it along with its wheel. It then builds a wheel from the sdist with `ORNO_WHEEL_PLATFORM` and `ORNO_WHEEL_BINARY` unset, as a user's install would. That build fails if the sdist's `_version.py` is missing, malformed or disagrees with its PKG-INFO, and the job stops before uploading anything unless the resulting wheel is `py3-none-any`, contains `orno/_version.py` and carries the release version. Last, it installs that wheel in a fresh virtual environment and imports it, so a module missing from the sdist also stops the job before uploading. `pip install orno-<X.Y.Z>.tar.gz` builds the binary-less `py3-none-any` wheel, so the sdist works on any platform that has `orno` on `PATH`.

The `any` job records whether it built an sdist in `sdist-state.txt`, as `built` or `unsupported`. The `publish-pypi` job collects the seven wheels, the sdist when there is one, and that file after all five smoke tests pass. It stops unless the file is present and the set is seven wheels and one sdist, or seven wheels alone when the file says `unsupported`, all of one version. It removes the file before uploading. If the upload stops midway, rerun the publish job. It checks the checksums of files already on PyPI before uploading the missing ones. A release with publishing disabled still produces the wheel and sdist artifacts.

To rebuild wheels for a published release after a workflow fix, run the release
workflow from `master` with the existing tag. It uses the source and native
archives from that tag and publishes wheels once they pass the native tests.
The tag needs the musl archives and a dated CHANGELOG heading, so this works
for v2.3.0 and later. Only a tag whose `python/pyproject.toml` declares
`[tool.hatch.build.targets.sdist]` (v3.0.0 and later) gets an sdist. For an
older tag the `any` job logs that it skips the sdist and records `unsupported`
in `sdist-state.txt`, so the rebuild publishes only the missing wheels.

```bash
gh workflow run release.yml --ref master -f tag=v<X.Y.Z>
```

## Publish to crates.io

The `publish-crates` job runs after `publish-release` and only when the repository variable `CRATES_PUBLISH_ENABLED` is `true`. It authenticates with crates.io trusted publishing (`rust-lang/crates-io-auth-action`), which trades the job's OIDC identity for a short-lived token, so no registry secret is stored. Each of `orno-core` and `orno` needs a trusted publisher under its crates.io settings: owner `DoctorMozg`, repository `orno`, workflow `release.yml`, no environment. [crates.io trusted publishing](https://crates.io/docs/trusted-publishing)

The job runs only on a tag push, like `publish-npm`; the `workflow_dispatch` rebuild does not publish crates. Configure the trusted publishers before pushing the tag. The job publishes `orno-core`, then `orno`, and skips a crate whose version is already on crates.io, so rerunning the failed job on the tag's run, for example after fixing a trusted publisher, finishes the publish. A published crate version cannot be replaced, only yanked. Dry-run from the tag before the first CI publish and after dependency changes:

```
git checkout v<X.Y.Z>
cargo publish --workspace --dry-run --locked
```

To publish by hand, for example when the variable is off, run `cargo publish --package orno-core --locked`, then `cargo publish --package orno --locked`, with a token from `credentials.toml` under `CARGO_HOME` or `CARGO_REGISTRY_TOKEN`. Confirm afterwards that `https://crates.io/crates/orno` and `https://crates.io/crates/orno-core` show the new version.

## Move the major tag (`@v0`, `@v1`, …)

The `update-major-tag` job re-points `v<MAJOR>` at the new release, so consumers using `uses: DoctorMozg/orno@v0` follow forward. Without a `version` input, the action installs the release named in the `Cargo.toml` of the ref the caller uses, so `@v<major>` follows this tag. This runs only after `publish-release` and only on stable tags (the `if: !contains(github.ref, '-')` guard skips pre-releases). The job is serialized via a `concurrency:` group on `github.ref` — two overlapping releases cannot race on the force-push.

If you are cutting a **major bump** (`v1.0.0`), be aware: the workflow will create `v1` automatically. Existing consumers pinned to `@v0` keep getting v0.x patches; they need to opt into v1 explicitly.

## Roll back a bad release

If a published version turns out broken or compromised:

1. **Yank the GitHub Release** — flip it back to draft or delete it. This stops `install.sh`'s "latest release" lookup from finding it.
2. **Rewind the major tag** to the previous good release:
   ```
   git tag -f v0 v<previous-good>
   git push -f origin v0
   ```
   This is the single point of truth for `uses: DoctorMozg/orno@v0` consumers — once the major tag moves, new CI runs pick up the rollback automatically.
3. **Do not delete the version tag** (`v<bad>`). Keep the bad tag in git so users referencing it get a clean, identifiable version rather than a confusing 404. Note the rollback in `CHANGELOG.md` under Fixes, naming the advisory id, if the cause was a vulnerability.
4. **Cut a fixed release** on top of master with the next patch number. Roll the major tag forward to it.

## Changelog format

Write each release block as a dry list of changes. No narrative and no first person: an entry names what changed, not who changed it.

- One line per change.
- Group lines under these headings, in this order, and drop the empty ones: `### Features`, `### Improvements`, `### Changes`, `### Fixes` (bugs and problems), `### Breaking changes`.
- Link the PR on every entry. Add the task link only when a task exists.
- A security fix goes under Fixes and names its advisory id (`RUSTSEC-…`, `CVE-…` or `GHSA-…`).

```
## 2.3.0 - 2026-12-07

### Fixes

- `serde_json` 1.0.157 for RUSTSEC-2026-0649. ([#53](https://github.com/DoctorMozg/orno/pull/53))

### Breaking changes

- A call to a tool missing from `allowed_tools` fails with `tool_denied` instead of `executor_error`. ([#53](https://github.com/DoctorMozg/orno/pull/53))
```

Releases before 2.3.0 keep their older headings (`### Added`, `### Changed`, `### Security`). The release workflow checks only the dated `## X.Y.Z - YYYY-MM-DD` heading.

## Why so manual?

Three load-bearing constraints:

- **Major-tag mutation is irreversible-feeling.** Every consumer follows it. A bad force-push affects everyone using `@v<major>` worldwide on their next CI run.
- **Releases ship trust roots.** `install.sh` runs as `bash` on every consumer's runner. The release artifact and its sha256 sidecar are the only things between an attacker and shell on every CI machine that pulls orno.
- **The draft window is a tripwire.** If something automated misbehaves — wrong target, missing checksum, partial matrix — the draft state means nobody downstream ever sees it. Removing the draft step would remove the only stage where a human can intervene cheaply.
