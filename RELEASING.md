# Releasing

This project releases with one command, `just release`, and follows one rule:

> **The commit that is released is exactly the commit CI tested, and everything
> published is built from it in one workflow run.**

The flow is the one used by [cron-when](https://github.com/nbari/cron-when/blob/main/RELEASING.md),
which documents the reasoning in full. This file covers what is specific to `pg_exporter`:
the whole release is one workflow, [`release.yml`](.github/workflows/release.yml), a few
[local actions](.github/actions) and the `bump` and `release` recipes in the
[`.justfile`](.justfile). No tag is ever pushed by hand.

- [Release contract](#release-contract)
- [Daily release](#daily-release)
- [What a release publishes](#what-a-release-publishes)
- [When something fails](#when-something-fails)
- [How the workflow is built](#how-the-workflow-is-built)
- [Settings](#settings)
- [Verifying a release](#verifying-a-release)

## Release contract

1. **Exact commit.** The release builds the commit `develop` points at, and the guard
   requires a successful `CI OK` on the Test & Build push to `develop` for that SHA.
   `CI OK` covers formatting, Clippy, the
   test suite on every supported PostgreSQL major, both feature builds, both
   architectures, the Linux packages, the container image and the crate. `just release`
   tells the run which commit it means, so a `develop` that moved in the meantime is
   refused, not released.
2. **Tag last.** The `X.Y.Z` tag is created by publishing the GitHub release, after every
   build succeeded. There is never a tag to delete or move.
3. **Versions only go up.** After the first stable tag, the version must be the next patch, minor, or major release.
4. **One compiler.** The guard resolves Rust `stable` to an exact version once; every
   Rust job of the run installs that version, and the release notes record the compiler version and source commit.
5. **One build.** The archives, the packages and the container image all hold the same
   two binaries (x86_64 and aarch64), built once in this run.
6. **Not atomic.** The release publishes to GitHub, crates.io and the container registry.
   Each step is safe to repeat, which is what makes a failure recoverable; see
   [When something fails](#when-something-fails).

## Daily release

Work, including dependency updates, lands on `sandbox`.

1. Commit release notes under `## Unreleased` or `## [Unreleased]` as the first section of the tracked changelog.
2. Run `just bump`, `just bump-minor`, or `just bump-major` from a clean working branch.
   The recipe runs `just test`, then prepares the candidate in a temporary worktree.
   It updates the Cargo version and lockfile, the Grafana dashboard tag and revision,
   and the changelog heading using the UTC date. With no pending notes it adds a
   dependency-update entry. A second `just test` qualifies these files before the
   recipe signs the commit and fast-forwards the original checkout.
3. Push the candidate to `sandbox`. Once its **CI OK** passes, fast-forward `develop`
   to the same SHA. Wait for the **CI OK** on that push.
4. From the tested candidate checkout, run `just release` to follow the release on `develop`. It reuses a successful
   run for that SHA, follows an active one, or retries the failed jobs of an existing run once. It dispatches a new
   run and follows the returned run ID only when there is no applicable run or version tag.
   After success it checks the develop gate again and fast-forwards `main`.

```sh
just bump
candidate=$(git rev-parse HEAD)
git push origin "$candidate:refs/heads/sandbox"
# Wait for sandbox CI OK.
git push origin "$candidate:refs/heads/develop"
# Wait for develop CI OK.
just release
```

The guard and release recipe use the same [CI check](.github/scripts/ci-ok-status.sh).
A completed retry containing only the optional coverage job can use the preceding
attempt's gate.

[The recovery tests](scripts/test-release-develop.sh), run by `just test`, cover how the
recipe reuses, follows, retries, or dispatches a Release run.

## What a release publishes

For version `X.Y.Z`:

- **GitHub release** `X.Y.Z` (this creates the tag), with:
  - `pg_exporter-X.Y.Z-x86_64-unknown-linux-musl.tar.gz` and
    `pg_exporter-X.Y.Z-aarch64-unknown-linux-musl.tar.gz` (static binaries)
  - `pg-exporter-rust-X.Y.Z-1.x86_64.rpm` and `pg-exporter-rust-X.Y.Z-1.aarch64.rpm`
  - `pg-exporter-rust_X.Y.Z-1_amd64.deb` and `pg-exporter-rust_X.Y.Z-1_arm64.deb`
  - `pg_exporter-X.Y.Z.crate`, the package published to crates.io
  - `SHA256SUMS` for all of them, plus a build-provenance attestation for every file
- **crates.io**: `pg_exporter X.Y.Z`
- **Container image** `ghcr.io/nbari/pg_exporter` for `linux/amd64` and `linux/arm64`,
  tagged `X.Y.Z`, and also `X.Y`, `X` and `latest` when this is the highest release of
  that line. The image is pushed before the release as `sha-<commit>` only; the version
  tags are added to that same digest afterwards.

The notes step extracts the matching version section of `CHANGELOG.md` and fails if
the entry is missing, duplicated, or empty. In a checkout without a changelog the
bump updates the Cargo and dashboard files and the release uses commit subjects.

## When something fails

Fix the cause and run `just release` again: it re-runs the failed jobs of the original run once
and waits for that new attempt. Every step is safe to repeat:
finished jobs are not run again, the Rust version stays the one the guard resolved, a
draft release owned by the same run can be replaced after its SHA is checked, an already published release is kept (and
re-checked), a version crates.io already has is not uploaded again but its checksum is
still compared with the crate this run released, and tagging the image again points the
tags at the same digest. (Re-running the whole run, or the guard alone, resolves Rust
again and fails on a version that is already tagged.)

- **Before the tag exists** nothing is released. Run `just release` again, or fix the code on `sandbox`,
  advance `develop` and release that commit. The image is pushed as `sha-<commit>`
  only after both binaries and the crate were built and the image itself was run, so
  what can be left in the registry by a later failure is a tested image that no version
  tag points at.
- **After the tag exists** the release is public, and the crates.io and image-tagging
  jobs can still fail. Transient failures are fixed by running `just release` again. A failure that needs a
  code change is released as the next version; never move the tag.
- **If the local watcher stopped**, rerun `just release` to follow an active
  run or promote a successful one. If a failed run already uploaded a draft or
  published its tag, `just release` retries the failed jobs of that original run:
  its run ID and source SHA identify the draft, and a fresh dispatch cannot take
  ownership of it. For a published version the recipe uses the run recorded in the
  release notes; if it cannot match that run to the same commit, it dispatches
  nothing and points to the run to check on GitHub.
- **The guard refuses** an ineligible version, a mismatched SHA or branch, a missing
  commit from `main` in the candidate’s history, or a develop push whose gate has not passed. Fix the reported
  condition. Rerun transient CI failures on the same commit.
- **crates.io refuses the upload.** Trusted Publishing is probably not configured for
  `release.yml` (see [Settings](#settings)); fix it and run `just release` again.
- **crates.io already holds this version with other bytes.** Three checks, and what is
  public differs at each. The crate job checks before the image is pushed: nothing is
  public. The release job checks again after uploading and verifying its draft. A
  checksum mismatch at that point leaves the draft and the attested
  `sha-<commit>` image in place before publication. The publish job compares after the upload:
  the GitHub release is public. In every case bump the version; in the last one also
  yank the crate, since a crate version cannot be replaced.

## How the workflow is built

```
Release workflow (workflow_dispatch on develop)
 guard          develop only, and at the commit `just release` asked for; the version is
                the next stable patch, minor, or major; main is an ancestor; `CI OK`
                is green in Test & Build on the develop push for this commit;
                Rust `stable` is resolved to an exact version, used by every Rust job
 build          x86_64 and aarch64, each on a native runner: the binary (run once,
                --version must report the crate's version), the .deb (checked for its
                name, version, binary, architecture and relations to `pg-exporter`), the
                .rpm (checked the same way, from its header, with `rpm`) and the archive
 crate          cargo package and a publish dry run; crates.io must not already hold this
                version with other bytes; the .crate is a release file
 image          after build and crate: a multi-platform image made from the two binaries
                (the `prebuilt` stage of the Containerfile), run before it is pushed as
                sha-<commit>, run again from the registry, attested
 release        verify the file set, write SHA256SUMS, attest the files, then upload a
                draft and verify its asset digests. Recheck the crates.io checksum and
                the next allowed version. Publish as Latest, verify the tag at the tested
                SHA, and compare the downloaded release files with the built files
 publish        crates.io (Trusted Publishing, no stored token), then a check that the
                checksum crates.io reports is that of the released .crate
 image-publish  the version tags are added to the image's digest; `X.Y`, `X` and `latest`
                only when this is the highest release of that line
```

Test & Build runs the same local actions on every push, on the same two runners: both
binaries are built and run, the packages and archives are made, the two-platform
`prebuilt` image is built and exported (not pushed), its index is checked and its amd64
image run, and the crate goes through `cargo package` and a publish dry run. A break in
any of them fails `CI OK` on the commit, before a release can start. The tests also run
the release's file-list check itself (`tests/packaging.rs` takes the script of the step
"Check the release files" and runs it on the file names it lists for one version, with
one missing and with one extra). What only a release does is run that check on the real files (after the
image was pushed by its commit SHA) and publish: attest, create the GitHub release,
upload to crates.io and move the image tags.

Every action in the workflows is pinned to a commit. [Dependabot](.github/dependabot.yml)
proposes version updates as pull requests into `sandbox`. Only the tests run on those
pull requests; the full Test & Build, with `CI OK`, runs once the change is on `sandbox`.

Dependabot **security** updates are different: GitHub opens them against the default
branch, `main`, whatever the configuration says. `main` only ever fast-forwards to a
released commit, so such a pull request cannot be merged. Apply the same update on
`sandbox`, release it the normal way, and close the pull request.

## Settings

One-time repository settings the flow relies on.

- **`main`**: protected, requires the `CI OK` check, signed commits and linear history,
  no force pushes or deletions, applies to admins, no required pull request. `just release`
  fast-forwards it from the operator's machine.
- **`develop`**: signed commits and linear history, no force pushes or deletions, no
  required check (it receives the commits CI is about to test; `main` is the gate).
- **A tag ruleset** ("Release tags") that lets `X.Y.Z` tags be created but never moved or
  deleted.
- **Workflow permissions**: the repository default is read-only; each job asks for what
  it needs.
- **crates.io Trusted Publishing** for this repository and the workflow file
  `release.yml`, set on the crate's settings page. Keep that file name stable; it is part
  of the identity that signatures and attestations carry.
- **`release.yml` on `main`.** GitHub only dispatches a workflow whose file exists on the
  default branch (`gh workflow run` otherwise answers `HTTP 404: workflow release.yml not
  found on the default branch`). `just release` keeps `main` current after every release.
  A repository that has never released this way must put the workflow there once, before
  its first `just release`, by fast-forwarding `main` to a commit whose `CI OK` passed:
  `git push origin <sha>:refs/heads/main`.
- **Commit signing**: commits on `sandbox` and `develop` must be signed with a key GitHub
  knows as a signing key, because `main` requires verified signatures.

Releasing needs `just`, `gh` (logged in), `jq`, `cargo set-version` (cargo-edit) and a
signing key.

## Verifying a release

```sh
sha256sum --check --ignore-missing SHA256SUMS
gh attestation verify <file> --repo nbari/pg_exporter --signer-workflow nbari/pg_exporter/.github/workflows/release.yml
gh attestation verify oci://ghcr.io/nbari/pg_exporter:X.Y.Z --repo nbari/pg_exporter --signer-workflow nbari/pg_exporter/.github/workflows/release.yml
```

The release notes also say which Rust version built the files and give the image digest.
The tag is created by GitHub and is not signed; the attestations are what tie a file to
the workflow run that built it.
