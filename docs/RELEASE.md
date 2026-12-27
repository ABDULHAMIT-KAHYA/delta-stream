# DeltaStream release checklist

Current release candidate: `delta-stream 0.33.1`, with
`delta-stream-derive 0.31.0` as its versioned optional dependency.

## 1. Prepare the release

- Confirm the intended version is not already published and that the
  publisher account owns the crate.
- Check root and derive manifests, Cargo.lock, README, CHANGELOG, and docs.
- Confirm package metadata, licensing, and intended package contents.
- Verify the changelog against the previous tag and mark the actual release
  date when finalizing the release commit.
- Keep historical benchmarks and fuzz results attributed to their tested
  versions. Do not label unexecuted checks as passed.
- Confirm that `full` includes all optional transports and codecs; CRDT
  remains opt-in separately.

## 2. Required quality gates

Run from the workspace root:

```powershell
cargo fmt --all -- --check
cargo check --workspace --all-features --locked
cargo check -p delta-stream --no-default-features --locked
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
cargo test -p delta-stream --no-default-features --locked
$env:RUSTDOCFLAGS = "-D warnings"
cargo doc --workspace --all-features --no-deps --locked
Remove-Item Env:RUSTDOCFLAGS
cargo bench --workspace --all-features --no-run --locked
cargo run --release -- --validate-v30
```

Review the ignored fault/recovery tests and fuzz targets and run the
release-appropriate validation before making new claims. Ensure all
required commands and GitHub Actions succeed on the exact release commit.

## 3. Verify packaging

```powershell
cargo info delta-stream-derive@0.31.0
cargo info delta-stream
cargo package --list -p delta-stream-derive
cargo package --list -p delta-stream
```

Inspect the package lists for required source, docs and license files, and
ensure no secrets or local configuration are included. Review Git changes,
commit the intended files, and confirm the worktree is clean.

If the derive crate version is already published and matches the intended
dependency, do not republish it. If the required derive version is absent,
validate and publish it first:

```powershell
cargo publish --dry-run -p delta-stream-derive
cargo publish -p delta-stream-derive
```

Wait until Cargo can resolve the published derive version before continuing.
If an already published derive version differs from the desired source,
choose a new version and update the dependent manifest and lockfile before
release. Never attempt to overwrite a published version.

Validate the main crate:

```powershell
cargo publish --dry-run -p delta-stream
```

Do not bypass packaging checks or use `--allow-dirty` for the release.

## 4. Publish and tag

Push the release commit, verify CI, then publish the validated main crate:

```powershell
git push origin main
cargo publish -p delta-stream
```

Once publication succeeds and the version resolves from crates.io, tag the
exact release commit (for 0.33.1):

```powershell
git tag -a v0.33.1 -m "DeltaStream v0.33.1"
git push origin v0.33.1
```

Create the GitHub release from that tag using the appropriate changelog
section. Verify the tag does not already exist before creating it.

## 5. Post-release verification

- Confirm the expected version on crates.io and inspect its package metadata.
- Confirm docs.rs builds successfully for the published version.
- Verify the GitHub tag and release point to the published source commit.
- Test installation in a separate consumer project using the published crate
  rather than a local path dependency.

A published Cargo version cannot be overwritten; yanking is not a
replacement for validation before publication.
