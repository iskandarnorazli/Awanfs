# Contributing

Thanks for your interest. The plan of record is the issue milestones and `ROADMAP_AND_DEPENDENCIES.md`; decisions are in `ARCHITECTURE.md`. Open an issue before a large change.

Agents (and anyone working from the issue queue) also follow [`AGENTS.md`](AGENTS.md).

## Rules every change follows

- **A test that fails before the change.** Write the test first. Then turn the fix off and show the test fail again (the negative control), and say so in the commit message.
- **No wall-clock thresholds in tests.** Count work with `S3ServiceState::work` or check behaviour.
- **Never weaken, skip or delete a test** to get green.
- **Windows and Linux.** CI runs both; a red job on either is a regression.
- **On-disk format** changes follow `FORMAT.md`: a newer format is refused, older ones are read as they are.
- **Raising `FORMAT_VERSION`** commits the previous format's data-directory fixture in the same PR (`tests/fixtures/data-dirs/README.md`, #653).
- **Evidence in the commit message:** the tests added, the commands run and their results.
- **A `CHANGELOG.md` line** under `[Unreleased]`, naming the issue (`(#123)`), for any change a user can see (`server/src/`, `server/Cargo.toml`, `Dockerfile`, `deploy/`, a flag in `features.toml`), or the `no-changelog` label for tests, refactors and CI-only work. Checked on the PR by `scripts/check_changelog.py` (#650).

## Building and testing

You need Rust (stable) and, for the end-to-end checks, Python 3 and the aws CLI.

```
cargo build --release --manifest-path server/Cargo.toml      # the server: server/target/release/awanfs
cargo test --locked --no-fail-fast --manifest-path server/Cargo.toml
python3 scripts/features.py check                            # the feature and settings registry
bash scripts/verify_drive.sh                                 # drives a fresh server with the aws CLI
```

Open a pull request against `main` with the template filled in. CI runs the same commands on
Linux and Windows, plus the ceph s3-tests suite when server code changes.

## Reporting

Bugs and feature requests go through the issue forms; questions and ideas go to
[Discussions](https://github.com/iskandarnorazli/Awanfs/discussions); security problems go to
`SECURITY.md`, privately.

A change to PUT, DELETE, CopyObject, multipart completion, `write_needle` or recovery also runs the object-version checks described in `verification/`.

## License

By contributing, you agree that your contributions are licensed under the Apache License, Version 2.0 (`LICENSE`).
