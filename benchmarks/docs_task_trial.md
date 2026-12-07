# Documentation Task Trial

A structured usability check of AwanFS's published documentation (`README.md` and `docs/`).

## Purpose and proxy premise

An agent session reading only the published docs acts as a proxy for a human reader. A human operator installing, configuring, operating, or debugging AwanFS from the docs should not need to read `server/src/`, `features.toml`, or internal design docs to complete common tasks. Measuring a fresh reader session against a fixed task list surfaces missing commands, dead ends, broken cross-references, and undocumented defaults before and after documentation changes.

## Rules

1. **Fresh context:** Each trial runs in a brand-new read-only agent session with no prior conversation memory of AwanFS.
2. **Strict file allowlist:** The session may read only `README.md` and `docs/**/*.md` (plus `docs/admin-openapi.yaml` when linked or present under `docs/`).
3. **Zero code or binary access:** The session has zero access to `server/`, `scripts/`, `features.toml`, `ARCHITECTURE.md`, `FORMAT.md`, `STATE_MACHINES.md`, `VERIFICATION.md`, `measurements/`, `benchmarks/`, `deploy/`, or compiled `awanfs`/`cargo` binaries (`--help` output, source code, or tests).
4. **Before/after comparison:** Every documentation overhaul records a baseline measurement before edits (`measurements/YYYY-MM-DD-docs-task-trial-before.md`) and a matching after measurement (`measurements/YYYY-MM-DD-docs-task-trial-after.md`) on the same 10 tasks and grading rules.

## The 10 tasks

| # | Task | What counts as `done` |
|---:|---|---|
| 1 | Start a server | Clear build/install path and runnable startup command with credentials, port, and data directory. |
| 2 | Store and fetch an object | Complete end-to-end commands (create input file or payload, create bucket, PUT object, GET object). |
| 3 | Enable TLS | End-to-end TLS setup: certificate/key flags and env vars, key format/permissions, and HTTPS client verification. |
| 4 | Enable SSE-S3 | End-to-end SSE-S3 setup: master key generation, file permissions, server flag/env var, and bucket default encryption or `PutObject` encryption command. |
| 5 | Set a lifecycle rule | Standalone runnable command and complete valid lifecycle configuration payload (for example JSON/XML with expiration or incomplete multipart abort). |
| 6 | Run as a service | Complete runnable service setup and management commands for the target platform (Linux `systemd` unit/env setup and `systemctl` commands; Windows SCM install/start/status/stop). |
| 7 | Back up | Concrete runnable backup commands for a live server data directory plus configuration and key files. |
| 8 | Restore | Concrete runnable restore commands, permission/ACL restoration, config/key restore, and post-restore verification. |
| 9 | Upgrade | Concrete upgrade steps across supported install methods (binary self-update, packages, containers, source) plus on-disk format compatibility and rollback rules. |
| 10 | Find why a PUT is refused | Clear troubleshooting workflow mapping HTTP status codes, S3 XML error codes, `x-amz-request-id` log correlation, and `/_awanfs/metrics` or health checks to root causes. |

## Grading and per-task fields recorded

Each task is graded as:

- `done`: Every command, flag, payload, and prerequisite needed to complete the task end to end is present and consistent in the docs.
- `partial`: Core flags or partial examples exist, but required steps, payloads, platform instructions, or error-resolution details are missing, scattered, or inconsistent.
- `not done`: The docs do not explain how to perform the task.

Every trial report records the repository commit, summary tally (`done` / `partial` / `not done`), and a results table with these per-task fields:

- `#`: Task number (`1` to `10`).
- `Task`: Short task name.
- `Result`: `done`, `partial`, or `not done`.
- `Commands / flags found in docs`: Exact CLI commands, flags, env vars, endpoints, or SDK calls found during the read-only pass.
- `Errors / gaps hit before success`: Missing steps, undocumented defaults, inconsistencies, or dead ends encountered.
- `Pages read`: Exact paths under `README.md` and `docs/` consulted for that task.
