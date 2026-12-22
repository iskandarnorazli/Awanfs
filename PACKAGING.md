# Packaging AwanFS

For distribution packagers (Alpine, Arch, Debian, Nix, FreeBSD and others). Each release has a
source tarball, `awanfs-<version>-src.tar.gz`, with its `.sha256`, next to the binaries. Every
Rust dependency is vendored in it (`server/vendor`, with `.cargo/config.toml` pointing at it),
so it builds with no network. The release workflow checks that before publishing: the `source`
job in [`.github/workflows/release.yml`](.github/workflows/release.yml) builds the tarball in a
container started with `--network none` (#671).

## Build

```sh
tar -xzf awanfs-<version>-src.tar.gz
cd awanfs-<version>-src
AWANFS_GIT_COMMIT=$(cat COMMIT) cargo build --locked --offline --release --manifest-path server/Cargo.toml
./server/target/release/awanfs --version
```

- The tarball holds no `.git`, so the commit comes from `COMMIT`. Without `AWANFS_GIT_COMMIT`,
  `awanfs --version` names the commit `unknown` and the rest of the line is unchanged.
- The build needs a Rust toolchain (stable) and a C compiler. `ring` and `zstd-sys` compile C
  and assembly. Nothing else is linked at build time.
- The result is one binary, `server/target/release/awanfs`. Install it as `/usr/bin/awanfs` or
  `/usr/local/bin/awanfs`.

## Test

```sh
cargo test --locked --offline --no-fail-fast --manifest-path server/Cargo.toml
```

The tests start servers on `127.0.0.1` ports and write under the system temporary directory.
They need no network beyond loopback.

## At run time

- **Libraries:** the C library only (glibc builds). The musl release binaries are static.
- **Credentials:** the server refuses to start without them. Set `AWANFS_ACCESS_KEY` and
  `AWANFS_SECRET_KEY`, give users in a config file (`--config`; see
  [`deploy/awanfs.example.toml`](deploy/awanfs.example.toml)), or pass `--allow-anonymous`.
- **Defaults:** port 9000 on `127.0.0.1`. With no `--data-dir`, data is kept in memory only.
  The systemd unit uses `/var/lib/awanfs`.
- **Settings:** each flag and environment variable is listed with its default in
  [`docs/configuration.md`](docs/configuration.md) and in `features.toml` (`[[setting]]`).

## systemd

[`deploy/systemd/awanfs.service`](deploy/systemd/awanfs.service):
- runs `/usr/local/bin/awanfs --port 9000 --data-dir /var/lib/awanfs` as `User=awanfs` / `Group=awanfs`
  with `StateDirectory=awanfs` (`0700`);
- reads the keys from `/etc/awanfs/awanfs.env` (mode 0600);
- stops with `SIGTERM`: requests in flight finish, every volume is synced, exit 0.

A package that installs the binary as `/usr/bin/awanfs` changes `ExecStart` to match.
