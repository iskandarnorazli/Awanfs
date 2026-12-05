# Data-directory fixtures (#653)

`server/tests/upgrade_compat_test.rs` loads each `format-<n>/data/` with today's server. It checks
every object in `format-<n>/expected.json` (bytes, size, ETag, version, SSE, metadata), writes a
new object, restarts, checks again, and checks that the old volumes kept their bytes and their
format field. That is decision 20: read older formats as they are, nothing upgraded in place.
It also patches the newest fixture's superblocks to `FORMAT_VERSION + 1` and checks that the
server refuses the directory and changes nothing in it.

Made by the generator, run by hand on Linux:

```sh
cargo test --locked --manifest-path server/Cargo.toml --test upgrade_fixtures -- --ignored --nocapture
```

| Fixture | How it was made |
|---|---|
| `format-3/` | Written by the server through its S3 API: two buckets, small, 300 KB, empty, metadata, SSE-S3 and multipart objects, bucket tagging, a versioned bucket with two versions and a delete marker. `master.key` is the SSE-S3 test key (32 bytes of 0x17, hex). |
| `format-2/` | Built byte by byte from `FORMAT.md`, because the server writes only the current format. A volume with three plain needles and 2 in the superblock's version field. A format 2 needle without compressed or versioned flags is the format 1 layout. |
| `format-1/` | Built the same way, with 0 in the version field, as volumes were written before #50 (read as format 1). |

A pull request that raises `FORMAT_VERSION` commits the previous format's fixture in the same
pull request: run the generator before the change, and keep its `format-<n>/` directory
(`every_format_up_to_the_current_one_has_a_fixture` fails without it).
