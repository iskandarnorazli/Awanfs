Command: `gh workflow run bench-dx.yml --ref issue/735-dx-quickstart (run 47694190287)`

# DX Measurement Before/After Delta: Verbatim 4-Command Quickstart (#735)

## Environment
- linux: Linux-7.0.0-1020-azure-x86_64-with-glibc2.43 (x86_64)
- windows: Windows-2025Server-10.0.26100-SP0 (AMD64)

## Before/After Delta (vs `measurements/2026-12-06-dx-first-object.md`, run `47654407569`)

| Platform | Store | Install Path | Commands (Before -> After) | Copied From Docs (Before -> After) | Errors (Before -> After) | Median TTFO (s) (Before -> After) | P95 TTFO (s) (Before -> After) | H3 Verdict (Before -> After) |
|---|---|---|---|---|---|---|---|---|
| linux | AwanFS | release-binary | 5 -> 4 | yes -> yes | 0 -> 0 | 1.705 -> 1.933 | 2.066 -> 2.728 | - |
| windows | AwanFS | release-binary | 9 -> 4 | no -> yes | 0 -> 0 | 2.906 -> 3.234 | 4.844 -> 4.032 | REJECTED -> ACCEPTED |
| linux | AwanFS | container | 6 -> 6 | yes -> yes | 0 -> 0 | 1.805 -> 2.131 | 2.475 -> 3.062 | - |
| linux | AwanFS | install-script | 5 -> 5 | no -> no | 0 -> 0 | 1.760 -> 1.941 | 1.774 -> 2.169 | - |
| windows | AwanFS | install-script | 5 -> 5 | no -> no | 0 -> 0 | 3.625 -> 3.719 | 3.968 -> 4.015 | - |

Note: `install-script` stays at 5 commands with `copied_from_docs=no` because no GitHub release is published yet (`AWANFS_INSTALL_BASE_URL` points to a local `FakeReleaseServer`). Windows `AwanFS / container` remains `not measured: Docker daemon OSType='windows' (Linux container runtime required)`.

## Results (run `47694190287`)

| Platform | Store | Install Path | Runs | Median TTFO (s) | P95 TTFO (s) | Commands | Errors Before Success | Download Bytes | Copied From Docs | Status / Notes |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---|
| linux | AwanFS | release-binary | 5 | 1.933 | 2.728 | 4 | 0 | 0 | yes | No GitHub release published yet; staged local release binary (13047608 bytes) |
| linux | AwanFS | container | 5 | 2.131 | 3.062 | 6 | 0 | 14068643 | yes | Local docker build -t awanfs . once; 5 clean container-run TTFO iterations |
| linux | AwanFS | install-script | 5 | 1.941 | 2.169 | 5 | 0 | 12700595 | no | Served via local FakeReleaseServer + AWANFS_INSTALL_BASE_URL (#668) because no GitHub release is published yet |
| linux | AwanFS | package | 0 | - | - | - | - | - | n/a | not measured: no GitHub release published yet (and README.md package quickstart uses interactive sudoedit + systemd) |
| linux | Garage | release-binary | 5 | 1.986 | 2.199 | 10 | 0 | 69426824 | no | Garage v2.5.0 |
| linux | Garage | container | 5 | 2.163 | 3.327 | 10 | 0 | 27669457 | yes | Image dxflrs/garage:v2.5.0 |
| linux | Garage | install-script | 0 | - | - | - | - | - | n/a | not measured: Garage docs provide no install script (manual binary download only) |
| linux | Garage | package | 0 | - | - | - | - | - | n/a | not measured: Garage official quick start has no .deb/.rpm package |
| linux | RustFS | release-binary | 5 | 1.875 | 1.954 | 4 | 0 | 122476523 | yes | RustFS 1.0.5 |
| linux | RustFS | container | 5 | 2.263 | 5.351 | 4 | 0 | 134848685 | yes | Image rustfs/rustfs:1.0.5 |
| linux | RustFS | install-script | 0 | - | - | - | - | - | n/a | not measured: RustFS install_rustfs.sh quick start configures systemd and requires manual sudo nano /etc/default/rustfs edit |
| linux | RustFS | package | 0 | - | - | - | - | - | n/a | not measured: RustFS .deb quick start requires systemd and manual sudo nano /etc/default/rustfs edit |
| linux | SeaweedFS | release-binary | 5 | 6.172 | 6.191 | 3 | 0 | 48705323 | yes | SeaweedFS 4.54 (`weed mini` pre-creates S3_BUCKET) |
| linux | SeaweedFS | container | 5 | 6.444 | 10.928 | 3 | 0 | 282730192 | yes | Image chrislusf/seaweedfs:4.54 |
| linux | SeaweedFS | install-script | 5 | 6.463 | 7.217 | 4 | 0 | 157036704 | no | SeaweedFS 4.54 install.sh with --dir isolation (installed binary bytes reported) |
| linux | SeaweedFS | package | 0 | - | - | - | - | - | n/a | not measured: SeaweedFS provides no official .deb/.rpm package |
| windows | AwanFS | release-binary | 5 | 3.234 | 4.032 | 4 | 0 | 0 | yes | No GitHub release published yet; staged local release binary (10889216 bytes) |
| windows | AwanFS | container | 0 | - | - | - | - | - | n/a | not measured: Docker daemon OSType='windows' (Linux container runtime required) |
| windows | AwanFS | install-script | 5 | 3.719 | 4.015 | 5 | 0 | 10889317 | no | Served via local FakeReleaseServer + AWANFS_INSTALL_BASE_URL (#668) because no GitHub release is published yet |
| windows | AwanFS | package | 0 | - | - | - | - | - | n/a | not measured: AwanFS .deb/.rpm packages are Linux-only |
| windows | Garage | release-binary | 0 | - | - | - | - | - | n/a | not measured: Garage upstream publishes Linux static binaries only (no Windows release binary) |
| windows | Garage | container | 0 | - | - | - | - | - | n/a | not measured: Docker daemon OSType='windows' (Linux container runtime required) |
| windows | Garage | install-script | 0 | - | - | - | - | - | n/a | not measured: Garage docs provide no install script (manual binary download only) |
| windows | Garage | package | 0 | - | - | - | - | - | n/a | not measured: Garage official quick start has no .deb/.rpm package |
| windows | RustFS | release-binary | 5 | 3.000 | 3.047 | 4 | 0 | 117223006 | yes | RustFS 1.0.5 (RustFS docs: Windows is for development/evaluation only, not production) |
| windows | RustFS | container | 0 | - | - | - | - | - | n/a | not measured: Docker daemon OSType='windows' (Linux container runtime required) |
| windows | RustFS | install-script | 0 | - | - | - | - | - | n/a | not measured: RustFS has no Windows install script (GUI launcher or manual zip download) |
| windows | RustFS | package | 0 | - | - | - | - | - | n/a | not measured: RustFS .deb/.rpm packages are Linux-only |
| windows | SeaweedFS | release-binary | 5 | 6.235 | 6.281 | 3 | 0 | 49661289 | yes | SeaweedFS 4.54 (`weed mini` pre-creates S3_BUCKET) |
| windows | SeaweedFS | container | 0 | - | - | - | - | - | n/a | not measured: Docker daemon OSType='windows' (Linux container runtime required) |
| windows | SeaweedFS | install-script | 0 | - | - | - | - | - | n/a | not measured: SeaweedFS install.sh is Linux/macOS bash-only (no Windows install script) |
| windows | SeaweedFS | package | 0 | - | - | - | - | - | n/a | not measured: SeaweedFS provides no official .deb/.rpm package |

## Hypothesis Verdicts

- **H1: REJECTED** - AwanFS's release binary path reaches the first object in fewer commands than any baseline's binary path (one binary, no config file).
  - Evidence: linux: RustFS took 4 commands vs AwanFS 4; linux: SeaweedFS took 3 commands vs AwanFS 4; windows: RustFS took 4 commands vs AwanFS 4; windows: SeaweedFS took 3 commands vs AwanFS 4
- **H2: REJECTED** - AwanFS's container path has zero errors before success on both platforms.
  - Evidence: linux: errors_before_success=0; windows: not measured: Docker daemon OSType='windows' (Linux container runtime required)
- **H3: ACCEPTED** - AwanFS's Windows binary path works with the docs' commands unchanged (no baseline documents Windows for production).
  - Evidence: windows AwanFS release-binary measured with copied_from_docs=yes, errors_before_success=0 (median 3.234s)

## Docs Diffs (`copied_from_docs=no`)

### linux / AwanFS / install-script
```diff
--- docs
+++ executed
@@ -1,4 +1,4 @@
-curl -fsSL https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.sh | sh
+AWANFS_INSTALL_BASE_URL=http://127.0.0.1:<port> sh install.sh --prefix <tmp>
 AWANFS_ACCESS_KEY=mykey AWANFS_SECRET_KEY=change-me-to-a-long-secret awanfs --port 9000 --data-dir ./awanfs-data
 aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt
 aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt
```
### linux / Garage / release-binary
```diff
--- docs
+++ executed
@@ -1,10 +1,10 @@
-cat > /etc/garage.toml <<EOF ...
-garage server
-garage status
-garage layout assign -z dc1 -c 1G <node_id>
-garage layout apply --version 1
-garage bucket create my-first-bucket
-garage key create my-app-key
-garage bucket allow my-first-bucket --read --write --key my-app-key
+cat > garage.toml <<EOF ...
+garage -c garage.toml server
+garage -c garage.toml status
+garage -c garage.toml layout assign -z dc1 -c 1G <node_id>
+garage -c garage.toml layout apply --version 1
+garage -c garage.toml bucket create my-first-bucket
+garage -c garage.toml key create my-app-key
+garage -c garage.toml bucket allow my-first-bucket --read --write --key my-app-key
 aws --endpoint-url http://localhost:3900 s3 cp hello.txt s3://my-first-bucket/hello.txt
 aws --endpoint-url http://localhost:3900 s3 cp s3://my-first-bucket/hello.txt hello.out
```
### linux / SeaweedFS / install-script
```diff
--- docs
+++ executed
@@ -1,4 +1,4 @@
-curl -fsSL https://raw.githubusercontent.com/seaweedfs/seaweedfs/master/install.sh | bash
+curl -fsSL https://raw.githubusercontent.com/seaweedfs/seaweedfs/master/install.sh | bash -s -- --dir <tmp> --version 4.54
 AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=secret S3_BUCKET=quickstart-bkt weed mini -dir=./data
 aws --endpoint-url http://localhost:8333 s3 cp hello.txt s3://quickstart-bkt/hello.txt
 aws --endpoint-url http://localhost:8333 s3 cp s3://quickstart-bkt/hello.txt hello.out
```
### windows / AwanFS / install-script
```diff
--- docs
+++ executed
@@ -1,4 +1,4 @@
-irm https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.ps1 | iex
+AWANFS_INSTALL_BASE_URL=http://127.0.0.1:<port> powershell -NoProfile -ExecutionPolicy Bypass -File install.ps1
 $env:AWANFS_ACCESS_KEY='mykey'; $env:AWANFS_SECRET_KEY='change-me-to-a-long-secret'; awanfs --port 9000 --data-dir .\awanfs-data
 aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt
 aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt
```

## Documented Quick-Start Sources

- **AwanFS (release-binary)**: https://github.com/iskandarnorazli/Awanfs/blob/main/docs/quickstart.md (accessed 2026-12-06)
- **AwanFS (container)**: https://github.com/iskandarnorazli/Awanfs/blob/main/docs/operations.md (accessed 2026-12-06)
- **AwanFS (install-script)**: https://github.com/iskandarnorazli/Awanfs/blob/main/README.md (accessed 2026-12-06)
- **AwanFS (package)**: https://github.com/iskandarnorazli/Awanfs/blob/main/README.md (accessed 2026-12-06)
- **Garage (release-binary)**: https://garagehq.deuxfleurs.fr/documentation/quick-start/ (accessed 2026-12-06)
- **Garage (container)**: https://garagehq.deuxfleurs.fr/documentation/quick-start/ (accessed 2026-12-06)
- **Garage (install-script)**: https://garagehq.deuxfleurs.fr/documentation/quick-start/ (accessed 2026-12-06)
- **Garage (package)**: https://garagehq.deuxfleurs.fr/documentation/quick-start/ (accessed 2026-12-06)
- **RustFS (release-binary)**: https://docs.rustfs.com/installation/linux/quick-start/ (accessed 2026-12-06)
- **RustFS (container)**: https://docs.rustfs.com/installation/docker/ (accessed 2026-12-06)
- **RustFS (install-script)**: https://docs.rustfs.com/installation/linux/quick-start/ (accessed 2026-12-06)
- **RustFS (package)**: https://docs.rustfs.com/installation/linux/quick-start/ (accessed 2026-12-06)
- **SeaweedFS (release-binary)**: https://github.com/seaweedfs/seaweedfs#quick-start (accessed 2026-12-06)
- **SeaweedFS (container)**: https://github.com/seaweedfs/seaweedfs#quick-start (accessed 2026-12-06)
- **SeaweedFS (install-script)**: https://github.com/seaweedfs/seaweedfs#quick-start (accessed 2026-12-06)
- **SeaweedFS (package)**: https://github.com/seaweedfs/seaweedfs#quick-start (accessed 2026-12-06)
- **RustFS (release-binary)**: https://docs.rustfs.com/installation/windows/ (accessed 2026-12-06)
- **RustFS (install-script)**: https://docs.rustfs.com/installation/windows/ (accessed 2026-12-06)
- **RustFS (package)**: https://docs.rustfs.com/installation/windows/ (accessed 2026-12-06)
