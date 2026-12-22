# AwanFS S3 server (#49, #630). Build: docker build -t awanfs .
# Run: docker run --read-only --cap-drop=ALL --security-opt no-new-privileges --pids-limit 256 \
#        -p 9000:9000 -v awanfs-data:/data -e AWANFS_ACCESS_KEY=... -e AWANFS_SECRET_KEY=... awanfs
# The container listens on 0.0.0.0 inside its network namespace; publish the port to choose
# who can reach it. For HTTPS, mount a certificate and set AWANFS_TLS_CERT and AWANFS_TLS_KEY.

FROM rust:1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS build
WORKDIR /src
COPY server/Cargo.toml server/Cargo.lock ./server/
COPY server/src ./server/src
# The settings registry `awanfs init-config` lists (#659, #788).
COPY server/features.toml ./server/
# The commit `awanfs --version` names (#649); docker.yml passes github.sha.
ARG AWANFS_GIT_COMMIT=unknown
ENV AWANFS_GIT_COMMIT=${AWANFS_GIT_COMMIT}
RUN cargo build --locked --release --bin awanfs --manifest-path server/Cargo.toml \
 && mkdir -p /rootfs/data && chown 10001:10001 /rootfs/data

FROM gcr.io/distroless/cc-debian12@sha256:e5d81ddde149641e2a9ba55be4545bc125c67de07508b03ba4c22e6eb0ded5aa
COPY --from=build /rootfs /
COPY --from=build /src/server/target/release/awanfs /usr/local/bin/awanfs
USER 10001:10001
VOLUME ["/data"]
EXPOSE 9000
ENV AWANFS_LISTEN=0.0.0.0
# SIGTERM (docker stop) runs the graceful shutdown: finish requests, sync, exit 0.
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/awanfs", "--port", "9000", "--data-dir", "/data"]
