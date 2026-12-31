# syntax=docker/dockerfile:1
#
# Image of rations-server and rations-controller, which the Helm chart starts with autoGrow. Two stages:
# build the release binaries, then copy them into a small runtime image that runs as a non-root user.

FROM rust:1-slim-bookworm AS build
WORKDIR /src
# jemalloc, the server's allocator, is built from C source with make, which this image lacks. The
# protobuf compiler is vendored (protoc-bin-vendored). curl downloads sccache below.
RUN apt-get update && apt-get install -y --no-install-recommends make curl && rm -rf /var/lib/apt/lists/*
# sccache keeps compiled crates and C objects in a BuildKit cache mount, so a build after a change to
# the sources or to Cargo.lock compiles only what changed. The release binary is pinned by checksum.
ARG SCCACHE_VERSION=0.23.0
RUN \
    case "$(uname -m)" in \
      x86_64) sum=14a7dbbc66390341a5107c442d01e2c79b384d9730eaa5e480c7fbb75133fecb ;; \
      aarch64) sum=1fbb6f1e11cd2ffff123b448c45d4b436f79f308a7134a9f1bfb3f1138109007 ;; \
      *) echo "no sccache for $(uname -m)" >&2; exit 1 ;; \
    esac; \
    name="sccache-v$SCCACHE_VERSION-$(uname -m)-unknown-linux-musl"; \
    curl -fsSL -o /tmp/sccache.tar.gz "https://github.com/mozilla/sccache/releases/download/v$SCCACHE_VERSION/$name.tar.gz" \
    && echo "$sum  /tmp/sccache.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/sccache.tar.gz -C /usr/local/bin --strip-components=1 "$name/sccache" \
    && rm /tmp/sccache.tar.gz
ENV RUSTC_WRAPPER=sccache SCCACHE_DIR=/sccache CARGO_INCREMENTAL=0
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
# crates include docs/GUIDE.md and docs/CLIENTS.md at compile time (rustdoc and the crate docs).
COPY docs ./docs
RUN --mount=type=cache,target=/sccache \
    cargo build --release --locked -p rations-server --bin rations-server --bin rations-controller \
    && sccache --show-stats && sccache --stop-server

# distroless "cc" has glibc, libgcc and CA certificates (for S3 over TLS) and nothing else;
# the "nonroot" tag runs as uid 65532.
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /src/target/release/rations-server /src/target/release/rations-controller /usr/local/bin/
# The licenses of what is compiled in ask for their notices.
COPY THIRD-PARTY-NOTICES.txt /usr/share/doc/rations/THIRD-PARTY-NOTICES.txt
# Rations' own license texts.
COPY LICENSE-MIT /usr/share/doc/rations/LICENSE-MIT
COPY LICENSE-APACHE /usr/share/doc/rations/LICENSE-APACHE
USER 65532:65532
EXPOSE 50051
# Health is the standard gRPC health service on the listen port (`grpc.health.v1.Health`);
# Kubernetes probes it directly (see deploy/helm/rations), so no HEALTHCHECK is baked in.
ENTRYPOINT ["/usr/local/bin/rations-server"]
