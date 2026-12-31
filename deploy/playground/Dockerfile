# syntax=docker/dockerfile:1
#
# Images of the playground cluster: one build compiles rations-server and
# rations-playground, and two final targets copy one binary each into a small runtime image
# that runs as a non-root user:
#
#   ca="$(mktemp -d)"   # empty, or holding ca.pem (see below)
#   docker build -f deploy/playground/Dockerfile --build-context "ca=$ca" --target server     -t rations-server:playground .
#   docker build -f deploy/playground/Dockerfile --build-context "ca=$ca" --target playground -t rations-playground:playground .
#
# (deploy/playground/up.sh does this.) The server target is the same image as the one the
# Dockerfile at the repository root builds.
#
# `ca` is a named build context, always passed, for networks that re-sign TLS (a company or sandbox
# proxy): put a PEM bundle named ca.pem in the directory. The build context `ca` is always
# required; an empty directory changes nothing.

FROM rust:1-slim-bookworm AS build
WORKDIR /src
# jemalloc, the server's allocator, is built from C source with make, which this image lacks. The
# packages come over plain http (they are signed), so this step does not need ca.pem.
RUN apt-get update && apt-get install -y --no-install-recommends make curl && rm -rf /var/lib/apt/lists/*
# sccache keeps compiled crates and C objects in a BuildKit cache mount, so a build after a change to
# the sources or to Cargo.lock compiles only what changed. The release binary is pinned by checksum.
ARG SCCACHE_VERSION=0.23.0
RUN --mount=type=bind,from=ca,target=/ca \
    case "$(uname -m)" in \
      x86_64) sum=14a7dbbc66390341a5107c442d01e2c79b384d9730eaa5e480c7fbb75133fecb ;; \
      aarch64) sum=1fbb6f1e11cd2ffff123b448c45d4b436f79f308a7134a9f1bfb3f1138109007 ;; \
      *) echo "no sccache for $(uname -m)" >&2; exit 1 ;; \
    esac; \
    name="sccache-v$SCCACHE_VERSION-$(uname -m)-unknown-linux-musl"; \
    if [ -f /ca/ca.pem ]; then export CURL_CA_BUNDLE=/ca/ca.pem; fi; \
    curl -fsSL -o /tmp/sccache.tar.gz "https://github.com/mozilla/sccache/releases/download/v$SCCACHE_VERSION/$name.tar.gz" \
    && echo "$sum  /tmp/sccache.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/sccache.tar.gz -C /usr/local/bin --strip-components=1 "$name/sccache" \
    && rm /tmp/sccache.tar.gz
ENV RUSTC_WRAPPER=sccache SCCACHE_DIR=/sccache CARGO_INCREMENTAL=0
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
# crates include docs/GUIDE.md and docs/CLIENTS.md at compile time (rustdoc and the crate docs).
COPY docs ./docs
RUN --mount=type=bind,from=ca,target=/ca --mount=type=cache,target=/sccache \
    if [ -f /ca/ca.pem ]; then export SSL_CERT_FILE=/ca/ca.pem CARGO_HTTP_CAINFO=/ca/ca.pem; fi; \
    cargo build --release --locked -p rations-server -p rations-playground \
      --bin rations-server --bin rations-playground \
    && sccache --show-stats && sccache --stop-server

# distroless "cc" has glibc, libgcc and CA certificates and nothing else; "nonroot" is uid 65532.
FROM gcr.io/distroless/cc-debian12:nonroot AS server
COPY --from=build /src/target/release/rations-server /usr/local/bin/rations-server
# The licenses of what is compiled in ask for their notices.
COPY THIRD-PARTY-NOTICES.txt /usr/share/doc/rations/THIRD-PARTY-NOTICES.txt
# Rations' own license texts.
COPY LICENSE-MIT /usr/share/doc/rations/LICENSE-MIT
COPY LICENSE-APACHE /usr/share/doc/rations/LICENSE-APACHE
USER 65532:65532
EXPOSE 50051
ENTRYPOINT ["/usr/local/bin/rations-server"]

FROM gcr.io/distroless/cc-debian12:nonroot AS playground
COPY --from=build /src/target/release/rations-playground /usr/local/bin/rations-playground
COPY THIRD-PARTY-NOTICES.txt /usr/share/doc/rations/THIRD-PARTY-NOTICES.txt
# Rations' own license texts.
COPY LICENSE-MIT /usr/share/doc/rations/LICENSE-MIT
COPY LICENSE-APACHE /usr/share/doc/rations/LICENSE-APACHE
USER 65532:65532
EXPOSE 8080
# No authentication: run it only in a local cluster.
ENTRYPOINT ["/usr/local/bin/rations-playground"]
