# syntax=docker/dockerfile:1
#
# Builds the programs of deploy/scaling/run.sh for other machines: on Debian 12, so that they start on every system
# with a C library as new as that. The last stage holds only the programs, for `docker build --output`.

FROM rust:1-slim-bookworm AS build
WORKDIR /src
# jemalloc, the server's allocator, is built from C source with make, which this image lacks.
RUN apt-get update && apt-get install -y --no-install-recommends make && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
# crates include docs/GUIDE.md and docs/CLIENTS.md at compile time.
COPY docs ./docs
RUN --mount=type=cache,target=/src/target --mount=type=cache,target=/usr/local/cargo/registry \
    cargo build --locked --release -p rations-server --bin rations-server -p rations-client --example scaling \
    && mkdir /programs && cp target/release/rations-server target/release/examples/scaling /programs/

FROM scratch
COPY --from=build /programs/ /
