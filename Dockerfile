# syntax=docker/dockerfile:1.4.0
FROM rust:1.98.1-slim-bookworm AS builder

RUN set -x \
 && apt update \
 && apt install -y \
      clang \
      make \
      protobuf-compiler \
 && rustc --version \
 && cargo --version

ENV PROTOC=/usr/bin/protoc
ENV PROTOC_INCLUDE=/usr/include
WORKDIR /app
COPY . .

ARG debug=false

RUN --mount=type=cache,mode=0777,target=/app/target \
    --mount=type=cache,mode=0777,target=/usr/local/cargo/registry \
    --mount=type=cache,mode=0777,target=/usr/local/cargo/git \
    if [ "$debug" = "false" ] ; then \
        cargo build --release --bin haqq-partner-relayer-firedancer; \
    else \
        RUSTFLAGS='-g -C force-frame-pointers=yes' cargo build --release --bin haqq-partner-relayer-firedancer; \
    fi \
 && cp target/release/haqq-partner-relayer-firedancer ./

FROM debian:bookworm-slim AS haqq-partner-relayer-firedancer
RUN apt-get -qq update && apt-get -qq -y install ca-certificates && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /app/haqq-partner-relayer-firedancer ./
ENTRYPOINT ["./haqq-partner-relayer-firedancer"]
