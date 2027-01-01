# syntax=docker/dockerfile:1

FROM rust:1.88-slim AS builder
WORKDIR /app

COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src benches \
    && echo "fn main() {}" > src/main.rs \
    && echo "" > src/lib.rs \
    && echo "fn main() {}" > benches/throughput.rs \
    && cargo build --release --bin hdhr-proxy --locked

COPY src ./src
COPY benches ./benches
RUN touch src/main.rs src/lib.rs && cargo build --release --bin hdhr-proxy --locked

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 -s /usr/sbin/nologin hdhr

COPY --from=builder /app/target/release/hdhr-proxy /usr/local/bin/hdhr-proxy
COPY config.example.toml /etc/hdhr-proxy/config.example.toml

USER hdhr
EXPOSE 5004/tcp 65001/udp
ENTRYPOINT ["/usr/local/bin/hdhr-proxy"]
