FROM rust:1.92.0-bookworm AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY src ./src
COPY tests ./tests
COPY fixtures ./fixtures
RUN cargo test --workspace --release && cargo build --release --bin jackal-collector --bin collector-harness

FROM debian:bookworm-slim
WORKDIR /app
RUN mkdir -p /data && chown 65534:65534 /data
COPY --from=builder /build/target/release/jackal-collector /app/jackal-collector
USER 65534:65534
ENV PORT=8080 DATA_DIR=/data SEAL_WORKER=inline
EXPOSE 8080
CMD ["/app/jackal-collector"]
