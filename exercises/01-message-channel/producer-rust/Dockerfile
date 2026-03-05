# ---- Build Stage ----
FROM rust:1.77-slim-bookworm AS builder

# Install build dependencies for rdkafka (needs cmake + librdkafka)
RUN apt-get update && apt-get install -y cmake g++ libssl-dev pkg-config && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Cache dependencies: copy manifests first, build with a dummy main
COPY Cargo.toml ./
RUN mkdir src && echo 'fn main() { println!("placeholder"); }' > src/main.rs
RUN cargo build --release 2>/dev/null || true
RUN rm -rf src

# Now copy real source and build
COPY src ./src
RUN cargo build --release

# ---- Runtime Stage ----
# Use slim debian (rdkafka needs libc + libssl at runtime with dynamic linking)
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y libssl3 ca-certificates && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/producer /producer

ENTRYPOINT ["/producer"]
