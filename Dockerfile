FROM docker.io/rustlang/rust:nightly-bookworm AS builder

RUN apt-get update \
    && apt-get install -y protobuf-compiler

WORKDIR /app

COPY Cargo.toml Cargo.lock build.rs ./
COPY proto ./proto
COPY src ./src

RUN cargo build --release --locked

FROM debian:bookworm-slim

RUN mkdir -p /var/lib/pdb /data

COPY --from=builder /app/target/release/pdb /usr/local/bin/pdb

EXPOSE 8080

ENTRYPOINT ["pdb", "run"]
CMD ["--address", "0.0.0.0", "--port", "8080", "--data-dir", "/var/lib/pdb"]