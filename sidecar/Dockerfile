# Build: docker build -t netvfs-sidecar:0.1.0 sidecar/
FROM rust:1.98-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked --features s3 --bin netvfs-sidecar

FROM debian:bookworm-slim
COPY --from=build /src/target/release/netvfs-sidecar /usr/local/bin/netvfs-sidecar
RUN /usr/local/bin/netvfs-sidecar --version
ENTRYPOINT ["/usr/local/bin/netvfs-sidecar"]
