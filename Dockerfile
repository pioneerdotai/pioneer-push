# syntax=docker/dockerfile:1
FROM rust:1.100-slim-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY migrations migrations
COPY src src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target \
    cargo build --release --locked && cp target/release/pioneer-push /pioneer-push

FROM debian:bookworm-slim
COPY --from=build /pioneer-push /usr/local/bin/pioneer-push
ENV PUSH_BIND=0.0.0.0:8080
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["pioneer-push"]
CMD ["serve"]
