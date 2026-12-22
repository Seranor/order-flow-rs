FROM rust:1.100.1-alpine3.25 AS build
RUN apk add --no-cache build-base
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked

FROM alpine:3.25
LABEL org.opencontainers.image.source=https://github.com/Seranor/order-flow-rs
LABEL org.opencontainers.image.licenses=Apache-2.0
RUN adduser -D -H -u 10001 orderflow && install -d -o orderflow /data
COPY LICENSE NOTICE /usr/share/doc/order-flow-rs/
COPY --from=build /src/target/release/order-flow-rs /usr/local/bin/
USER orderflow
ENV ORDERFLOW_HOST=0.0.0.0
EXPOSE 3333
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --start-interval=1s \
  CMD wget -qO /dev/null http://127.0.0.1:3333/health
ENTRYPOINT ["order-flow-rs"]
