# n2n relay poc
FROM rust:1-alpine AS build

WORKDIR /src
COPY vantage6-relay/ .
# Static musl binary
RUN cargo build --release --bin relay

FROM scratch

COPY --from=build /src/target/release/relay /relay
USER 65532:65532
EXPOSE 7700
ENTRYPOINT ["/relay"]
CMD ["--listen", "0.0.0.0:7700"]
