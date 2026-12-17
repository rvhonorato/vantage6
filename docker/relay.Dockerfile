# n2n relay and gateway poc. Build context: vantage6-relay/
FROM rust:1-alpine AS build

WORKDIR /src
COPY . .
# Static musl binary
RUN cargo build --release --bin relay --bin gateway

FROM scratch

COPY --from=build /src/target/release/relay /relay
COPY --from=build /src/target/release/gateway /gateway
# No entrypoint: each pod sets command to /relay or /gateway
USER 65532:65532
