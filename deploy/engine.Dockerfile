FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/...

FROM apache/kafka:4.1.2 AS kafka
COPY --from=build /out/kafka-ready /usr/local/bin/kafka-ready

FROM alpine:3.23 AS runtime
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
USER 65532:65532

FROM runtime AS api
COPY --from=build /out/engine-api /usr/local/bin/engine-api
ENTRYPOINT ["/usr/local/bin/engine-api"]

FROM runtime AS worker
COPY --from=build /out/engine-worker /usr/local/bin/engine-worker
ENTRYPOINT ["/usr/local/bin/engine-worker"]

FROM runtime AS delivery
COPY --from=build /out/engine-delivery /usr/local/bin/engine-delivery
ENTRYPOINT ["/usr/local/bin/engine-delivery"]

FROM runtime AS aggregation
COPY --from=build /out/engine-aggregation /usr/local/bin/engine-aggregation
ENTRYPOINT ["/usr/local/bin/engine-aggregation"]
