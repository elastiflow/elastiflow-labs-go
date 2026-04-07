FROM golang:1.25 AS builder

RUN go install go.opentelemetry.io/collector/cmd/builder@v0.120.0

WORKDIR /build

COPY builder-config.yaml .
COPY flowlogconnector/ ./flowlogconnector/

RUN builder --config builder-config.yaml

FROM gcr.io/distroless/base-debian12:latest

COPY --from=builder /build/build/flowlog-collector /otelcol

ENTRYPOINT ["/otelcol"]
