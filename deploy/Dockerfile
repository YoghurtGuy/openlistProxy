# syntax=docker/dockerfile:1

FROM golang:1.22-alpine AS builder
WORKDIR /src

RUN apk add --no-cache ca-certificates tzdata
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mediastreamproxy ./cmd/server

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata wget \
    && addgroup -S mediaproxy && adduser -S -G mediaproxy mediaproxy \
    && mkdir -p /var/cache/mediaproxy /etc/mediaproxy \
    && chown -R mediaproxy:mediaproxy /var/cache/mediaproxy /etc/mediaproxy

COPY --from=builder /out/mediastreamproxy /usr/local/bin/mediastreamproxy
COPY configs/config.example.yaml /etc/mediaproxy/config.yaml

USER mediaproxy
VOLUME ["/var/cache/mediaproxy"]
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
  CMD wget -qO- http://127.0.0.1:8080/healthz >/dev/null || exit 1

ENTRYPOINT ["/usr/local/bin/mediastreamproxy"]
CMD ["-config", "/etc/mediaproxy/config.yaml"]
