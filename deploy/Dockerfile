# Build from the repository root: docker build -f deploy/Dockerfile .
FROM golang:1.23-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /exchange ./cmd/exchange
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /loadtest ./cmd/loadtest

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /exchange /exchange
COPY --from=builder /loadtest /loadtest
# 8080: REST and WebSocket API. 8081: Prometheus metrics.
EXPOSE 8080 8081
ENTRYPOINT ["/exchange"]
