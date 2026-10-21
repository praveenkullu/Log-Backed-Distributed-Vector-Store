# Go services: shard, router, producer, admin. Build from the repository root:
#   docker build -f deploy/Dockerfile.go -t vectorstore/go:dev .
FROM golang:1.26-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY internal internal
COPY proto/gen/go proto/gen/go
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/shard ./cmd/router ./cmd/producer ./cmd/admin

FROM debian:bookworm-slim
COPY --from=build /out/ /usr/local/bin/
ENTRYPOINT []
