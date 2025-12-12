# syntax=docker/dockerfile:1

FROM golang:1.25-bookworm AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Build a static Linux binary
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /app/bin/video-processor .

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /app/bin/video-processor /usr/local/bin/video-processor

# Prepare working directories for temporary files
RUN mkdir -p /app/temp

ENV TEMP_DIR=/app/temp \
    GRPC_PORT=50051

EXPOSE 50051

ENTRYPOINT ["video-processor"]
