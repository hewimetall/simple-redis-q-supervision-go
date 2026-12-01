FROM golang:1.27.4-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=1.3.0
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
    -ldflags "-s -w -X github.com/hewimetall/simple-redis-q-supervision-go/internal/version.Pair=${VERSION}" \
    -o /out/agent-worker-supervisor ./cmd/agent-worker-supervisor

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/agent-worker-supervisor /usr/local/bin/agent-worker-supervisor
# The Rust child is not in this image. Point AGENT_WORKER_BIN at it.
ENTRYPOINT ["agent-worker-supervisor"]
