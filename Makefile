.PHONY: test build

test:
	CGO_ENABLED=0 go test ./...

build:
	CGO_ENABLED=0 go build -trimpath -o bin/agent-worker-supervisor ./cmd/agent-worker-supervisor
