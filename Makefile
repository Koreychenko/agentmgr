BIN      := bin/agentmgr
REMOTE   ?= rainbow
VERSION  ?= $(shell git describe --always --dirty 2>/dev/null || echo dev)
LDFLAGS  := -s -w -X main.version=$(VERSION)

.PHONY: build build-linux test lint install-local install-omp-global install-remote

build:
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/agentmgr

build-linux:
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags "$(LDFLAGS)" -o $(BIN)-linux-amd64 ./cmd/agentmgr

test:
	go test -race ./...
	cd receiver && bun test

lint:
	test -z "$$(gofmt -l .)"
	go vet ./...

# Local: the agentmgr binary and the manager (+ embedded local supervisor) as a
# user service. Controller sessions are then started with `agentmgr omp`,
# `agentmgr claude`; nothing is installed into the agents' own configs.
install-local: build
	install -Dm755 $(BIN) $(HOME)/.local/bin/agentmgr
	install -Dm644 deploy/systemd/agentmgr-manager.service $(HOME)/.config/systemd/user/agentmgr-manager.service
	systemctl --user daemon-reload
	systemctl --user enable --now agentmgr-manager
	systemctl --user restart agentmgr-manager

# Optional: make every plain `omp` session a controller (receiver extension
# installed globally, MCP server registered). Not needed with `agentmgr omp`.
install-omp-global: install-local
	install -Dm644 receiver/agentmgr-receiver.ts $(HOME)/.omp/agent/extensions/agentmgr-receiver.ts
	cp -n $(HOME)/.omp/agent/mcp.json $(HOME)/.omp/agent/mcp.json.bak-agentmgr 2>/dev/null || true
	python3 scripts/merge_mcp.py $(HOME)/.omp/agent/mcp.json $(HOME)/.local/bin/agentmgr

# Remote host: standalone supervisor as a user service.
install-remote: build-linux
	scp -q $(BIN)-linux-amd64 $(REMOTE):.local/bin/agentmgr.new
	ssh $(REMOTE) 'mv ~/.local/bin/agentmgr.new ~/.local/bin/agentmgr && mkdir -p ~/.config/systemd/user'
	scp -q deploy/systemd/agentmgr-supervisor.service $(REMOTE):.config/systemd/user/
	ssh $(REMOTE) 'systemctl --user daemon-reload && systemctl --user enable agentmgr-supervisor && systemctl --user restart agentmgr-supervisor'
