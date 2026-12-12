BIN      := bin/agentmgr
GOARCH   ?= amd64
VERSION  ?= $(shell git describe --always --dirty 2>/dev/null || echo dev)
LDFLAGS  := -s -w -X main.version=$(VERSION)

.PHONY: build build-remote test lint install-local install-omp-global install-remote

build:
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/agentmgr

# A binary for a remote Linux host: make build-remote GOARCH=amd64|arm64
build-remote:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) go build -ldflags "$(LDFLAGS)" -o $(BIN)-linux-$(GOARCH) ./cmd/agentmgr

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

# Remote worker host: builds agentmgr for the host's architecture, installs the
# supervisor there and connects the manager (see "agentmgr host add").
#   make install-remote HOST=<name> [SSH=<user@host or ssh alias>]
install-remote: build
	@test -n "$(HOST)" || { echo "usage: make install-remote HOST=<name> [SSH=<ssh target>]"; exit 2; }
	@arch=$$(ssh -o BatchMode=yes $(or $(SSH),$(HOST)) uname -m) || exit 1; \
	case $$arch in x86_64|amd64) goarch=amd64;; aarch64|arm64) goarch=arm64;; *) echo "unsupported architecture $$arch"; exit 1;; esac; \
	$(MAKE) --no-print-directory build-remote GOARCH=$$goarch && \
	$(BIN) host add $(HOST) -ssh $(or $(SSH),$(HOST)) -binary $(BIN)-linux-$$goarch $(if $(FORCE),-force)
