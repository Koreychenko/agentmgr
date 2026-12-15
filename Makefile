BIN      := bin/agentmgr
GOARCH   ?= amd64
VERSION  ?= $(shell git describe --always --dirty 2>/dev/null || echo dev)
LDFLAGS  := -s -w -X main.version=$(VERSION)

.PHONY: build build-remote build-gui build-gui-all test lint install-local install-remote

build:
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/agentmgr

# A binary for a remote Linux host: make build-remote GOARCH=amd64|arm64
build-remote:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) go build -ldflags "$(LDFLAGS)" -o $(BIN)-linux-$(GOARCH) ./cmd/agentmgr

# Optional: the same agentmgr plus `agentmgr overview --ui`, a read-only
# native window (MyGo native UI). Still CGO_ENABLED=0, but on Linux the result
# is dynamically linked to glibc and loads GTK 4.14+ at runtime, so remote
# hosts keep using build-remote. Windows and macOS builds are viewers only.
GUI_PLATFORMS ?= linux/amd64 windows/amd64 darwin/arm64 darwin/amd64

build-gui:
	CGO_ENABLED=0 go build -tags gui -ldflags "$(LDFLAGS)" -o $(BIN)-gui ./cmd/agentmgr

build-gui-all:
	@for p in $(GUI_PLATFORMS); do os=$${p%/*}; arch=$${p#*/}; ext=; [ $$os = windows ] && ext=.exe; \
	  echo "$(BIN)-gui-$$os-$$arch$$ext"; \
	  CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch go build -tags gui -ldflags "$(LDFLAGS)" -o $(BIN)-gui-$$os-$$arch$$ext ./cmd/agentmgr || exit 1; \
	done

test:
	go test -race ./...
	cd receiver && bun test

lint:
	test -z "$$(gofmt -l .)"
	go vet ./...
	go vet -tags gui ./internal/overview ./cmd/agentmgr

# Local: the agentmgr binary and the manager (+ embedded local supervisor) as a
# user service. Controller sessions are then started with `agentmgr omp`,
# `agentmgr claude`; nothing is installed into the agents' own configs.
install-local: build
	install -Dm755 $(BIN) $(HOME)/.local/bin/agentmgr
	install -Dm644 deploy/systemd/agentmgr-manager.service $(HOME)/.config/systemd/user/agentmgr-manager.service
	systemctl --user daemon-reload
	systemctl --user enable --now agentmgr-manager
	systemctl --user restart agentmgr-manager

# Remote worker host: builds agentmgr for the host's architecture, installs the
# supervisor there and connects the manager (see "agentmgr host add").
#   make install-remote HOST=<name> [SSH=<user@host or ssh alias>]
install-remote: build
	@test -n "$(HOST)" || { echo "usage: make install-remote HOST=<name> [SSH=<ssh target>]"; exit 2; }
	@arch=$$(ssh -o BatchMode=yes $(or $(SSH),$(HOST)) uname -m) || exit 1; \
	case $$arch in x86_64|amd64) goarch=amd64;; aarch64|arm64) goarch=arm64;; *) echo "unsupported architecture $$arch"; exit 1;; esac; \
	$(MAKE) --no-print-directory build-remote GOARCH=$$goarch && \
	$(BIN) host add $(HOST) -ssh $(or $(SSH),$(HOST)) -binary $(BIN)-linux-$$goarch $(if $(FORCE),-force)
