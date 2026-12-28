SHELL := /usr/bin/env bash
GO ?= go
CGO_ENABLED := 0
GO_ENV := CGO_ENABLED=$(CGO_ENABLED)

BIN_DIR := bin
DAEMON_BIN := $(BIN_DIR)/odmntd
CLI_BIN := $(BIN_DIR)/odmnt
WEBOPEN_BIN := $(BIN_DIR)/odmnt-webopen

SYSTEMD_USER_DIR := $(HOME)/.config/systemd/user
INSTALL_BIN_DIR := $(HOME)/.local/bin
DESKTOP_APP_DIR := $(HOME)/.local/share/applications
ICON_DIR := $(HOME)/.local/share/icons/hicolor/256x256/apps
EMBLEM_ICON_DIR := $(HOME)/.local/share/icons/hicolor/scalable/emblems
HICOLOR_DIR := $(HOME)/.local/share/icons/hicolor

BENCH_TIME ?= 1x
BENCH_FILTER ?= .

.PHONY: all build test test-unit test-integration test-live bench bench-fuse fmt vet lint install-user-service install-webopen install-filemanager clean

all: build

build:
	@mkdir -p $(BIN_DIR)
	$(GO_ENV) $(GO) build -trimpath -o $(DAEMON_BIN) ./cmd/odmntd
	$(GO_ENV) $(GO) build -trimpath -o $(CLI_BIN) ./cmd/odmnt
	$(GO_ENV) $(GO) build -trimpath -o $(WEBOPEN_BIN) ./cmd/odmnt-webopen

test: test-unit test-integration

test-unit:
	$(GO_ENV) $(GO) test -count=1 ./pkg/... ./internal/... ./cmd/...

test-race:
	CGO_ENABLED=1 $(GO) test -race -count=1 ./pkg/... ./internal/... ./cmd/...

test-integration:
	$(GO_ENV) $(GO) test -count=1 -v ./test/...

test-live:
	$(GO_ENV) $(GO) test -tags=live -count=1 -v ./test/integration/...

bench:
	$(GO_ENV) $(GO) test -run='^$$' -bench=$(BENCH_FILTER) -benchmem -benchtime=$(BENCH_TIME) ./internal/metadb/...

bench-fuse:
	$(GO_ENV) $(GO) test -run='^$$' -bench=$(BENCH_FILTER) -benchmem -benchtime=$(BENCH_TIME) -v ./test/integration/...

fmt:
	$(GO_ENV) $(GO) fmt ./...

vet:
	$(GO_ENV) $(GO) vet ./...

lint: vet
	@test -z "$$(gofmt -l cmd pkg internal test)" || (echo "gofmt needed on:" && gofmt -l cmd pkg internal test && exit 1)

install-user-service: build
	@mkdir -p $(INSTALL_BIN_DIR) $(SYSTEMD_USER_DIR)
	install -m 0755 $(DAEMON_BIN) $(INSTALL_BIN_DIR)/odmntd
	install -m 0755 $(CLI_BIN) $(INSTALL_BIN_DIR)/odmnt
	install -m 0644 packaging/systemd/odmntd.service $(SYSTEMD_USER_DIR)/odmntd.service
	systemctl --user daemon-reload
	@echo "Installed odmntd and odmnt to $(INSTALL_BIN_DIR). Enable with: systemctl --user enable --now odmntd.service"

install-webopen: build
	@mkdir -p $(INSTALL_BIN_DIR) $(DESKTOP_APP_DIR) $(ICON_DIR)
	install -m 0755 $(WEBOPEN_BIN) $(INSTALL_BIN_DIR)/odmnt-webopen
	install -m 0644 internal/webui/static/icon.png $(ICON_DIR)/odmnt.png
	sed 's|^Exec=odmnt-webopen |Exec=$(INSTALL_BIN_DIR)/odmnt-webopen |' packaging/desktop/odmnt-webopen.desktop > $(DESKTOP_APP_DIR)/odmnt-webopen.desktop
	@if command -v update-desktop-database >/dev/null 2>&1; then update-desktop-database $(DESKTOP_APP_DIR); fi
	@echo "Installed odmnt-webopen to $(INSTALL_BIN_DIR) and desktop entry to $(DESKTOP_APP_DIR)."
	@echo "To make it the default for Office files, run:"
	@echo "  xdg-mime default odmnt-webopen.desktop application/vnd.openxmlformats-officedocument.wordprocessingml.document application/vnd.openxmlformats-officedocument.spreadsheetml.sheet application/vnd.openxmlformats-officedocument.presentationml.presentation"

install-filemanager:
	@mkdir -p $(EMBLEM_ICON_DIR)
	install -m 0644 packaging/filemanager/emblems/*.svg $(EMBLEM_ICON_DIR)/
	@if command -v gtk-update-icon-cache >/dev/null 2>&1; then gtk-update-icon-cache -f -t $(HICOLOR_DIR) || true; fi
	@if command -v nemo >/dev/null 2>&1; then \
		mkdir -p $(HOME)/.local/share/nemo-python/extensions; \
		install -m 0644 packaging/filemanager/odmnt_extension.py $(HOME)/.local/share/nemo-python/extensions/odmnt_extension.py; \
		echo "Installed Nemo extension to ~/.local/share/nemo-python/extensions/odmnt_extension.py"; \
	fi
	@if command -v nautilus >/dev/null 2>&1; then \
		mkdir -p $(HOME)/.local/share/nautilus-python/extensions; \
		install -m 0644 packaging/filemanager/odmnt_extension.py $(HOME)/.local/share/nautilus-python/extensions/odmnt_extension.py; \
		echo "Installed Nautilus extension to ~/.local/share/nautilus-python/extensions/odmnt_extension.py"; \
	fi
	@if command -v caja >/dev/null 2>&1; then \
		mkdir -p $(HOME)/.local/share/caja-python/extensions; \
		install -m 0644 packaging/filemanager/odmnt_extension.py $(HOME)/.local/share/caja-python/extensions/odmnt_extension.py; \
		echo "Installed Caja extension to ~/.local/share/caja-python/extensions/odmnt_extension.py"; \
	fi
	@if command -v dolphin >/dev/null 2>&1; then \
		mkdir -p $(HOME)/.local/share/kio/servicemenus; \
		install -m 0644 packaging/filemanager/odmnt-dolphin.desktop $(HOME)/.local/share/kio/servicemenus/odmnt-dolphin.desktop; \
		echo "Installed Dolphin ServiceMenu to ~/.local/share/kio/servicemenus/odmnt-dolphin.desktop"; \
	fi
	@echo "Installed ODmount emblems to $(EMBLEM_ICON_DIR). Restart your file manager (e.g. nemo -q) to load the extension."

clean:
	rm -rf $(BIN_DIR)
