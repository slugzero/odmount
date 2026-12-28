package main

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/control"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/internal/pinfs"
	"github.com/SlugZero/odmount/test/mockremote"
)

type stubWebURLResolver struct {
	url string
	err error
}

func (s *stubWebURLResolver) FetchWebURL(_ context.Context, _ string) (string, error) {
	return s.url, s.err
}

func TestNormalizeLocalArgAndValidateWebURL(t *testing.T) {
	tmp := t.TempDir()
	realDir := filepath.Join(tmp, "real")
	if err := os.Mkdir(realDir, 0o755); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(tmp, "link")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}

	got, err := normalizeLocalArg("file://" + (&url.URL{Path: filepath.Join(linkDir, "My Report.docx")}).EscapedPath())
	if err != nil {
		t.Fatalf("normalizeLocalArg(file://): %v", err)
	}
	want := filepath.Join(realDir, "My Report.docx")
	if got != want {
		t.Fatalf("normalizeLocalArg() = %q, want %q", got, want)
	}

	if _, err := normalizeLocalArg("file://remote.example/share/doc.docx"); err == nil {
		t.Fatal("expected non-local file:// URI to be rejected")
	}

	if err := validateWebURL("https://contoso-my.sharepoint.com/personal/doc.docx?web=1"); err != nil {
		t.Fatalf("expected valid https URL accepted, got %v", err)
	}
	for _, bad := range []string{"", "http://example.com/a.docx", "file:///etc/passwd", "javascript:alert(1)"} {
		if err := validateWebURL(bad); err == nil {
			t.Fatalf("expected validateWebURL(%q) to fail", bad)
		}
	}

	if pathInsideMount("/home/user/OneDrive", "/home/user/OneDrive2/doc.docx") {
		t.Fatal("prefix trap: /home/user/OneDrive2 must not match /home/user/OneDrive")
	}
	if !pathInsideMount("/home/user/OneDrive", "/home/user/OneDrive/Docs/doc.docx") {
		t.Fatal("expected child inside mountpoint to match")
	}
}

func TestWebOpenEndToEndFallbackAppModeAndRecursionGuard(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tmp := t.TempDir()
	mountDir := filepath.Join(tmp, "OneDrive")
	if err := os.MkdirAll(mountDir, 0o755); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(tmp, "odmntd.sock")

	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 0)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od", true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("Docs/Report.docx", []byte("docx-data"), now)

	pfs, err := pinfs.New(ctx, pinfs.Config{Store: store, Cache: cache, Upstream: remote, Online: true})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}
	const wantWebURL = "https://contoso-my.sharepoint.com/personal/user/Docs/Report.docx?web=1"
	pfs.SetWebURLResolver(&stubWebURLResolver{url: wantWebURL})

	srv := control.NewServer(control.Config{
		Version:    "test",
		MountPoint: mountDir,
		SocketPath: sock,
		PinFS:      pfs,
	}, nil)
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	// Wait for socket to be ready.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, statErr := os.Stat(sock); statErr == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	var (
		lastCmd  string
		lastArgs []string
		lastEnv  []string
		outBuf   strings.Builder
		notified bool
	)
	baseCfg := func() runnerConfig {
		lastCmd = ""
		lastArgs = nil
		lastEnv = nil
		outBuf.Reset()
		notified = false
		return runnerConfig{
			socket:  sock,
			timeout: 5 * time.Second,
			startCmd: func(name string, args []string, extraEnv []string) error {
				lastCmd = name
				lastArgs = append([]string(nil), args...)
				lastEnv = append([]string(nil), extraEnv...)
				return nil
			},
			lookPath: func(file string) (string, error) {
				if file == "libreoffice" || file == "chromium" {
					return "/usr/bin/" + file, nil
				}
				return "", errors.New("not found")
			},
			notifyFn:    func(_, _ string) { notified = true },
			isTTY:       func() bool { return false },
			stdoutWrite: func(s string) { outBuf.WriteString(s) },
			stderrWrite: func(string) {},
		}
	}

	docPath := filepath.Join(mountDir, "Docs", "Report.docx")

	// 1. Inside mount -> opens browser via xdg-open.
	cfg := baseCfg()
	if err := run(ctx, docPath, cfg); err != nil {
		t.Fatalf("run(inside mount): %v", err)
	}
	if lastCmd != "xdg-open" || !slices.Equal(lastArgs, []string{wantWebURL}) {
		t.Fatalf("expected xdg-open [%s], got %q %v", wantWebURL, lastCmd, lastArgs)
	}

	// 2. --app-mode prefers Chromium with --app=<url>.
	cfg = baseCfg()
	cfg.appMode = true
	if err := run(ctx, docPath, cfg); err != nil {
		t.Fatalf("run(--app-mode): %v", err)
	}
	if lastCmd != "chromium" || !slices.Equal(lastArgs, []string{"--app=" + wantWebURL}) {
		t.Fatalf("expected chromium [--app=%s], got %q %v", wantWebURL, lastCmd, lastArgs)
	}

	// 3. --print-url prints resolved URL without launching a browser.
	cfg = baseCfg()
	cfg.printURL = true
	if err := run(ctx, docPath, cfg); err != nil {
		t.Fatalf("run(--print-url): %v", err)
	}
	if lastCmd != "" || strings.TrimSpace(outBuf.String()) != wantWebURL {
		t.Fatalf("expected printed URL %q with no exec, got cmd=%q out=%q", wantWebURL, lastCmd, outBuf.String())
	}

	// 4. Outside mount -> falls back to auto-detected libreoffice with recursion guard env.
	outsidePath := filepath.Join(tmp, "local.docx")
	cfg = baseCfg()
	if err := run(ctx, outsidePath, cfg); err != nil {
		t.Fatalf("run(outside mount): %v", err)
	}
	if lastCmd != "libreoffice" || !slices.Equal(lastArgs, []string{outsidePath}) || !slices.Contains(lastEnv, recursionEnvKey+"=1") {
		t.Fatalf("expected libreoffice fallback with %s=1, got cmd=%q args=%v env=%v", recursionEnvKey, lastCmd, lastArgs, lastEnv)
	}

	// 5. Offline -> notifies and falls back to local Office app.
	pfs.SetOnline(false)
	cfg = baseCfg()
	if err := run(ctx, docPath, cfg); err != nil {
		t.Fatalf("run(offline): %v", err)
	}
	if lastCmd != "libreoffice" || !notified {
		t.Fatalf("expected offline libreoffice fallback with notification, got cmd=%q notified=%v", lastCmd, notified)
	}

	// 6. --no-fallback fails instead of launching a local app.
	cfg = baseCfg()
	cfg.noFallback = true
	if err := run(ctx, docPath, cfg); err == nil {
		t.Fatal("expected error with --no-fallback while offline")
	}

	// 7. Recursion guard refuses fallback when ODMNT_WEBOPEN_ACTIVE=1.
	t.Setenv(recursionEnvKey, "1")
	cfg = baseCfg()
	if err := run(ctx, outsidePath, cfg); err == nil || !strings.Contains(err.Error(), "recursive") {
		t.Fatalf("expected recursion guard error, got %v", err)
	}
}
