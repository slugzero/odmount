// Command odmnt-webopen opens Microsoft Office files inside an ODmount mount
// directly in the Microsoft 365 web application, falling back to a local Office
// suite for files outside OneDrive or while offline.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/SlugZero/odmount/pkg/ipc"
)

var version = "0.1.0"

const recursionEnvKey = "ODMNT_WEBOPEN_ACTIVE"

var (
	defaultFallbackApps = []string{
		"libreoffice",
		"soffice",
		"onlyoffice-desktopeditors",
		"wps",
	}
	chromiumBrowsers = []string{
		"microsoft-edge",
		"chromium",
		"chromium-browser",
		"google-chrome",
		"brave-browser",
		"vivaldi",
	}
)

type runnerConfig struct {
	socket      string
	fallback    string
	noFallback  bool
	appMode     bool
	browser     string
	printURL    bool
	timeout     time.Duration
	startCmd    func(name string, args []string, extraEnv []string) error
	lookPath    func(file string) (string, error)
	notifyFn    func(title, body string)
	isTTY       func() bool
	stdoutWrite func(s string)
	stderrWrite func(s string)
}

func defaultRunnerConfig(socket, fallback string, noFallback, appMode bool, browser string, printURL bool, timeout time.Duration) runnerConfig {
	return runnerConfig{
		socket:     socket,
		fallback:   fallback,
		noFallback: noFallback,
		appMode:    appMode,
		browser:    browser,
		printURL:   printURL,
		timeout:    timeout,
		startCmd: func(name string, args []string, extraEnv []string) error {
			cmd := exec.Command(name, args...)
			if len(extraEnv) > 0 {
				cmd.Env = append(os.Environ(), extraEnv...)
			}
			return cmd.Start()
		},
		lookPath: exec.LookPath,
		notifyFn: func(title, body string) {
			if _, err := exec.LookPath("notify-send"); err == nil {
				_ = exec.Command("notify-send", title, body).Start()
			}
		},
		isTTY: func() bool {
			fi, err := os.Stderr.Stat()
			return err == nil && (fi.Mode()&os.ModeCharDevice) != 0
		},
		stdoutWrite: func(s string) { fmt.Fprint(os.Stdout, s) },
		stderrWrite: func(s string) { fmt.Fprint(os.Stderr, s) },
	}
}

func main() {
	var (
		socket      = flag.String("socket", os.Getenv("ODMNT_SOCKET"), "Unix socket path for odmntd (empty auto-discovers default socket directory)")
		fallback    = flag.String("fallback", os.Getenv("ODMNT_WEBOPEN_FALLBACK"), "Local Office binary for files outside OneDrive or when offline (empty auto-detects LibreOffice/OnlyOffice/WPS)")
		noFallback  = flag.Bool("no-fallback", false, "Return an error instead of launching a local fallback application")
		appMode     = flag.Bool("app-mode", os.Getenv("ODMNT_WEBOPEN_APP_MODE") == "1", "Open in a borderless browser app window (--app=<url>) when a Chromium-family browser is available")
		browser     = flag.String("browser", os.Getenv("ODMNT_WEBOPEN_BROWSER"), "Explicit browser binary to open the Microsoft 365 URL")
		printURL    = flag.Bool("print-url", false, "Print the resolved Microsoft 365 HTTPS URL to stdout instead of opening a browser")
		timeout     = flag.Duration("timeout", 20*time.Second, "Timeout for daemon IPC and remote web URL lookup")
		showVersion = flag.Bool("version", false, "Print version and exit")
	)
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "Usage: odmnt-webopen [flags] <file-path-or-file-uri>\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	if *showVersion {
		fmt.Printf("odmnt-webopen %s\n", version)
		return
	}
	if flag.NArg() != 1 {
		flag.Usage()
		os.Exit(1)
	}

	cfg := defaultRunnerConfig(*socket, *fallback, *noFallback, *appMode, *browser, *printURL, *timeout)
	if err := run(context.Background(), flag.Arg(0), cfg); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, rawArg string, cfg runnerConfig) error {
	targetPath, err := normalizeLocalArg(rawArg)
	if err != nil {
		return err
	}

	lookupCtx, cancel := context.WithTimeout(ctx, cfg.timeout)
	defer cancel()

	sockets := discoverSockets(cfg.socket)
	client, status := findMatchingDaemon(lookupCtx, sockets, targetPath)
	if client == nil || status == nil {
		return fallbackOrError(targetPath, cfg, "file is outside any running ODmount mount", false)
	}

	res, err := client.WebURL(lookupCtx, targetPath)
	if err != nil {
		return fallbackOrError(targetPath, cfg, fmt.Sprintf("could not resolve OneDrive web URL (%v)", err), true)
	}
	if err := validateWebURL(res.WebURL); err != nil {
		return fallbackOrError(targetPath, cfg, fmt.Sprintf("invalid OneDrive web URL (%v)", err), true)
	}

	if cfg.printURL {
		cfg.stdoutWrite(res.WebURL + "\n")
		return nil
	}
	return openBrowser(res.WebURL, cfg)
}

func fallbackOrError(targetPath string, cfg runnerConfig, reason string, notify bool) error {
	if cfg.noFallback {
		return fmt.Errorf("odmnt-webopen: %s", reason)
	}
	if os.Getenv(recursionEnvKey) == "1" {
		return fmt.Errorf("odmnt-webopen: refusing recursive fallback (%s)", reason)
	}
	app, err := resolveFallbackApp(cfg.fallback, cfg.lookPath)
	if err != nil {
		return fmt.Errorf("odmnt-webopen: %s; %w", reason, err)
	}
	if notify && cfg.notifyFn != nil && (cfg.isTTY == nil || !cfg.isTTY()) {
		cfg.notifyFn("ODmount: opening locally", reason)
	} else if cfg.stderrWrite != nil {
		cfg.stderrWrite(fmt.Sprintf("odmnt-webopen: %s; opening with %s\n", reason, app))
	}
	return cfg.startCmd(app, []string{targetPath}, []string{recursionEnvKey + "=1"})
}

func resolveFallbackApp(explicit string, lookPath func(string) (string, error)) (string, error) {
	explicit = strings.TrimSpace(explicit)
	if explicit != "" {
		return explicit, nil
	}
	for _, candidate := range defaultFallbackApps {
		if path, err := lookPath(candidate); err == nil && path != "" {
			return candidate, nil
		}
	}
	return "", errors.New("no local fallback Office application found (set --fallback or ODMNT_WEBOPEN_FALLBACK)")
}

func isChromiumBrowser(name string) bool {
	base := strings.ToLower(filepath.Base(strings.TrimSpace(name)))
	return slices.ContainsFunc(chromiumBrowsers, func(c string) bool {
		return base == c
	})
}

func openBrowser(webURL string, cfg runnerConfig) error {
	explicit := strings.TrimSpace(cfg.browser)
	if explicit != "" {
		if cfg.appMode && isChromiumBrowser(explicit) {
			return cfg.startCmd(explicit, []string{"--app=" + webURL}, nil)
		}
		return cfg.startCmd(explicit, []string{webURL}, nil)
	}
	if cfg.appMode {
		for _, candidate := range chromiumBrowsers {
			if path, err := cfg.lookPath(candidate); err == nil && path != "" {
				return cfg.startCmd(candidate, []string{"--app=" + webURL}, nil)
			}
		}
	}
	return cfg.startCmd("xdg-open", []string{webURL}, nil)
}

func normalizeLocalArg(arg string) (string, error) {
	arg = strings.TrimSpace(arg)
	if arg == "" {
		return "", errors.New("odmnt-webopen: file path is required")
	}
	p := arg
	if strings.HasPrefix(strings.ToLower(arg), "file://") {
		u, err := url.Parse(arg)
		if err != nil {
			return "", fmt.Errorf("odmnt-webopen: invalid file URI %q: %w", arg, err)
		}
		if u.Host != "" && !strings.EqualFold(u.Host, "localhost") {
			return "", fmt.Errorf("odmnt-webopen: unsupported non-local file URI host %q", u.Host)
		}
		p = u.Path
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", fmt.Errorf("odmnt-webopen: resolve path %q: %w", p, err)
	}
	return resolveWithParentSymlinks(abs), nil
}

func resolveWithParentSymlinks(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		return p
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved
	}
	parent := filepath.Dir(abs)
	if resolvedParent, err := filepath.EvalSymlinks(parent); err == nil {
		return filepath.Join(resolvedParent, filepath.Base(abs))
	}
	return abs
}

func validateWebURL(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return errors.New("empty URL")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if !strings.EqualFold(u.Scheme, "https") || u.Host == "" {
		return fmt.Errorf("refusing non-https URL scheme %q", u.Scheme)
	}
	return nil
}

func pathInsideMount(mountPoint, targetPath string) bool {
	if strings.TrimSpace(mountPoint) == "" {
		return false
	}
	absMount := resolveWithParentSymlinks(mountPoint)
	absTarget := resolveWithParentSymlinks(targetPath)
	if absTarget == absMount {
		return true
	}
	prefix := absMount + string(filepath.Separator)
	return strings.HasPrefix(absTarget, prefix)
}

func discoverSockets(explicit string) []string {
	explicit = strings.TrimSpace(explicit)
	if explicit != "" {
		return []string{explicit}
	}
	defaultSock := ipc.DefaultSocketPath()
	seen := map[string]struct{}{defaultSock: {}}
	out := []string{defaultSock}

	dir := filepath.Dir(defaultSock)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return out
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sock") {
			continue
		}
		candidate := filepath.Join(dir, entry.Name())
		if _, dup := seen[candidate]; !dup {
			seen[candidate] = struct{}{}
			out = append(out, candidate)
		}
	}
	return out
}

func findMatchingDaemon(ctx context.Context, sockets []string, targetPath string) (*ipc.Client, *ipc.StatusResponse) {
	for _, sock := range sockets {
		client := ipc.NewClient(sock)
		st, err := client.Status(ctx)
		if err != nil || st == nil {
			continue
		}
		if pathInsideMount(st.MountPoint, targetPath) {
			return client, st
		}
	}
	return nil, nil
}
