// Package setup provides interactive one-time OneDrive remote creation and
// re-authentication directly in rclone.conf using Rclone's public config API.
package setup

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"

	_ "github.com/rclone/rclone/backend/onedrive"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configfile"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/fspath"
	"github.com/rclone/rclone/fs/rc"
	"github.com/rclone/rclone/lib/oauthutil"
)

// Options configures interactive OneDrive setup or re-authentication.
type Options struct {
	RemoteName string // Defaults to "onedrive"
	Region     string // Optional: global, us, de, cn
	Reconnect  bool   // Re-authenticate an existing OneDrive remote
	Force      bool   // Overwrite an existing remote with the same name
	Headless   bool   // Authenticate without a local browser by pasting the redirect URL
}

// IsHeadlessEnv reports whether no graphical display environment is present.
func IsHeadlessEnv() bool {
	return os.Getenv("DISPLAY") == "" && os.Getenv("WAYLAND_DISPLAY") == ""
}

var validRegions = map[string]bool{
	"":       true,
	"global": true,
	"us":     true,
	"de":     true,
	"cn":     true,
}

// NormalizeRemoteName trims whitespace, defaults empty input to "onedrive",
// strips a single trailing ":", rejects subfolders, and validates via Rclone.
func NormalizeRemoteName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" {
		return "onedrive", nil
	}
	name = strings.TrimSuffix(name, ":")
	if strings.Contains(name, ":") || strings.Contains(name, "/") {
		return "", fmt.Errorf("setup: invalid remote name %q (pass the remote name only, without a subfolder)", raw)
	}
	if err := fspath.CheckConfigName(name); err != nil {
		return "", fmt.Errorf("setup: invalid remote name %q: %w", raw, err)
	}
	return name, nil
}

// ValidateRegion normalizes and checks an optional OneDrive cloud region value.
func ValidateRegion(region string) (string, error) {
	r := strings.ToLower(strings.TrimSpace(region))
	if !validRegions[r] {
		return "", fmt.Errorf("setup: invalid region %q (allowed: global, us, de, cn)", region)
	}
	return r, nil
}

// Run creates or re-authenticates a OneDrive remote in rclone.conf and returns
// the configuration file path that was updated.
func Run(ctx context.Context, opts Options) (string, error) {
	name, err := NormalizeRemoteName(opts.RemoteName)
	if err != nil {
		return "", err
	}
	region, err := ValidateRegion(opts.Region)
	if err != nil {
		return "", err
	}

	configfile.Install()
	cfgPath := config.GetConfigPath()
	existingType := config.GetValue(name, "type")

	if opts.Reconnect {
		if existingType == "" {
			return cfgPath, fmt.Errorf("setup: remote %q does not exist in %s (run without --reconnect to create it)", name, cfgPath)
		}
		if existingType != "onedrive" {
			return cfgPath, fmt.Errorf("setup: remote %q has type %q, expected \"onedrive\"", name, existingType)
		}
		fsInfo, configName, _, m, err := fs.ConfigFs(name + ":")
		if err != nil {
			return cfgPath, fmt.Errorf("setup: load remote %q: %w", name, err)
		}
		if opts.Headless {
			err = runHeadlessPostConfig(ctx, configName, m, fsInfo)
		} else {
			err = config.PostConfig(ctx, configName, m, fsInfo)
		}
		if err != nil {
			return cfgPath, fmt.Errorf("setup: reconnect remote %q: %w", name, err)
		}
		config.SaveConfig()
		return cfgPath, nil
	}

	if existingType != "" && !opts.Force {
		return cfgPath, fmt.Errorf("setup: remote %q already exists in %s (pass --reconnect to re-authenticate or --force to overwrite)", name, cfgPath)
	}

	config.LoadedData().DeleteSection(name)
	config.LoadedData().SetValue(name, "type", "onedrive")
	if region != "" {
		config.LoadedData().SetValue(name, "region", region)
	}
	fsInfo, configName, _, m, err := fs.ConfigFs(name + ":")
	if err != nil {
		config.LoadedData().DeleteSection(name)
		return cfgPath, fmt.Errorf("setup: load remote %q: %w", name, err)
	}
	if opts.Headless {
		err = runHeadlessPostConfig(ctx, configName, m, fsInfo)
	} else {
		err = config.PostConfig(ctx, configName, m, fsInfo)
	}
	if err != nil {
		config.LoadedData().DeleteSection(name)
		return cfgPath, fmt.Errorf("setup: configure OneDrive remote %q: %w", name, err)
	}
	config.SaveConfig()
	return cfgPath, nil
}

// runHeadlessPostConfig runs Rclone's backend config wizard without invoking a
// local browser. When Rclone's local OAuth server calls oauthutil.OpenURL, it
// fetches the direct Microsoft authorization URL, prints copy-paste instructions,
// reads the redirect URL from os.Stdin (byte-by-byte so nothing is over-buffered
// ahead of subsequent prompts), and forwards the query string to the local server.
func runHeadlessPostConfig(ctx context.Context, name string, m configmap.Mapper, ri *fs.RegInfo) error {
	if ri.Config == nil {
		return fmt.Errorf("backend doesn't support reconnect or authorize")
	}

	oauthCtx, cancelOAuth := context.WithCancel(ctx)
	defer cancelOAuth()

	var wg sync.WaitGroup
	defer wg.Wait()

	prevOpenURL := oauthutil.OpenURL
	oauthutil.OpenURL = func(localAuthURL string) error {
		wg.Add(1)
		go func() {
			defer wg.Done()
			handleHeadlessAuthPrompt(oauthCtx, localAuthURL, os.Stdin, os.Stdout)
		}()
		return nil
	}
	defer func() {
		oauthutil.OpenURL = prevOpenURL
	}()

	choices := configmap.Simple{"config_is_local": "true"}
	in := fs.ConfigIn{}
	for {
		out, err := fs.BackendConfig(ctx, name, m, ri, choices, in)
		if err != nil {
			return err
		}
		if out == nil {
			break
		}
		if out.Error != "" {
			fmt.Println(out.Error)
		}
		in.State = out.State
		in.Result = out.Result
		if out.Option != nil {
			if out.Option.Default == nil {
				out.Option.Default = ""
			}
			if def, isBool := out.Option.Default.(bool); isBool &&
				len(out.Option.Examples) == 2 &&
				out.Option.Examples[0].Help == "Yes" &&
				out.Option.Examples[0].Value == "true" &&
				out.Option.Examples[1].Help == "No" &&
				out.Option.Examples[1].Value == "false" &&
				out.Option.Exclusive {
				fmt.Println(out.Option.Help)
				in.Result = fmt.Sprint(config.Confirm(def))
			} else {
				value := config.ChooseOption(out.Option, name)
				if value != "" {
					if err := out.Option.Set(value); err != nil {
						return fmt.Errorf("failed to set option: %w", err)
					}
				}
				in.Result = out.Option.String()
			}
		}
		if out.State == "" {
			break
		}
		fmt.Println()
	}
	return nil
}

func stopRcloneOAuthServer(ctx context.Context) {
	call := rc.Calls.Get("config/oauthstop")
	if call == nil {
		return
	}
	_, _ = call.Fn(ctx, rc.Params{})
}

func handleHeadlessAuthPrompt(ctx context.Context, localAuthURL string, in io.Reader, out io.Writer) {
	authURL, err := extractDirectAuthURL(ctx, localAuthURL)
	if err != nil {
		fmt.Fprintf(out, "\nError preparing headless authentication URL: %v\n", err)
		stopRcloneOAuthServer(ctx)
		return
	}

	fmt.Fprintf(out, `
=== Headless OneDrive Authentication ===
1. Open the following URL in a browser on any device:

   %s

2. Sign in and authorize access.
3. Your browser will redirect to http://localhost:53682/?code=...&state=...
   A "can't connect" or "unable to connect" page is expected.
4. Copy the FULL redirect URL from your browser's address bar and paste it below.

`, authURL)

	for {
		fmt.Fprint(out, "Redirect URL> ")
		line, rErr := readLineUnbuffered(in)
		if rErr != nil && len(line) == 0 {
			fmt.Fprintf(out, "\nHeadless authentication aborted (%v).\n", rErr)
			stopRcloneOAuthServer(ctx)
			return
		}
		rawQuery, pErr := parseCallbackQuery(line)
		if pErr != nil {
			fmt.Fprintf(out, "Invalid redirect URL: %v\nPaste the full URL (or ?code=...&state=...) from your browser address bar.\n", pErr)
			if rErr != nil {
				stopRcloneOAuthServer(ctx)
				return
			}
			continue
		}
		if fErr := forwardHeadlessCallback(ctx, localAuthURL, rawQuery); fErr != nil {
			fmt.Fprintf(out, "Failed to deliver authorization code to local setup server: %v\n", fErr)
			stopRcloneOAuthServer(ctx)
		}
		return
	}
}

// readLineUnbuffered reads one line byte-by-byte from r so no bytes are buffered
// past '\n' ahead of Rclone's subsequent stdin prompts.
func readLineUnbuffered(r io.Reader) (string, error) {
	var buf [1]byte
	var out []byte
	for {
		n, err := r.Read(buf[:])
		if n > 0 {
			if buf[0] == '\n' {
				return strings.TrimSuffix(string(out), "\r"), nil
			}
			out = append(out, buf[0])
		}
		if err != nil {
			return strings.TrimSuffix(string(out), "\r"), err
		}
	}
}

// extractDirectAuthURL requests Rclone's local /auth redirect without following
// it and returns the target Microsoft OAuth URL from the Location header.
func extractDirectAuthURL(ctx context.Context, localAuthURL string) (string, error) {
	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, localAuthURL, nil)
	if err != nil {
		return "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	loc := resp.Header.Get("Location")
	if loc == "" {
		return "", fmt.Errorf("expected redirect Location from %s, got HTTP %d", localAuthURL, resp.StatusCode)
	}
	return loc, nil
}

// parseCallbackQuery extracts and validates the raw query string containing
// "code" or "error" from a pasted redirect URL, query string, or bare parameters.
func parseCallbackQuery(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	s = strings.Trim(s, `"'`)
	s = strings.TrimSpace(s)
	if s == "" {
		return "", fmt.Errorf("empty input")
	}

	var rawQuery string
	switch {
	case strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://"):
		u, err := url.Parse(s)
		if err != nil {
			return "", fmt.Errorf("parse URL: %w", err)
		}
		rawQuery = u.RawQuery
	case strings.HasPrefix(s, "?"):
		rawQuery = s[1:]
	default:
		if idx := strings.IndexByte(s, '?'); idx >= 0 {
			rawQuery = s[idx+1:]
		} else {
			rawQuery = s
		}
	}
	if rawQuery == "" {
		return "", fmt.Errorf("missing query parameters (expected code=...&state=...)")
	}
	vals, err := url.ParseQuery(rawQuery)
	if err != nil {
		return "", fmt.Errorf("parse query parameters: %w", err)
	}
	if vals.Get("code") == "" && vals.Get("error") == "" {
		return "", fmt.Errorf("missing 'code' (or 'error') query parameter")
	}
	return rawQuery, nil
}

// forwardHeadlessCallback delivers the raw OAuth callback query string to
// Rclone's local auth server listening on the host/port of localAuthURL.
func forwardHeadlessCallback(ctx context.Context, localAuthURL, rawQuery string) error {
	u, err := url.Parse(localAuthURL)
	if err != nil {
		return err
	}
	callbackURL := &url.URL{
		Scheme:   u.Scheme,
		Host:     u.Host,
		Path:     "/",
		RawQuery: rawQuery,
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, callbackURL.String(), nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}
