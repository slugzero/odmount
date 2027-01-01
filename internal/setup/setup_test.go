package setup

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configfile"
)

func TestNormalizeRemoteName(t *testing.T) {
	for input, want := range map[string]string{
		"":             "onedrive",
		"   ":          "onedrive",
		"onedrive:":    "onedrive",
		"work":         "work",
		"My OneDrive:": "My OneDrive",
	} {
		got, err := NormalizeRemoteName(input)
		if err != nil || got != want {
			t.Errorf("NormalizeRemoteName(%q) = %q, %v; want %q, nil", input, got, err, want)
		}
	}
	for _, bad := range []string{"onedrive:Subdir", "a/b", "a:b:c"} {
		if got, err := NormalizeRemoteName(bad); err == nil {
			t.Errorf("NormalizeRemoteName(%q) = %q, nil; want error", bad, got)
		}
	}
}

func TestValidateRegion(t *testing.T) {
	for _, ok := range []string{"", "global", "GLOBAL", " us ", "de", "cn"} {
		if _, err := ValidateRegion(ok); err != nil {
			t.Errorf("ValidateRegion(%q) unexpected error: %v", ok, err)
		}
	}
	if _, err := ValidateRegion("mars"); err == nil {
		t.Fatal("ValidateRegion(mars) expected error")
	}
}

func TestRunGuardsExistingMissingAndNonOneDriveRemotes(t *testing.T) {
	ctx := context.Background()
	tmpConf := filepath.Join(t.TempDir(), "rclone.conf")
	initial := "[existing_od]\ntype = onedrive\n\n[other_s3]\ntype = s3\n"
	if err := os.WriteFile(tmpConf, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}

	configfile.Install()
	prevPath := config.GetConfigPath()
	t.Setenv("RCLONE_CONFIG", tmpConf)
	if err := config.SetConfigPath(tmpConf); err != nil {
		t.Fatal(err)
	}
	if err := config.LoadedData().Load(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = config.SetConfigPath(prevPath)
	})

	// 1. Existing remote without --force or --reconnect fails cleanly.
	if _, err := Run(ctx, Options{RemoteName: "existing_od"}); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("expected already-exists error, got %v", err)
	}
	// 2. --reconnect on missing remote fails cleanly.
	if _, err := Run(ctx, Options{RemoteName: "missing_od", Reconnect: true}); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("expected does-not-exist error, got %v", err)
	}
	// 3. --reconnect on non-onedrive remote fails cleanly.
	if _, err := Run(ctx, Options{RemoteName: "other_s3", Reconnect: true}); err == nil || !strings.Contains(err.Error(), "expected \"onedrive\"") {
		t.Fatalf("expected non-onedrive type error, got %v", err)
	}
}

func TestParseCallbackQuery(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "full http redirect",
			in:   "http://localhost:53682/?code=abc123&state=xyz789",
			want: "code=abc123&state=xyz789",
		},
		{
			name: "full https redirect",
			in:   "https://localhost:53682/?code=abc123&state=xyz789",
			want: "code=abc123&state=xyz789",
		},
		{
			name: "leading question mark",
			in:   "?code=abc123&state=xyz789",
			want: "code=abc123&state=xyz789",
		},
		{
			name: "bare query string",
			in:   "code=abc123&state=xyz789",
			want: "code=abc123&state=xyz789",
		},
		{
			name: "quoted and padded",
			in:   "  \"http://localhost:53682/?code=abc123&state=xyz789\"  \r\n",
			want: "code=abc123&state=xyz789",
		},
		{
			name: "error callback",
			in:   "http://localhost:53682/?error=access_denied&error_description=cancelled",
			want: "error=access_denied&error_description=cancelled",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseCallbackQuery(tc.in)
			if err != nil {
				t.Fatalf("parseCallbackQuery(%q) unexpected error: %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("parseCallbackQuery(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
	for _, bad := range []string{"", "   ", "http://localhost:53682/", "http://localhost:53682/?state=only", "not-a-callback"} {
		if got, err := parseCallbackQuery(bad); err == nil {
			t.Errorf("parseCallbackQuery(%q) = %q, nil; want error", bad, got)
		}
	}
}

func TestExtractDirectAuthURLAndForwardHeadlessCallback(t *testing.T) {
	const wantAuthURL = "https://login.microsoftonline.com/common/oauth2/v2.0/authorize?client_id=test&state=xyz"
	gotQueryCh := make(chan url.Values, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/auth":
			http.Redirect(w, r, wantAuthURL, http.StatusFound)
		case "/":
			gotQueryCh <- r.URL.Query()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	localAuthURL := srv.URL + "/auth?state=xyz"
	gotAuthURL, err := extractDirectAuthURL(ctx, localAuthURL)
	if err != nil {
		t.Fatalf("extractDirectAuthURL: %v", err)
	}
	if gotAuthURL != wantAuthURL {
		t.Fatalf("extractDirectAuthURL = %q, want %q", gotAuthURL, wantAuthURL)
	}

	if err := forwardHeadlessCallback(ctx, localAuthURL, "code=abc123&state=xyz"); err != nil {
		t.Fatalf("forwardHeadlessCallback: %v", err)
	}
	vals := <-gotQueryCh
	if vals.Get("code") != "abc123" || vals.Get("state") != "xyz" {
		t.Fatalf("forwarded query mismatch: got %v", vals)
	}
}
