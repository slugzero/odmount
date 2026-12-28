package setup

import (
	"context"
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
