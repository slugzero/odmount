// Package setup provides interactive one-time OneDrive remote creation and
// re-authentication directly in rclone.conf using Rclone's public config API.
package setup

import (
	"context"
	"fmt"
	"strings"

	_ "github.com/rclone/rclone/backend/onedrive"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configfile"
	"github.com/rclone/rclone/fs/fspath"
)

// Options configures interactive OneDrive setup or re-authentication.
type Options struct {
	RemoteName string // Defaults to "onedrive"
	Region     string // Optional: global, us, de, cn
	Reconnect  bool   // Re-authenticate an existing OneDrive remote
	Force      bool   // Overwrite an existing remote with the same name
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
		if err := config.PostConfig(ctx, configName, m, fsInfo); err != nil {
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
	if err := config.PostConfig(ctx, configName, m, fsInfo); err != nil {
		config.LoadedData().DeleteSection(name)
		return cfgPath, fmt.Errorf("setup: configure OneDrive remote %q: %w", name, err)
	}
	config.SaveConfig()
	return cfgPath, nil
}
