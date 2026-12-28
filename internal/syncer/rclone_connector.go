package syncer

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	_ "github.com/rclone/rclone/backend/onedrive"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config"
	"github.com/rclone/rclone/fs/config/configfile"
	"github.com/rclone/rclone/fs/config/obscure"
	"github.com/rclone/rclone/fs/fshttp"
	"github.com/rclone/rclone/lib/encoder"
	"github.com/rclone/rclone/lib/oauthutil"
)

// Constants matching upstream rclone/backend/onedrive defaults so ODmount can
// reuse existing rclone.conf OneDrive tokens out of the box (Zero-Fork!).
const (
	defaultRcloneOneDriveClientID        = "b15665d9-eda6-4092-8539-0eec376afd59"
	defaultRcloneOneDriveEncryptedSecret = "_JUdzh3LnKNqSPcf4Wu5fgMFIQOI8glZu_akYgR8yf6egowNBg-R"

	// Keep IO idle timeout strictly below pinfs.DefaultUploadStallTimeout (90s) so
	// half-open TCP/HTTP2 sockets after suspend/resume fail and get evicted from the
	// pool instead of being repeatedly reused on stall retries.
	rcloneConnectTimeout = 15 * time.Second
	rcloneIOTimeout      = 45 * time.Second
)

var (
	graphEndpoints = map[string]string{
		"":       "https://graph.microsoft.com",
		"global": "https://graph.microsoft.com",
		"us":     "https://graph.microsoft.us",
		"de":     "https://graph.microsoft.de",
		"cn":     "https://microsoftgraph.chinacloudapi.cn",
	}
	authEndpoints = map[string]string{
		"":       "https://login.microsoftonline.com",
		"global": "https://login.microsoftonline.com",
		"us":     "https://login.microsoftonline.us",
		"de":     "https://login.microsoftonline.de",
		"cn":     "https://login.chinacloudapi.cn",
	}
)

// RcloneConnector lazily connects to a configured OneDrive remote in rclone.conf.
type RcloneConnector struct {
	RemoteSpec string       // e.g. "onedrive:" or "onedrive:Subfolder"
	Logger     *slog.Logger // Optional logger for OneDrive throttle INFO events
}

// NormalizeRemoteSpec ensures bare Rclone remote names (including names with spaces,
// e.g. "My OneDrive") carry a trailing ":" so Rclone never treats them as local paths.
func NormalizeRemoteSpec(spec string) string {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return "onedrive:"
	}
	if !strings.Contains(spec, ":") {
		return spec + ":"
	}
	return spec
}

// NewRcloneConnector constructs a Connector backed by Rclone's standard config file.
func NewRcloneConnector(remoteSpec string) *RcloneConnector {
	configfile.Install()
	return &RcloneConnector{RemoteSpec: NormalizeRemoteSpec(remoteSpec)}
}

// Connect instantiates the upstream rclone/backend/onedrive fs.Fs and a companion
// HTTPGraphDeltaClient sharing the exact same OAuth2 token source in rclone.conf.
func (rc *RcloneConnector) Connect(ctx context.Context) (*RemoteConnection, error) {
	spec := NormalizeRemoteSpec(rc.RemoteSpec)
	fsInfo, remoteName, subPath, connCfg, err := fs.ParseRemote(spec)
	if err != nil {
		return nil, fmt.Errorf("syncer: parse remote %q: %w", spec, err)
	}
	if remoteName == "" {
		return nil, fmt.Errorf("syncer: remote %q must specify an rclone.conf remote name (e.g. 'onedrive:')", spec)
	}

	connCtx, ci := fs.AddConfig(ctx)
	ci.ConnectTimeout = fs.Duration(rcloneConnectTimeout)
	ci.Timeout = fs.Duration(rcloneIOTimeout)
	if rc.Logger != nil {
		InstallRcloneThrottleLogger(rc.Logger)
		ci.LogLevel = fs.LogLevelDebug
	}

	upstream, err := fs.NewFs(connCtx, spec)
	if err != nil {
		return nil, err
	}
	// Separate fs.Fs instance gives interactive downloads their own Rclone pacer,
	// dirCache lock, and HTTP connection pool so they never queue behind uploads.
	downloadUpstream, dlErr := fs.NewFs(connCtx, spec)
	if dlErr != nil {
		downloadUpstream = nil
	}
	shutdownAll := func() {
		if sd, ok := upstream.(fs.Shutdowner); ok {
			_ = sd.Shutdown(context.Background())
		}
		if downloadUpstream != nil {
			if sd, ok := downloadUpstream.(fs.Shutdowner); ok {
				_ = sd.Shutdown(context.Background())
			}
		}
	}

	var opts fs.Options
	if fsInfo != nil {
		opts = fsInfo.Options
	}
	m := fs.ConfigMap("", opts, remoteName, connCfg)
	driveID, _ := m.Get("drive_id")
	driveType, _ := m.Get("drive_type")
	region, _ := m.Get("region")
	tenant, _ := m.Get("tenant")
	if tenant == "" {
		tenant = "common"
	}

	enc := DefaultOneDriveEncoding
	if rawEnc, ok := m.Get(config.ConfigEncoding); ok && strings.TrimSpace(rawEnc) != "" {
		var parsed encoder.MultiEncoder
		if err := parsed.Set(rawEnc); err == nil {
			enc = parsed
		}
	}

	// If this remote isn't a Microsoft Graph drive with a drive_id (or is China region without delta),
	// fall back cleanly to fs.Fs tree walk mode.
	if driveID == "" || region == "cn" {
		return &RemoteConnection{
			Upstream:         upstream,
			DownloadUpstream: downloadUpstream,
			DriveType:        driveType,
			NameEncoder:      enc,
			HasCustomEncoder: true,
			Close:            shutdownAll,
		}, nil
	}

	authBase, ok := authEndpoints[region]
	if !ok {
		authBase = authEndpoints["global"]
	}
	graphBase, ok := graphEndpoints[region]
	if !ok {
		graphBase = graphEndpoints["global"]
	}

	oauthCfg := &oauthutil.Config{
		Scopes:       []string{"Files.Read", "Files.ReadWrite", "Files.Read.All", "Files.ReadWrite.All", "Sites.Read.All", "offline_access"},
		AuthURL:      authBase + "/" + strings.TrimPrefix(tenant, "/") + "/oauth2/v2.0/authorize",
		TokenURL:     authBase + "/" + strings.TrimPrefix(tenant, "/") + "/oauth2/v2.0/token",
		ClientID:     defaultRcloneOneDriveClientID,
		ClientSecret: obscure.MustReveal(defaultRcloneOneDriveEncryptedSecret),
		RedirectURL:  oauthutil.RedirectLocalhostURL,
	}

	oAuthHTTPClient, _, err := oauthutil.NewClientWithBaseClient(connCtx, remoteName, m, oauthCfg, fshttp.NewClient(connCtx))
	if err != nil {
		return nil, fmt.Errorf("syncer: init OAuth delta client for %q: %w", remoteName, err)
	}

	deltaClient := &HTTPGraphDeltaClient{
		HTTPClient:   oAuthHTTPClient,
		GraphBaseURL: graphBase,
		DriveID:      driveID,
		DriveType:    driveType,
		RootSubpath:  subPath,
		NameEncoder:  enc,
		Logger:       rc.Logger,
	}
	return &RemoteConnection{
		Upstream:         upstream,
		DownloadUpstream: downloadUpstream,
		DriveType:        driveType,
		Delta:            deltaClient,
		Restorer:         deltaClient,
		WebURL:           deltaClient,
		Account:          deltaClient,
		NameEncoder:      enc,
		HasCustomEncoder: true,
		Close: func() {
			shutdownAll()
			if oAuthHTTPClient != nil {
				oAuthHTTPClient.CloseIdleConnections()
			}
		},
	}, nil
}
