package syncer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/rclone/rclone/backend/onedrive/api"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/encoder"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/internal/pinfs"
)

var (
	// ErrDeltaTokenExpired indicates HTTP 410 Gone from Microsoft Graph /delta.
	ErrDeltaTokenExpired = errors.New("syncer: delta token expired (410 Gone)")
)

// DefaultOneDriveEncoding matches upstream rclone/backend/onedrive's default filename
// encoding (converting leading/trailing spaces like " LeadingSpace" <-> "␠LeadingSpace" and reserved
// Windows characters like ":?" <-> "：？") so raw Graph /delta items decode to the exact
// same POSIX filenames that Rclone's OneDrive fs.Fs presents.
const DefaultOneDriveEncoding = encoder.Display |
	encoder.EncodeBackSlash |
	encoder.EncodeLeftSpace |
	encoder.EncodeLeftTilde |
	encoder.EncodeRightPeriod |
	encoder.EncodeRightSpace |
	encoder.EncodeWin |
	encoder.EncodeInvalidUtf8

// RemoteConnection bundles an active upstream Rclone fs.Fs and its companion DeltaFetcher.
type RemoteConnection struct {
	Upstream         fs.Fs
	DownloadUpstream fs.Fs // Optional dedicated fs.Fs for downloads (isolated pacer/dirCache/HTTP pool)
	DriveType        string
	Delta            DeltaFetcher
	Restorer         pinfs.RemoteRestorer
	WebURL           pinfs.WebURLResolver
	Account          AccountFetcher // Optional fetcher for OneDrive account name (.xdg-volume-info label)
	NameEncoder      encoder.MultiEncoder
	HasCustomEncoder bool
	Close            func() // Optional teardown to shut down background renewers and pooled HTTP transports
}

// AccountFetcher retrieves the signed-in OneDrive account email/UPN/display name.
type AccountFetcher interface {
	FetchAccountName(ctx context.Context) (string, error)
}

// Connector lazily establishes a RemoteConnection once network access is available.
type Connector interface {
	Connect(ctx context.Context) (*RemoteConnection, error)
}

// DeltaFetcher retrieves one page of Microsoft Graph /delta results.
type DeltaFetcher interface {
	// FetchPage fetches the initial delta page (when link == ""), or follows a
	// persisted deltaLink / @odata.nextLink URL (when link != "").
	FetchPage(ctx context.Context, link string) (*api.DeltaResponse, error)
}

// DefaultDeltaPageTimeout bounds each Microsoft Graph /delta HTTP request and
// JSON body decode so a wedged HTTP/2 stream cannot hold writeback indefinitely.
const DefaultDeltaPageTimeout = 60 * time.Second

const (
	deltaPageTop      = "1000"
	deltaSelectFields = "id,name,size,eTag,file,folder,deleted,parentReference,fileSystemInfo,lastModifiedDateTime,remoteItem,package,root"
)

// HTTPGraphDeltaClient implements DeltaFetcher over an authenticated *http.Client
// (typically backed by Rclone's oauthutil token source).
type HTTPGraphDeltaClient struct {
	HTTPClient   *http.Client
	GraphBaseURL string // e.g. "https://graph.microsoft.com"
	DriveID      string
	DriveType    string // e.g. "personal", "business", "documentLibrary"
	RootSubpath  string // optional remote subpath when mounting a subfolder of a drive
	NameEncoder  encoder.MultiEncoder
	Logger       *slog.Logger
	PageTimeout  time.Duration // per-page HTTP request + decode timeout (default DefaultDeltaPageTimeout)
}

func (c *HTTPGraphDeltaClient) log() *slog.Logger {
	if c.Logger != nil {
		return c.Logger
	}
	return slog.Default()
}

func isTransientDeltaStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

// FetchPage queries Microsoft Graph /delta with automatic 429/500/502/503/504
// retry backoff, 410 Gone detection, and a per-page timeout.
func (c *HTTPGraphDeltaClient) FetchPage(ctx context.Context, link string) (*api.DeltaResponse, error) {
	targetURL := link
	if targetURL == "" {
		base := strings.TrimRight(c.GraphBaseURL, "/")
		if base == "" {
			base = "https://graph.microsoft.com"
		}
		targetURL = fmt.Sprintf("%s/v1.0/drives/%s/root/delta?$top=%s&$select=%s", base, url.PathEscape(c.DriveID), deltaPageTop, deltaSelectFields)
	}
	pageTimeout := c.PageTimeout
	if pageTimeout <= 0 {
		pageTimeout = DefaultDeltaPageTimeout
	}

	const maxAttempts = 5
	for attempt := range maxAttempts {
		reqCtx, cancel := context.WithTimeout(ctx, pageTimeout)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
		if err != nil {
			cancel()
			return nil, err
		}
		req.Header.Set("Accept", "application/json")

		resp, err := c.HTTPClient.Do(req)
		if err != nil {
			timedOut := errors.Is(reqCtx.Err(), context.DeadlineExceeded)
			cancel()
			if timedOut {
				return nil, fmt.Errorf("syncer: Graph /delta page timed out after %s: %w", pageTimeout, err)
			}
			return nil, err
		}

		if resp.StatusCode == http.StatusGone {
			_ = resp.Body.Close()
			cancel()
			return nil, ErrDeltaTokenExpired
		}

		if isTransientDeltaStatus(resp.StatusCode) {
			wait := parseRetryAfter(resp.Header.Get("Retry-After"), attempt)
			exhausted := attempt == maxAttempts-1
			isThrottle := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable
			var body []byte
			if isThrottle {
				c.log().Info("onedrive throttled",
					"source", "graph",
					"op", "delta",
					"status", resp.StatusCode,
					"retry_after", wait,
					"attempt", attempt+1,
					"max_attempts", maxAttempts,
					"exhausted", exhausted,
				)
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			} else {
				body, _ = io.ReadAll(io.LimitReader(resp.Body, 4096))
				c.log().Warn("onedrive delta transient error; retrying",
					"source", "graph",
					"op", "delta",
					"status", resp.StatusCode,
					"retry_after", wait,
					"attempt", attempt+1,
					"max_attempts", maxAttempts,
					"exhausted", exhausted,
				)
			}
			_ = resp.Body.Close()
			cancel()
			if exhausted {
				if isThrottle {
					return nil, fmt.Errorf("syncer: Graph throttled (%d) after %d attempts", resp.StatusCode, maxAttempts)
				}
				return nil, fmt.Errorf("syncer: Graph /delta HTTP %d after %d attempts: %s", resp.StatusCode, maxAttempts, strings.TrimSpace(string(body)))
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(wait):
				continue
			}
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			cancel()
			return nil, fmt.Errorf("syncer: Graph /delta HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}

		var delta api.DeltaResponse
		decErr := json.NewDecoder(resp.Body).Decode(&delta)
		_ = resp.Body.Close()
		timedOut := errors.Is(reqCtx.Err(), context.DeadlineExceeded)
		cancel()
		if decErr != nil {
			if timedOut {
				return nil, fmt.Errorf("syncer: Graph /delta page timed out after %s: %w", pageTimeout, decErr)
			}
			return nil, fmt.Errorf("syncer: decode delta JSON: %w", decErr)
		}
		return &delta, nil
	}
	return nil, errors.New("syncer: unreachable delta retry exhaustion")
}

// RestoreItem restores a soft-deleted item from OneDrive Personal's recycle bin via
// POST /v1.0/drives/{driveId}/items/{itemId}/restore. OneDrive for Business /
// SharePoint does not expose Graph driveItem:restore and returns syscall.EOPNOTSUPP.
func (c *HTTPGraphDeltaClient) RestoreItem(ctx context.Context, remoteItemID, targetParentID, targetName string) (*metadb.Entry, error) {
	if c.DriveType != "" && !strings.EqualFold(c.DriveType, "personal") {
		return nil, syscall.EOPNOTSUPP
	}
	rawID := stripDrivePrefix(remoteItemID)
	if rawID == "" {
		return nil, fs.ErrorObjectNotFound
	}
	base := strings.TrimRight(c.GraphBaseURL, "/")
	if base == "" {
		base = "https://graph.microsoft.com"
	}
	targetURL := fmt.Sprintf("%s/v1.0/drives/%s/items/%s/restore", base, url.PathEscape(c.DriveID), url.PathEscape(rawID))

	payloadMap := make(map[string]any)
	if rawParent := stripDrivePrefix(targetParentID); rawParent != "" {
		payloadMap["parentReference"] = map[string]string{"id": rawParent}
	}
	if targetName != "" {
		enc := c.NameEncoder
		if enc == 0 {
			enc = DefaultOneDriveEncoding
		}
		payloadMap["name"] = enc.FromStandardName(targetName)
	}
	bodyBytes, err := json.Marshal(payloadMap)
	if err != nil {
		return nil, err
	}

	httpClient := c.HTTPClient
	if httpClient == nil {
		httpClient = http.DefaultClient
	}

	const maxAttempts = 5
	for attempt := range maxAttempts {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(bodyBytes))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("Content-Type", "application/json")

		resp, err := httpClient.Do(req)
		if err != nil {
			return nil, err
		}

		if resp.StatusCode == http.StatusNotFound {
			_ = resp.Body.Close()
			return nil, fs.ErrorObjectNotFound
		}
		if resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode == http.StatusNotImplemented {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			return nil, fmt.Errorf("syncer: Graph restore unsupported (%d): %s: %w", resp.StatusCode, strings.TrimSpace(string(body)), syscall.EOPNOTSUPP)
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			wait := parseRetryAfter(resp.Header.Get("Retry-After"), attempt)
			exhausted := attempt == maxAttempts-1
			c.log().Info("onedrive throttled",
				"source", "graph",
				"op", "restore",
				"status", resp.StatusCode,
				"retry_after", wait,
				"attempt", attempt+1,
				"max_attempts", maxAttempts,
				"exhausted", exhausted,
			)
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			if exhausted {
				return nil, fmt.Errorf("syncer: Graph restore throttled (%d) after %d attempts", resp.StatusCode, maxAttempts)
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(wait):
				continue
			}
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			return nil, fmt.Errorf("syncer: Graph restore HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}

		var item api.Item
		decErr := json.NewDecoder(resp.Body).Decode(&item)
		_ = resp.Body.Close()
		if decErr != nil {
			return nil, fmt.Errorf("syncer: decode restore JSON: %w", decErr)
		}

		driveID := c.DriveID
		if p := item.GetParentReference(); p != nil && p.DriveID != "" {
			driveID = p.DriveID
		}
		enc := c.NameEncoder
		if enc == 0 {
			enc = DefaultOneDriveEncoding
		}
		var qxh string
		if item.GetFolder() == nil {
			if fileFacet := item.GetFile(); fileFacet != nil && fileFacet.Hashes.QuickXorHash != "" {
				if norm, nErr := blobcache.NormalizeQuickXorHash(fileFacet.Hashes.QuickXorHash); nErr == nil {
					qxh = norm
				}
			}
		}
		modTime := time.Time(item.GetLastModifiedDateTime())
		if fsi := item.GetFileSystemInfo(); fsi != nil && !time.Time(fsi.LastModifiedDateTime).IsZero() {
			modTime = time.Time(fsi.LastModifiedDateTime)
		}
		return &metadb.Entry{
			ItemID:       normalizeGraphItemID(driveID, item.GetID()),
			Name:         enc.ToStandardName(item.GetName()),
			IsDir:        item.GetFolder() != nil,
			Size:         item.GetSize(),
			ModTime:      modTime,
			QuickXorHash: qxh,
			ETag:         item.ETag,
			SyncState:    metadb.SyncClean,
			RemoteHash:   qxh,
			RemoteSize:   item.GetSize(),
		}, nil
	}
	return nil, errors.New("syncer: unreachable restore retry exhaustion")
}

// FetchWebURL looks up the Microsoft 365 / OneDrive browser URL for remoteItemID via
// GET /v1.0/drives/{driveId}/items/{itemId}?$select=id,name,webUrl.
func (c *HTTPGraphDeltaClient) FetchWebURL(ctx context.Context, remoteItemID string) (string, error) {
	if c.HTTPClient == nil || c.DriveID == "" {
		return "", syscall.EOPNOTSUPP
	}
	rawID := stripDrivePrefix(remoteItemID)
	if rawID == "" {
		return "", metadb.ErrNotFound
	}
	base := strings.TrimRight(c.GraphBaseURL, "/")
	if base == "" {
		base = "https://graph.microsoft.com"
	}
	targetURL := fmt.Sprintf("%s/v1.0/drives/%s/items/%s?$select=id,name,webUrl",
		base, url.PathEscape(c.DriveID), url.PathEscape(rawID))

	const maxAttempts = 3
	for attempt := range maxAttempts {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			return "", err
		}
		req.Header.Set("Accept", "application/json")

		resp, err := c.HTTPClient.Do(req)
		if err != nil {
			return "", err
		}
		if resp.StatusCode == http.StatusNotFound {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			return "", metadb.ErrNotFound
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			wait := parseRetryAfter(resp.Header.Get("Retry-After"), attempt)
			exhausted := attempt == maxAttempts-1
			c.log().Info("onedrive throttled",
				"source", "graph",
				"op", "web_url",
				"status", resp.StatusCode,
				"retry_after", wait,
				"attempt", attempt+1,
				"max_attempts", maxAttempts,
				"exhausted", exhausted,
			)
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			if exhausted {
				return "", fmt.Errorf("syncer: Graph webUrl throttled (%d) after %d attempts", resp.StatusCode, maxAttempts)
			}
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(wait):
				continue
			}
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			return "", fmt.Errorf("syncer: Graph webUrl HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		var payload struct {
			Name   string `json:"name"`
			WebURL string `json:"webUrl"`
		}
		decErr := json.NewDecoder(resp.Body).Decode(&payload)
		_ = resp.Body.Close()
		if decErr != nil {
			return "", fmt.Errorf("syncer: decode webUrl JSON: %w", decErr)
		}
		return normalizeM365WebURL(payload.WebURL, payload.Name)
	}
	return "", errors.New("syncer: unreachable webUrl retry exhaustion")
}

func isOfficeWebExt(pathOrName string) bool {
	ext := strings.ToLower(path.Ext(pathOrName))
	switch ext {
	case ".docx", ".xlsx", ".pptx", ".doc", ".xls", ".ppt", ".docm", ".xlsm", ".pptm", ".odt", ".ods", ".odp", ".rtf", ".csv":
		return true
	default:
		return false
	}
}

func isSharePointHost(host string) bool {
	h := strings.ToLower(host)
	return strings.HasSuffix(h, ".sharepoint.com") ||
		strings.HasSuffix(h, ".sharepoint.us") ||
		strings.HasSuffix(h, ".sharepoint.de") ||
		strings.HasSuffix(h, ".sharepoint.cn")
}

func normalizeM365WebURL(rawURL, itemName string) (string, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return "", errors.New("syncer: Graph item has empty webUrl")
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("syncer: invalid webUrl: %w", err)
	}
	if !strings.EqualFold(u.Scheme, "https") || u.Host == "" {
		return "", fmt.Errorf("syncer: refusing non-https webUrl scheme %q", u.Scheme)
	}
	// Direct SharePoint file URLs trigger a download unless web=1 is set; Doc.aspx
	// and /_layouts/ URLs already open the M365 web editor directly.
	if isSharePointHost(u.Hostname()) && !strings.Contains(strings.ToLower(u.Path), "/_layouts/") {
		if isOfficeWebExt(u.Path) || isOfficeWebExt(itemName) {
			q := u.Query()
			if q.Get("web") == "" {
				q.Set("web", "1")
				u.RawQuery = q.Encode()
			}
		}
	}
	return u.String(), nil
}

// FetchAccountName resolves the signed-in OneDrive account display name
// (owner.user.displayName, then /me.displayName), falling back to email or UPN.
func (c *HTTPGraphDeltaClient) FetchAccountName(ctx context.Context) (string, error) {
	if c.HTTPClient == nil || c.DriveID == "" {
		return "", nil
	}
	base := strings.TrimRight(c.GraphBaseURL, "/")
	if base == "" {
		base = "https://graph.microsoft.com"
	}

	var fallbackAccount string
	driveURL := base + "/v1.0/drives/" + url.PathEscape(c.DriveID) + "?$select=owner,name"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, driveURL, nil)
	if err == nil {
		if resp, doErr := c.HTTPClient.Do(req); doErr == nil {
			if resp.StatusCode == http.StatusOK {
				var dr struct {
					Owner struct {
						User struct {
							Email             string `json:"email"`
							UserPrincipalName string `json:"userPrincipalName"`
							DisplayName       string `json:"displayName"`
						} `json:"user"`
					} `json:"owner"`
				}
				if decErr := json.NewDecoder(resp.Body).Decode(&dr); decErr == nil {
					if v := strings.TrimSpace(dr.Owner.User.DisplayName); v != "" {
						_ = resp.Body.Close()
						return v, nil
					}
					if v := strings.TrimSpace(dr.Owner.User.Email); v != "" {
						fallbackAccount = v
					} else if v := strings.TrimSpace(dr.Owner.User.UserPrincipalName); v != "" {
						fallbackAccount = v
					}
				}
			}
			_ = resp.Body.Close()
		}
	}

	// Fallback to /me (covers drives where owner.user omits displayName or account info).
	meURL := base + "/v1.0/me?$select=displayName,mail,userPrincipalName"
	reqMe, err := http.NewRequestWithContext(ctx, http.MethodGet, meURL, nil)
	if err == nil {
		if resp, doErr := c.HTTPClient.Do(reqMe); doErr == nil {
			if resp.StatusCode == http.StatusOK {
				var me struct {
					Mail              string `json:"mail"`
					UserPrincipalName string `json:"userPrincipalName"`
					DisplayName       string `json:"displayName"`
				}
				if decErr := json.NewDecoder(resp.Body).Decode(&me); decErr == nil {
					if v := strings.TrimSpace(me.DisplayName); v != "" {
						_ = resp.Body.Close()
						return v, nil
					}
					if fallbackAccount == "" {
						if v := strings.TrimSpace(me.Mail); v != "" {
							fallbackAccount = v
						} else if v := strings.TrimSpace(me.UserPrincipalName); v != "" {
							fallbackAccount = v
						}
					}
				}
			}
			_ = resp.Body.Close()
		}
	}
	return fallbackAccount, nil
}

func stripDrivePrefix(id string) string {
	if idx := strings.Index(id, "#"); idx >= 0 {
		return id[idx+1:]
	}
	return id
}

func retentionForDriveType(driveType string) time.Duration {
	switch strings.ToLower(strings.TrimSpace(driveType)) {
	case "business", "documentlibrary":
		return pinfs.DefaultBusinessTrashRetention
	default:
		return pinfs.DefaultPersonalTrashRetention
	}
}

func parseRetryAfter(header string, attempt int) time.Duration {
	if secs, err := strconv.Atoi(strings.TrimSpace(header)); err == nil && secs >= 0 {
		if secs == 0 {
			return 50 * time.Millisecond
		}
		return time.Duration(secs) * time.Second
	}
	// Fallback exponential backoff: 200ms, 400ms, 800ms...
	return time.Duration(200<<attempt) * time.Millisecond
}

// Config configures the background Syncer.
type Config struct {
	PinFS         *pinfs.Fs
	Connector     Connector
	PollInterval  time.Duration // Default 30s
	RetryInterval time.Duration // Default 5s when offline
	RootSubpath   string        // Optional subpath filter inside the OneDrive drive
	Logger        *slog.Logger
	OnStateChange func()
}

const quotaRefreshInterval = 5 * time.Minute

// Syncer manages lazy remote connection, incremental /delta polling, VFS ChangeNotify,
// and background re-hydration of pinned files.
type Syncer struct {
	pfs           *pinfs.Fs
	connector     Connector
	pollInterval  time.Duration
	retryInterval time.Duration
	rootSubpath   string
	logger        *slog.Logger
	onStateChange func()

	wakeCh    chan struct{}
	syncing   atomic.Bool
	syncPages atomic.Int64
	syncItems atomic.Int64

	reconnectMu    sync.Mutex
	mu             sync.RWMutex
	conn           *RemoteConnection
	accountFetched bool
	quotaFetchedAt time.Time
	lastSyncTime   time.Time
	lastErr        error
}

// New constructs a background Syncer.
func New(cfg Config) *Syncer {
	poll := cfg.PollInterval
	if poll <= 0 {
		poll = 30 * time.Second
	}
	retry := cfg.RetryInterval
	if retry <= 0 {
		retry = 5 * time.Second
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	s := &Syncer{
		pfs:           cfg.PinFS,
		connector:     cfg.Connector,
		pollInterval:  poll,
		retryInterval: retry,
		rootSubpath:   metadb.NormalizePath(cfg.RootSubpath),
		logger:        logger,
		onStateChange: cfg.OnStateChange,
		wakeCh:        make(chan struct{}, 1),
	}
	if cfg.PinFS != nil {
		cfg.PinFS.SetOnUploadStall(s.RequestReconnect)
	}
	return s
}

// IsSyncing reports whether a delta metadata sync pass is currently active.
func (s *Syncer) IsSyncing() bool {
	return s.syncing.Load()
}

// SyncProgress returns the pages and items processed so far in the active /delta cycle.
func (s *Syncer) SyncProgress() (pages, items int64) {
	return s.syncPages.Load(), s.syncItems.Load()
}

func (s *Syncer) fireStateChange() {
	if s.onStateChange != nil {
		s.onStateChange()
	}
}

// Trigger wakes the background loop immediately (e.g. after a new pin is added).
func (s *Syncer) Trigger() {
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
}

// LastSyncTime returns the timestamp of the most recent successful /delta sync.
func (s *Syncer) LastSyncTime() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastSyncTime
}

// SyncOnce attempts connection (if not yet connected), runs one complete /delta
// cycle (including 410 Gone recovery), notifies VFS, and hydrates pinned files.
func (s *Syncer) SyncOnce(ctx context.Context) error {
	s.syncing.Store(true)
	s.fireStateChange()
	finishSyncing := func() {
		if s.syncing.Swap(false) {
			s.syncPages.Store(0)
			s.syncItems.Store(0)
			s.fireStateChange()
		}
	}
	defer finishSyncing()

	startedAt := time.Now()
	wasBootstrapped := s.pfs.IsBootstrapped()
	if !wasBootstrapped {
		s.logger.Info("building initial OneDrive metadata index (/delta)...")
	} else {
		s.logger.Debug("polling OneDrive /delta for remote changes")
	}

	s.mu.RLock()
	conn := s.conn
	s.mu.RUnlock()

	holdWriteback := !s.pfs.IsOnline()
	if holdWriteback {
		// Hold background offline writeback until /delta completes so concurrent
		// cloud edits are detected and preserved as conflicts before uploads run.
		s.pfs.SetHoldWriteback(true)
		defer func() {
			if holdWriteback {
				s.pfs.SetHoldWriteback(false)
			}
		}()
	}

	if conn == nil {
		var err error
		conn, err = s.connector.Connect(ctx)
		if err != nil {
			s.recordError(err)
			s.pfs.SetOnline(false)
			return err
		}
		s.mu.Lock()
		s.conn = conn
		s.mu.Unlock()
		s.pfs.SetRemoteRestorer(conn.Restorer)
		s.pfs.SetWebURLResolver(conn.WebURL)
		s.pfs.SetAutoTrashRetention(retentionForDriveType(conn.DriveType))
		s.pfs.SetDownloadUpstream(conn.DownloadUpstream)
		s.pfs.SetUpstream(conn.Upstream, true)
	} else if !s.pfs.IsOnline() {
		s.pfs.SetOnline(true)
	}
	_, _ = s.pfs.PruneExpiredRemoteTrash(ctx)
	_, _ = s.pfs.Cache().EnforceQuota(ctx)

	s.mu.RLock()
	needAcct := conn.Account != nil && !s.accountFetched
	acctFetcher := conn.Account
	needQuota := s.quotaFetchedAt.IsZero() || time.Since(s.quotaFetchedAt) >= quotaRefreshInterval
	s.mu.RUnlock()
	if needAcct {
		if acct, aErr := acctFetcher.FetchAccountName(ctx); aErr == nil && strings.TrimSpace(acct) != "" {
			s.pfs.SetAccountName(ctx, acct)
			s.mu.Lock()
			s.accountFetched = true
			s.mu.Unlock()
		}
	}
	if needQuota {
		if qErr := s.pfs.RefreshDriveQuota(ctx); qErr == nil {
			s.mu.Lock()
			s.quotaFetchedAt = time.Now().UTC()
			s.mu.Unlock()
		} else {
			s.logger.Debug("drive quota refresh failed", "err", qErr)
		}
	}

	if conn.Delta != nil {
		if err := s.runDeltaCycle(ctx, conn.Delta); err != nil {
			if errors.Is(err, ErrDeltaTokenExpired) {
				s.logger.Warn("OneDrive delta token expired (410 Gone); performing full resync")
				if clearErr := s.pfs.Store().SetDeltaToken(ctx, ""); clearErr != nil {
					return clearErr
				}
				_ = s.pfs.Store().SetState(ctx, stateKeyDeltaNextLink, "")
				_ = s.pfs.Store().SetState(ctx, stateKeyDeltaSyncPages, "")
				_ = s.pfs.Store().SetState(ctx, stateKeyDeltaSyncItems, "")
				if err := s.runDeltaCycle(ctx, conn.Delta); err != nil {
					s.handleSyncFailure(err)
					return err
				}
			} else {
				s.handleSyncFailure(err)
				return err
			}
		}
	} else if !s.pfs.IsBootstrapped() {
		// Fallback for non-Graph remotes (e.g. simple mockremote tests)
		if err := s.pfs.BootstrapWalk(ctx); err != nil {
			s.handleSyncFailure(err)
			return err
		}
	}

	// Release writeback hold and wake upload workers as soon as /delta finishes,
	// before HydratePinned runs (which may download thousands of pinned files).
	if holdWriteback {
		holdWriteback = false
		s.pfs.SetHoldWriteback(false)
	} else {
		s.pfs.TriggerSync()
	}

	if !wasBootstrapped && s.pfs.IsBootstrapped() {
		pages, items := s.SyncProgress()
		s.logger.Info("initial OneDrive metadata index ready",
			"pages", pages,
			"items", items,
			"duration", time.Since(startedAt).Round(time.Millisecond),
		)
	}

	now := time.Now().UTC()
	s.mu.Lock()
	s.lastSyncTime = now
	s.lastErr = nil
	s.mu.Unlock()

	// Clear metadata sync status before pin hydration so UI/CLI clients show
	// live download/upload activity instead of a frozen /delta count.
	finishSyncing()

	// Ensure all pinned files (including newly discovered/updated ones) are hydrated locally.
	if hydrated, err := s.pfs.HydratePinned(ctx); err != nil && !errors.Is(err, context.Canceled) {
		s.logger.Warn("background pin hydration incomplete", "hydrated", hydrated, "err", err)
	} else if hydrated > 0 {
		s.logger.Info("hydrated pinned files", "count", hydrated)
	}

	return nil
}

func (s *Syncer) dropConnection() {
	s.mu.Lock()
	old := s.conn
	s.conn = nil
	s.accountFetched = false
	s.quotaFetchedAt = time.Time{}
	s.mu.Unlock()
	if old != nil && old.Close != nil {
		old.Close()
	}
}

// RequestReconnect drops the cached upstream connection (closing pooled/half-open
// HTTP/2 transports), transitions pinfs offline so any other stuck streams abort,
// and wakes the background sync loop to establish a fresh connection.
func (s *Syncer) RequestReconnect() {
	s.reconnectMu.Lock()
	defer s.reconnectMu.Unlock()

	if !s.pfs.IsOnline() {
		s.Trigger()
		return
	}
	s.logger.Info("resetting upstream transport after stalled upload; reconnecting")
	s.dropConnection()
	s.pfs.SetOnline(false)
	s.Trigger()
}

func (s *Syncer) handleSyncFailure(err error) {
	s.recordError(err)
	if !errors.Is(err, context.Canceled) {
		s.logger.Warn("delta sync failed; switching to offline mode", "err", err)
		s.dropConnection()
		s.pfs.SetOnline(false)
	}
}

func (s *Syncer) recordError(err error) {
	s.mu.Lock()
	s.lastErr = err
	s.mu.Unlock()
}

// Run executes the continuous background connectivity, /delta sync, and pin hydration loop.
func (s *Syncer) Run(ctx context.Context) error {
	defer s.dropConnection()
	// Immediate initial attempt in background (FUSE mount is already up!)
	_ = s.SyncOnce(ctx)

	for {
		wait := s.pollInterval
		if !s.pfs.IsOnline() {
			wait = s.retryInterval
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-s.wakeCh:
			timer.Stop()
			_ = s.SyncOnce(ctx)
		case <-timer.C:
			_ = s.SyncOnce(ctx)
		}
	}
}

const (
	stateKeyDeltaNextLink  = metadb.StateKeyDeltaNextLink
	stateKeyDeltaSyncPages = "delta_sync_pages"
	stateKeyDeltaSyncItems = "delta_sync_items"
)

func entryMatchesUnchangedClean(existing *metadb.Entry, incoming metadb.Entry) bool {
	return existing != nil &&
		existing.SyncState == metadb.SyncClean &&
		existing.Path == incoming.Path &&
		existing.EffectiveRemotePath() == incoming.RemotePath &&
		existing.ParentID == incoming.ParentID &&
		existing.Name == incoming.Name &&
		existing.IsDir == incoming.IsDir &&
		existing.Size == incoming.Size &&
		existing.ModTime.Equal(incoming.ModTime) &&
		existing.QuickXorHash == incoming.QuickXorHash &&
		existing.ETag == incoming.ETag &&
		existing.RemoteHash == incoming.RemoteHash &&
		existing.RemoteSize == incoming.RemoteSize &&
		existing.OrigPath == ""
}

func (s *Syncer) runDeltaCycle(ctx context.Context, fetcher DeltaFetcher) error {
	store := s.pfs.Store()
	savedToken, err := store.GetDeltaToken(ctx)
	if err != nil {
		return err
	}
	isFullResync := savedToken == ""
	resumedPartialResync := false
	link := savedToken
	if isFullResync {
		if savedNext, _ := store.GetState(ctx, stateKeyDeltaNextLink); savedNext != "" {
			link = savedNext
			resumedPartialResync = true
		}
	}

	// Track IDs -> canonical drive-relative paths seen during this cycle so child
	// items in the same page resolve their parent path without extra DB queries.
	idToDrivePath := make(map[string]string)
	skippedOneNoteIDs := make(map[string]struct{})
	seenLiveIDs := make(map[string]struct{})
	tombstonedIDs := make(map[string]struct{})
	tombstonedPaths := make(map[string]struct{})
	if tombs, tErr := store.ListTombstones(ctx); tErr == nil {
		for _, tb := range tombs {
			tombstonedIDs[tb.ItemID] = struct{}{}
			tombstonedPaths[strings.ToLower(tb.RemotePath)] = struct{}{}
		}
	}
	var rootID string
	driveID, _ := store.GetState(ctx, "drive_id")

	if !isFullResync || resumedPartialResync {
		if rootEntry, err := store.GetByPath(ctx, ""); err == nil && rootEntry.ItemID != "" && rootEntry.ItemID != "root" {
			rootID = rootEntry.ItemID
			idToDrivePath[rootID] = ""
			if driveID == "" {
				if idx := strings.Index(rootID, "#"); idx > 0 {
					driveID = rootID[:idx]
				}
			}
		}
	}

	pageCount := 0
	var totalItems int64
	if isFullResync && resumedPartialResync {
		if raw, err := store.GetState(ctx, stateKeyDeltaSyncPages); err == nil && raw != "" {
			if n, pErr := strconv.Atoi(raw); pErr == nil && n > 0 {
				pageCount = n
			}
		}
		if raw, err := store.GetState(ctx, stateKeyDeltaSyncItems); err == nil && raw != "" {
			if n, pErr := strconv.ParseInt(raw, 10, 64); pErr == nil && n > 0 {
				totalItems = n
			}
		}
	}
	s.syncPages.Store(int64(pageCount))
	s.syncItems.Store(totalItems)
	cycleStart := time.Now()
	lastProgressLog := cycleStart
	for {
		page, err := fetcher.FetchPage(ctx, link)
		if err != nil {
			return err
		}
		pageCount++

		type permRename struct {
			oldPath string
			newPath string
			isDir   bool
		}
		var upserts []metadb.Entry
		var permRenames []permRename
		var remotePermEntries []metadb.Entry
		var remoteIgnoreEntries []metadb.Entry
		var ignoreDeleted bool
		var pageMutated bool
		var notifications []notifyEvent
		hasPendingDirUpsert := false
		pendingUpsertIDs := make(map[string]struct{})
		pendingUpsertPaths := make(map[string]struct{})
		flushUpserts := func() error {
			if len(upserts) == 0 {
				return nil
			}
			if err := store.UpsertEntries(ctx, upserts); err != nil {
				return err
			}
			pageMutated = true
			for _, r := range permRenames {
				s.pfs.SyncPermCacheRename(r.oldPath, r.newPath, r.isDir)
			}
			s.pfs.ApplyPendingPermForNewEntries(ctx, upserts)
			upserts = upserts[:0]
			permRenames = permRenames[:0]
			hasPendingDirUpsert = false
			clear(pendingUpsertIDs)
			clear(pendingUpsertPaths)
			return nil
		}

		for i := range page.Value {
			item := &page.Value[i]
			if p := item.GetParentReference(); p != nil && p.DriveID != "" && driveID == "" {
				driveID = p.DriveID
				_ = store.SetState(ctx, "drive_id", driveID)
			}
			id := normalizeGraphItemID(driveID, item.GetID())
			if id == "" {
				continue
			}

			// Deleted item (Graph omits parentReference on deleted tombstones!)
			if item.Deleted != nil {
				pageMutated = true
				var oldPath string
				var oldIsDir bool
				existing, getErr := store.GetByID(ctx, id)
				if getErr == nil {
					oldPath = existing.Path
					oldIsDir = existing.IsDir
				}
				if err := flushUpserts(); err != nil {
					return err
				}
				if getErr == nil && !existing.IsDir && pinfs.IsPermMetaName(existing.Name) {
					delete(idToDrivePath, id)
					s.pfs.HandleRemotePermFileDeleted(ctx, existing.Path)
					continue
				}
				if getErr == nil && !existing.IsDir && pinfs.IsIgnoreFileName(existing.Name) {
					ignoreDeleted = true
				}
				// If a directory was deleted remotely while containing dirty local edits,
				// local-only items, or root-owned items, preserve those subtrees and
				// re-queue them for upload instead of cascading DeleteByID over them!
				if getErr == nil && existing.IsDir {
					dirNotifs, dErr := s.reconcileRemoteDirDeleted(ctx, store, *existing)
					if dErr != nil {
						return dErr
					}
					delete(idToDrivePath, id)
					notifications = append(notifications, dirNotifs...)
					continue
				}
				// If a file had uncommitted local offline edits when deleted remotely,
				// preserve the user's local work as a newly queued upload rather than deleting it!
				if getErr == nil && !existing.IsDir && existing.IsDirty() && s.hasLocalBlob(ctx, id) {
					if newID, idErr := pinfs.NewPendingItemID(); idErr == nil {
						promoted := *existing
						promoted.ItemID = newID
						promoted.SyncState = metadb.SyncDirtyNew
						promoted.RemoteHash = ""
						promoted.RemoteSize = 0
						promoted.OrigPath = ""
						if rErr := store.RebindItemID(ctx, id, promoted); rErr == nil {
							s.pfs.NotifyItemIDRebound(id, newID)
						}
						continue
					}
				}
				if err := store.DeleteByID(ctx, id); err != nil {
					return err
				}
				if getErr == nil {
					s.pfs.SyncPermCacheDelete(oldPath, oldIsDir)
					if !existing.IsDir {
						_ = s.pfs.Cache().RemoveBlob(ctx, id)
					}
				}
				delete(idToDrivePath, id)
				if oldPath != "" {
					et := fs.EntryObject
					if oldIsDir {
						et = fs.EntryDirectory
					}
					notifications = append(notifications, notifyEvent{path: oldPath, entryType: et})
				}
				continue
			}

			// Skip OneNote packages (just like rclone/backend/onedrive does by default),
			// because Graph does not allow downloading raw file streams or folder operations
			// on OneNote notebooks. Also skip any children inside a OneNote package.
			parentRef := item.GetParentReference()
			if item.GetPackageType() == api.PackageTypeOneNote {
				skippedOneNoteIDs[id] = struct{}{}
				if existing, err := store.GetByID(ctx, id); err == nil {
					_ = store.DeleteByID(ctx, id)
					s.pfs.SyncPermCacheDelete(existing.Path, existing.IsDir)
					if existing.Path != "" {
						et := fs.EntryObject
						if existing.IsDir {
							et = fs.EntryDirectory
						}
						notifications = append(notifications, notifyEvent{path: existing.Path, entryType: et})
					}
				}
				continue
			}
			if parentRef != nil && parentRef.ID != "" {
				parentNormID := normalizeGraphItemID(driveID, parentRef.GetID())
				if _, isInsideOneNote := skippedOneNoteIDs[parentNormID]; isInsideOneNote {
					skippedOneNoteIDs[id] = struct{}{}
					continue
				}
			}

			// Drive root item (parentRef.ID == "" on Graph root item; note parentRef.GetID() prefixes DriveID+"#"!)
			if parentRef == nil || parentRef.ID == "" {
				rootID = id
				idToDrivePath[id] = ""
				if s.rootSubpath == "" {
					seenLiveIDs[id] = struct{}{}
					upserts = append(upserts, metadb.Entry{
						ItemID:  id,
						Path:    "",
						IsDir:   true,
						ModTime: time.Time(item.LastModifiedDateTime),
						ETag:    item.ETag,
					})
				}
				continue
			}

			driveRelPath, ok := s.resolveDrivePath(ctx, store, item, idToDrivePath)
			if !ok {
				continue
			}
			idToDrivePath[id] = driveRelPath

			rawRemotePath, inside := relativeToSubpath(s.rootSubpath, driveRelPath)
			if !inside {
				continue
			}
			mountRelPath := metadb.DecodeRemotePath(rawRemotePath)
			// The desktop trash is local-only: never mirror a remote .Trash-<uid> tree.
			if pinfs.IsLocalOnlyPath(mountRelPath) {
				continue
			}

			// Do not resurrect items that are queued for deletion locally!
			if _, isTombID := tombstonedIDs[id]; isTombID {
				continue
			}
			if _, isTombPath := tombstonedPaths[strings.ToLower(rawRemotePath)]; isTombPath {
				continue
			}
			if ancTomb, aErr := store.HasTombstoneAncestor(ctx, rawRemotePath, parentRef.GetID()); aErr == nil && ancTomb {
				continue
			}

			isDir := item.GetFolder() != nil
			// Skip live delta updates for items with a pending local tombstone (e.g. displaced by
			// os.replace) so they cannot resurrect or trigger a false conflict against the replacement.
			if tomb, tErr := store.HasPendingTombstoneForID(ctx, id); tErr == nil && tomb {
				continue
			}
			var qxh string
			if !isDir {
				if fileFacet := item.GetFile(); fileFacet != nil && fileFacet.Hashes.QuickXorHash != "" {
					if norm, nErr := blobcache.NormalizeQuickXorHash(fileFacet.Hashes.QuickXorHash); nErr == nil {
						qxh = norm
					}
				}
			}
			// If a previously trashed remote reference reappeared live on OneDrive (e.g. restored via web UI),
			// re-attach any matching local blob onto id and remove the stale trash placeholder and its .trashinfo.
			if ref, rErr := store.GetRemoteTrashByRemoteID(ctx, id); rErr == nil && ref != nil {
				s.pfs.ReconcileRemoteRestoredFromTrash(ctx, ref.LocalItemID, id, qxh)
			}

			modTime := time.Time(item.GetLastModifiedDateTime())
			if fsi := item.GetFileSystemInfo(); fsi != nil && !time.Time(fsi.LastModifiedDateTime).IsZero() {
				modTime = time.Time(fsi.LastModifiedDateTime)
			}

			seenLiveIDs[id] = struct{}{}

			decodedName := s.decodeRemoteName(item.GetName())
			if decodedSeg, wasEnc := metadb.DecodeCaseSegment(decodedName); wasEnc {
				decodedName = decodedSeg
			}
			if !isDir && pinfs.IsPermMetaName(decodedName) {
				remotePermEntries = append(remotePermEntries, metadb.Entry{
					ItemID:       id,
					ParentID:     parentRef.GetID(),
					Path:         mountRelPath,
					RemotePath:   rawRemotePath,
					Name:         pinfs.PermMetaFileName,
					IsDir:        false,
					Size:         item.GetSize(),
					ModTime:      modTime,
					QuickXorHash: qxh,
					ETag:         item.ETag,
					SyncState:    metadb.SyncClean,
					RemoteHash:   qxh,
					RemoteSize:   item.GetSize(),
				})
				continue
			}

			// Flush pending upserts only when a prior entry in this batch could affect
			// reconcileDirtyFileWithRemote (dir change, same ID/path, or bounded batch cap).
			if !isDir && mountRelPath != "" {
				_, sameID := pendingUpsertIDs[id]
				_, samePath := pendingUpsertPaths[mountRelPath]
				if hasPendingDirUpsert || sameID || samePath || len(upserts) >= 256 {
					if err := flushUpserts(); err != nil {
						return err
					}
				}
				skipRemote, conflictNotif, movedFromPath, releaseHold, cErr := s.reconcileDirtyFileWithRemote(ctx, store, id, mountRelPath, qxh, item.GetSize())
				if cErr != nil {
					if releaseHold != nil {
						releaseHold()
					}
					return cErr
				}
				if conflictNotif != "" {
					notifications = append(notifications, notifyEvent{path: conflictNotif, entryType: fs.EntryObject})
					s.fireStateChange()
				}
				if skipRemote {
					if releaseHold != nil {
						releaseHold()
					}
					continue
				}
				// Commit the incoming remote entry BEFORE releasing the writeback hold
				// when a conflict was forked so no worker can reclaim the old dirty row.
				if releaseHold != nil {
					remoteEntry := metadb.Entry{
						ItemID:       id,
						ParentID:     parentRef.GetID(),
						Path:         mountRelPath,
						RemotePath:   rawRemotePath,
						Name:         decodedName,
						IsDir:        false,
						Size:         item.GetSize(),
						ModTime:      modTime,
						QuickXorHash: qxh,
						ETag:         item.ETag,
						SyncState:    metadb.SyncClean,
						RemoteHash:   qxh,
						RemoteSize:   item.GetSize(),
					}
					if uErr := store.UpsertEntries(ctx, []metadb.Entry{remoteEntry}); uErr != nil {
						releaseHold()
						return uErr
					}
					if movedFromPath != "" && conflictNotif == "" {
						s.pfs.SyncPermCacheRename(movedFromPath, mountRelPath, false)
					}
					s.pfs.ApplyPendingPermForNewEntries(ctx, []metadb.Entry{remoteEntry})
					releaseHold()
					if !isFullResync {
						notifications = append(notifications, notifyEvent{path: mountRelPath, entryType: fs.EntryObject})
					}
					continue
				}
				if movedFromPath != "" {
					permRenames = append(permRenames, permRename{oldPath: movedFromPath, newPath: mountRelPath, isDir: false})
				}
			} else if isDir && mountRelPath != "" {
				// Flush only on potential ID/path/rename collision or batch cap so
				// consecutive distinct directories keep batching in one transaction (L-6).
				_, sameID := pendingUpsertIDs[id]
				_, samePath := pendingUpsertPaths[mountRelPath]
				if len(permRenames) > 0 || sameID || samePath || len(upserts) >= 256 {
					if err := flushUpserts(); err != nil {
						return err
					}
				}
				if prevDir, pErr := store.GetByID(ctx, id); pErr == nil && prevDir != nil && prevDir.IsDir && prevDir.Path != "" && !strings.EqualFold(prevDir.Path, mountRelPath) {
					permRenames = append(permRenames, permRename{oldPath: prevDir.Path, newPath: mountRelPath, isDir: true})
				}
				if existingDir, dErr := store.GetByPath(ctx, mountRelPath); dErr == nil && existingDir.IsDir {
					if strings.HasPrefix(existingDir.ItemID, blobcache.PendingItemPrefix) {
						// Bind locally created pending directory to its confirmed OneDrive ID!
						rebound := *existingDir
						rebound.ItemID = id
						rebound.ParentID = parentRef.GetID()
						rebound.ETag = item.ETag
						rebound.SyncState = metadb.SyncClean
						rebound.OrigPath = ""
						if rErr := store.RebindItemID(ctx, existingDir.ItemID, rebound); rErr == nil {
							s.pfs.NotifyItemIDRebound(existingDir.ItemID, id)
							continue
						}
					} else if existingDir.IsDirty() && existingDir.OrigPath != "" {
						// Local DirMove not yet flushed; keep local path.
						continue
					}
				}
			}

			entry := metadb.Entry{
				ItemID:       id,
				ParentID:     parentRef.GetID(),
				Path:         mountRelPath,
				RemotePath:   rawRemotePath,
				Name:         decodedName,
				IsDir:        isDir,
				Size:         item.GetSize(),
				ModTime:      modTime,
				QuickXorHash: qxh,
				ETag:         item.ETag,
				SyncState:    metadb.SyncClean,
				RemoteHash:   qxh,
				RemoteSize:   item.GetSize(),
			}
			if mountRelPath == "" {
				entry.Name = ""
				entry.IsDir = true
			}
			if !isDir && pinfs.IsIgnoreFileName(decodedName) {
				remoteIgnoreEntries = append(remoteIgnoreEntries, entry)
			}
			// Skip no-op upserts during /delta (especially full resyncs over an already
			// populated meta.db) so unchanged clean rows never touch writeDB.
			if mountRelPath != "" {
				_, inIDs := pendingUpsertIDs[id]
				_, inPaths := pendingUpsertPaths[mountRelPath]
				if !inIDs && !inPaths {
					if existing, gErr := store.GetByID(ctx, id); gErr == nil && entryMatchesUnchangedClean(existing, entry) {
						continue
					}
				}
			}
			upserts = append(upserts, entry)
			if isDir || mountRelPath == "" {
				hasPendingDirUpsert = true
				if mountRelPath != "" {
					pendingUpsertIDs[id] = struct{}{}
					pendingUpsertPaths[mountRelPath] = struct{}{}
				}
			} else {
				pendingUpsertIDs[id] = struct{}{}
				pendingUpsertPaths[mountRelPath] = struct{}{}
			}

			if !isFullResync && mountRelPath != "" {
				et := fs.EntryObject
				if isDir {
					et = fs.EntryDirectory
				}
				notifications = append(notifications, notifyEvent{path: mountRelPath, entryType: et})
			}
		}

		if err := flushUpserts(); err != nil {
			return err
		}
		if pageMutated {
			s.pfs.InvalidatePendingPinCount()
		}
		s.reconcileRemotePermBatch(ctx, remotePermEntries)
		if len(remoteIgnoreEntries) > 0 || ignoreDeleted {
			for _, ie := range remoteIgnoreEntries {
				if hErr := s.pfs.HydrateIgnoreFile(ctx, ie); hErr != nil {
					s.logger.Debug("remote .odignore hydration skipped", "path", ie.Path, "err", hErr)
				}
			}
			if rErr := s.pfs.ReloadIgnoreCache(ctx); rErr != nil {
				s.logger.Debug("reload .odignore cache failed", "err", rErr)
			}
		}
		for _, n := range notifications {
			s.pfs.NotifyVFS(n.path, n.entryType)
		}

		totalItems += int64(len(page.Value))
		s.syncPages.Store(int64(pageCount))
		s.syncItems.Store(totalItems)
		if isFullResync && page.NextLink != "" && (pageCount%10 == 0 || time.Since(lastProgressLog) >= 15*time.Second) {
			s.logger.Info("initial OneDrive metadata index progress",
				"pages", pageCount,
				"items", totalItems,
				"elapsed", time.Since(cycleStart).Round(time.Second),
			)
			lastProgressLog = time.Now()
			s.fireStateChange()
		}

		if page.NextLink != "" {
			if isFullResync {
				_ = store.SetState(ctx, stateKeyDeltaNextLink, page.NextLink)
				_ = store.SetState(ctx, stateKeyDeltaSyncPages, strconv.Itoa(pageCount))
				_ = store.SetState(ctx, stateKeyDeltaSyncItems, strconv.FormatInt(totalItems, 10))
			}
			link = page.NextLink
			continue
		}

		// On a complete full resync (not resumed mid-stream), prune stale entries that vanished while offline.
		if isFullResync && !resumedPartialResync {
			if err := s.pruneUnseenEntries(ctx, store, seenLiveIDs); err != nil {
				return err
			}
		}

		if page.DeltaLink != "" {
			if err := store.SetDeltaToken(ctx, page.DeltaLink); err != nil {
				return err
			}
			_ = store.SetState(ctx, stateKeyDeltaNextLink, "")
			_ = store.SetState(ctx, stateKeyDeltaSyncPages, "")
			_ = store.SetState(ctx, stateKeyDeltaSyncItems, "")
		}
		s.pfs.SetBootstrapped(true)
		return nil
	}
}

const deltaPermReconcileWorkers = 8

// reconcileRemotePermBatch reconciles all .odmnt.perm entries discovered on a single
// /delta page using a bounded worker pool so bursts do not stall indexing serially,
// while still finishing every rule before advancing /delta or marking bootstrapped.
func (s *Syncer) reconcileRemotePermBatch(ctx context.Context, entries []metadb.Entry) {
	if len(entries) == 0 {
		return
	}
	// Deduplicate by normalized path, keeping the last (newest) entry per directory
	// so two workers never race on the same directory in one batch.
	deduped := make([]metadb.Entry, 0, len(entries))
	idxByPath := make(map[string]int, len(entries))
	for _, pe := range entries {
		key := metadb.NormalizePath(pe.Path)
		if idx, exists := idxByPath[key]; exists {
			deduped[idx] = pe
			continue
		}
		idxByPath[key] = len(deduped)
		deduped = append(deduped, pe)
	}

	reconcileOne := func(pe metadb.Entry) {
		if pErr := s.pfs.ReconcileRemotePermFile(ctx, pe); pErr != nil && !errors.Is(pErr, context.Canceled) {
			s.logger.Warn("reconcile remote .odmnt.perm failed", "err", pErr)
			s.logger.Debug("reconcile remote .odmnt.perm detail", "path", pe.Path, "err", pErr)
		}
	}
	if len(deduped) == 1 {
		reconcileOne(deduped[0])
		return
	}

	workers := min(deltaPermReconcileWorkers, len(deduped))
	var (
		nextIdx   atomic.Int64
		completed atomic.Int64
		logMu     sync.Mutex
		wg        sync.WaitGroup
	)
	batchStart := time.Now()
	lastLog := batchStart

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				i := int(nextIdx.Add(1) - 1)
				if i >= len(deduped) {
					return
				}
				reconcileOne(deduped[i])
				done := completed.Add(1)
				if done < int64(len(deduped)) {
					logMu.Lock()
					if time.Since(lastLog) >= 15*time.Second {
						s.logger.Info("reconciling remote .odmnt.perm files",
							"completed", done,
							"total", len(deduped),
							"elapsed", time.Since(batchStart).Round(time.Second),
						)
						lastLog = time.Now()
					}
					logMu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
}

type notifyEvent struct {
	path      string
	entryType fs.EntryType
}

func (s *Syncer) activeEncoder() encoder.MultiEncoder {
	s.mu.RLock()
	conn := s.conn
	s.mu.RUnlock()
	if conn != nil && conn.HasCustomEncoder {
		return conn.NameEncoder
	}
	return DefaultOneDriveEncoding
}

func (s *Syncer) decodeRemoteName(raw string) string {
	if raw == "" {
		return ""
	}
	return s.activeEncoder().ToStandardName(raw)
}

func (s *Syncer) decodeRemotePath(raw string) string {
	if raw == "" {
		return ""
	}
	return s.activeEncoder().ToStandardPath(raw)
}

func (s *Syncer) resolveDrivePath(ctx context.Context, store metadb.Store, item *api.Item, idToDrivePath map[string]string) (string, bool) {
	parentRef := item.GetParentReference()
	parentID := parentRef.GetID()
	name := s.decodeRemoteName(item.GetName())
	if name == "" {
		return "", false
	}

	// 1. Fast path: parent was seen earlier in this delta cycle (or is root)
	if parentPath, ok := idToDrivePath[parentID]; ok {
		if parentPath == "" {
			return metadb.NormalizePath(name), true
		}
		return metadb.NormalizePath(parentPath + "/" + name), true
	}

	// 2. Database lookup by parent_id (handles incremental delta updates!)
	if parentEntry, err := store.GetByID(ctx, parentID); err == nil {
		var driveParent string
		if s.rootSubpath == "" {
			driveParent = parentEntry.Path
		} else if parentEntry.Path == "" {
			driveParent = s.rootSubpath
		} else {
			driveParent = s.rootSubpath + "/" + parentEntry.Path
		}
		idToDrivePath[parentID] = driveParent
		if driveParent == "" {
			return metadb.NormalizePath(name), true
		}
		return metadb.NormalizePath(driveParent + "/" + name), true
	}

	// 3. Fallback to Graph's parentReference.path ("/drives/{id}/root:/Sub/Dir")
	if parentRef.Path != "" {
		if idx := strings.Index(parentRef.Path, ":"); idx >= 0 {
			rawRel := strings.TrimPrefix(parentRef.Path[idx+1:], "/")
			if unescaped, err := url.PathUnescape(rawRel); err == nil {
				rawRel = unescaped
			}
			rawRel = s.decodeRemotePath(rawRel)
			if rawRel == "" {
				return metadb.NormalizePath(name), true
			}
			return metadb.NormalizePath(rawRel + "/" + name), true
		}
	}

	return "", false
}

func (s *Syncer) hasLocalBlob(ctx context.Context, itemID string) bool {
	rec, err := s.pfs.Store().GetBlob(ctx, itemID)
	if err != nil || rec == nil || rec.State != metadb.BlobHydrated || rec.BlobKey == "" {
		return false
	}
	blobPath, err := s.pfs.Cache().Layout().BlobPathForKey(rec.BlobKey)
	if err != nil {
		return false
	}
	_, err = os.Stat(blobPath)
	return err == nil
}

func (s *Syncer) reconcileRemoteDirDeleted(ctx context.Context, store metadb.Store, dirEntry metadb.Entry) ([]notifyEvent, error) {
	subtree, err := store.ListSubtree(ctx, dirEntry.Path)
	if err != nil {
		return nil, err
	}

	preservedIDs := make(map[string]bool)
	preservedDirs := make(map[string]bool)
	markAncestors := func(relPath string) {
		for _, anc := range metadb.AncestorPaths(relPath) {
			if anc != "" {
				preservedDirs[anc] = true
			}
		}
	}

	for _, e := range subtree {
		if e.IsDir {
			if pinfs.IsLocalEntry(e) || s.pfs.IsBlockedRootEntry(e) {
				preservedIDs[e.ItemID] = true
				preservedDirs[e.Path] = true
				markAncestors(e.Path)
			}
			continue
		}
		if pinfs.IsLocalEntry(e) || s.pfs.IsBlockedRootEntry(e) ||
			(e.IsDirty() && s.hasLocalBlob(ctx, e.ItemID)) {
			preservedIDs[e.ItemID] = true
			markAncestors(e.Path)
		}
	}

	if len(preservedIDs) == 0 && len(preservedDirs) == 0 {
		for _, e := range subtree {
			if !e.IsDir {
				_ = s.pfs.Cache().RemoveBlob(ctx, e.ItemID)
			}
		}
		if err := store.DeleteByID(ctx, dirEntry.ItemID); err != nil {
			return nil, err
		}
		s.pfs.SyncPermCacheDelete(dirEntry.Path, true)
		return []notifyEvent{{path: dirEntry.Path, entryType: fs.EntryDirectory}}, nil
	}

	isRemoteID := func(id string) bool {
		return id != "" &&
			!strings.HasPrefix(id, blobcache.PendingItemPrefix) &&
			!strings.HasPrefix(id, blobcache.LocalItemPrefix)
	}

	// 1. Promote preserved directories (parent-before-child) to pending:* dirty_new.
	for _, e := range subtree {
		if !e.IsDir || !preservedDirs[e.Path] || !isRemoteID(e.ItemID) {
			continue
		}
		if pinfs.IsLocalEntry(e) || s.pfs.IsBlockedRootEntry(e) {
			continue
		}
		newID, idErr := pinfs.NewPendingItemID()
		if idErr != nil {
			return nil, idErr
		}
		cur, gErr := store.GetByID(ctx, e.ItemID)
		if gErr != nil || cur == nil {
			continue
		}
		promoted := *cur
		promoted.ItemID = newID
		promoted.SyncState = metadb.SyncDirtyNew
		promoted.OrigPath = ""
		if err := store.RebindItemID(ctx, cur.ItemID, promoted); err != nil {
			return nil, err
		}
		s.pfs.NotifyItemIDRebound(cur.ItemID, newID)
		delete(preservedIDs, cur.ItemID)
		preservedIDs[newID] = true
	}

	// 2. Promote preserved dirty remote files to pending:* dirty_new.
	for _, e := range subtree {
		if e.IsDir || !preservedIDs[e.ItemID] || !e.IsDirty() || !isRemoteID(e.ItemID) {
			continue
		}
		newID, idErr := pinfs.NewPendingItemID()
		if idErr != nil {
			return nil, idErr
		}
		cur, gErr := store.GetByID(ctx, e.ItemID)
		if gErr != nil || cur == nil {
			continue
		}
		promoted := *cur
		promoted.ItemID = newID
		promoted.SyncState = metadb.SyncDirtyNew
		promoted.RemoteHash = ""
		promoted.RemoteSize = 0
		promoted.OrigPath = ""
		if err := store.RebindItemID(ctx, cur.ItemID, promoted); err != nil {
			return nil, err
		}
		s.pfs.NotifyItemIDRebound(cur.ItemID, newID)
		delete(preservedIDs, cur.ItemID)
		preservedIDs[newID] = true
	}

	// 3. Delete non-preserved files first, then non-preserved dirs child-before-parent.
	var notifications []notifyEvent
	for _, e := range subtree {
		if e.IsDir || preservedIDs[e.ItemID] {
			continue
		}
		if pinfs.IsPermMetaName(e.Name) {
			s.pfs.HandleRemotePermFileDeleted(ctx, e.Path)
			continue
		}
		if err := store.DeleteByID(ctx, e.ItemID); err != nil {
			return nil, err
		}
		s.pfs.SyncPermCacheDelete(e.Path, false)
		_ = s.pfs.Cache().RemoveBlob(ctx, e.ItemID)
		notifications = append(notifications, notifyEvent{path: e.Path, entryType: fs.EntryObject})
	}
	for i := len(subtree) - 1; i >= 0; i-- {
		e := subtree[i]
		if !e.IsDir || preservedDirs[e.Path] {
			continue
		}
		if err := store.DeleteByID(ctx, e.ItemID); err != nil {
			return nil, err
		}
		s.pfs.SyncPermCacheDelete(e.Path, true)
		notifications = append(notifications, notifyEvent{path: e.Path, entryType: fs.EntryDirectory})
	}
	return notifications, nil
}

func (s *Syncer) pruneUnseenEntries(ctx context.Context, store metadb.Store, seenLiveIDs map[string]struct{}) error {
	existing, err := store.ListSubtree(ctx, "")
	if err != nil {
		return err
	}

	keepIDs := make(map[string]bool)
	preservedDirs := make(map[string]bool)
	markAncestors := func(relPath string) {
		for _, anc := range metadb.AncestorPaths(relPath) {
			if anc != "" {
				preservedDirs[anc] = true
			}
		}
	}

	// Pass 1: determine all entries that must survive (live remotely, local-only,
	// blocked root-owned, or dirty with local content/dir state) and their ancestors.
	for _, e := range existing {
		_, alive := seenLiveIDs[e.ItemID]
		keep := alive ||
			pinfs.IsLocalEntry(e) ||
			s.pfs.IsBlockedRootEntry(e) ||
			(e.IsDirty() && (e.IsDir || s.hasLocalBlob(ctx, e.ItemID)))
		if keep {
			keepIDs[e.ItemID] = true
			if e.IsDir {
				preservedDirs[e.Path] = true
			}
			markAncestors(e.Path)
		}
	}

	isRemoteID := func(id string) bool {
		return id != "" &&
			!strings.HasPrefix(id, blobcache.PendingItemPrefix) &&
			!strings.HasPrefix(id, blobcache.LocalItemPrefix)
	}

	// Pass 2 (parent-before-child): rebind unseen preserved dirs and dirty remote files
	// to pending:* dirty_new so background workers recreate them on OneDrive.
	for _, e := range existing {
		if _, alive := seenLiveIDs[e.ItemID]; alive || !isRemoteID(e.ItemID) {
			continue
		}
		if e.IsDir && preservedDirs[e.Path] && !pinfs.IsLocalEntry(e) && !s.pfs.IsUploadSuppressed(e) {
			newID, idErr := pinfs.NewPendingItemID()
			if idErr != nil {
				return idErr
			}
			cur, gErr := store.GetByID(ctx, e.ItemID)
			if gErr != nil || cur == nil {
				continue
			}
			promoted := *cur
			promoted.ItemID = newID
			promoted.SyncState = metadb.SyncDirtyNew
			promoted.OrigPath = ""
			if err := store.RebindItemID(ctx, cur.ItemID, promoted); err != nil {
				return err
			}
			s.pfs.NotifyItemIDRebound(cur.ItemID, newID)
			delete(keepIDs, cur.ItemID)
			keepIDs[newID] = true
			continue
		}
		if !e.IsDir && e.IsDirty() && keepIDs[e.ItemID] {
			newID, idErr := pinfs.NewPendingItemID()
			if idErr != nil {
				return idErr
			}
			cur, gErr := store.GetByID(ctx, e.ItemID)
			if gErr != nil || cur == nil {
				continue
			}
			promoted := *cur
			promoted.ItemID = newID
			promoted.SyncState = metadb.SyncDirtyNew
			promoted.RemoteHash = ""
			promoted.RemoteSize = 0
			promoted.OrigPath = ""
			if err := store.RebindItemID(ctx, cur.ItemID, promoted); err != nil {
				return err
			}
			s.pfs.NotifyItemIDRebound(cur.ItemID, newID)
			delete(keepIDs, cur.ItemID)
			keepIDs[newID] = true
		}
	}

	// Pass 3 (reverse order, child-before-parent): remove unseen non-preserved entries.
	reloadIgnore := false
	for i := len(existing) - 1; i >= 0; i-- {
		e := existing[i]
		if _, alive := seenLiveIDs[e.ItemID]; alive {
			continue
		}
		if keepIDs[e.ItemID] || (e.IsDir && preservedDirs[e.Path]) {
			continue
		}
		if !e.IsDir && pinfs.IsPermMetaName(e.Name) {
			s.pfs.HandleRemotePermFileDeleted(ctx, e.Path)
			continue
		}
		if !e.IsDir && pinfs.IsIgnoreFileName(e.Name) {
			reloadIgnore = true
		}
		if err := store.DeleteByID(ctx, e.ItemID); err != nil {
			return err
		}
		if !e.IsDir {
			_ = s.pfs.Cache().RemoveBlob(ctx, e.ItemID)
		}
		et := fs.EntryObject
		if e.IsDir {
			et = fs.EntryDirectory
		}
		s.pfs.NotifyVFS(e.Path, et)
	}
	if reloadIgnore {
		_ = s.pfs.ReloadIgnoreCache(ctx)
	}
	s.pfs.InvalidatePendingPinCount()
	_ = s.pfs.ReloadPermCache(ctx)
	return nil
}

func normalizeGraphItemID(driveID, id string) string {
	if id == "" {
		return ""
	}
	if driveID != "" && !strings.Contains(id, "#") {
		return driveID + "#" + id
	}
	return id
}

func relativeToSubpath(base, target string) (string, bool) {
	base = metadb.NormalizePath(base)
	target = metadb.NormalizePath(target)
	if base == "" {
		return target, true
	}
	if strings.EqualFold(base, target) {
		return "", true
	}
	if len(target) > len(base) && target[len(base)] == '/' && strings.EqualFold(target[:len(base)], base) {
		return target[len(base)+1:], true
	}
	return "", false
}

// reconcileDirtyFileWithRemote checks whether an incoming remote /delta file collides
// with uncommitted local changes. When both sides modified the file differently, the
// local dirty version is forked to `<name>.conflict-<UTC><ext>`, queued for upload to
// OneDrive, and recorded in metadb.conflicts for CLI and Web UI visibility.
func (s *Syncer) reconcileDirtyFileWithRemote(
	ctx context.Context,
	store metadb.Store,
	remoteID string,
	mountRelPath string,
	remoteQXH string,
	remoteSize int64,
) (skipRemoteUpdate bool, conflictCreatedPath string, movedFromPath string, releaseHold func(), err error) {
	existing, gErr := store.GetByID(ctx, remoteID)
	if gErr == nil && existing != nil && !existing.IsDir && existing.Path != "" && !strings.EqualFold(existing.Path, mountRelPath) {
		movedFromPath = existing.Path
	}
	if errors.Is(gErr, metadb.ErrNotFound) {
		existing, gErr = store.GetByPath(ctx, mountRelPath)
	}
	if gErr != nil || existing == nil || existing.IsDir || !existing.IsDirty() {
		return false, "", movedFromPath, nil, nil
	}

	// If the local entry was moved away from mountRelPath and is awaiting server-side Move,
	// keep its local moved state unless another new file appeared at mountRelPath with a different ID.
	if existing.ItemID == remoteID && !strings.EqualFold(existing.Path, mountRelPath) && existing.OrigPath != "" {
		if remoteQXH == existing.RemoteHash {
			return true, "", "", nil, nil
		}
		if existing.SyncState == metadb.SyncDirtyMeta && !s.hasLocalBlob(ctx, existing.ItemID) {
			// Remote content changed while only a rename is pending and uncached: update
			// metadata in place without reverting the local rename (M-9).
			_, _ = store.RecordHydratedRemoteMeta(ctx, existing.ItemID, remoteSize, remoteQXH, false)
			return true, "", "", nil, nil
		}
	}

	// Refresh local dirty blob hash if cached.
	localBlob, _ := s.pfs.Cache().RefreshBlobHash(ctx, existing.ItemID)

	// 1. Both sides converged to the exact same bytes -> mark clean (no conflict!).
	if remoteQXH != "" && localBlob != nil && localBlob.QuickXorHash == remoteQXH && localBlob.DiskSize == remoteSize {
		if existing.ItemID != remoteID {
			rebound := *existing
			rebound.ItemID = remoteID
			rebound.QuickXorHash = remoteQXH
			rebound.RemoteHash = remoteQXH
			rebound.RemoteSize = remoteSize
			rebound.Size = remoteSize
			rebound.SyncState = metadb.SyncClean
			rebound.OrigPath = ""
			if rErr := store.RebindItemID(ctx, existing.ItemID, rebound); rErr == nil {
				s.pfs.NotifyItemIDRebound(existing.ItemID, remoteID)
			}
			return true, "", "", nil, nil
		}
		return false, "", movedFromPath, nil, nil
	}

	// 2. Remote hash has NOT changed from the base revision the user edited -> keep local dirty edit!
	if existing.SyncState != metadb.SyncDirtyNew && existing.RemoteHash != "" && remoteQXH == existing.RemoteHash {
		return true, "", "", nil, nil
	}
	// Skip delayed /delta echoes of content recently uploaded by this daemon so rapid
	// sequential O_TRUNC overwrites never fork self-conflicts against our own prior upload.
	if remoteQXH != "" && s.pfs.IsRecentSelfUploadHash(existing.ItemID, mountRelPath, remoteQXH) {
		return true, "", "", nil, nil
	}

	// 3. True edit/edit or create/create conflict: hold writeback, cancel any in-flight
	// upload, and wait for it to exit so no worker can overwrite the remote edit while
	// we fork the conflict copy and commit the incoming remote row (M-8).
	if localBlob == nil {
		return false, "", movedFromPath, nil, nil
	}
	releaseHold = s.pfs.BeginWritebackHold()
	s.pfs.CancelUploadsUnder(existing.ItemID, existing.Path)
	s.pfs.WaitForUploadExit(ctx, existing.ItemID)
	localBlob, _ = s.pfs.Cache().RefreshBlobHash(ctx, existing.ItemID)
	if localBlob == nil {
		return false, "", movedFromPath, releaseHold, nil
	}

	now := time.Now().UTC()
	conflictPath := nextConflictPath(ctx, store, existing.Path, now)
	conflictID, idErr := pinfs.NewPendingItemID()
	if idErr != nil {
		return false, "", "", releaseHold, idErr
	}
	clonedBlob, cErr := s.pfs.Cache().CloneBlob(ctx, existing.ItemID, conflictID)
	if cErr != nil {
		return false, "", "", releaseHold, cErr
	}
	// Evict the old dirty blob under existing.ItemID so the incoming remote version doesn't read stale bytes.
	_ = s.pfs.Cache().RemoveBlob(ctx, existing.ItemID)
	if existing.ItemID != remoteID {
		_ = store.DeleteByID(ctx, existing.ItemID)
	}

	gen, _ := store.NextGeneration(ctx)
	_, conflictName := metadb.SplitParentAndName(conflictPath)
	conflictEntry := metadb.Entry{
		ItemID:       conflictID,
		ParentID:     existing.ParentID,
		Path:         conflictPath,
		Name:         conflictName,
		IsDir:        false,
		Size:         clonedBlob.DiskSize,
		ModTime:      existing.ModTime,
		QuickXorHash: clonedBlob.QuickXorHash,
		SyncState:    metadb.SyncDirtyNew, // automatically uploaded to OneDrive!
		Generation:   gen,
	}
	if err := store.UpsertEntries(ctx, []metadb.Entry{conflictEntry}); err != nil {
		return false, "", "", releaseHold, err
	}
	if err := store.RecordConflict(ctx, metadb.ConflictRecord{
		ID:           conflictID,
		OriginalPath: mountRelPath,
		ConflictPath: conflictPath,
		RemoteItemID: remoteID,
		DetectedAt:   now,
	}); err != nil {
		return false, "", "", releaseHold, err
	}
	s.logger.Warn("sync conflict detected; preserved local copy for upload", "conflict_id", conflictID)
	s.logger.Debug("sync conflict detail", "original_path", mountRelPath, "conflict_path", conflictPath)
	return false, conflictPath, "", releaseHold, nil
}

func nextConflictPath(ctx context.Context, store metadb.Store, origPath string, now time.Time) string {
	parentDir, baseName := metadb.SplitParentAndName(origPath)
	ext := path.Ext(baseName)
	stem := strings.TrimSuffix(baseName, ext)
	stamp := now.UTC().Format("20060102-150405")

	for i := 0; i < 100; i++ {
		suffix := ""
		if i > 0 {
			suffix = fmt.Sprintf("-%d", i+1)
		}
		candName := fmt.Sprintf("%s.conflict-%s%s%s", stem, stamp, suffix, ext)
		candPath := candName
		if parentDir != "" && parentDir != "-" {
			candPath = path.Join(parentDir, candName)
		}
		if _, err := store.GetByPath(ctx, candPath); errors.Is(err, metadb.ErrNotFound) {
			return candPath
		}
	}
	return origPath + ".conflict-" + stamp
}
