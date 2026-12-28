// Package control serves the local Unix Domain Socket IPC API and optional
// localhost browser GUI for odmntd.
package control

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net"
	"net/http"
	httppprof "net/http/pprof"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/internal/pinfs"
	"github.com/SlugZero/odmount/internal/profiler"
	"github.com/SlugZero/odmount/internal/syncer"
	"github.com/SlugZero/odmount/internal/webui"
	"github.com/SlugZero/odmount/pkg/ipc"
)

// DefaultUIIdleTimeout is how long the on-demand Web UI stays running without an active
// browser SSE stream or authenticated request before shutting down automatically.
const DefaultUIIdleTimeout = 10 * time.Minute

// Config configures the control plane listeners and domain services.
type Config struct {
	Version       string
	Remote        string
	MountPoint    string
	CacheDir      string
	SocketPath    string
	UIAddr        string        // e.g. "127.0.0.1:8765", empty disables TCP localhost Web UI
	UIIdleTimeout time.Duration // 0 uses DefaultUIIdleTimeout; negative disables idle auto-shutdown
	PinFS         *pinfs.Fs
	Syncer        *syncer.Syncer
	Profiler      *profiler.Profiler
}

const uiSessionCookieName = "odmnt_session"

type ctxKey int

const ctxKeyUnixSocket ctxKey = iota

// Server exposes the /v1/* REST/SSE endpoints on the Unix socket and on-demand localhost UI.
// Lock ordering: uiLifecycleMu -> mu. Never hold mu across net.Listen or http.Server.Shutdown.
type Server struct {
	cfg    Config
	logger *slog.Logger

	uiLifecycleMu sync.Mutex

	mu             sync.RWMutex
	uiToken        string
	webUIURL       string
	uiSrv          *http.Server
	uiCancel       context.CancelFunc
	uiIdleTimer    *time.Timer
	uiActiveSSE    int
	uiLastActivity time.Time
	runCtx         context.Context
	syncer         *syncer.Syncer

	subMu       sync.Mutex
	subscribers map[chan struct{}]struct{}

	bgWG                     sync.WaitGroup
	profileStopStatusTimeout time.Duration

	sseStatusMu    sync.Mutex
	sseStatusCache [2]struct {
		data []byte
		at   time.Time
	}
}

func (s *Server) getRunCtx() context.Context {
	s.mu.RLock()
	ctx := s.runCtx
	s.mu.RUnlock()
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// NewServer creates a control plane server.
func NewServer(cfg Config, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		cfg:         cfg,
		logger:      logger,
		syncer:      cfg.Syncer,
		subscribers: make(map[chan struct{}]struct{}),
	}
}

// SetSyncer attaches the background Syncer once started.
func (s *Server) SetSyncer(sy *syncer.Syncer) {
	s.mu.Lock()
	s.syncer = sy
	s.mu.Unlock()
	s.NotifyStateChanged()
}

func (s *Server) getSyncer() *syncer.Syncer {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.syncer
}

// WebUIURL returns the bound http://127.0.0.1:<port> URL when active.
func (s *Server) WebUIURL() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.webUIURL
}

// NotifyStateChanged wakes all connected SSE browser clients to refresh status.
func (s *Server) NotifyStateChanged() {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	for ch := range s.subscribers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func isLoopbackHost(hostport string) bool {
	host := hostport
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		host = h
	}
	host = strings.TrimPrefix(strings.TrimSuffix(host, "]"), "[")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (s *Server) currentUIToken() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.uiToken
}

func (s *Server) validUIToken(candidate string) bool {
	tok := s.currentUIToken()
	return len(tok) > 0 && len(candidate) == len(tok) &&
		subtle.ConstantTimeCompare([]byte(candidate), []byte(tok)) == 1
}

func (s *Server) idleTimeout() time.Duration {
	if s.cfg.UIIdleTimeout < 0 {
		return 0
	}
	if s.cfg.UIIdleTimeout == 0 {
		return DefaultUIIdleTimeout
	}
	return s.cfg.UIIdleTimeout
}

func (s *Server) armIdleTimerLocked(d time.Duration) {
	if s.uiIdleTimer != nil {
		s.uiIdleTimer.Stop()
		s.uiIdleTimer = nil
	}
	if d <= 0 || s.uiSrv == nil {
		return
	}
	s.uiIdleTimer = time.AfterFunc(d, func() {
		go s.stopUIIfIdle()
	})
}

func (s *Server) noteUIActivity() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.uiSrv == nil {
		return
	}
	s.uiLastActivity = time.Now()
	if s.uiActiveSSE == 0 {
		s.armIdleTimerLocked(s.idleTimeout())
	}
}

func (s *Server) uiSSEStarted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.uiSrv == nil {
		return
	}
	s.uiActiveSSE++
	s.uiLastActivity = time.Now()
	if s.uiIdleTimer != nil {
		s.uiIdleTimer.Stop()
		s.uiIdleTimer = nil
	}
}

func (s *Server) uiSSEEnded() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.uiActiveSSE > 0 {
		s.uiActiveSSE--
	}
	if s.uiSrv == nil {
		return
	}
	s.uiLastActivity = time.Now()
	if s.uiActiveSSE == 0 {
		s.armIdleTimerLocked(s.idleTimeout())
	}
}

// StartUI starts the embedded localhost Web UI listener on demand with a fresh
// per-session token (idempotent when already running) and returns its tokenized URL.
func (s *Server) StartUI() (string, error) {
	s.uiLifecycleMu.Lock()
	defer s.uiLifecycleMu.Unlock()

	if s.cfg.UIAddr == "" {
		return "", errors.New("Web UI listener is disabled (--ui-listen is empty)")
	}
	if !isLoopbackHost(s.cfg.UIAddr) {
		return "", fmt.Errorf("control: ui-listen %q must be a loopback address", s.cfg.UIAddr)
	}

	s.mu.Lock()
	if s.runCtx != nil && s.runCtx.Err() != nil {
		err := s.runCtx.Err()
		s.mu.Unlock()
		return "", err
	}
	if s.uiSrv != nil {
		s.uiLastActivity = time.Now()
		if s.uiActiveSSE == 0 {
			s.armIdleTimerLocked(s.idleTimeout())
		}
		fullURL := s.webUIURL + "/?token=" + s.uiToken
		s.mu.Unlock()
		return fullURL, nil
	}
	baseCtx := s.runCtx
	s.mu.Unlock()

	if baseCtx == nil {
		baseCtx = context.Background()
	}

	var tokenBuf [32]byte
	if _, err := rand.Read(tokenBuf[:]); err != nil {
		return "", fmt.Errorf("control: generate UI session token: %w", err)
	}
	tok := hex.EncodeToString(tokenBuf[:])

	uiLn, err := net.Listen("tcp", s.cfg.UIAddr)
	if err != nil {
		return "", err
	}

	uiCtx, uiCancel := context.WithCancel(baseCtx)
	baseURL := "http://" + uiLn.Addr().String()
	uiSrv := &http.Server{
		Handler:           s.UIHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return uiCtx },
	}

	s.mu.Lock()
	s.uiSrv = uiSrv
	s.uiCancel = uiCancel
	s.uiToken = tok
	s.webUIURL = baseURL
	s.uiActiveSSE = 0
	s.uiLastActivity = time.Now()
	s.armIdleTimerLocked(s.idleTimeout())
	s.mu.Unlock()

	go func() {
		if err := uiSrv.Serve(uiLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Warn("embedded Web UI listener exited with error", "url", baseURL, "err", err)
			s.mu.Lock()
			if s.uiSrv == uiSrv {
				if s.uiIdleTimer != nil {
					s.uiIdleTimer.Stop()
					s.uiIdleTimer = nil
				}
				s.uiSrv = nil
				s.uiCancel = nil
				s.uiToken = ""
				s.webUIURL = ""
				s.uiActiveSSE = 0
			}
			s.mu.Unlock()
			uiCancel()
		}
	}()

	s.logger.Info("embedded Web UI started on demand", "url", baseURL)
	return baseURL + "/?token=" + tok, nil
}

// StopUI stops the embedded localhost Web UI listener if currently running.
func (s *Server) StopUI() {
	s.uiLifecycleMu.Lock()
	defer s.uiLifecycleMu.Unlock()
	s.stopUILocked("requested")
}

func (s *Server) stopUILocked(reason string) {
	s.mu.Lock()
	srv := s.uiSrv
	if srv == nil {
		s.mu.Unlock()
		return
	}
	if s.uiIdleTimer != nil {
		s.uiIdleTimer.Stop()
		s.uiIdleTimer = nil
	}
	cancel := s.uiCancel
	prevURL := s.webUIURL
	s.uiSrv = nil
	s.uiCancel = nil
	s.uiToken = ""
	s.webUIURL = ""
	s.uiActiveSSE = 0
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		_ = srv.Close()
	}
	s.logger.Info("embedded Web UI stopped", "reason", reason, "url", prevURL)
}

func (s *Server) stopUIIfIdle() {
	s.uiLifecycleMu.Lock()
	defer s.uiLifecycleMu.Unlock()

	s.mu.Lock()
	if s.uiSrv == nil || s.uiActiveSSE > 0 {
		s.mu.Unlock()
		return
	}
	timeout := s.idleTimeout()
	if timeout <= 0 {
		s.mu.Unlock()
		return
	}
	if rem := timeout - time.Since(s.uiLastActivity); rem > 0 {
		s.armIdleTimerLocked(rem)
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	s.stopUILocked("idle")
}

func (s *Server) isUIAuthenticated(r *http.Request) bool {
	if c, err := r.Cookie(uiSessionCookieName); err == nil && s.validUIToken(c.Value) {
		return true
	}
	auth := r.Header.Get("Authorization")
	if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		return s.validUIToken(strings.TrimSpace(auth[7:]))
	}
	return false
}

func (s *Server) apiMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/status", s.handleStatus)
	mux.HandleFunc("GET /v1/entries", s.handleListEntries)
	mux.HandleFunc("POST /v1/pins", s.handleSetPin)
	mux.HandleFunc("DELETE /v1/pins", s.handleRemovePin)
	mux.HandleFunc("POST /v1/cache/evict", s.handleEvict)
	mux.HandleFunc("POST /v1/dump", s.handleDump)
	mux.HandleFunc("POST /v1/remote/prune-suppressed", s.handlePruneRemote)
	mux.HandleFunc("POST /v1/sync", s.handleSync)
	mux.HandleFunc("GET /v1/conflicts", s.handleListConflicts)
	mux.HandleFunc("DELETE /v1/conflicts", s.handleResolveConflict)
	mux.HandleFunc("GET /v1/weburl", s.handleWebURL)
	mux.HandleFunc("GET /v1/events", s.handleEventsSSE)
	mux.Handle("/", webui.Handler())
	return mux
}

// UnixHandler returns the HTTP handler for the owner-only (0600) Unix Domain Socket.
func (s *Server) UnixHandler() http.Handler {
	mux := s.apiMux()
	// UI lifecycle and profiling/debug endpoints are exposed strictly on the owner-only Unix socket.
	mux.HandleFunc("POST /v1/ui/start", s.handleStartUI)
	mux.HandleFunc("POST /v1/ui/stop", s.handleStopUI)
	mux.HandleFunc("POST /v1/debug/session/start", s.handleProfileStart)
	mux.HandleFunc("GET /v1/debug/session/status", s.handleProfileStatus)
	mux.HandleFunc("POST /v1/debug/session/stop", s.handleProfileStop)
	mux.HandleFunc("GET /v1/debug/pprof/cmdline", httppprof.Cmdline)
	mux.HandleFunc("GET /v1/debug/pprof/profile", httppprof.Profile)
	mux.HandleFunc("GET /v1/debug/pprof/symbol", httppprof.Symbol)
	mux.HandleFunc("GET /v1/debug/pprof/trace", httppprof.Trace)
	mux.HandleFunc("GET /v1/debug/pprof/heap", httppprof.Handler("heap").ServeHTTP)
	mux.HandleFunc("GET /v1/debug/pprof/allocs", httppprof.Handler("allocs").ServeHTTP)
	mux.HandleFunc("GET /v1/debug/pprof/block", httppprof.Handler("block").ServeHTTP)
	mux.HandleFunc("GET /v1/debug/pprof/mutex", httppprof.Handler("mutex").ServeHTTP)
	mux.HandleFunc("GET /v1/debug/pprof/goroutine", httppprof.Handler("goroutine").ServeHTTP)
	mux.HandleFunc("GET /v1/debug/pprof/threadcreate", httppprof.Handler("threadcreate").ServeHTTP)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := context.WithValue(r.Context(), ctxKeyUnixSocket, true)
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) handleProfileStart(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Profiler == nil {
		writeError(w, http.StatusServiceUnavailable, "profiler not initialized")
		return
	}
	var req ipc.ProfileStartRequest
	if r.Body != nil && r.ContentLength != 0 {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	st, err := s.cfg.Profiler.StartSession(req)
	if errors.Is(err, profiler.ErrSessionActive) {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleProfileStatus(w http.ResponseWriter, _ *http.Request) {
	if s.cfg.Profiler == nil {
		writeError(w, http.StatusServiceUnavailable, "profiler not initialized")
		return
	}
	writeJSON(w, http.StatusOK, s.cfg.Profiler.Status())
}

func (s *Server) handleProfileStop(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Profiler == nil {
		writeError(w, http.StatusServiceUnavailable, "profiler not initialized")
		return
	}
	timeout := s.profileStopStatusTimeout
	if timeout <= 0 {
		timeout = 500 * time.Millisecond
	}
	bundle, _, err := s.cfg.Profiler.StopSessionWithExtra(func() map[string][]byte {
		extra := make(map[string][]byte)
		statusCtx, statusCancel := context.WithTimeout(context.WithValue(r.Context(), ctxKeyUnixSocket, false), timeout)
		statusCh := make(chan []byte, 1)
		s.bgWG.Add(1)
		go func() {
			defer s.bgWG.Done()
			defer close(statusCh)
			if statusBytes, err := json.MarshalIndent(s.buildSanitizedProfileStatus(statusCtx), "", "  "); err == nil {
				statusCh <- statusBytes
			}
		}()
		select {
		case b, ok := <-statusCh:
			if ok && len(b) > 0 {
				extra["status.json"] = b
			}
		case <-statusCtx.Done():
		}
		statusCancel()
		return extra
	})
	if errors.Is(err, profiler.ErrNoActiveSession) {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/gzip")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(bundle)
}

func (s *Server) handleStartUI(w http.ResponseWriter, _ *http.Request) {
	fullURL, err := s.StartUI()
	if err != nil {
		if s.cfg.UIAddr == "" {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, ipc.UIStartResponse{URL: fullURL})
}

func (s *Server) handleStopUI(w http.ResponseWriter, _ *http.Request) {
	s.StopUI()
	writeJSON(w, http.StatusOK, map[string]string{"status": "stopped"})
}

// UIHandler returns the authenticated, CSRF- and DNS-rebinding-protected handler
// served on the localhost TCP Web UI listener.
func (s *Server) UIHandler() http.Handler {
	mux := s.apiMux()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")

		// 1. DNS rebinding guard.
		if !isLoopbackHost(r.Host) {
			writeError(w, http.StatusForbidden, "forbidden host")
			return
		}

		// 2. CSRF Origin and Fetch Metadata guards.
		if origin := r.Header.Get("Origin"); origin != "" {
			u, err := url.Parse(origin)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") ||
				!isLoopbackHost(u.Host) || !strings.EqualFold(u.Host, r.Host) {
				writeError(w, http.StatusForbidden, "forbidden origin")
				return
			}
		}
		if sfs := r.Header.Get("Sec-Fetch-Site"); sfs != "" && sfs != "same-origin" && sfs != "none" {
			writeError(w, http.StatusForbidden, "cross-site request forbidden")
			return
		}

		// 3. Session bootstrap on GET /?token=...
		if r.Method == http.MethodGet && r.URL.Path == "/" {
			if qToken := r.URL.Query().Get("token"); qToken != "" {
				w.Header().Set("Cache-Control", "no-store")
				tok := s.currentUIToken()
				if len(tok) > 0 && len(qToken) == len(tok) &&
					subtle.ConstantTimeCompare([]byte(qToken), []byte(tok)) == 1 {
					s.noteUIActivity()
					http.SetCookie(w, &http.Cookie{
						Name:     uiSessionCookieName,
						Value:    tok,
						Path:     "/",
						HttpOnly: true,
						SameSite: http.SameSiteStrictMode,
					})
					http.Redirect(w, r, "/", http.StatusSeeOther)
					return
				}
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = fmt.Fprint(w, "<!doctype html><html><body><h1>401 Unauthorized</h1><p>Invalid session token. Open the Web UI via <code>odmnt ui</code> or copy the URL from <code>odmnt status</code>.</p></body></html>")
				return
			}
		}

		// 4. Require session cookie or Bearer token on all TCP routes.
		if !s.isUIAuthenticated(r) {
			w.Header().Set("Cache-Control", "no-store")
			if strings.HasPrefix(r.URL.Path, "/v1/") {
				writeError(w, http.StatusUnauthorized, "unauthorized: open the Web UI via 'odmnt ui'")
				return
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = fmt.Fprint(w, "<!doctype html><html><body><h1>401 Unauthorized</h1><p>Open the Web UI via <code>odmnt ui</code> or copy the URL from <code>odmnt status</code>.</p></body></html>")
			return
		}
		s.noteUIActivity()

		// 5. Require application/json on mutating /v1/* requests (blocks simple-request CSRF).
		if strings.HasPrefix(r.URL.Path, "/v1/") && r.Method != http.MethodGet && r.Method != http.MethodHead {
			ct := r.Header.Get("Content-Type")
			if r.URL.Path == "/v1/sync" && strings.TrimSpace(ct) == "" {
				// Allow empty Content-Type for bodyless POST /v1/sync.
			} else {
				mediaType, _, err := mime.ParseMediaType(ct)
				if err != nil || mediaType != "application/json" {
					writeError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
					return
				}
			}
		}

		if strings.HasPrefix(r.URL.Path, "/v1/") && r.URL.Path != "/v1/events" {
			w.Header().Set("Cache-Control", "no-store")
		}
		mux.ServeHTTP(w, r)
	})
}

// Handler returns the protected HTTP handler used by the localhost TCP Web UI listener.
func (s *Server) Handler() http.Handler {
	return s.UIHandler()
}

func toIPCConflicts(recs []metadb.ConflictRecord) []ipc.ConflictInfo {
	if len(recs) == 0 {
		return nil
	}
	out := make([]ipc.ConflictInfo, 0, len(recs))
	for _, r := range recs {
		out = append(out, ipc.ConflictInfo{
			ID:           r.ID,
			OriginalPath: r.OriginalPath,
			ConflictPath: r.ConflictPath,
			DetectedAt:   r.DetectedAt,
		})
	}
	return out
}

func (s *Server) buildStatus(ctx context.Context) ipc.StatusResponse {
	s.mu.RLock()
	webURL := s.webUIURL
	tok := s.uiToken
	s.mu.RUnlock()
	if webURL != "" && tok != "" {
		if isUnix, _ := ctx.Value(ctxKeyUnixSocket).(bool); isUnix {
			webURL = webURL + "/?token=" + tok
		}
	}
	resp := ipc.StatusResponse{
		Version:         s.cfg.Version,
		Remote:          s.cfg.Remote,
		MountPoint:      s.cfg.MountPoint,
		CacheDir:        s.cfg.CacheDir,
		Online:          false,
		ReadOnlyOffline: false,
		WebUIURL:        webURL,
	}
	if s.cfg.PinFS != nil {
		resp.Online = s.cfg.PinFS.IsOnline()
		resp.Bootstrapped = s.cfg.PinFS.IsBootstrapped()
		cache := s.cfg.PinFS.Cache()
		store := s.cfg.PinFS.Store()

		resp.CacheMaxBytes = cache.MaxCacheBytes()
		resp.Downloads = s.cfg.PinFS.ActiveDownloads()
		resp.ActiveDownloads = len(resp.Downloads)
		resp.Uploads, resp.QueuedUploads = s.cfg.PinFS.TransferQueueSnapshot(ctx)
		resp.ActiveUploads = len(resp.Uploads)

		if st, err := store.GetCacheStats(ctx); err == nil {
			resp.CacheUsedBytes = st.TotalBytes
			resp.CachePinnedBytes = st.PinnedBytes
			resp.CacheUnpinnedBytes = st.UnpinnedBytes
			resp.CacheDirtyBytes = st.DirtyBytes
			resp.CacheUnpinnedProtectedBytes = st.UnpinnedProtectedBytes
			resp.CachedBlobCount = st.BlobCount
			if resp.CacheMaxBytes > 0 && st.UnpinnedProtectedBytes > resp.CacheMaxBytes {
				resp.OverQuotaWarning = true
			}
		}
		if pending, err := s.cfg.PinFS.PendingPinCount(ctx); err == nil {
			resp.PendingPinJobs = pending
		}
		if conflicts, err := store.ListConflicts(ctx); err == nil && len(conflicts) > 0 {
			resp.ConflictCount = len(conflicts)
			resp.Conflicts = toIPCConflicts(conflicts)
		}
		if rtc, err := store.CountRemoteTrash(ctx); err == nil && rtc > 0 {
			resp.RemoteTrashCount = rtc
		}
	}
	if sy := s.getSyncer(); sy != nil {
		resp.LastDeltaSync = sy.LastSyncTime()
		if sy.IsSyncing() {
			resp.Syncing = true
			resp.SyncPages, resp.SyncItems = sy.SyncProgress()
		}
	}
	return resp
}

func (s *Server) buildSanitizedProfileStatus(ctx context.Context) ipc.StatusResponse {
	resp := s.buildStatus(context.WithValue(ctx, ctxKeyUnixSocket, false))
	resp.MountPoint = ""
	resp.CacheDir = ""
	resp.WebUIURL = ""
	resp.Uploads = nil
	resp.Downloads = nil
	resp.Conflicts = nil
	return resp
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.buildStatus(r.Context()))
}

func (s *Server) handleListConflicts(w http.ResponseWriter, r *http.Request) {
	if s.cfg.PinFS == nil {
		writeError(w, http.StatusServiceUnavailable, "filesystem not initialized")
		return
	}
	recs, err := s.cfg.PinFS.Store().ListConflicts(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	out := toIPCConflicts(recs)
	if out == nil {
		out = []ipc.ConflictInfo{}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleResolveConflict(w http.ResponseWriter, r *http.Request) {
	if s.cfg.PinFS == nil {
		writeError(w, http.StatusServiceUnavailable, "filesystem not initialized")
		return
	}
	var req ipc.ResolveConflictRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	idOrPath := strings.TrimSpace(req.ID)
	if idOrPath == "" {
		writeError(w, http.StatusBadRequest, "id is required")
		return
	}
	// Normalize if the user passed a full mountpoint path like ~/OneDrive/Projects/foo.conflict-...
	normPath := s.normalizeInputPath(idOrPath)
	if err := s.cfg.PinFS.Store().ResolveConflict(r.Context(), idOrPath); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if normPath != "" && normPath != idOrPath {
		// Best-effort secondary cleanup when caller passed a full mountpoint path.
		_ = s.cfg.PinFS.Store().ResolveConflict(r.Context(), normPath)
	}
	s.NotifyStateChanged()
	writeJSON(w, http.StatusOK, map[string]string{"status": "resolved", "id": idOrPath})
}

func (s *Server) handleListEntries(w http.ResponseWriter, r *http.Request) {
	if s.cfg.PinFS == nil {
		writeError(w, http.StatusServiceUnavailable, "filesystem not initialized")
		return
	}
	ctx := r.Context()
	relPath := s.normalizeInputPath(r.URL.Query().Get("path"))
	if pinfs.IsPermMetaPath(relPath) {
		writeError(w, http.StatusNotFound, fmt.Sprintf("path not found: %s", relPath))
		return
	}

	if s.cfg.PinFS.IsOnline() && !s.cfg.PinFS.IsBootstrapped() {
		_, _ = s.cfg.PinFS.EnsureDirListed(ctx, relPath)
	}

	store := s.cfg.PinFS.Store()
	cache := s.cfg.PinFS.Cache()

	activeUpMap := make(map[string]ipc.UploadTransfer)
	for _, u := range s.cfg.PinFS.ActiveUploads() {
		activeUpMap[u.Path] = u
	}
	activeDownMap := make(map[string]ipc.DownloadTransfer)
	for _, d := range s.cfg.PinFS.ActiveDownloads() {
		activeDownMap[d.Path] = d
	}

	conflictPaths := make(map[string]bool)
	if conflicts, cErr := store.ListConflicts(ctx); cErr == nil {
		for _, c := range conflicts {
			conflictPaths[c.ConflictPath] = true
			conflictPaths[c.OriginalPath] = true
		}
	}

	entries, err := store.ListChildren(ctx, relPath)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	// If the user passed a single file path to `odmnt ls <file>`, return that single entry!
	if len(entries) == 0 && relPath != "" {
		if single, gErr := store.GetByPath(ctx, relPath); gErr == nil && !single.IsDir {
			entries = []metadb.Entry{*single}
		} else if errors.Is(gErr, metadb.ErrNotFound) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("path not found: %s", relPath))
			return
		}
	}

	seenPaths := make(map[string]int, len(entries))
	out := make([]ipc.EntryStatus, 0, len(entries))
	for _, e := range entries {
		if pinfs.IsPermMetaName(e.Name) {
			continue
		}
		pinMode := s.resolvePinMode(ctx, e.Path)
		pathKey := e.Path
		localOnly := false
		suppressedReason := ""
		if pinfs.IsLocalOnlyPath(e.Path) || pinfs.IsLocalEntry(e) || e.Kind() == metadb.KindSocket {
			localOnly = true
			suppressedReason = "local"
		} else if s.cfg.PinFS.IsIgnoredEntry(e) {
			localOnly = true
			suppressedReason = "ignored"
		} else if s.cfg.PinFS.IsBlockedRootEntry(e) {
			localOnly = true
			suppressedReason = "root"
		}
		localSuppressed := suppressedReason == "ignored" || suppressedReason == "root"

		hydration := ipc.StateHollow
		var uploadedBytes int64
		var downloadedBytes int64
		if e.IsDir {
			hydration = ipc.StateHydrated
		} else if up, uploading := activeUpMap[pathKey]; uploading {
			hydration = ipc.StateUploading
			uploadedBytes = up.UploadedBytes
			if up.TotalBytes > 0 {
				e.Size = up.TotalBytes
			}
		} else if dl, downloading := activeDownMap[pathKey]; downloading {
			hydration = ipc.StateDownloading
			downloadedBytes = dl.DownloadedBytes
			if dl.TotalBytes > 0 {
				e.Size = dl.TotalBytes
			}
		} else if e.IsDirty() && !localSuppressed {
			hydration = ipc.StateQueuedUpload
		} else if localSuppressed && cache.HasValidBlob(ctx, e.ItemID, "") {
			hydration = ipc.StateHydrated
		} else if cache.HasValidBlob(ctx, e.ItemID, e.QuickXorHash) {
			hydration = ipc.StateHydrated
		} else if rec, bErr := store.GetBlob(ctx, e.ItemID); bErr == nil && rec.State == metadb.BlobHydrated {
			hydration = ipc.StateStale
		}

		seenPaths[pathKey] = len(out)
		out = append(out, ipc.EntryStatus{
			ItemID:           e.ItemID,
			Path:             e.Path,
			Name:             e.Name,
			IsDir:            e.IsDir,
			Size:             e.Size,
			UploadedBytes:    uploadedBytes,
			DownloadedBytes:  downloadedBytes,
			ModTime:          e.ModTime,
			Pin:              pinMode,
			Hydration:        hydration,
			Conflict:         conflictPaths[pathKey],
			LocalOnly:        localOnly,
			SuppressedReason: suppressedReason,
		})
	}

	for pathKey, up := range activeUpMap {
		if _, exists := seenPaths[pathKey]; exists {
			continue
		}
		parentDir, baseName := metadb.SplitParentAndName(up.Path)
		if pinfs.IsPermMetaName(baseName) || parentDir != relPath {
			continue
		}
		out = append(out, ipc.EntryStatus{
			Path:          up.Path,
			Name:          baseName,
			IsDir:         false,
			Size:          up.TotalBytes,
			UploadedBytes: up.UploadedBytes,
			ModTime:       time.Now().UTC(),
			Pin:           s.resolvePinMode(ctx, up.Path),
			Hydration:     ipc.StateUploading,
			Conflict:      conflictPaths[pathKey],
		})
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].IsDir != out[j].IsDir {
			return out[i].IsDir
		}
		return strings.ToLower(out[i].Name) < strings.ToLower(out[j].Name)
	})

	writeJSON(w, http.StatusOK, out)
}

func (s *Server) resolvePinMode(ctx context.Context, relPath string) ipc.PinMode {
	direct, inherited, _ := s.cfg.PinFS.Store().IsPinned(ctx, relPath)
	if direct {
		return ipc.PinDirect
	}
	if inherited {
		return ipc.PinInherited
	}
	return ipc.PinNone
}

func (s *Server) handleSetPin(w http.ResponseWriter, r *http.Request) {
	if s.cfg.PinFS == nil {
		writeError(w, http.StatusServiceUnavailable, "filesystem not initialized")
		return
	}
	var req ipc.PathRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	relPath := s.normalizeInputPath(req.Path)
	if err := s.cfg.PinFS.Store().SetPin(r.Context(), relPath, req.Recursive); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.cfg.PinFS.InvalidatePendingPinCount()

	if sy := s.getSyncer(); sy != nil {
		sy.Trigger()
	} else if s.cfg.PinFS.IsOnline() {
		bgCtx := s.getRunCtx()
		s.bgWG.Add(1)
		go func() {
			defer s.bgWG.Done()
			// Best-effort background hydration triggered by pin addition.
			_, _ = s.cfg.PinFS.HydratePinned(bgCtx)
			s.NotifyStateChanged()
		}()
	}
	s.NotifyStateChanged()
	writeJSON(w, http.StatusOK, map[string]string{"status": "pinned", "path": relPath})
}

func (s *Server) handleRemovePin(w http.ResponseWriter, r *http.Request) {
	if s.cfg.PinFS == nil {
		writeError(w, http.StatusServiceUnavailable, "filesystem not initialized")
		return
	}
	var req ipc.PathRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	relPath := s.normalizeInputPath(req.Path)
	if err := s.cfg.PinFS.Store().RemovePin(r.Context(), relPath); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.cfg.PinFS.InvalidatePendingPinCount()
	bgCtx := s.getRunCtx()
	s.bgWG.Add(1)
	go func() {
		defer s.bgWG.Done()
		if freed, err := s.cfg.PinFS.Cache().EnforceQuota(bgCtx); err == nil && freed > 0 {
			s.NotifyStateChanged()
		}
	}()
	s.NotifyStateChanged()
	writeJSON(w, http.StatusOK, map[string]string{"status": "unpinned", "path": relPath})
}

func (s *Server) handleEvict(w http.ResponseWriter, r *http.Request) {
	if s.cfg.PinFS == nil {
		writeError(w, http.StatusServiceUnavailable, "filesystem not initialized")
		return
	}
	var req ipc.PathRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	relPath := s.normalizeInputPath(req.Path)
	freed, err := s.cfg.PinFS.Cache().EvictPath(r.Context(), relPath)
	if errors.Is(err, blobcache.ErrPinned) || errors.Is(err, blobcache.ErrDirty) {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.NotifyStateChanged()
	writeJSON(w, http.StatusOK, ipc.EvictResponse{FreedBytes: freed})
}

func (s *Server) handlePruneRemote(w http.ResponseWriter, r *http.Request) {
	if s.cfg.PinFS == nil {
		writeError(w, http.StatusServiceUnavailable, "filesystem not initialized")
		return
	}
	var req ipc.PruneRemoteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.Path = s.normalizeInputPath(req.Path)

	stream := strings.Contains(r.Header.Get("Accept"), "application/x-ndjson")
	if !stream {
		resp, err := s.cfg.PinFS.PruneRemoteSuppressed(r.Context(), req)
		if errors.Is(err, syscall.ENETUNREACH) {
			writeError(w, http.StatusServiceUnavailable, "offline: cannot delete remote files")
			return
		}
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if req.Apply {
			s.NotifyStateChanged()
		}
		writeJSON(w, http.StatusOK, resp)
		return
	}

	// Validate before sending streaming 200 OK headers.
	only := strings.ToLower(strings.TrimSpace(req.Only))
	if only != "" && only != "all" && only != "ignored" && only != "root" {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid filter %q (expected all, ignored, or root)", req.Only))
		return
	}
	if req.Detach && req.IncludeUncached {
		writeError(w, http.StatusBadRequest, "cannot combine detach and include_uncached")
		return
	}
	if req.Apply && !s.cfg.PinFS.IsOnline() {
		writeError(w, http.StatusServiceUnavailable, "offline: cannot delete remote files")
		return
	}

	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}
	enc := json.NewEncoder(w)

	resp, err := s.cfg.PinFS.PruneRemoteSuppressedWithProgress(r.Context(), req, func(it ipc.PruneRemoteItem, done, total int) {
		_ = enc.Encode(ipc.PruneRemoteEvent{Done: done, Total: total, Item: &it})
		if flusher != nil {
			flusher.Flush()
		}
	})
	if req.Apply {
		s.NotifyStateChanged()
	}
	if err != nil {
		_ = enc.Encode(ipc.PruneRemoteEvent{Summary: &resp, Error: err.Error()})
	} else {
		_ = enc.Encode(ipc.PruneRemoteEvent{Summary: &resp})
	}
	if flusher != nil {
		flusher.Flush()
	}
}

func (s *Server) handleDump(w http.ResponseWriter, r *http.Request) {
	if s.cfg.PinFS == nil {
		writeError(w, http.StatusServiceUnavailable, "filesystem not initialized")
		return
	}
	var req ipc.DumpRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.TargetDir) == "" {
		writeError(w, http.StatusBadRequest, "target_dir is required")
		return
	}
	srcRel := s.normalizeInputPath(req.SourcePath)
	stats, err := s.cfg.PinFS.Dump(r.Context(), srcRel, req.TargetDir, req.OfflineOnly)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, ipc.DumpResponse{
		FilesExportedFromCache:  stats.FilesFromCache,
		FilesExportedFromRemote: stats.FilesFromRemote,
		FilesSkippedOffline:     stats.FilesSkipped,
		BytesWritten:            stats.BytesWritten,
	})
}

func (s *Server) handleSync(w http.ResponseWriter, r *http.Request) {
	sy := s.getSyncer()
	if sy == nil {
		writeError(w, http.StatusServiceUnavailable, "syncer not configured")
		return
	}
	if err := sy.SyncOnce(r.Context()); err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	s.NotifyStateChanged()
	writeJSON(w, http.StatusOK, map[string]string{"status": "synced"})
}

func (s *Server) handleWebURL(w http.ResponseWriter, r *http.Request) {
	if s.cfg.PinFS == nil {
		writeError(w, http.StatusServiceUnavailable, "filesystem not initialized")
		return
	}
	raw := strings.Trim(r.URL.Query().Get("path"), "\r\n")
	if strings.TrimSpace(raw) == "" {
		writeError(w, http.StatusBadRequest, "path query parameter is required")
		return
	}
	var relPath string
	if filepath.IsAbs(raw) && s.cfg.MountPoint != "" {
		rel, inside := relPathInsideMount(s.cfg.MountPoint, raw)
		if !inside {
			writeError(w, http.StatusNotFound, "path is outside mountpoint")
			return
		}
		relPath = rel
	} else {
		relPath = s.normalizeInputPath(raw)
	}
	webURL, entry, err := s.cfg.PinFS.ResolveWebURL(r.Context(), relPath)
	if err != nil {
		switch {
		case errors.Is(err, metadb.ErrNotFound):
			writeError(w, http.StatusNotFound, err.Error())
		case errors.Is(err, pinfs.ErrLocalOnly):
			writeError(w, http.StatusConflict, err.Error())
		case errors.Is(err, syscall.ENETUNREACH):
			writeError(w, http.StatusServiceUnavailable, err.Error())
		case errors.Is(err, syscall.EOPNOTSUPP):
			writeError(w, http.StatusNotImplemented, err.Error())
		default:
			writeError(w, http.StatusBadGateway, err.Error())
		}
		return
	}
	writeJSON(w, http.StatusOK, ipc.WebURLResponse{
		Path:   entry.Path,
		ItemID: entry.ItemID,
		WebURL: webURL,
	})
}

func resolvePathWithParentSymlinks(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved, nil
	}
	parent := filepath.Dir(abs)
	if resolvedParent, err := filepath.EvalSymlinks(parent); err == nil {
		return filepath.Join(resolvedParent, filepath.Base(abs)), nil
	}
	return abs, nil
}

func relPathInsideMount(mountPoint, raw string) (string, bool) {
	absMount, err1 := resolvePathWithParentSymlinks(mountPoint)
	absTarget, err2 := resolvePathWithParentSymlinks(raw)
	if err1 != nil || err2 != nil {
		return "", false
	}
	if absTarget == absMount {
		return "", true
	}
	prefix := absMount + string(filepath.Separator)
	if !strings.HasPrefix(absTarget, prefix) {
		return "", false
	}
	return metadb.NormalizePath(filepath.ToSlash(absTarget[len(prefix):])), true
}

func (s *Server) buildSSEStatusJSON(ctx context.Context) ([]byte, error) {
	const ttl = 500 * time.Millisecond
	slotIdx := 0
	if isUnix, _ := ctx.Value(ctxKeyUnixSocket).(bool); isUnix {
		slotIdx = 1
	}
	s.sseStatusMu.Lock()
	slot := s.sseStatusCache[slotIdx]
	if len(slot.data) > 0 && time.Since(slot.at) < ttl {
		s.sseStatusMu.Unlock()
		return slot.data, nil
	}
	s.sseStatusMu.Unlock()

	buf, err := json.Marshal(s.buildStatus(ctx))
	if err != nil {
		return nil, err
	}
	s.sseStatusMu.Lock()
	s.sseStatusCache[slotIdx].data = buf
	s.sseStatusCache[slotIdx].at = time.Now()
	s.sseStatusMu.Unlock()
	return buf, nil
}

func (s *Server) handleEventsSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	if isUnix, _ := r.Context().Value(ctxKeyUnixSocket).(bool); !isUnix {
		s.uiSSEStarted()
		defer s.uiSSEEnded()
	}

	ch := make(chan struct{}, 1)
	s.subMu.Lock()
	s.subscribers[ch] = struct{}{}
	s.subMu.Unlock()
	defer func() {
		s.subMu.Lock()
		delete(s.subscribers, ch)
		s.subMu.Unlock()
	}()

	const minEventInterval = 500 * time.Millisecond
	var lastSent time.Time
	var pendingTimer *time.Timer
	var pendingCh <-chan time.Time
	defer func() {
		if pendingTimer != nil {
			pendingTimer.Stop()
		}
	}()

	sendSnapshot := func() {
		lastSent = time.Now()
		if pendingTimer != nil {
			pendingTimer.Stop()
			pendingTimer = nil
			pendingCh = nil
		}
		buf, err := s.buildSSEStatusJSON(r.Context())
		if err == nil {
			_, _ = fmt.Fprintf(w, "event: status\ndata: %s\n\n", buf)
			flusher.Flush()
		}
	}

	sendSnapshot()
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ch:
			if since := time.Since(lastSent); since >= minEventInterval {
				sendSnapshot()
			} else if pendingTimer == nil {
				pendingTimer = time.NewTimer(minEventInterval - since)
				pendingCh = pendingTimer.C
			}
		case <-pendingCh:
			sendSnapshot()
		case <-ticker.C:
			sendSnapshot()
		}
	}
}

// normalizeInputPath accepts either a relative remote path ("Projects/2026")
// OR a host filesystem path inside s.cfg.MountPoint ("/home/user/OneDrive/Projects/2026").
func (s *Server) normalizeInputPath(raw string) string {
	raw = strings.Trim(raw, "\r\n")
	if strings.TrimSpace(raw) == "" || raw == "/" || raw == "." {
		return ""
	}
	if s.cfg.MountPoint != "" && filepath.IsAbs(raw) {
		absMount, err1 := filepath.Abs(s.cfg.MountPoint)
		absTarget, err2 := filepath.Abs(raw)
		if err1 == nil && err2 == nil {
			if absTarget == absMount {
				return ""
			}
			prefix := absMount + string(filepath.Separator)
			if strings.HasPrefix(absTarget, prefix) {
				rel := filepath.ToSlash(absTarget[len(prefix):])
				return metadb.NormalizePath(rel)
			}
		}
	}
	return metadb.NormalizePath(raw)
}

// ensureSecureSocketDir verifies that the socket's parent directory is a real
// directory owned by the current effective UID with mode 0700 (tightening loose
// modes) and refuses to delete a pre-existing non-socket file or symlink at sockPath.
func ensureSecureSocketDir(sockPath string) error {
	sockDir := filepath.Dir(sockPath)
	if err := os.MkdirAll(sockDir, 0o700); err != nil {
		return err
	}
	fi, err := os.Lstat(sockDir)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
		return fmt.Errorf("control: socket directory %q must be a real directory", sockDir)
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("control: socket directory %q is owned by uid %d, expected %d", sockDir, st.Uid, os.Geteuid())
	}
	if fi.Mode().Perm()&0o077 != 0 {
		if err := os.Chmod(sockDir, 0o700); err != nil {
			return fmt.Errorf("control: chmod socket directory %q: %w", sockDir, err)
		}
	}
	if sfi, err := os.Lstat(sockPath); err == nil {
		if sfi.Mode()&os.ModeSocket == 0 {
			return fmt.Errorf("control: refusing to replace non-socket path %q", sockPath)
		}
		if err := os.Remove(sockPath); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// Run listens on the Unix Domain Socket until ctx is cancelled.
// The localhost TCP Web UI listener starts strictly on demand via StartUI
// (triggered by 'odmnt ui' over the Unix socket).
func (s *Server) Run(ctx context.Context) error {
	if s.cfg.UIAddr != "" && !isLoopbackHost(s.cfg.UIAddr) {
		return fmt.Errorf("control: ui-listen %q must be a loopback address", s.cfg.UIAddr)
	}
	if err := ensureSecureSocketDir(s.cfg.SocketPath); err != nil {
		return err
	}

	unixLn, err := net.Listen("unix", s.cfg.SocketPath)
	if err != nil {
		return err
	}
	defer func() {
		_ = unixLn.Close()
		_ = os.Remove(s.cfg.SocketPath)
	}()
	if err := os.Chmod(s.cfg.SocketPath, 0o600); err != nil {
		return fmt.Errorf("control: chmod socket %q: %w", s.cfg.SocketPath, err)
	}

	s.mu.Lock()
	s.runCtx = ctx
	s.mu.Unlock()

	unixSrv := &http.Server{
		Handler:           s.UnixHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}

	errCh := make(chan error, 1)
	go func() {
		if err := unixSrv.Serve(unixLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		s.StopUI()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := unixSrv.Shutdown(shutdownCtx); err != nil {
			_ = unixSrv.Close()
		}
		s.bgWG.Wait()
		return nil
	case err := <-errCh:
		s.StopUI()
		s.bgWG.Wait()
		return err
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
