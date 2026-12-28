package control

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/internal/pinfs"
	"github.com/SlugZero/odmount/internal/profiler"
	"github.com/SlugZero/odmount/pkg/ipc"
	"github.com/SlugZero/odmount/test/mockremote"
)

func TestControlFullIPCAPIPinningEvictAndDump(t *testing.T) {
	tmp := t.TempDir()
	sock := filepath.Join(tmp, "odmntd.sock")
	mountDir := filepath.Join(tmp, "OneDrive")

	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	remote := mockremote.New("od", true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("Projects/Plan.txt", []byte("pinned plan"), now)
	remote.SeedFile("Scratch/Temp.bin", []byte("ephemeral data"), now)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Store:    store,
		Cache:    cache,
		Upstream: remote,
		Online:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	srv := NewServer(Config{
		Version:    "test-0.1",
		Remote:     "onedrive:",
		MountPoint: mountDir,
		CacheDir:   filepath.Join(tmp, "cache"),
		SocketPath: sock,
		UIAddr:     "127.0.0.1:0",
		PinFS:      pfs,
	}, nil)

	done := make(chan error, 1)
	go func() {
		done <- srv.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	client := ipc.NewClient(sock)
	var st *ipc.StatusResponse
	for range 50 {
		st, err = client.Status(ctx)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("status over unix socket failed: %v", err)
	}
	if !st.Online || st.WebUIURL != "" {
		t.Fatalf("unexpected initial status (expected Web UI stopped at startup): %+v", st)
	}

	// On-demand Web UI lifecycle over the Unix socket.
	uiRes, err := client.StartUI(ctx)
	if err != nil || uiRes == nil || !strings.Contains(uiRes.URL, "?token=") {
		t.Fatalf("StartUI failed: res=%+v err=%v", uiRes, err)
	}
	stWithUI, err := client.Status(ctx)
	if err != nil || stWithUI.WebUIURL != uiRes.URL {
		t.Fatalf("expected Status WebUIURL=%q after StartUI, got %+v err=%v", uiRes.URL, stWithUI, err)
	}
	if err := client.StopUI(ctx); err != nil {
		t.Fatalf("StopUI failed: %v", err)
	}
	stAfterStop, err := client.Status(ctx)
	if err != nil || stAfterStop.WebUIURL != "" {
		t.Fatalf("expected Status WebUIURL empty after StopUI, got %+v err=%v", stAfterStop, err)
	}

	// Pin via absolute mountpoint path (simulating bash expansion `odmnt pin ~/OneDrive/Projects`)
	if err := client.Pin(ctx, filepath.Join(mountDir, "Projects"), true); err != nil {
		t.Fatalf("Pin: %v", err)
	}

	// Wait deterministically for async hydration triggered by Pin
	var entries []ipc.EntryStatus
	hydrated := false
	for range 100 {
		entries, err = client.ListEntries(ctx, "Projects")
		if err == nil && len(entries) == 1 && entries[0].Hydration == ipc.StateHydrated && entries[0].Pin == ipc.PinInherited {
			hydrated = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !hydrated {
		t.Fatalf("expected Projects/Plan.txt to become inherited-pinned & hydrated, got %+v (err=%v)", entries, err)
	}

	// Attempting to evict a pinned folder MUST return HTTP 409 Conflict
	if _, err := client.Evict(ctx, "Projects", true); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected HTTP 409 when evicting pinned path, got %v", err)
	}

	// Unpin -> Evict succeeds and frees 11 bytes!
	if err := client.Unpin(ctx, "Projects", true); err != nil {
		t.Fatalf("Unpin: %v", err)
	}
	evRes, err := client.Evict(ctx, "Projects", true)
	if err != nil || evRes.FreedBytes != int64(len("pinned plan")) {
		t.Fatalf("Evict after Unpin: res=%+v err=%v", evRes, err)
	}

	// Dump to export folder
	dumpDir := filepath.Join(tmp, "export")
	dumpRes, err := client.Dump(ctx, ipc.DumpRequest{SourcePath: "/", TargetDir: dumpDir, OfflineOnly: false})
	if err != nil {
		t.Fatalf("Dump: %v", err)
	}
	if dumpRes.FilesExportedFromRemote != 2 {
		t.Fatalf("unexpected dump summary: %+v", dumpRes)
	}
	gotDump, err := os.ReadFile(filepath.Join(dumpDir, "Projects", "Plan.txt"))
	if err != nil || string(gotDump) != "pinned plan" {
		t.Fatalf("exported file mismatch: %q err=%v", gotDump, err)
	}

	// Test Conflict tracking & resolution via IPC + EntryStatus.Conflict badge
	cfEntry, err := pfs.CreateFileLocal(ctx, "Projects/Plan.conflict-20261213-210000.txt", true, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RecordConflict(ctx, metadb.ConflictRecord{
		ID:           cfEntry.ItemID,
		OriginalPath: "Projects/Plan.txt",
		ConflictPath: cfEntry.Path,
		DetectedAt:   now,
	}); err != nil {
		t.Fatal(err)
	}
	st2, err := client.Status(ctx)
	if err != nil || st2.ConflictCount != 1 || len(st2.Conflicts) != 1 || st2.ReadOnlyOffline {
		t.Fatalf("expected 1 conflict in status & ReadOnlyOffline=false, got %+v err=%v", st2, err)
	}
	listedConflicts, err := client.ListConflicts(ctx)
	if err != nil || len(listedConflicts) != 1 {
		t.Fatalf("ListConflicts: %+v err=%v", listedConflicts, err)
	}
	dirItems, err := client.ListEntries(ctx, "Projects")
	if err != nil {
		t.Fatal(err)
	}
	sawConflictFlag := false
	for _, it := range dirItems {
		if it.Conflict {
			sawConflictFlag = true
		}
	}
	if !sawConflictFlag {
		t.Fatalf("expected Conflict=true on conflicted entries in /v1/entries, got %+v", dirItems)
	}
	// Evicting a dirty unsynced conflict file must also return HTTP 409 Conflict
	if _, err := client.Evict(ctx, cfEntry.Path, false); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected HTTP 409 evicting dirty entry, got %v", err)
	}
	if err := client.ResolveConflict(ctx, cfEntry.ItemID); err != nil {
		t.Fatalf("ResolveConflict: %v", err)
	}
	listedAfter, err := client.ListConflicts(ctx)
	if err != nil || len(listedAfter) != 0 {
		t.Fatalf("expected 0 conflicts after ResolveConflict, got %+v err=%v", listedAfter, err)
	}

	// Hidden .odmnt.perm metadata files must never appear in /v1/entries or direct lookup.
	if projDir, pErr := store.GetByPath(ctx, "Projects"); pErr == nil && projDir != nil {
		if _, cErr := pfs.ChmodEntry(ctx, projDir.ItemID, 0o700); cErr != nil {
			t.Fatalf("ChmodEntry Projects: %v", cErr)
		}
		afterPermItems, lErr := client.ListEntries(ctx, "Projects")
		if lErr != nil {
			t.Fatal(lErr)
		}
		for _, it := range afterPermItems {
			if strings.EqualFold(it.Name, ".odmnt.perm") {
				t.Fatal("expected .odmnt.perm hidden from /v1/entries")
			}
		}
		if _, err := client.ListEntries(ctx, "Projects/.odmnt.perm"); err == nil {
			t.Fatal("expected 404 when querying hidden .odmnt.perm directly via /v1/entries")
		}
	}

	// Server shutdown is handled by defer above.
}

func TestControlSecurityAuthCSRFDNSRebindingAndNoInlineHandlers(t *testing.T) {
	tmp := t.TempDir()
	sock := filepath.Join(tmp, "odmntd.sock")
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	remote := mockremote.New("od", true)
	remote.SeedFile("Secrets/passwords.txt", []byte("top-secret"), time.Now().UTC())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Store:    store,
		Cache:    cache,
		Upstream: remote,
		Online:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	// Non-loopback UIAddr must be refused.
	badSrv := NewServer(Config{
		Version:    "test",
		SocketPath: filepath.Join(tmp, "bad.sock"),
		UIAddr:     "0.0.0.0:0",
		PinFS:      pfs,
	}, nil)
	if err := badSrv.Run(ctx); err == nil {
		t.Fatal("expected Server.Run to reject non-loopback UIAddr 0.0.0.0:0")
	}

	srv := NewServer(Config{
		Version:    "test",
		SocketPath: sock,
		UIAddr:     "127.0.0.1:0",
		PinFS:      pfs,
	}, nil)

	done := make(chan error, 1)
	go func() {
		done <- srv.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	client := ipc.NewClient(sock)
	var st *ipc.StatusResponse
	for range 50 {
		st, err = client.Status(ctx)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil || st == nil {
		t.Fatalf("failed to obtain status over unix socket: st=%+v err=%v", st, err)
	}
	if st.WebUIURL != "" {
		t.Fatalf("expected Web UI NOT listening at startup, got WebUIURL=%q", st.WebUIURL)
	}

	uiStartRes, err := client.StartUI(ctx)
	if err != nil || uiStartRes == nil || uiStartRes.URL == "" {
		t.Fatalf("StartUI over unix socket failed: res=%+v err=%v", uiStartRes, err)
	}
	parsedUI, err := url.Parse(uiStartRes.URL)
	if err != nil {
		t.Fatalf("parse WebUIURL %q: %v", uiStartRes.URL, err)
	}
	token := parsedUI.Query().Get("token")
	if token == "" {
		t.Fatalf("expected StartUI URL to include session token, got %q", uiStartRes.URL)
	}

	uiHandler := srv.UIHandler()
	dumpTarget := filepath.Join(tmp, "exfil")
	dumpBody := []byte(`{"source_path":"","target_dir":"` + filepath.ToSlash(dumpTarget) + `","offline_only":false}`)

	// 1. Unauthenticated TCP requests return 401.
	for _, tc := range []struct {
		method string
		target string
		body   []byte
	}{
		{http.MethodGet, "http://127.0.0.1:8765/v1/status", nil},
		{http.MethodGet, "http://127.0.0.1:8765/v1/entries?path=", nil},
		{http.MethodPost, "http://127.0.0.1:8765/v1/dump", dumpBody},
	} {
		req := httptest.NewRequest(tc.method, tc.target, bytes.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		uiHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s without auth: got %d, want 401", tc.method, tc.target, rec.Code)
		}
	}

	// 2. Cross-origin text/plain simple-request CSRF POST /v1/dump -> 403 and no export.
	reqCSRF := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8765/v1/dump", bytes.NewReader(dumpBody))
	reqCSRF.Header.Set("Content-Type", "text/plain")
	reqCSRF.Header.Set("Origin", "https://evil.example")
	recCSRF := httptest.NewRecorder()
	uiHandler.ServeHTTP(recCSRF, reqCSRF)
	if recCSRF.Code != http.StatusForbidden {
		t.Fatalf("cross-origin CSRF POST /v1/dump: got %d, want 403", recCSRF.Code)
	}
	if _, statErr := os.Stat(dumpTarget); !os.IsNotExist(statErr) {
		t.Fatalf("expected dump target not created on rejected CSRF, statErr=%v", statErr)
	}

	// 3. DNS rebinding Host header rejected even with valid Bearer token.
	reqRebind := httptest.NewRequest(http.MethodGet, "http://evil.example/v1/entries?path=", nil)
	reqRebind.Host = "evil.example"
	reqRebind.Header.Set("Authorization", "Bearer "+token)
	recRebind := httptest.NewRecorder()
	uiHandler.ServeHTTP(recRebind, reqRebind)
	if recRebind.Code != http.StatusForbidden {
		t.Fatalf("DNS rebinding Host: got %d, want 403", recRebind.Code)
	}

	// 4. Token bootstrap redirects to / with HttpOnly SameSite=Strict cookie.
	reqBoot := httptest.NewRequest(http.MethodGet, "http://"+parsedUI.Host+"/?token="+token, nil)
	recBoot := httptest.NewRecorder()
	uiHandler.ServeHTTP(recBoot, reqBoot)
	if recBoot.Code != http.StatusSeeOther || recBoot.Header().Get("Location") != "/" {
		t.Fatalf("token bootstrap: code=%d location=%q", recBoot.Code, recBoot.Header().Get("Location"))
	}
	var sessionCookie *http.Cookie
	for _, c := range recBoot.Result().Cookies() {
		if c.Name == uiSessionCookieName {
			sessionCookie = c
		}
	}
	if sessionCookie == nil || !sessionCookie.HttpOnly || sessionCookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("expected HttpOnly SameSite=Strict %s cookie, got %+v", uiSessionCookieName, sessionCookie)
	}

	// 5. Wrong Content-Type rejected even with valid session cookie.
	reqCT := httptest.NewRequest(http.MethodPost, "http://"+parsedUI.Host+"/v1/dump", bytes.NewReader(dumpBody))
	reqCT.AddCookie(sessionCookie)
	reqCT.Header.Set("Content-Type", "text/plain")
	recCT := httptest.NewRecorder()
	uiHandler.ServeHTTP(recCT, reqCT)
	if recCT.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("text/plain POST /v1/dump with cookie: got %d, want 415", recCT.Code)
	}

	// 6. Authenticated requests work and TCP /v1/status does not leak the token.
	reqHome := httptest.NewRequest(http.MethodGet, "http://"+parsedUI.Host+"/", nil)
	reqHome.AddCookie(sessionCookie)
	recHome := httptest.NewRecorder()
	uiHandler.ServeHTTP(recHome, reqHome)
	if recHome.Code != http.StatusOK {
		t.Fatalf("authenticated GET /: got %d, want 200", recHome.Code)
	}

	reqSt := httptest.NewRequest(http.MethodGet, "http://"+parsedUI.Host+"/v1/status", nil)
	reqSt.AddCookie(sessionCookie)
	recSt := httptest.NewRecorder()
	uiHandler.ServeHTTP(recSt, reqSt)
	if recSt.Code != http.StatusOK {
		t.Fatalf("authenticated GET /v1/status: got %d, want 200", recSt.Code)
	}
	if strings.Contains(recSt.Body.String(), token) {
		t.Fatal("TCP /v1/status must not expose session token in response body")
	}

	reqPin := httptest.NewRequest(http.MethodPost, "http://"+parsedUI.Host+"/v1/pins", bytes.NewReader([]byte(`{"path":"Secrets","recursive":true}`)))
	reqPin.AddCookie(sessionCookie)
	reqPin.Header.Set("Content-Type", "application/json")
	recPin := httptest.NewRecorder()
	uiHandler.ServeHTTP(recPin, reqPin)
	if recPin.Code != http.StatusOK {
		t.Fatalf("authenticated POST /v1/pins: got %d (%s), want 200", recPin.Code, recPin.Body.String())
	}

	// 6b. UI lifecycle routes must NOT be exposed on the TCP handler.
	for _, route := range []string{"/v1/ui/start", "/v1/ui/stop"} {
		reqUI := httptest.NewRequest(http.MethodPost, "http://"+parsedUI.Host+route, nil)
		reqUI.AddCookie(sessionCookie)
		reqUI.Header.Set("Content-Type", "application/json")
		recUI := httptest.NewRecorder()
		uiHandler.ServeHTTP(recUI, reqUI)
		if recUI.Code == http.StatusOK {
			t.Fatalf("TCP handler must not expose %s (got 200)", route)
		}
	}

	// 6c. StopUI closes the TCP port, and restarting rotates the session token.
	prevAddr := parsedUI.Host
	if err := client.StopUI(ctx); err != nil {
		t.Fatalf("StopUI: %v", err)
	}
	if conn, dialErr := net.DialTimeout("tcp", prevAddr, 100*time.Millisecond); dialErr == nil {
		_ = conn.Close()
		t.Fatalf("expected TCP listener %s to refuse connections after StopUI", prevAddr)
	}
	uiStartRes2, err := client.StartUI(ctx)
	if err != nil || uiStartRes2 == nil {
		t.Fatalf("second StartUI failed: res=%+v err=%v", uiStartRes2, err)
	}
	parsedUI2, err := url.Parse(uiStartRes2.URL)
	if err != nil {
		t.Fatalf("parse second WebUIURL %q: %v", uiStartRes2.URL, err)
	}
	token2 := parsedUI2.Query().Get("token")
	if token2 == "" || token2 == token {
		t.Fatalf("expected fresh rotated session token on restart, got old=%q new=%q", token, token2)
	}
	reqOldCookie := httptest.NewRequest(http.MethodGet, "http://"+parsedUI2.Host+"/v1/status", nil)
	reqOldCookie.AddCookie(sessionCookie)
	recOldCookie := httptest.NewRecorder()
	uiHandler.ServeHTTP(recOldCookie, reqOldCookie)
	if recOldCookie.Code != http.StatusUnauthorized {
		t.Fatalf("old session cookie accepted after StopUI/StartUI restart: got %d, want 401", recOldCookie.Code)
	}

	// 7. Regression check for H-7: no inline onclick string interpolation in Web UI conflict list.
	htmlBytes, err := os.ReadFile(filepath.Join("..", "webui", "static", "index.html"))
	if err != nil {
		t.Fatalf("read index.html: %v", err)
	}
	html := string(htmlBytes)
	if strings.Contains(html, `onclick="loadDir(${`) || strings.Contains(html, `onclick="resolveConflict(${`) || strings.Contains(html, `cList.innerHTML`) {
		t.Fatal("SECURITY VIOLATION (H-7): inline onclick string interpolation or cList.innerHTML found in index.html")
	}

	// Server shutdown is handled by defer above.
}

func TestControlHardensSocketDirAndRejectsSymlinkOrNonSocket(t *testing.T) {
	tmp := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Loose 0755 socket directory must be tightened to 0700.
	looseDir := filepath.Join(tmp, "loose")
	if err := os.Mkdir(looseDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(looseDir, 0o755); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(looseDir, "odmntd.sock")
	srv := NewServer(Config{
		Version:    "test",
		SocketPath: sock,
	}, nil)
	done := make(chan error, 1)
	go func() {
		done <- srv.Run(ctx)
	}()
	client := ipc.NewClient(sock)
	var err error
	for range 50 {
		if _, err = client.Status(ctx); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("status on hardened socket failed: %v", err)
	}
	fi, err := os.Stat(looseDir)
	if err != nil {
		t.Fatal(err)
	}
	if perm := fi.Mode().Perm(); perm != 0o700 {
		t.Fatalf("expected socket dir tightened to 0700, got %04o", perm)
	}
	sfi, err := os.Stat(sock)
	if err != nil {
		t.Fatal(err)
	}
	if perm := sfi.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected socket mode 0600, got %04o", perm)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("clean shutdown failed: %v", err)
	}

	// 2. Symlink socket directory must be rejected.
	realDir := filepath.Join(tmp, "real")
	if err := os.Mkdir(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(tmp, "linkdir")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}
	if err := ensureSecureSocketDir(filepath.Join(linkDir, "odmntd.sock")); err == nil {
		t.Fatal("expected symlink socket dir to be rejected")
	}

	// 3. Pre-existing regular file at socket path must not be deleted.
	nonSock := filepath.Join(realDir, "not-a-socket")
	if err := os.WriteFile(nonSock, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ensureSecureSocketDir(nonSock); err == nil {
		t.Fatal("expected non-socket file at socket path to be rejected")
	}
	if got, err := os.ReadFile(nonSock); err != nil || string(got) != "keep" {
		t.Fatalf("expected non-socket file preserved, got %q err=%v", got, err)
	}
}

func TestControlStatusAndEntriesExposeActiveDownloads(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tmp := t.TempDir()
	sock := filepath.Join(tmp, "odmntd.sock")
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	remote := mockremote.New("od", true)
	payload := bytes.Repeat([]byte("abcdefghij"), 100) // 1000 bytes
	remote.SeedFile("Docs/archive.bin", payload, time.Now().UTC().Truncate(time.Second))

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:         "od",
		Store:        store,
		Cache:        cache,
		Upstream:     remote,
		Online:       true,
		Bootstrapped: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	srv := NewServer(Config{
		Version:    "test",
		Remote:     "od:",
		MountPoint: filepath.Join(tmp, "mnt"),
		CacheDir:   filepath.Join(tmp, "cache"),
		SocketPath: sock,
		PinFS:      pfs,
	}, nil)
	go func() { _ = srv.Run(ctx) }()

	client := ipc.NewClient(sock)
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, err := client.Status(ctx); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("control server did not start in time")
		}
		time.Sleep(15 * time.Millisecond)
	}

	entry, err := store.GetByPath(ctx, "Docs/archive.bin")
	if err != nil {
		t.Fatal(err)
	}
	rc, err := pfs.FetchRemoteStream(ctx, *entry)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 300)
	if _, err := rc.Read(buf); err != nil {
		t.Fatal(err)
	}

	st, err := client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.ActiveDownloads != 1 || len(st.Downloads) != 1 {
		t.Fatalf("expected 1 active download in status, got active=%d list=%+v", st.ActiveDownloads, st.Downloads)
	}
	if st.Downloads[0].Path != "Docs/archive.bin" || st.Downloads[0].DownloadedBytes <= 0 || st.Downloads[0].TotalBytes != 1000 {
		t.Fatalf("unexpected download entry in status: %+v", st.Downloads[0])
	}

	entries, err := client.ListEntries(ctx, "Docs")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Hydration != ipc.StateDownloading || entries[0].DownloadedBytes <= 0 {
		t.Fatalf("expected archive.bin downloading with bytes>0, got %+v", entries)
	}

	_ = rc.Close()
	st, err = client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.ActiveDownloads != 0 || len(st.Downloads) != 0 {
		t.Fatalf("expected 0 active downloads after close, got active=%d list=%+v", st.ActiveDownloads, st.Downloads)
	}

	// Ensure Web UI renders downloads safely without uBox.innerHTML.
	htmlBytes, err := os.ReadFile(filepath.Join("..", "webui", "static", "index.html"))
	if err != nil {
		t.Fatal(err)
	}
	html := string(htmlBytes)
	if strings.Contains(html, "uBox.innerHTML") {
		t.Fatal("expected Web UI transfer list to use DOM-safe rendering instead of uBox.innerHTML")
	}
	if !strings.Contains(html, "st.downloads") {
		t.Fatal("expected Web UI transfer list to render st.downloads")
	}
}

func TestStatusOverQuotaWarningUnpinnedOnly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tmp := t.TempDir()
	sock := filepath.Join(tmp, "odmntd.sock")
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 500)
	if err != nil {
		t.Fatal(err)
	}
	pfs, err := pinfs.New(ctx, pinfs.Config{Store: store, Cache: cache, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	now := time.Now().UTC()
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "p1", Path: "Pinned/big.bin", Name: "big.bin", Size: 1000, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "c1", Path: "Cloud/small.bin", Name: "small.bin", Size: 300, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "d1", Path: "Cloud/dirty.bin", Name: "dirty.bin", Size: 600, ModTime: now, SyncState: metadb.SyncDirtyContent},
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.PutStream(ctx, "p1", bytes.NewReader(bytes.Repeat([]byte("P"), 1000)), 1000, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.PutStream(ctx, "c1", bytes.NewReader(bytes.Repeat([]byte("C"), 300)), 300, ""); err != nil {
		t.Fatal(err)
	}

	srv := NewServer(Config{Version: "test", SocketPath: sock, UIAddr: "", PinFS: pfs}, nil)
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	defer func() { cancel(); <-done }()

	client := ipc.NewClient(sock)
	var st *ipc.StatusResponse
	for range 50 {
		if st, err = client.Status(ctx); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.CachePinnedBytes != 1000 || st.CacheUnpinnedBytes != 300 || st.CacheUsedBytes != 1300 {
		t.Fatalf("unexpected cache bytes: pinned=%d unpinned=%d used=%d", st.CachePinnedBytes, st.CacheUnpinnedBytes, st.CacheUsedBytes)
	}
	if st.OverQuotaWarning {
		t.Fatal("OverQuotaWarning must NOT fire when only pinned bytes exceed max-cache-size")
	}

	// Adding an unpinned dirty blob > 500 B triggers OverQuotaWarning.
	if _, err := cache.PutStream(ctx, "d1", bytes.NewReader(bytes.Repeat([]byte("D"), 600)), 600, ""); err != nil {
		t.Fatal(err)
	}
	st, err = client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !st.OverQuotaWarning || st.CacheUnpinnedProtectedBytes != 600 {
		t.Fatalf("expected OverQuotaWarning=true with protected=600, got warn=%v protected=%d", st.OverQuotaWarning, st.CacheUnpinnedProtectedBytes)
	}
}

func TestControlWebUIIdleAutoShutdownAndSSEKeepalive(t *testing.T) {
	tmp := t.TempDir()
	sock := filepath.Join(tmp, "odmntd.sock")
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od", true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pfs, err := pinfs.New(ctx, pinfs.Config{Store: store, Cache: cache, Upstream: remote, Online: true})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	// 1. Disabled UIAddr rejects StartUI cleanly.
	disabledSrv := NewServer(Config{
		Version:    "test",
		SocketPath: filepath.Join(tmp, "disabled.sock"),
		UIAddr:     "",
		PinFS:      pfs,
	}, nil)
	if _, err := disabledSrv.StartUI(); err == nil {
		t.Fatal("expected StartUI to fail when UIAddr is empty")
	}

	// 2. Active SSE keeps the UI alive past UIIdleTimeout; closing it triggers auto-shutdown.
	srv := NewServer(Config{
		Version:       "test",
		SocketPath:    sock,
		UIAddr:        "127.0.0.1:0",
		UIIdleTimeout: 120 * time.Millisecond,
		PinFS:         pfs,
	}, nil)
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	client := ipc.NewClient(sock)
	for range 50 {
		if _, err := client.Status(ctx); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	startRes, err := client.StartUI(ctx)
	if err != nil {
		t.Fatalf("StartUI: %v", err)
	}
	parsed, err := url.Parse(startRes.URL)
	if err != nil {
		t.Fatalf("parse URL: %v", err)
	}
	tok := parsed.Query().Get("token")

	sseCtx, sseCancel := context.WithCancel(ctx)
	sseReq, err := http.NewRequestWithContext(sseCtx, http.MethodGet, "http://"+parsed.Host+"/v1/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	sseReq.Header.Set("Authorization", "Bearer "+tok)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("SSE connect failed: %v", err)
	}
	if sseResp.StatusCode != http.StatusOK {
		_ = sseResp.Body.Close()
		t.Fatalf("SSE status=%d, want 200", sseResp.StatusCode)
	}

	// Wait longer than UIIdleTimeout while SSE is open: UI must stay running.
	time.Sleep(250 * time.Millisecond)
	if srv.WebUIURL() == "" {
		sseCancel()
		_ = sseResp.Body.Close()
		t.Fatal("Web UI shut down while an active SSE connection was open")
	}

	// Close SSE connection and wait for idle auto-shutdown.
	sseCancel()
	_ = sseResp.Body.Close()

	stopped := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.WebUIURL() == "" {
			stopped = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !stopped {
		t.Fatalf("expected Web UI to auto-shutdown after idle timeout, still running at %q", srv.WebUIURL())
	}

	// Restarting cleanly works after idle shutdown.
	restarted, err := client.StartUI(ctx)
	if err != nil || restarted == nil || restarted.URL == "" {
		t.Fatalf("expected StartUI restart after idle shutdown to succeed, got res=%+v err=%v", restarted, err)
	}
}

type fakeWebURLResolver struct {
	url string
}

func (f *fakeWebURLResolver) FetchWebURL(_ context.Context, _ string) (string, error) {
	return f.url, nil
}

func TestControlWebURLEndpoint(t *testing.T) {
	tmp := t.TempDir()
	sock := filepath.Join(tmp, "odmntd.sock")
	mountDir := filepath.Join(tmp, "OneDrive")
	if err := os.MkdirAll(mountDir, 0o755); err != nil {
		t.Fatal(err)
	}

	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	remote := mockremote.New("od", true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("Docs/Spec.docx", []byte("spec-bytes"), now)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pfs, err := pinfs.New(ctx, pinfs.Config{Store: store, Cache: cache, Upstream: remote, Online: true})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}
	const wantURL = "https://contoso-my.sharepoint.com/personal/user/Docs/Spec.docx?web=1"
	pfs.SetWebURLResolver(&fakeWebURLResolver{url: wantURL})

	if err := store.UpsertEntries(ctx, []metadb.Entry{{
		ItemID:    "local:only-1",
		Path:      "Local/Draft.docx",
		Name:      "Draft.docx",
		Size:      5,
		ModTime:   now,
		SyncState: metadb.SyncClean,
	}}); err != nil {
		t.Fatal(err)
	}

	srv := NewServer(Config{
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

	client := ipc.NewClient(sock)
	for range 50 {
		if _, err := client.Status(ctx); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 1. Relative path and absolute mountpoint path both succeed.
	res, err := client.WebURL(ctx, "Docs/Spec.docx")
	if err != nil || res.WebURL != wantURL || res.Path != "Docs/Spec.docx" {
		t.Fatalf("WebURL(relative) = %+v, %v", res, err)
	}
	res, err = client.WebURL(ctx, filepath.Join(mountDir, "Docs", "Spec.docx"))
	if err != nil || res.WebURL != wantURL {
		t.Fatalf("WebURL(abs inside mount) = %+v, %v", res, err)
	}

	// 2. Absolute path outside mountpoint -> 404.
	if _, err := client.WebURL(ctx, filepath.Join(tmp, "Other", "Spec.docx")); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("expected HTTP 404 for path outside mountpoint, got %v", err)
	}

	// 3. Local-only entry -> 409.
	if _, err := client.WebURL(ctx, "Local/Draft.docx"); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected HTTP 409 for local-only entry, got %v", err)
	}

	// 4. Offline -> 503.
	pfs.SetOnline(false)
	if _, err := client.WebURL(ctx, "Docs/Spec.docx"); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected HTTP 503 when offline, got %v", err)
	}
}

func TestControlDebugEndpointsUnixSocketOnly(t *testing.T) {
	tmp := t.TempDir()
	sock := filepath.Join(tmp, "odmntd.sock")
	mountDir := filepath.Join(tmp, "OneDrive")

	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	prof := profiler.New()
	defer prof.Close()
	prof.SetDBPoolStatsFunc(store.DBPoolStats)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Store:    store,
		Cache:    cache,
		Upstream: mockremote.New("od", false),
		Online:   false,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	srv := NewServer(Config{
		Version:    "test-prof",
		Remote:     "onedrive:",
		MountPoint: mountDir,
		CacheDir:   filepath.Join(tmp, "cache"),
		SocketPath: sock,
		UIAddr:     "127.0.0.1:0",
		PinFS:      pfs,
		Profiler:   prof,
	}, nil)

	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	client := ipc.NewClient(sock)
	for range 50 {
		if _, err := client.Status(ctx); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 1. Profiling lifecycle works over the Unix socket.
	if st, err := client.ProfileStatus(ctx); err != nil || st.Active {
		t.Fatalf("expected inactive profile status, got %+v err=%v", st, err)
	}
	started, err := client.ProfileStart(ctx, ipc.ProfileStartRequest{})
	if err != nil || !started.Active {
		t.Fatalf("ProfileStart failed: %+v err=%v", started, err)
	}
	if _, err := client.ProfileStart(ctx, ipc.ProfileStartRequest{}); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected 409 when session already active, got %v", err)
	}
	bundle, err := client.ProfileStop(ctx)
	if err != nil || len(bundle) == 0 {
		t.Fatalf("ProfileStop failed: len=%d err=%v", len(bundle), err)
	}
	if _, err := client.ProfileStop(ctx); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected 409 when no active session, got %v", err)
	}

	// 2. Live pprof heap endpoint works over the Unix socket.
	unixHTTP := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sock)
			},
		},
	}
	resp, err := unixHTTP.Get("http://unix/v1/debug/pprof/heap")
	if err != nil {
		t.Fatalf("unix GET /v1/debug/pprof/heap failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from unix /v1/debug/pprof/heap, got %d", resp.StatusCode)
	}

	// 3. Authenticated TCP localhost Web UI must NOT expose /v1/debug/*.
	uiRes, err := client.StartUI(ctx)
	if err != nil {
		t.Fatalf("StartUI: %v", err)
	}
	defer func() { _ = client.StopUI(ctx) }()

	u, err := url.Parse(uiRes.URL)
	if err != nil {
		t.Fatal(err)
	}
	tok := u.Query().Get("token")
	if tok == "" {
		t.Fatalf("expected session token in UI URL %q", uiRes.URL)
	}

	// 4. Profile bundle status.json must redact the live UI token and local paths (H-1).
	if _, err := client.ProfileStart(ctx, ipc.ProfileStartRequest{}); err != nil {
		t.Fatalf("ProfileStart (with UI active): %v", err)
	}
	bundleWithUI, err := client.ProfileStop(ctx)
	if err != nil {
		t.Fatalf("ProfileStop (with UI active): %v", err)
	}
	gzr, err := gzip.NewReader(bytes.NewReader(bundleWithUI))
	if err != nil {
		t.Fatalf("open profile bundle gzip: %v", err)
	}
	defer gzr.Close()
	tr := tar.NewReader(gzr)
	var statusJSON []byte
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read profile bundle tar: %v", err)
		}
		if hdr.Name == "status.json" {
			statusJSON, err = io.ReadAll(tr)
			if err != nil {
				t.Fatalf("read status.json: %v", err)
			}
			break
		}
	}
	if len(statusJSON) == 0 {
		t.Fatalf("expected status.json in profile bundle")
	}
	rawStatus := string(statusJSON)
	if strings.Contains(rawStatus, tok) || strings.Contains(rawStatus, "token=") {
		t.Fatalf("status.json leaked Web UI token: %s", rawStatus)
	}
	if strings.Contains(rawStatus, mountDir) || strings.Contains(rawStatus, filepath.Join(tmp, "cache")) {
		t.Fatalf("status.json leaked local mount/cache paths: %s", rawStatus)
	}
	var parsedStatus ipc.StatusResponse
	if err := json.Unmarshal(statusJSON, &parsedStatus); err != nil {
		t.Fatalf("unmarshal sanitized status.json: %v", err)
	}
	if parsedStatus.Version != "test-prof" || parsedStatus.MountPoint != "" || parsedStatus.CacheDir != "" || parsedStatus.WebUIURL != "" {
		t.Fatalf("unexpected sanitized status fields: %+v", parsedStatus)
	}
	for _, path := range []string{"/v1/debug/session/status", "/v1/debug/session/start", "/v1/debug/pprof/heap"} {
		method := http.MethodGet
		var body *bytes.Reader
		if strings.HasSuffix(path, "/start") {
			method = http.MethodPost
			body = bytes.NewReader([]byte("{}"))
		} else {
			body = bytes.NewReader(nil)
		}
		req := httptest.NewRequest(method, "http://"+u.Host+path, body)
		req.Header.Set("Authorization", "Bearer "+tok)
		if method == http.MethodPost {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		srv.UIHandler().ServeHTTP(rec, req)
		if rec.Code == http.StatusOK {
			t.Fatalf("TCP UIHandler unexpectedly exposed %s %s with HTTP 200", method, path)
		}
		if rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected 404/405 for TCP UIHandler %s %s, got %d", method, path, rec.Code)
		}
	}
}

func TestControlStatusPendingPinJobsWithoutListPinnedFiles(t *testing.T) {
	tmp := t.TempDir()
	sock := filepath.Join(tmp, "odmntd.sock")

	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawStore.Close()

	prof := profiler.New()
	defer prof.Close()
	store := metadb.WrapProfiled(rawStore, prof)

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}

	remote := mockremote.New("od", true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("Pinned/a.txt", []byte("alpha"), now)
	remote.SeedFile("Pinned/b.txt", []byte("beta"), now)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Store:    store,
		Cache:    cache,
		Upstream: remote,
		Online:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.SetPin(ctx, "Pinned", true); err != nil {
		t.Fatal(err)
	}

	srv := NewServer(Config{
		Version:    "test-fast-status",
		Remote:     "onedrive:",
		MountPoint: filepath.Join(tmp, "mnt"),
		CacheDir:   filepath.Join(tmp, "cache"),
		SocketPath: sock,
		PinFS:      pfs,
		Profiler:   prof,
	}, nil)
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()

	client := ipc.NewClient(sock)
	for range 50 {
		if _, err := client.Status(ctx); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Before hydration: PendingPinJobs == 2, with 0 ListPinnedFiles and 0 GetBlob calls.
	if _, err := prof.StartSession(ipc.ProfileStartRequest{}); err != nil {
		t.Fatal(err)
	}
	stBefore, err := client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, rep, err := prof.StopSession(nil)
	if err != nil {
		t.Fatal(err)
	}
	if stBefore.PendingPinJobs != 2 {
		t.Fatalf("expected PendingPinJobs=2 before hydration, got %d", stBefore.PendingPinJobs)
	}
	for _, op := range rep.DBOps {
		if op.Op == "ListPinnedFiles" || op.Op == "GetBlob" {
			t.Fatalf("GET /v1/status must not call %s, got %+v", op.Op, op)
		}
	}

	// After hydration: PendingPinJobs == 0.
	if _, err := pfs.HydratePinned(ctx); err != nil {
		t.Fatal(err)
	}
	stAfter, err := client.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stAfter.PendingPinJobs != 0 {
		t.Fatalf("expected PendingPinJobs=0 after hydration, got %d", stAfter.PendingPinJobs)
	}
}

type blockingCacheStatsStore struct {
	metadb.Store
	profEnabledAtCall atomic.Bool
	prof              *profiler.Profiler
}

func (b *blockingCacheStatsStore) GetCacheStats(ctx context.Context) (metadb.CacheStats, error) {
	if b.prof != nil {
		b.profEnabledAtCall.Store(b.prof.Enabled())
	}
	<-ctx.Done()
	return metadb.CacheStats{}, ctx.Err()
}

func TestHandleProfileStopReturnsPromptlyWhenGetCacheStatsBlocks(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawStore.Close()
	prof := profiler.New()
	blockedStore := &blockingCacheStatsStore{Store: rawStore, prof: prof}

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), rawStore, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Store:        blockedStore,
		Cache:        cache,
		Bootstrapped: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	if _, err := prof.StartSession(ipc.ProfileStartRequest{MaxDurationSec: 60}); err != nil {
		t.Fatal(err)
	}

	srv := NewServer(Config{
		Version:  "test",
		PinFS:    pfs,
		Profiler: prof,
	}, nil)
	srv.profileStopStatusTimeout = 50 * time.Millisecond

	req := httptest.NewRequest(http.MethodPost, "/v1/debug/session/stop", nil)
	rec := httptest.NewRecorder()
	start := time.Now()
	srv.UnixHandler().ServeHTTP(rec, req)
	elapsed := time.Since(start)
	srv.bgWG.Wait()

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK from profile stop despite blocked GetCacheStats, got %d: %s", rec.Code, rec.Body.String())
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("expected prompt profile stop (<500ms) despite blocked GetCacheStats, took %v", elapsed)
	}
	if blockedStore.profEnabledAtCall.Load() {
		t.Fatal("expected profiler to be stopped BEFORE buildStatus called GetCacheStats")
	}
	gz, err := gzip.NewReader(bytes.NewReader(rec.Body.Bytes()))
	if err != nil {
		t.Fatalf("expected valid gzip bundle, got error: %v", err)
	}
	_ = gz.Close()
}

type countingCacheStatsStore struct {
	metadb.Store
	statsCalls atomic.Int64
}

func (c *countingCacheStatsStore) GetCacheStats(ctx context.Context) (metadb.CacheStats, error) {
	c.statsCalls.Add(1)
	return c.Store.GetCacheStats(ctx)
}

func TestBuildSSEStatusJSONCachesWithinTTL(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rawStore, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawStore.Close()
	cs := &countingCacheStatsStore{Store: rawStore}

	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), rawStore, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	pfs, err := pinfs.New(ctx, pinfs.Config{Store: cs, Cache: cache, Bootstrapped: true})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()
	srv := NewServer(Config{Version: "test", PinFS: pfs}, nil)

	cs.statsCalls.Store(0)
	b1, err := srv.buildSSEStatusJSON(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := srv.buildSSEStatusJSON(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b1, b2) {
		t.Fatalf("expected cached SSE status JSON to match: %s vs %s", b1, b2)
	}
	if got := cs.statsCalls.Load(); got != 1 {
		t.Fatalf("expected 1 GetCacheStats call for two rapid SSE snapshots, got %d", got)
	}
}

func TestHandlePruneRemoteValidationAndDryRun(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	pfs, err := pinfs.New(ctx, pinfs.Config{Store: store, Cache: cache, Bootstrapped: true, Online: false})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()
	srv := NewServer(Config{Version: "test", PinFS: pfs}, nil)

	// Dry-run succeeds offline.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/remote/prune-suppressed", bytes.NewReader([]byte(`{"apply":false}`)))
	srv.UnixHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for offline dry-run, got %d: %s", rec.Code, rec.Body.String())
	}

	// Apply offline returns 503.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/remote/prune-suppressed", bytes.NewReader([]byte(`{"apply":true}`)))
	srv.UnixHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for offline apply, got %d: %s", rec.Code, rec.Body.String())
	}

	// Invalid filter returns 400.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/remote/prune-suppressed", bytes.NewReader([]byte(`{"only":"bogus"}`)))
	srv.UnixHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid filter, got %d: %s", rec.Code, rec.Body.String())
	}

	// Streaming NDJSON dry-run returns application/x-ndjson with final summary.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/remote/prune-suppressed", bytes.NewReader([]byte(`{"apply":false}`)))
	req.Header.Set("Accept", "application/x-ndjson")
	srv.UnixHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for streaming dry-run, got %d: %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/x-ndjson" {
		t.Fatalf("expected Content-Type application/x-ndjson, got %q", ct)
	}
	var ev ipc.PruneRemoteEvent
	if err := json.NewDecoder(rec.Body).Decode(&ev); err != nil {
		t.Fatalf("decode NDJSON summary: %v", err)
	}
	if ev.Summary == nil || ev.Summary.Applied {
		t.Fatalf("expected non-nil dry-run Summary event, got %+v", ev)
	}
}

func TestHandleListEntriesLocalOnlyAndSuppressedReason(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store, err := metadb.OpenSQLite(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cache, err := blobcache.NewManager(filepath.Join(tmp, "cache"), store, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	pfs, err := pinfs.New(ctx, pinfs.Config{
		Store:          store,
		Cache:          cache,
		Bootstrapped:   true,
		Online:         false,
		DefaultUID:     1000,
		DefaultGID:     1000,
		HasExplicitIDs: true,
		SyncRootFiles:  false,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pfs.Shutdown()

	now := time.Now().UTC().Truncate(time.Second)
	if _, err := cache.PutStream(ctx, "f-ign", bytes.NewReader([]byte("*.pyc\n")), 6, ""); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertEntries(ctx, []metadb.Entry{
		{ItemID: "f-ign", Path: ".odignore", Name: ".odignore", Size: 6, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-pyc", Path: "a.pyc", Name: "a.pyc", Size: 10, ModTime: now, SyncState: metadb.SyncClean},
		{ItemID: "f-root", Path: "secret.txt", Name: "secret.txt", Size: 12, ModTime: now, SyncState: metadb.SyncClean, PermOwner: "root", PermUpdatedNs: now.UnixNano()},
		{ItemID: "f-normal", Path: "notes.txt", Name: "notes.txt", Size: 8, ModTime: now, SyncState: metadb.SyncClean},
	}); err != nil {
		t.Fatal(err)
	}
	if err := pfs.ReloadIgnoreCache(ctx); err != nil {
		t.Fatal(err)
	}

	srv := NewServer(Config{Version: "test", PinFS: pfs}, nil)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/entries?path=", nil)
	srv.UnixHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}
	var entries []ipc.EntryStatus
	if err := json.NewDecoder(rec.Body).Decode(&entries); err != nil {
		t.Fatal(err)
	}
	byName := make(map[string]ipc.EntryStatus, len(entries))
	for _, e := range entries {
		byName[e.Name] = e
	}
	if e := byName["a.pyc"]; !e.LocalOnly || e.SuppressedReason != "ignored" {
		t.Fatalf("expected a.pyc local_only=true reason=ignored, got %+v", e)
	}
	if e := byName["secret.txt"]; !e.LocalOnly || e.SuppressedReason != "root" {
		t.Fatalf("expected secret.txt local_only=true reason=root, got %+v", e)
	}
	if e := byName["notes.txt"]; e.LocalOnly || e.SuppressedReason != "" {
		t.Fatalf("expected notes.txt synced (local_only=false), got %+v", e)
	}
}
