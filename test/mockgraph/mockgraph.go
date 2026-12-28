// Package mockgraph provides an httptest.Server emulating Microsoft Graph
// OneDrive /delta pagination, subtree deletions, 410 Gone token expiry, and
// 429 Retry-After throttling for syncer contract tests.
package mockgraph

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rclone/rclone/backend/onedrive/api"
	"github.com/rclone/rclone/backend/onedrive/quickxorhash"
)

// Server simulates a Microsoft Graph /v1.0/drives/{driveID}/root/delta endpoint.
type Server struct {
	HTTPServer *httptest.Server
	DriveID    string
	PageSize   int

	mu            sync.Mutex
	epoch         int
	events        []api.Item // append-only change log for current epoch
	liveItems     map[string]api.Item
	order         []string
	throttleCount atomic.Int32
}

// NewServer starts a simulated Microsoft Graph server with a root folder ("root-id").
func NewServer(driveID string, pageSize int) *Server {
	if driveID == "" {
		driveID = "drive-test-1"
	}
	if pageSize <= 0 {
		pageSize = 2
	}
	s := &Server{
		DriveID:   driveID,
		PageSize:  pageSize,
		epoch:     1,
		liveItems: make(map[string]api.Item),
	}

	rootItem := api.Item{
		ID:              "root-id",
		Name:            "root",
		Folder:          &api.FolderFacet{ChildCount: 0},
		ParentReference: &api.ItemReference{DriveID: driveID},
	}
	s.putItemLocked(rootItem)

	mux := http.NewServeMux()
	mux.HandleFunc("/v1.0/drives/"+driveID+"/root/delta", s.handleDelta)
	s.HTTPServer = httptest.NewServer(mux)
	return s
}

// Close shuts down the underlying httptest.Server.
func (s *Server) Close() {
	s.HTTPServer.Close()
}

// BaseURL returns the root URL of the mock Graph server (e.g. "http://127.0.0.1:12345").
func (s *Server) BaseURL() string {
	return s.HTTPServer.URL
}

// InjectThrottle429 forces the next n delta requests to return HTTP 429 with Retry-After: 0 (or 1s).
func (s *Server) InjectThrottle429(count int32) {
	s.throttleCount.Store(count)
}

// ExpireTokens increments the token epoch so any previously issued deltaLink returns 410 Gone.
func (s *Server) ExpireTokens() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.epoch++
	s.events = nil
}

// UpsertFolder adds or renames/moves a folder in the simulated drive.
func (s *Server) UpsertFolder(id, parentID, name string, modTime time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if modTime.IsZero() {
		modTime = time.Now().UTC().Truncate(time.Second)
	}
	item := api.Item{
		ID:                   id,
		Name:                 name,
		LastModifiedDateTime: api.Timestamp(modTime),
		Folder:               &api.FolderFacet{},
		ParentReference: &api.ItemReference{
			DriveID: s.DriveID,
			ID:      parentID,
		},
	}
	s.putItemLocked(item)
}

// UpsertFile adds or updates a file (computing its base64 QuickXorHash like real Microsoft Graph).
func (s *Server) UpsertFile(id, parentID, name string, content []byte, modTime time.Time) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if modTime.IsZero() {
		modTime = time.Now().UTC().Truncate(time.Second)
	}
	h := quickxorhash.New()
	_, _ = h.Write(content)
	b64Hash := base64.StdEncoding.EncodeToString(h.Sum(nil))

	item := api.Item{
		ID:                   id,
		Name:                 name,
		Size:                 int64(len(content)),
		LastModifiedDateTime: api.Timestamp(modTime),
		File: &api.FileFacet{
			MimeType: "application/octet-stream",
			Hashes:   api.HashesType{QuickXorHash: b64Hash},
		},
		ParentReference: &api.ItemReference{
			DriveID: s.DriveID,
			ID:      parentID,
		},
	}
	s.putItemLocked(item)
	return b64Hash
}

// DeleteItem marks an item as deleted in the delta feed (just like Graph: ID + DeletedFacet).
func (s *Server) DeleteItem(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.liveItems, id)
	s.events = append(s.events, api.Item{
		ID:      id,
		Deleted: &api.DeletedFacet{},
	})
}

// UpsertOneNotePackage adds a OneNote notebook package (just like Graph: PackageFacet + FolderFacet).
func (s *Server) UpsertOneNotePackage(id, parentID, name string, modTime time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if modTime.IsZero() {
		modTime = time.Now().UTC().Truncate(time.Second)
	}
	item := api.Item{
		ID:                   id,
		Name:                 name,
		LastModifiedDateTime: api.Timestamp(modTime),
		Folder:               &api.FolderFacet{},
		Package:              &api.PackageFacet{Type: api.PackageTypeOneNote},
		ParentReference: &api.ItemReference{
			DriveID: s.DriveID,
			ID:      parentID,
		},
	}
	s.putItemLocked(item)
}

func (s *Server) putItemLocked(item api.Item) {
	if _, exists := s.liveItems[item.ID]; !exists {
		s.order = append(s.order, item.ID)
	}
	s.liveItems[item.ID] = item
	s.events = append(s.events, item)
}

func (s *Server) handleDelta(w http.ResponseWriter, r *http.Request) {
	for {
		rem := s.throttleCount.Load()
		if rem <= 0 {
			break
		}
		if s.throttleCount.CompareAndSwap(rem, rem-1) {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"code":"activityLimitReached","message":"throttled"}}`))
			return
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	q := r.URL.Query()
	tokEpochStr := q.Get("epoch")
	cursorStr := q.Get("cursor")
	mode := q.Get("mode") // "init" or "inc"

	var items []api.Item
	var startIdx int
	if tokEpochStr == "" {
		// Initial full delta sync: stream all currently live items in creation order
		mode = "init"
		for _, id := range s.order {
			if it, ok := s.liveItems[id]; ok {
				items = append(items, it)
			}
		}
		if cursorStr != "" {
			startIdx, _ = strconv.Atoi(cursorStr)
		}
	} else {
		tokEpoch, err := strconv.Atoi(tokEpochStr)
		if err != nil || tokEpoch != s.epoch {
			w.WriteHeader(http.StatusGone)
			_, _ = w.Write([]byte(`{"error":{"code":"resyncRequired","message":"delta token expired"}}`))
			return
		}
		if mode == "init" {
			for _, id := range s.order {
				if it, ok := s.liveItems[id]; ok {
					items = append(items, it)
				}
			}
		} else {
			items = s.events
		}
		startIdx, _ = strconv.Atoi(cursorStr)
	}

	if startIdx < 0 {
		startIdx = 0
	}
	if startIdx > len(items) {
		startIdx = len(items)
	}
	endIdx := startIdx + s.PageSize
	if endIdx > len(items) {
		endIdx = len(items)
	}

	page := items[startIdx:endIdx]
	base := fmt.Sprintf("%s/v1.0/drives/%s/root/delta", s.HTTPServer.URL, s.DriveID)
	var resp api.DeltaResponse
	resp.Value = page
	if endIdx < len(items) {
		resp.NextLink = fmt.Sprintf("%s?epoch=%d&mode=%s&cursor=%d", base, s.epoch, mode, endIdx)
	} else {
		resp.DeltaLink = fmt.Sprintf("%s?epoch=%d&mode=inc&cursor=%d", base, s.epoch, len(s.events))
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}
