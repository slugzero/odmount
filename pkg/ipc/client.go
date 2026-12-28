package ipc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

// DefaultSocketPath returns the XDG-compliant Unix socket path for odmntd.
func DefaultSocketPath() string {
	if runtimeDir := os.Getenv("XDG_RUNTIME_DIR"); runtimeDir != "" {
		return filepath.Join(runtimeDir, "odmnt", "odmntd.sock")
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("odmnt-%d", os.Getuid()), "odmntd.sock")
}

// Client talks to odmntd over a local Unix Domain Socket.
type Client struct {
	socketPath string
	httpClient *http.Client
}

// NewClient constructs a Unix-socket IPC client.
func NewClient(socketPath string) *Client {
	if socketPath == "" {
		socketPath = DefaultSocketPath()
	}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socketPath)
		},
	}
	return &Client{
		socketPath: socketPath,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   5 * time.Minute,
		},
	}
}

// Status queries GET /v1/status from odmntd.
func (c *Client) Status(ctx context.Context) (*StatusResponse, error) {
	var out StatusResponse
	if err := c.doJSON(ctx, http.MethodGet, "/v1/status", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListEntries queries GET /v1/entries?path=... from odmntd.
func (c *Client) ListEntries(ctx context.Context, relPath string) ([]EntryStatus, error) {
	var out []EntryStatus
	endpoint := "/v1/entries?path=" + url.QueryEscape(relPath)
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// Pin marks a file or directory as pinned and triggers hydration.
func (c *Client) Pin(ctx context.Context, relPath string, recursive bool) error {
	return c.doJSON(ctx, http.MethodPost, "/v1/pins", PathRequest{Path: relPath, Recursive: recursive}, nil)
}

// Unpin removes a pin rule from a file or directory.
func (c *Client) Unpin(ctx context.Context, relPath string, recursive bool) error {
	return c.doJSON(ctx, http.MethodDelete, "/v1/pins", PathRequest{Path: relPath, Recursive: recursive}, nil)
}

// Evict immediately removes local cached blobs for unpinned paths.
func (c *Client) Evict(ctx context.Context, relPath string, recursive bool) (*EvictResponse, error) {
	var out EvictResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/cache/evict", PathRequest{Path: relPath, Recursive: recursive}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Dump exports the tree into a plain local directory.
func (c *Client) Dump(ctx context.Context, req DumpRequest) (*DumpResponse, error) {
	var out DumpResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/dump", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Sync triggers an immediate delta synchronization and pin hydration pass.
func (c *Client) Sync(ctx context.Context) error {
	return c.doJSON(ctx, http.MethodPost, "/v1/sync", nil, nil)
}

// ListConflicts queries GET /v1/conflicts for active sync conflicts.
func (c *Client) ListConflicts(ctx context.Context) ([]ConflictInfo, error) {
	var out []ConflictInfo
	if err := c.doJSON(ctx, http.MethodGet, "/v1/conflicts", nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// ResolveConflict dismisses a tracked sync conflict by ID or conflict file path.
func (c *Client) ResolveConflict(ctx context.Context, idOrPath string) error {
	return c.doJSON(ctx, http.MethodDelete, "/v1/conflicts", ResolveConflictRequest{ID: idOrPath}, nil)
}

// StartUI starts the embedded localhost Web UI listener on demand and returns its tokenized URL.
func (c *Client) StartUI(ctx context.Context) (*UIStartResponse, error) {
	var out UIStartResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/ui/start", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// StopUI stops the embedded localhost Web UI listener if running.
func (c *Client) StopUI(ctx context.Context) error {
	return c.doJSON(ctx, http.MethodPost, "/v1/ui/stop", nil, nil)
}

// PruneRemote previews or deletes remote copies of upload-suppressed (root-owned or .odignore) entries.
func (c *Client) PruneRemote(ctx context.Context, req PruneRemoteRequest) (*PruneRemoteResponse, error) {
	var out PruneRemoteResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/remote/prune-suppressed", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// PruneRemoteStream runs POST /v1/remote/prune-suppressed with NDJSON progress streaming
// and no client HTTP timeout (cancel via ctx).
func (c *Client) PruneRemoteStream(ctx context.Context, req PruneRemoteRequest, onEvent func(PruneRemoteEvent)) (*PruneRemoteResponse, error) {
	buf, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://unix/v1/remote/prune-suppressed", bytes.NewReader(buf))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/x-ndjson")

	streamClient := *c.httpClient
	streamClient.Timeout = 0
	resp, err := streamClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("connect to odmntd socket (%s): %w", c.socketPath, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("odmntd returned HTTP %d: %s", resp.StatusCode, bytes.TrimSpace(msg))
	}

	dec := json.NewDecoder(resp.Body)
	var summary *PruneRemoteResponse
	for {
		var ev PruneRemoteEvent
		if err := dec.Decode(&ev); err != nil {
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("decode prune stream event: %w", err)
		}
		if ev.Error != "" {
			return summary, fmt.Errorf("odmntd prune error: %s", ev.Error)
		}
		if onEvent != nil && ev.Item != nil {
			onEvent(ev)
		}
		if ev.Summary != nil {
			summary = ev.Summary
		}
	}
	if summary == nil {
		return nil, fmt.Errorf("odmntd prune stream ended without summary")
	}
	return summary, nil
}

// WebURL resolves the Microsoft 365 / OneDrive browser URL for a synced path.
func (c *Client) WebURL(ctx context.Context, path string) (*WebURLResponse, error) {
	var out WebURLResponse
	endpoint := "/v1/weburl?path=" + url.QueryEscape(path)
	if err := c.doJSON(ctx, http.MethodGet, endpoint, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ProfileStart starts an on-demand profiling session over the Unix socket.
func (c *Client) ProfileStart(ctx context.Context, req ProfileStartRequest) (*ProfileSessionStatus, error) {
	var out ProfileSessionStatus
	if err := c.doJSON(ctx, http.MethodPost, "/v1/debug/session/start", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ProfileStatus queries the current profiling session status over the Unix socket.
func (c *Client) ProfileStatus(ctx context.Context) (*ProfileSessionStatus, error) {
	var out ProfileSessionStatus
	if err := c.doJSON(ctx, http.MethodGet, "/v1/debug/session/status", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ProfileStop stops the active profiling session and returns the raw .tar.gz bundle.
func (c *Client) ProfileStop(ctx context.Context) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://unix/v1/debug/session/stop", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("connect to odmntd socket (%s): %w", c.socketPath, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("odmntd returned HTTP %d: %s", resp.StatusCode, bytes.TrimSpace(msg))
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read profile bundle: %w", err)
	}
	return data, nil
}

func (c *Client) doJSON(ctx context.Context, method, path string, reqBody any, respBody any) error {
	var bodyReader io.Reader
	if reqBody != nil {
		buf, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("marshal request: %w", err)
		}
		bodyReader = bytes.NewReader(buf)
	}

	req, err := http.NewRequestWithContext(ctx, method, "http://unix"+path, bodyReader)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("connect to odmntd socket (%s): %w", c.socketPath, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("odmntd returned HTTP %d: %s", resp.StatusCode, bytes.TrimSpace(msg))
	}
	if respBody != nil {
		if err := json.NewDecoder(resp.Body).Decode(respBody); err != nil {
			return fmt.Errorf("decode response: %w", err)
		}
	}
	return nil
}
