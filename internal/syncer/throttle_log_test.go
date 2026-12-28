package syncer

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestClassifyRcloneThrottle(t *testing.T) {
	tests := []struct {
		name     string
		msg      string
		wantOK   bool
		wantSubs []string
		banSubs  []string
	}{
		{
			name:     "too many requests retry after",
			msg:      "Too many requests. Trying again in 12 seconds.",
			wantOK:   true,
			wantSubs: []string{"source=rclone", "retry_after=12s"},
		},
		{
			name:     "pacer increasing sleep",
			msg:      "Rate limited, increasing sleep to 2.5s",
			wantOK:   true,
			wantSubs: []string{"source=rclone_pacer", "sleep=2.5s"},
		},
		{
			name:     "invalid retry after header",
			msg:      `Failed to parse Retry-After: "invalid": strconv.Atoi: parsing "invalid"`,
			wantOK:   true,
			wantSubs: []string{"source=rclone", "reason=invalid_retry_after"},
		},
		{
			name:     "low level retry 429 hides path",
			msg:      "low level retry 2/10 (error HTTP error 429 (429 Too Many Requests) on /secret/file.docx)",
			wantOK:   true,
			wantSubs: []string{"source=rclone_pacer", "reason=http_429", "retry=2/10"},
			banSubs:  []string{"/secret/file.docx"},
		},
		{
			name:     "low level retry 503",
			msg:      "low level retry 1/10 (error 503 Service Unavailable)",
			wantOK:   true,
			wantSubs: []string{"source=rclone_pacer", "reason=http_503", "retry=1/10"},
		},
		{
			name:     "low level retry activityLimitReached",
			msg:      "low level retry 3/10 (error activityLimitReached: The request has been throttled)",
			wantOK:   true,
			wantSubs: []string{"source=rclone_pacer", "reason=activityLimitReached", "retry=3/10"},
		},
		{
			name:   "non-throttle low level retry ignored",
			msg:    "low level retry 1/10 (error unexpected EOF)",
			wantOK: false,
		},
		{
			name:   "unrelated debug message ignored",
			msg:    "Using a SharePoint token for contoso.sharepoint.com",
			wantOK: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs, ok := classifyRcloneThrottle(tc.msg)
			if ok != tc.wantOK {
				t.Fatalf("classifyRcloneThrottle(%q) ok=%v, want %v (attrs=%v)", tc.msg, ok, tc.wantOK, attrs)
			}
			if !ok {
				return
			}
			var buf strings.Builder
			for i, a := range attrs {
				if i > 0 {
					buf.WriteByte(' ')
				}
				buf.WriteString(a.Key)
				buf.WriteByte('=')
				buf.WriteString(a.Value.String())
			}
			got := buf.String()
			for _, sub := range tc.wantSubs {
				if !strings.Contains(got, sub) {
					t.Errorf("got %q, expected to contain %q", got, sub)
				}
			}
			for _, ban := range tc.banSubs {
				if strings.Contains(got, ban) {
					t.Errorf("got %q, must not leak %q", got, ban)
				}
			}
		})
	}
}

func TestRcloneThrottleHandlerPromotesOnlyThrottlesToInfo(t *testing.T) {
	var buf bytes.Buffer
	base := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	h := &rcloneThrottleHandler{logger: base}

	var rec slog.Record
	rec = slog.NewRecord(rec.Time, slog.LevelDebug, "normal rclone debug noise", 0)
	if err := h.Handle(context.Background(), rec); err != nil {
		t.Fatalf("Handle debug noise: %v", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("expected non-throttle debug log suppressed at INFO, got %q", buf.String())
	}

	rec = slog.NewRecord(rec.Time, slog.LevelDebug, "Too many requests. Trying again in 7 seconds.", 0)
	if err := h.Handle(context.Background(), rec); err != nil {
		t.Fatalf("Handle throttle: %v", err)
	}
	out := buf.String()
	for _, want := range []string{"level=INFO", `msg="onedrive throttled"`, "source=rclone", "retry_after=7s"} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected %q in log output, got %q", want, out)
		}
	}
}

func TestGraphDelta429LogsAtInfo(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"value":[],"@odata.deltaLink":"https://graph.microsoft.com/next"}`))
	}))
	defer srv.Close()

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	client := &HTTPGraphDeltaClient{
		HTTPClient:   srv.Client(),
		GraphBaseURL: srv.URL,
		DriveID:      "drive-test-1",
		Logger:       logger,
	}

	if _, err := client.FetchPage(context.Background(), ""); err != nil {
		t.Fatalf("FetchPage failed: %v", err)
	}
	out := buf.String()
	for _, want := range []string{"level=INFO", `msg="onedrive throttled"`, "source=graph", "op=delta", "status=429", "attempt=1", "exhausted=false"} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected %q in log output, got %q", want, out)
		}
	}
}
