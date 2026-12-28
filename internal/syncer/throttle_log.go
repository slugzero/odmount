package syncer

import (
	"context"
	"log/slog"
	"strings"
	"sync"

	"github.com/rclone/rclone/fs"
)

var (
	rcloneThrottleMu     sync.Mutex
	rcloneThrottleOrigLv fs.LogLevel
	rcloneThrottleActive bool
)

// InstallRcloneThrottleLogger redirects Rclone's internal logger through a filtering
// handler that promotes OneDrive throttle and pacer rate-limit events to INFO on logger
// while keeping non-throttle Rclone debug output gated by logger's level.
func InstallRcloneThrottleLogger(logger *slog.Logger) {
	if logger == nil {
		return
	}
	rcloneThrottleMu.Lock()
	defer rcloneThrottleMu.Unlock()

	ci := fs.GetConfig(context.Background())
	if !rcloneThrottleActive {
		rcloneThrottleOrigLv = ci.LogLevel
		rcloneThrottleActive = true
	}
	// Rclone checks ci.LogLevel >= fs.LogLevelDebug before invoking the slog handler.
	ci.LogLevel = fs.LogLevelDebug
	fs.SetLogger(&rcloneThrottleHandler{logger: logger})
}

type rcloneThrottleHandler struct {
	logger *slog.Logger
	attrs  []slog.Attr
	groups []string
}

func (h *rcloneThrottleHandler) Enabled(_ context.Context, _ slog.Level) bool {
	return true
}

func (h *rcloneThrottleHandler) Handle(ctx context.Context, r slog.Record) error {
	if attrs, ok := classifyRcloneThrottle(r.Message); ok {
		if !h.logger.Enabled(ctx, slog.LevelInfo) {
			return nil
		}
		all := make([]any, 0, len(attrs)*2)
		for _, a := range attrs {
			all = append(all, a.Key, a.Value.Any())
		}
		h.logger.Info("onedrive throttled", all...)
		return nil
	}
	if !h.logger.Enabled(ctx, r.Level) {
		return nil
	}
	return h.logger.Handler().Handle(ctx, r)
}

func (h *rcloneThrottleHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	merged := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	merged = append(merged, h.attrs...)
	merged = append(merged, attrs...)
	return &rcloneThrottleHandler{
		logger: h.logger,
		attrs:  merged,
		groups: h.groups,
	}
}

func (h *rcloneThrottleHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	groups := make([]string, 0, len(h.groups)+1)
	groups = append(groups, h.groups...)
	groups = append(groups, name)
	return &rcloneThrottleHandler{
		logger: h.logger,
		attrs:  h.attrs,
		groups: groups,
	}
}

// classifyRcloneThrottle matches Rclone onedrive/pacer debug messages emitted on
// HTTP 429/503 or rate limiting and returns sanitized INFO attributes with no file paths.
func classifyRcloneThrottle(msg string) ([]slog.Attr, bool) {
	const tooManyPrefix = "Too many requests. Trying again in "
	if idx := strings.Index(msg, tooManyPrefix); idx >= 0 {
		rest := msg[idx+len(tooManyPrefix):]
		if secs, _, ok := strings.Cut(rest, " "); ok && secs != "" {
			return []slog.Attr{
				slog.String("source", "rclone"),
				slog.String("retry_after", secs+"s"),
			}, true
		}
		return []slog.Attr{slog.String("source", "rclone")}, true
	}

	const rateLimitPrefix = "Rate limited, increasing sleep to "
	if idx := strings.Index(msg, rateLimitPrefix); idx >= 0 {
		sleep := strings.TrimSpace(msg[idx+len(rateLimitPrefix):])
		attrs := []slog.Attr{slog.String("source", "rclone_pacer")}
		if sleep != "" {
			attrs = append(attrs, slog.String("sleep", sleep))
		}
		return attrs, true
	}

	if strings.Contains(msg, "Failed to parse Retry-After:") {
		return []slog.Attr{
			slog.String("source", "rclone"),
			slog.String("reason", "invalid_retry_after"),
		}, true
	}

	const lowLevelPrefix = "low level retry "
	if idx := strings.Index(msg, lowLevelPrefix); idx >= 0 {
		rest := msg[idx+len(lowLevelPrefix):]
		lower := strings.ToLower(rest)
		reason := ""
		switch {
		case strings.Contains(lower, "429") || strings.Contains(lower, "too many requests"):
			reason = "http_429"
		case strings.Contains(lower, "503") || strings.Contains(lower, "service unavailable"):
			reason = "http_503"
		case strings.Contains(lower, "activitylimitreached"):
			reason = "activityLimitReached"
		case strings.Contains(lower, "throttl"):
			reason = "throttled"
		case strings.Contains(lower, "retry after"):
			reason = "retry_after"
		default:
			return nil, false
		}
		attrs := []slog.Attr{
			slog.String("source", "rclone_pacer"),
			slog.String("reason", reason),
		}
		if retry, _, ok := strings.Cut(rest, " "); ok && strings.Contains(retry, "/") {
			attrs = append(attrs, slog.String("retry", retry))
		}
		return attrs, true
	}

	return nil, false
}
