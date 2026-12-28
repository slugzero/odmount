package profiler

import (
	"fmt"
	"io"
	"path/filepath"
	"text/tabwriter"

	"github.com/SlugZero/odmount/pkg/ipc"
)

// FormatReport writes a human-readable summary of r to w.
// When outDir is non-empty, suggested go tool pprof/trace commands referencing outDir are printed.
func FormatReport(w io.Writer, r *ipc.ProfileReport, outDir string) {
	if r == nil {
		_, _ = fmt.Fprintln(w, "No profiling report available.")
		return
	}

	autoTag := ""
	if r.AutoStopped {
		autoTag = " [AUTO-STOPPED: max duration reached]"
	}
	fmt.Fprintf(w, "ODmount Profile Report (%.2fs%s)\n", r.ElapsedSec, autoTag)
	if !r.StartedAt.IsZero() && !r.StoppedAt.IsZero() {
		fmt.Fprintf(w, "  Window:     %s -> %s\n", r.StartedAt.UTC().Format("15:04:05"), r.StoppedAt.UTC().Format("15:04:05"))
	}

	rt := r.Runtime
	fmt.Fprintf(w, "\nGo Runtime\n")
	fmt.Fprintf(w, "  CPUs / GOMAXPROCS: %d / %d\n", rt.NumCPU, rt.GOMAXPROCS)
	fmt.Fprintf(w, "  Goroutines:        %d -> %d (delta %+d)\n", rt.GoroutinesStart, rt.GoroutinesEnd, rt.GoroutinesEnd-rt.GoroutinesStart)
	fmt.Fprintf(w, "  Allocated:         %s (%d mallocs, %d frees)\n", formatBytes(rt.TotalAllocBytes), rt.Mallocs, rt.Frees)
	fmt.Fprintf(w, "  Live Heap:         %s (%d objects)\n", formatBytes(rt.HeapAllocBytes), rt.HeapObjects)
	fmt.Fprintf(w, "  GC Cycles:         %d (total pause %.2fms, max pause %.2fms)\n", rt.NumGC, rt.GCPauseTotalMs, rt.GCPauseMaxMs)

	if r.DBPool != nil {
		fmt.Fprintf(w, "\nSQLite Connection Pools\n")
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintf(tw, "  POOL\tMAX\tOPEN\tIN_USE\tIDLE\tWAIT_DELTA\tWAIT_MS_DELTA\n")
		fmt.Fprintf(tw, "  read\t%d\t%d\t%d\t%d\t%d\t%.2f\n",
			r.DBPool.Read.MaxOpen, r.DBPool.Read.Open, r.DBPool.Read.InUse, r.DBPool.Read.Idle,
			r.DBPool.Read.WaitCountDelta, r.DBPool.Read.WaitDurationMsDelta)
		fmt.Fprintf(tw, "  write\t%d\t%d\t%d\t%d\t%d\t%.2f\n",
			r.DBPool.Write.MaxOpen, r.DBPool.Write.Open, r.DBPool.Write.InUse, r.DBPool.Write.Idle,
			r.DBPool.Write.WaitCountDelta, r.DBPool.Write.WaitDurationMsDelta)
		_ = tw.Flush()
	}

	if r.ReadCache != nil {
		rc := r.ReadCache
		total := rc.HitsDelta + rc.MissesDelta
		hitRate := 0.0
		if total > 0 {
			hitRate = float64(rc.HitsDelta) * 100 / float64(total)
		}
		fmt.Fprintf(w, "\nMetadata Read Cache\n")
		fmt.Fprintf(w, "  Hits / Misses:     %d / %d (%.1f%% hit rate)\n", rc.HitsDelta, rc.MissesDelta, hitRate)
		fmt.Fprintf(w, "  Invalidations:     %d\n", rc.InvalidationsDelta)
		fmt.Fprintf(w, "  Dir Warm Queries:  %d (coalesced: %d)\n", rc.DirWarmQueriesDelta, rc.DirWarmCoalescedDelta)
	}

	fmt.Fprintf(w, "\nFUSE Operations (sorted by total time)\n")
	if len(r.FUSEOps) == 0 {
		fmt.Fprintln(w, "  (none recorded)")
	} else {
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintf(tw, "  OP\tCOUNT\tENOENT\tERR\tTOTAL\tMEAN\tP50\tP95\tP99\tMAX\n")
		for _, op := range r.FUSEOps {
			fmt.Fprintf(tw, "  %s\t%d\t%d\t%d\t%s\t%s\t%s\t%s\t%s\t%s\n",
				op.Op, op.Count, op.NotFound, op.Errors,
				formatUs(float64(op.TotalUs)), formatUs(op.MeanUs),
				formatUs(float64(op.P50Us)), formatUs(float64(op.P95Us)),
				formatUs(float64(op.P99Us)), formatUs(float64(op.MaxUs)))
		}
		_ = tw.Flush()
	}

	fmt.Fprintf(w, "\nSQLite Store Operations (sorted by total time)\n")
	if len(r.DBOps) == 0 {
		fmt.Fprintln(w, "  (none recorded)")
	} else {
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintf(tw, "  OP\tRW\tCOUNT\tNOTFOUND\tERR\tTOTAL\tMEAN\tP50\tP95\tP99\tMAX\n")
		for _, op := range r.DBOps {
			rw := "R"
			if op.IsWrite {
				rw = "W"
			}
			fmt.Fprintf(tw, "  %s\t%s\t%d\t%d\t%d\t%s\t%s\t%s\t%s\t%s\t%s\n",
				op.Op, rw, op.Count, op.NotFound, op.Errors,
				formatUs(float64(op.TotalUs)), formatUs(op.MeanUs),
				formatUs(float64(op.P50Us)), formatUs(float64(op.P95Us)),
				formatUs(float64(op.P99Us)), formatUs(float64(op.MaxUs)))
		}
		_ = tw.Flush()
	}

	if len(r.SlowOps) > 0 {
		limit := len(r.SlowOps)
		if limit > 20 {
			limit = 20
		}
		fmt.Fprintf(w, "\nTop Slow Operations (showing %d of %d)\n", limit, len(r.SlowOps))
		tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintf(tw, "  LAYER\tOP\tDURATION\tOFFSET_MS\tCODE\n")
		for _, s := range r.SlowOps[:limit] {
			code := s.Code
			if code == "" {
				code = "-"
			}
			fmt.Fprintf(tw, "  %s\t%s\t%s\t+%d\t%s\n",
				s.Layer, s.Op, formatUs(float64(s.DurationUs)), s.OffsetMs, code)
		}
		_ = tw.Flush()
	}

	if outDir != "" {
		fmt.Fprintf(w, "\nBundle saved to: %s\n", outDir)
		fmt.Fprintf(w, "Inspect with:\n")
		fmt.Fprintf(w, "  go tool pprof -top %s\n", filepath.Join(outDir, "cpu.pprof"))
		fmt.Fprintf(w, "  go tool pprof -top %s\n", filepath.Join(outDir, "block.pprof"))
		fmt.Fprintf(w, "  go tool pprof -top %s\n", filepath.Join(outDir, "mutex.pprof"))
		fmt.Fprintf(w, "  go tool pprof -top -sample_index=alloc_space %s\n", filepath.Join(outDir, "allocs.pprof"))
		if r.TraceEnabled {
			fmt.Fprintf(w, "  go tool trace %s\n", filepath.Join(outDir, "trace.out"))
		}
	}
}

func formatUs(us float64) string {
	switch {
	case us >= 1_000_000:
		return fmt.Sprintf("%.2fs", us/1_000_000)
	case us >= 1000:
		return fmt.Sprintf("%.2fms", us/1000)
	default:
		return fmt.Sprintf("%.0fus", us)
	}
}

func formatBytes(b uint64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := uint64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}
