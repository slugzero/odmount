package profiler

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/SlugZero/odmount/pkg/ipc"
)

func readTarGzFiles(t *testing.T, data []byte) map[string][]byte {
	t.Helper()
	gzr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	defer gzr.Close()

	tr := tar.NewReader(gzr)
	files := make(map[string][]byte)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("tar.Next: %v", err)
		}
		b, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("read tar entry %q: %v", hdr.Name, err)
		}
		files[hdr.Name] = b
	}
	return files
}

func TestProfilerDisabledIsNoOp(t *testing.T) {
	p := New()
	defer p.Close()

	if p.Enabled() {
		t.Fatal("expected new profiler to be disabled")
	}
	p.RecordFUSE("Lookup", 10*time.Millisecond, 0)
	p.RecordDB("GetByPath", false, 10*time.Millisecond, false, nil)

	st := p.Status()
	if st.Active || st.Report != nil {
		t.Fatalf("expected inactive empty status, got %+v", st)
	}
	if _, _, err := p.StopSession(nil); !errors.Is(err, ErrNoActiveSession) {
		t.Fatalf("expected ErrNoActiveSession, got %v", err)
	}
}

func TestProfilerSessionRecordBundleAndFormat(t *testing.T) {
	p := New()
	defer p.Close()

	var calls int
	p.SetDBPoolStatsFunc(func() (sql.DBStats, sql.DBStats) {
		calls++
		if calls == 1 {
			return sql.DBStats{MaxOpenConnections: 16, OpenConnections: 2, WaitCount: 1, WaitDuration: 2 * time.Millisecond},
				sql.DBStats{MaxOpenConnections: 1, OpenConnections: 1, WaitCount: 3, WaitDuration: 5 * time.Millisecond}
		}
		return sql.DBStats{MaxOpenConnections: 16, OpenConnections: 4, InUse: 1, Idle: 3, WaitCount: 4, WaitDuration: 9 * time.Millisecond},
			sql.DBStats{MaxOpenConnections: 1, OpenConnections: 1, WaitCount: 8, WaitDuration: 25 * time.Millisecond}
	})

	var rcCalls int
	p.SetReadCacheStatsFunc(func() ipc.ProfileReadCacheStats {
		rcCalls++
		if rcCalls == 1 {
			return ipc.ProfileReadCacheStats{HitsDelta: 10, MissesDelta: 2, InvalidationsDelta: 1, DirWarmQueriesDelta: 3, DirWarmCoalescedDelta: 1}
		}
		return ipc.ProfileReadCacheStats{HitsDelta: 110, MissesDelta: 12, InvalidationsDelta: 4, DirWarmQueriesDelta: 9, DirWarmCoalescedDelta: 6}
	})

	st, err := p.StartSession(ipc.ProfileStartRequest{Trace: true})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	if !st.Active || !st.TraceEnabled {
		t.Fatalf("unexpected start status: %+v", st)
	}
	if _, err := p.StartSession(ipc.ProfileStartRequest{}); !errors.Is(err, ErrSessionActive) {
		t.Fatalf("expected ErrSessionActive, got %v", err)
	}

	p.RecordFUSE("Lookup", 100*time.Microsecond, 0)
	p.RecordFUSE("Lookup", 200*time.Microsecond, syscall.ENOENT)
	p.RecordFUSE("Lookup", 8*time.Millisecond, syscall.EIO)
	p.RecordDB("GetByPath", false, 50*time.Microsecond, false, nil)
	p.RecordDB("GetByPath", false, 3*time.Millisecond, true, errors.New("not found"))
	p.RecordDB("UpsertEntries", true, 4*time.Millisecond, false, errors.New("boom"))

	live := p.Status()
	if !live.Active || live.Report == nil || len(live.Report.FUSEOps) != 1 || len(live.Report.DBOps) != 2 {
		t.Fatalf("unexpected live status: %+v", live)
	}

	bundle, report, err := p.StopSession(map[string][]byte{"status.json": []byte(`{"ok":true}`)})
	if err != nil {
		t.Fatalf("StopSession: %v", err)
	}
	if p.Enabled() {
		t.Fatal("expected profiler disabled after StopSession")
	}
	if report == nil || report.DBPool == nil {
		t.Fatalf("expected report with DBPool stats, got %+v", report)
	}
	if report.DBPool.Read.WaitCountDelta != 3 || report.DBPool.Write.WaitCountDelta != 5 {
		t.Fatalf("unexpected pool wait deltas: %+v", report.DBPool)
	}
	if report.ReadCache == nil || report.ReadCache.HitsDelta != 100 || report.ReadCache.MissesDelta != 10 ||
		report.ReadCache.InvalidationsDelta != 3 || report.ReadCache.DirWarmQueriesDelta != 6 || report.ReadCache.DirWarmCoalescedDelta != 5 {
		t.Fatalf("unexpected read cache deltas: %+v", report.ReadCache)
	}

	fuseOp := report.FUSEOps[0]
	if fuseOp.Op != "Lookup" || fuseOp.Count != 3 || fuseOp.NotFound != 1 || fuseOp.Errors != 1 {
		t.Fatalf("unexpected FUSE op stats: %+v", fuseOp)
	}
	if fuseOp.P50Us == 0 || fuseOp.P95Us < fuseOp.P50Us || fuseOp.MaxUs < 8000 {
		t.Fatalf("unexpected FUSE percentiles: %+v", fuseOp)
	}
	if len(report.SlowOps) != 3 {
		t.Fatalf("expected 3 slow ops, got %d: %+v", len(report.SlowOps), report.SlowOps)
	}

	files := readTarGzFiles(t, bundle)
	for _, required := range []string{"metrics.json", "cpu.pprof", "trace.out", "heap.pprof", "allocs.pprof", "goroutine.pprof", "goroutine.txt", "status.json"} {
		if _, ok := files[required]; !ok {
			t.Errorf("missing %q in profile bundle (have: %v)", required, keysOf(files))
		}
	}

	var decoded ipc.ProfileReport
	if err := json.Unmarshal(files["metrics.json"], &decoded); err != nil {
		t.Fatalf("unmarshal metrics.json: %v", err)
	}

	var buf bytes.Buffer
	FormatReport(&buf, &decoded, "/tmp/prof-out")
	formatted := buf.String()
	for _, want := range []string{"ODmount Profile Report", "Go Runtime", "SQLite Connection Pools", "Metadata Read Cache", "100 / 10 (90.9% hit rate)", "Lookup", "UpsertEntries", "go tool trace /tmp/prof-out/trace.out"} {
		if !strings.Contains(formatted, want) {
			t.Errorf("formatted report missing %q:\n%s", want, formatted)
		}
	}
}

func TestProfilerWatchdogAutoStop(t *testing.T) {
	p := New()
	defer p.Close()

	if _, err := p.StartSession(ipc.ProfileStartRequest{MaxDurationSec: 1}); err != nil {
		t.Fatalf("StartSession: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st := p.Status()
		if !st.Active && st.AutoStopped {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	st := p.Status()
	if st.Active || !st.AutoStopped {
		t.Fatalf("expected session to auto-stop, got %+v", st)
	}
	if p.Enabled() {
		t.Fatal("expected profiler disabled after auto-stop")
	}

	bundle, rep, err := p.StopSession(nil)
	if err != nil {
		t.Fatalf("StopSession after auto-stop: %v", err)
	}
	if !rep.AutoStopped {
		t.Fatalf("expected AutoStopped=true in final report, got %+v", rep)
	}
	files := readTarGzFiles(t, bundle)
	if _, ok := files["trace.out"]; ok {
		t.Fatal("did not expect trace.out when Trace=false")
	}
	if _, ok := files["metrics.json"]; !ok {
		t.Fatal("missing metrics.json in auto-stopped bundle")
	}
}

func keysOf(m map[string][]byte) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
