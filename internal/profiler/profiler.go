// Package profiler provides an on-demand, zero-overhead-when-idle profiling
// suite for odmntd combining Go runtime profiles (CPU, heap, allocs, block,
// mutex, goroutine, optional execution trace) with lock-free FUSE and SQLite
// operation latency histograms and slow-operation logs.
package profiler

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"os"
	"runtime"
	"runtime/pprof"
	"runtime/trace"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/SlugZero/odmount/pkg/ipc"
)

var (
	// ErrSessionActive indicates a profiling session is already running.
	ErrSessionActive = errors.New("profiler: session already active")
	// ErrNoActiveSession indicates no active or uncollected auto-stopped session exists.
	ErrNoActiveSession = errors.New("profiler: no active session")
)

const (
	defaultMaxDurationSec       = 600  // 10m
	maxAllowedDurationSec       = 1800 // 30m
	defaultBlockProfileRate     = 1000 // 1µs
	defaultMutexProfileFraction = 1

	slowFUSEThreshold = 5 * time.Millisecond
	slowDBThreshold   = 2 * time.Millisecond
	maxSlowOps        = 100
)

type opBucket struct {
	isWrite  bool
	count    atomic.Int64
	notFound atomic.Int64
	errors   atomic.Int64
	totalNs  atomic.Int64
	minNs    atomic.Int64
	maxNs    atomic.Int64
	hist     [32]atomic.Int64
}

func newOpBucket(isWrite bool) *opBucket {
	b := &opBucket{isWrite: isWrite}
	b.minNs.Store(math.MaxInt64)
	return b
}

func histIndex(d time.Duration) int {
	us := d.Microseconds()
	if us <= 0 {
		return 0
	}
	idx := bits.Len64(uint64(us))
	if idx >= 32 {
		return 31
	}
	return idx
}

func bucketBoundsUs(idx int) (low, high float64) {
	if idx <= 0 {
		return 0, 1
	}
	low = float64(uint64(1) << uint(idx-1))
	high = float64(uint64(1) << uint(idx))
	return low, high
}

func (b *opBucket) record(d time.Duration, notFound, isErr bool) {
	ns := int64(d)
	if ns < 0 {
		ns = 0
	}
	b.count.Add(1)
	if notFound {
		b.notFound.Add(1)
	}
	if isErr {
		b.errors.Add(1)
	}
	b.totalNs.Add(ns)
	for {
		cur := b.minNs.Load()
		if ns >= cur || b.minNs.CompareAndSwap(cur, ns) {
			break
		}
	}
	for {
		cur := b.maxNs.Load()
		if ns <= cur || b.maxNs.CompareAndSwap(cur, ns) {
			break
		}
	}
	b.hist[histIndex(d)].Add(1)
}

func (b *opBucket) snapshot(op string) ipc.ProfileOpStat {
	count := b.count.Load()
	totalNs := b.totalNs.Load()
	minNs := b.minNs.Load()
	if count == 0 || minNs == math.MaxInt64 {
		minNs = 0
	}
	maxNs := b.maxNs.Load()

	var counts [32]int64
	var histTotal int64
	for i := range counts {
		c := b.hist[i].Load()
		counts[i] = c
		histTotal += c
	}

	var meanUs float64
	if count > 0 {
		meanUs = float64(totalNs) / float64(count) / 1000.0
	}

	return ipc.ProfileOpStat{
		Op:       op,
		IsWrite:  b.isWrite,
		Count:    count,
		NotFound: b.notFound.Load(),
		Errors:   b.errors.Load(),
		TotalUs:  totalNs / 1000,
		MeanUs:   meanUs,
		MinUs:    minNs / 1000,
		P50Us:    estimatePercentileUs(counts, histTotal, 0.50),
		P95Us:    estimatePercentileUs(counts, histTotal, 0.95),
		P99Us:    estimatePercentileUs(counts, histTotal, 0.99),
		MaxUs:    maxNs / 1000,
	}
}

func estimatePercentileUs(counts [32]int64, total int64, p float64) int64 {
	if total <= 0 {
		return 0
	}
	rank := int64(math.Ceil(p * float64(total)))
	if rank < 1 {
		rank = 1
	}
	var cum int64
	for i, c := range counts {
		if c == 0 {
			continue
		}
		if cum+c >= rank {
			low, high := bucketBoundsUs(i)
			frac := float64(rank-cum) / float64(c)
			return int64(math.Round(low + frac*(high-low)))
		}
		cum += c
	}
	_, high := bucketBoundsUs(31)
	return int64(high)
}

// Profiler collects on-demand runtime profiles and operation latency metrics.
// Lock ordering: sessionMu -> slowMu. Hot-path recording never acquires sessionMu.
type Profiler struct {
	enabled atomic.Bool

	dbPoolMu         sync.RWMutex
	dbPoolStatsFn    func() (readStats, writeStats sql.DBStats)
	readCacheStatsFn func() ipc.ProfileReadCacheStats

	// opsMaps holds the active session's bucket maps as an immutable pointer once started,
	// avoiding map swaps while enabled is true.
	fuseOpsPtr atomic.Pointer[sync.Map]
	dbOpsPtr   atomic.Pointer[sync.Map]

	startTimeNs atomic.Int64

	slowMu  sync.Mutex
	slowOps []ipc.ProfileSlowOp

	sessionMu       sync.Mutex
	sessionID       uint64
	active          bool
	autoStopped     bool
	traceEnabled    bool
	startedAt       time.Time
	stoppedAt       time.Time
	startMem        runtime.MemStats
	startGoroutines int
	startReadPool   sql.DBStats
	startWritePool  sql.DBStats
	hasStartPool    bool
	startReadCache  ipc.ProfileReadCacheStats
	hasStartRCStats bool
	cpuFile         *os.File
	cpuPath         string
	traceFile       *os.File
	tracePath       string
	watchdog        *time.Timer
	frozenReport    *ipc.ProfileReport
	frozenProfiles  map[string][]byte
}

// New creates an idle Profiler with zero runtime overhead.
func New() *Profiler {
	p := &Profiler{}
	p.fuseOpsPtr.Store(&sync.Map{})
	p.dbOpsPtr.Store(&sync.Map{})
	return p
}

// Enabled reports whether a profiling session is currently recording.
func (p *Profiler) Enabled() bool {
	return p != nil && p.enabled.Load()
}

// SetDBPoolStatsFunc registers a callback returning the SQLite read and write pool stats.
func (p *Profiler) SetDBPoolStatsFunc(fn func() (readStats, writeStats sql.DBStats)) {
	if p == nil {
		return
	}
	p.dbPoolMu.Lock()
	p.dbPoolStatsFn = fn
	p.dbPoolMu.Unlock()
}

// SetReadCacheStatsFunc registers a callback returning cumulative SQLiteStore read-cache counters.
func (p *Profiler) SetReadCacheStatsFunc(fn func() ipc.ProfileReadCacheStats) {
	if p == nil {
		return
	}
	p.dbPoolMu.Lock()
	p.readCacheStatsFn = fn
	p.dbPoolMu.Unlock()
}

func (p *Profiler) readDBPoolStats() (readStats, writeStats sql.DBStats, ok bool) {
	p.dbPoolMu.RLock()
	fn := p.dbPoolStatsFn
	p.dbPoolMu.RUnlock()
	if fn == nil {
		return sql.DBStats{}, sql.DBStats{}, false
	}
	r, w := fn()
	return r, w, true
}

func (p *Profiler) readReadCacheStats() (ipc.ProfileReadCacheStats, bool) {
	p.dbPoolMu.RLock()
	fn := p.readCacheStatsFn
	p.dbPoolMu.RUnlock()
	if fn == nil {
		return ipc.ProfileReadCacheStats{}, false
	}
	return fn(), true
}

// RecordFUSE records a completed FUSE operation latency and errno.
func (p *Profiler) RecordFUSE(op string, d time.Duration, errno syscall.Errno) {
	if !p.Enabled() {
		return
	}
	m := p.fuseOpsPtr.Load()
	b := loadOrCreateBucket(m, op, false)
	notFound := errno == syscall.ENOENT
	isErr := errno != 0 && !notFound
	b.record(d, notFound, isErr)
	if d >= slowFUSEThreshold {
		code := ""
		if errno != 0 {
			code = errno.Error()
		}
		p.recordSlowOp(ipc.ProfileSlowOp{
			Layer:      "fuse",
			Op:         op,
			DurationUs: d.Microseconds(),
			OffsetMs:   p.offsetMs(),
			Code:       code,
		})
	}
}

// RecordDB records a completed SQLite store operation latency and outcome.
func (p *Profiler) RecordDB(op string, isWrite bool, d time.Duration, notFound bool, err error) {
	if !p.Enabled() {
		return
	}
	m := p.dbOpsPtr.Load()
	b := loadOrCreateBucket(m, op, isWrite)
	isErr := err != nil && !notFound
	b.record(d, notFound, isErr)
	if d >= slowDBThreshold {
		code := ""
		if notFound {
			code = "not_found"
		} else if err != nil {
			code = "error"
		}
		p.recordSlowOp(ipc.ProfileSlowOp{
			Layer:      "db",
			Op:         op,
			IsWrite:    isWrite,
			DurationUs: d.Microseconds(),
			OffsetMs:   p.offsetMs(),
			Code:       code,
		})
	}
}

func loadOrCreateBucket(m *sync.Map, op string, isWrite bool) *opBucket {
	if v, ok := m.Load(op); ok {
		return v.(*opBucket)
	}
	nb := newOpBucket(isWrite)
	v, _ := m.LoadOrStore(op, nb)
	return v.(*opBucket)
}

func (p *Profiler) offsetMs() int64 {
	startNs := p.startTimeNs.Load()
	if startNs <= 0 {
		return 0
	}
	diff := time.Now().UnixNano() - startNs
	if diff < 0 {
		return 0
	}
	return diff / int64(time.Millisecond)
}

func (p *Profiler) recordSlowOp(ev ipc.ProfileSlowOp) {
	p.slowMu.Lock()
	defer p.slowMu.Unlock()
	if len(p.slowOps) < maxSlowOps {
		p.slowOps = append(p.slowOps, ev)
		return
	}
	minIdx := 0
	minDur := p.slowOps[0].DurationUs
	for i := 1; i < len(p.slowOps); i++ {
		if p.slowOps[i].DurationUs < minDur {
			minDur = p.slowOps[i].DurationUs
			minIdx = i
		}
	}
	if ev.DurationUs > minDur {
		p.slowOps[minIdx] = ev
	}
}

// StartSession starts a new profiling session, enabling runtime profiles and operation recording.
func (p *Profiler) StartSession(req ipc.ProfileStartRequest) (ipc.ProfileSessionStatus, error) {
	p.sessionMu.Lock()
	defer p.sessionMu.Unlock()

	if p.active {
		return ipc.ProfileSessionStatus{}, ErrSessionActive
	}
	// Discard any previously auto-stopped uncollected session before starting a new one.
	if p.autoStopped {
		p.cleanupSessionLocked()
	}

	maxSec := req.MaxDurationSec
	if maxSec <= 0 {
		maxSec = defaultMaxDurationSec
	}
	if maxSec > maxAllowedDurationSec {
		maxSec = maxAllowedDurationSec
	}
	blockRate := req.BlockProfileRate
	if blockRate <= 0 {
		blockRate = defaultBlockProfileRate
	}
	mutexFrac := req.MutexProfileFraction
	if mutexFrac <= 0 {
		mutexFrac = defaultMutexProfileFraction
	}

	cpuFile, err := os.CreateTemp("", "odmnt-cpu-*.pprof")
	if err != nil {
		return ipc.ProfileSessionStatus{}, fmt.Errorf("profiler: create cpu profile temp file: %w", err)
	}
	if err := cpuFile.Chmod(0o600); err != nil {
		_ = cpuFile.Close()
		_ = os.Remove(cpuFile.Name())
		return ipc.ProfileSessionStatus{}, fmt.Errorf("profiler: chmod cpu profile temp file: %w", err)
	}
	if err := pprof.StartCPUProfile(cpuFile); err != nil {
		_ = cpuFile.Close()
		_ = os.Remove(cpuFile.Name())
		return ipc.ProfileSessionStatus{}, fmt.Errorf("profiler: start cpu profile: %w", err)
	}

	var traceFile *os.File
	if req.Trace {
		tf, err := os.CreateTemp("", "odmnt-trace-*.out")
		if err != nil {
			pprof.StopCPUProfile()
			_ = cpuFile.Close()
			_ = os.Remove(cpuFile.Name())
			return ipc.ProfileSessionStatus{}, fmt.Errorf("profiler: create trace temp file: %w", err)
		}
		if err := tf.Chmod(0o600); err != nil {
			_ = tf.Close()
			_ = os.Remove(tf.Name())
			pprof.StopCPUProfile()
			_ = cpuFile.Close()
			_ = os.Remove(cpuFile.Name())
			return ipc.ProfileSessionStatus{}, fmt.Errorf("profiler: chmod trace temp file: %w", err)
		}
		if err := trace.Start(tf); err != nil {
			_ = tf.Close()
			_ = os.Remove(tf.Name())
			pprof.StopCPUProfile()
			_ = cpuFile.Close()
			_ = os.Remove(cpuFile.Name())
			return ipc.ProfileSessionStatus{}, fmt.Errorf("profiler: start execution trace: %w", err)
		}
		traceFile = tf
	}

	now := time.Now().UTC()
	p.fuseOpsPtr.Store(&sync.Map{})
	p.dbOpsPtr.Store(&sync.Map{})
	p.slowMu.Lock()
	p.slowOps = nil
	p.slowMu.Unlock()
	p.startTimeNs.Store(now.UnixNano())

	var startMem runtime.MemStats
	runtime.ReadMemStats(&startMem)
	readPool, writePool, hasPool := p.readDBPoolStats()
	startRC, hasRC := p.readReadCacheStats()

	runtime.SetBlockProfileRate(blockRate)
	runtime.SetMutexProfileFraction(mutexFrac)

	p.sessionID++
	sid := p.sessionID
	p.active = true
	p.autoStopped = false
	p.traceEnabled = req.Trace
	p.startedAt = now
	p.stoppedAt = time.Time{}
	p.startMem = startMem
	p.startGoroutines = runtime.NumGoroutine()
	p.startReadPool = readPool
	p.startWritePool = writePool
	p.hasStartPool = hasPool
	p.startReadCache = startRC
	p.hasStartRCStats = hasRC
	p.cpuFile = cpuFile
	p.cpuPath = cpuFile.Name()
	if traceFile != nil {
		p.traceFile = traceFile
		p.tracePath = traceFile.Name()
	} else {
		p.traceFile = nil
		p.tracePath = ""
	}
	p.frozenReport = nil
	p.frozenProfiles = nil

	p.enabled.Store(true)

	maxDur := time.Duration(maxSec) * time.Second
	p.watchdog = time.AfterFunc(maxDur, func() {
		p.autoStop(sid)
	})

	return ipc.ProfileSessionStatus{
		Active:       true,
		TraceEnabled: req.Trace,
		StartedAt:    now,
		ElapsedSec:   0,
	}, nil
}

func (p *Profiler) autoStop(sessionID uint64) {
	p.sessionMu.Lock()
	defer p.sessionMu.Unlock()
	if !p.active || p.sessionID != sessionID {
		return
	}
	p.finalizeSessionLocked(true)
}

func (p *Profiler) finalizeSessionLocked(autoStopped bool) {
	if p.watchdog != nil {
		p.watchdog.Stop()
		p.watchdog = nil
	}
	p.enabled.Store(false)
	p.active = false
	p.autoStopped = autoStopped
	p.stoppedAt = time.Now().UTC()

	pprof.StopCPUProfile()
	if p.traceFile != nil {
		trace.Stop()
		_ = p.traceFile.Close()
		p.traceFile = nil
	}
	if p.cpuFile != nil {
		_ = p.cpuFile.Close()
		p.cpuFile = nil
	}

	profiles := captureRuntimeProfiles()
	runtime.SetBlockProfileRate(0)
	runtime.SetMutexProfileFraction(0)

	report := p.buildReportLocked(p.stoppedAt, autoStopped)
	p.frozenReport = &report
	p.frozenProfiles = profiles
}

func captureRuntimeProfiles() map[string][]byte {
	out := make(map[string][]byte, 6)
	writeNamed := func(fileName, profName string, debug int) {
		prof := pprof.Lookup(profName)
		if prof == nil {
			return
		}
		var buf bytes.Buffer
		if err := prof.WriteTo(&buf, debug); err == nil {
			out[fileName] = buf.Bytes()
		}
	}
	writeNamed("heap.pprof", "heap", 0)
	writeNamed("allocs.pprof", "allocs", 0)
	writeNamed("block.pprof", "block", 0)
	writeNamed("mutex.pprof", "mutex", 0)
	writeNamed("goroutine.pprof", "goroutine", 0)
	writeNamed("goroutine.txt", "goroutine", 1)
	return out
}

func (p *Profiler) buildReportLocked(at time.Time, autoStopped bool) ipc.ProfileReport {
	var endMem runtime.MemStats
	runtime.ReadMemStats(&endMem)

	elapsed := at.Sub(p.startedAt).Seconds()
	if elapsed < 0 {
		elapsed = 0
	}

	pauseTotalNs := uint64(0)
	if endMem.PauseTotalNs >= p.startMem.PauseTotalNs {
		pauseTotalNs = endMem.PauseTotalNs - p.startMem.PauseTotalNs
	}
	var pauseMaxNs uint64
	if endMem.NumGC > p.startMem.NumGC {
		delta := endMem.NumGC - p.startMem.NumGC
		if delta > uint32(len(endMem.PauseNs)) {
			delta = uint32(len(endMem.PauseNs))
		}
		for i := uint32(0); i < delta; i++ {
			idx := (endMem.NumGC - 1 - i) % uint32(len(endMem.PauseNs))
			if endMem.PauseNs[idx] > pauseMaxNs {
				pauseMaxNs = endMem.PauseNs[idx]
			}
		}
	}

	rt := ipc.ProfileRuntimeStats{
		NumCPU:          runtime.NumCPU(),
		GOMAXPROCS:      runtime.GOMAXPROCS(0),
		GoroutinesStart: p.startGoroutines,
		GoroutinesEnd:   runtime.NumGoroutine(),
		TotalAllocBytes: subUint64(endMem.TotalAlloc, p.startMem.TotalAlloc),
		Mallocs:         subUint64(endMem.Mallocs, p.startMem.Mallocs),
		Frees:           subUint64(endMem.Frees, p.startMem.Frees),
		HeapAllocBytes:  endMem.HeapAlloc,
		HeapObjects:     endMem.HeapObjects,
		NumGC:           endMem.NumGC - p.startMem.NumGC,
		GCPauseTotalMs:  float64(pauseTotalNs) / 1e6,
		GCPauseMaxMs:    float64(pauseMaxNs) / 1e6,
	}

	var dbPool *ipc.ProfileDBPoolPair
	if endRead, endWrite, ok := p.readDBPoolStats(); ok && p.hasStartPool {
		dbPool = &ipc.ProfileDBPoolPair{
			Read:  diffDBPoolStats(p.startReadPool, endRead),
			Write: diffDBPoolStats(p.startWritePool, endWrite),
		}
	}

	var readCache *ipc.ProfileReadCacheStats
	if endRC, ok := p.readReadCacheStats(); ok && p.hasStartRCStats {
		d := diffReadCacheStats(p.startReadCache, endRC)
		readCache = &d
	}

	fuseOps := snapshotOpMap(p.fuseOpsPtr.Load())
	dbOps := snapshotOpMap(p.dbOpsPtr.Load())

	p.slowMu.Lock()
	slowCopy := make([]ipc.ProfileSlowOp, len(p.slowOps))
	copy(slowCopy, p.slowOps)
	p.slowMu.Unlock()
	sort.Slice(slowCopy, func(i, j int) bool {
		return slowCopy[i].DurationUs > slowCopy[j].DurationUs
	})

	return ipc.ProfileReport{
		StartedAt:    p.startedAt,
		StoppedAt:    at,
		ElapsedSec:   elapsed,
		AutoStopped:  autoStopped,
		TraceEnabled: p.traceEnabled,
		Runtime:      rt,
		DBPool:       dbPool,
		ReadCache:    readCache,
		FUSEOps:      fuseOps,
		DBOps:        dbOps,
		SlowOps:      slowCopy,
	}
}

func subUint64(end, start uint64) uint64 {
	if end < start {
		return 0
	}
	return end - start
}

func diffReadCacheStats(start, end ipc.ProfileReadCacheStats) ipc.ProfileReadCacheStats {
	sub := func(e, s int64) int64 {
		if e < s {
			return 0
		}
		return e - s
	}
	return ipc.ProfileReadCacheStats{
		HitsDelta:             sub(end.HitsDelta, start.HitsDelta),
		MissesDelta:           sub(end.MissesDelta, start.MissesDelta),
		InvalidationsDelta:    sub(end.InvalidationsDelta, start.InvalidationsDelta),
		DirWarmQueriesDelta:   sub(end.DirWarmQueriesDelta, start.DirWarmQueriesDelta),
		DirWarmCoalescedDelta: sub(end.DirWarmCoalescedDelta, start.DirWarmCoalescedDelta),
	}
}

func diffDBPoolStats(start, end sql.DBStats) ipc.ProfileDBPoolStats {
	waitCount := end.WaitCount - start.WaitCount
	if waitCount < 0 {
		waitCount = 0
	}
	waitDur := end.WaitDuration - start.WaitDuration
	if waitDur < 0 {
		waitDur = 0
	}
	return ipc.ProfileDBPoolStats{
		MaxOpen:             end.MaxOpenConnections,
		Open:                end.OpenConnections,
		InUse:               end.InUse,
		Idle:                end.Idle,
		WaitCountDelta:      waitCount,
		WaitDurationMsDelta: float64(waitDur) / 1e6,
	}
}

func snapshotOpMap(m *sync.Map) []ipc.ProfileOpStat {
	if m == nil {
		return []ipc.ProfileOpStat{}
	}
	var out []ipc.ProfileOpStat
	m.Range(func(k, v any) bool {
		op := k.(string)
		b := v.(*opBucket)
		out = append(out, b.snapshot(op))
		return true
	})
	sort.Slice(out, func(i, j int) bool {
		if out[i].TotalUs != out[j].TotalUs {
			return out[i].TotalUs > out[j].TotalUs
		}
		return out[i].Op < out[j].Op
	})
	if out == nil {
		return []ipc.ProfileOpStat{}
	}
	return out
}

// Status returns the current profiling session status and live (or frozen) report.
func (p *Profiler) Status() ipc.ProfileSessionStatus {
	p.sessionMu.Lock()
	defer p.sessionMu.Unlock()

	if p.active {
		now := time.Now().UTC()
		rep := p.buildReportLocked(now, false)
		return ipc.ProfileSessionStatus{
			Active:       true,
			TraceEnabled: p.traceEnabled,
			StartedAt:    p.startedAt,
			ElapsedSec:   rep.ElapsedSec,
			Report:       &rep,
		}
	}
	if p.autoStopped && p.frozenReport != nil {
		repCopy := *p.frozenReport
		return ipc.ProfileSessionStatus{
			Active:       false,
			AutoStopped:  true,
			TraceEnabled: p.traceEnabled,
			StartedAt:    p.startedAt,
			ElapsedSec:   repCopy.ElapsedSec,
			Report:       &repCopy,
		}
	}
	return ipc.ProfileSessionStatus{Active: false}
}

// StopSession stops the active session (or collects an auto-stopped session),
// packages metrics.json, runtime profiles, optional trace.out, and extraFiles
// into a .tar.gz archive, and cleans up all temporary files.
func (p *Profiler) StopSession(extraFiles map[string][]byte) ([]byte, *ipc.ProfileReport, error) {
	return p.StopSessionWithExtra(func() map[string][]byte {
		return extraFiles
	})
}

// StopSessionWithExtra finalizes profiling and cleans up temporary session files
// BEFORE invoking extraFn, so optional caller data (such as status.json) is neither
// included in the recorded profile nor able to delay stopping the profiler.
func (p *Profiler) StopSessionWithExtra(extraFn func() map[string][]byte) ([]byte, *ipc.ProfileReport, error) {
	p.sessionMu.Lock()
	if !p.active && !p.autoStopped {
		p.sessionMu.Unlock()
		return nil, nil, ErrNoActiveSession
	}
	if p.active {
		p.finalizeSessionLocked(false)
	}

	reportCopy := *p.frozenReport
	frozenProfiles := p.frozenProfiles
	var cpuData []byte
	if p.cpuPath != "" {
		cpuData, _ = os.ReadFile(p.cpuPath)
	}
	var traceData []byte
	if p.tracePath != "" {
		traceData, _ = os.ReadFile(p.tracePath)
	}
	p.cleanupSessionLocked()
	p.sessionMu.Unlock()

	var extraFiles map[string][]byte
	if extraFn != nil {
		extraFiles = extraFn()
	}

	metricsJSON, err := json.MarshalIndent(&reportCopy, "", "  ")
	if err != nil {
		return nil, nil, fmt.Errorf("profiler: marshal metrics.json: %w", err)
	}

	var buf bytes.Buffer
	gzw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gzw)

	addFile := func(name string, data []byte) error {
		if len(data) == 0 {
			return nil
		}
		hdr := &tar.Header{
			Name:    name,
			Mode:    0o600,
			Size:    int64(len(data)),
			ModTime: reportCopy.StoppedAt,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		_, err := tw.Write(data)
		return err
	}

	writeErr := addFile("metrics.json", metricsJSON)
	if writeErr == nil && len(cpuData) > 0 {
		writeErr = addFile("cpu.pprof", cpuData)
	}
	if writeErr == nil && len(traceData) > 0 {
		writeErr = addFile("trace.out", traceData)
	}
	if writeErr == nil {
		names := make([]string, 0, len(frozenProfiles))
		for k := range frozenProfiles {
			names = append(names, k)
		}
		sort.Strings(names)
		for _, k := range names {
			if err := addFile(k, frozenProfiles[k]); err != nil {
				writeErr = err
				break
			}
		}
	}
	if writeErr == nil && len(extraFiles) > 0 {
		names := make([]string, 0, len(extraFiles))
		for k := range extraFiles {
			names = append(names, k)
		}
		sort.Strings(names)
		for _, k := range names {
			if err := addFile(k, extraFiles[k]); err != nil {
				writeErr = err
				break
			}
		}
	}

	closeTarErr := tw.Close()
	closeGzErr := gzw.Close()

	if writeErr != nil {
		return nil, nil, fmt.Errorf("profiler: write bundle: %w", writeErr)
	}
	if closeTarErr != nil {
		return nil, nil, fmt.Errorf("profiler: close tar: %w", closeTarErr)
	}
	if closeGzErr != nil {
		return nil, nil, fmt.Errorf("profiler: close gzip: %w", closeGzErr)
	}
	return buf.Bytes(), &reportCopy, nil
}

func (p *Profiler) cleanupSessionLocked() {
	if p.watchdog != nil {
		p.watchdog.Stop()
		p.watchdog = nil
	}
	p.enabled.Store(false)
	p.active = false
	p.autoStopped = false
	p.traceEnabled = false
	if p.traceFile != nil {
		trace.Stop()
		_ = p.traceFile.Close()
		p.traceFile = nil
	}
	if p.cpuFile != nil {
		pprof.StopCPUProfile()
		_ = p.cpuFile.Close()
		p.cpuFile = nil
	}
	if p.cpuPath != "" {
		_ = os.Remove(p.cpuPath)
		p.cpuPath = ""
	}
	if p.tracePath != "" {
		_ = os.Remove(p.tracePath)
		p.tracePath = ""
	}
	p.frozenReport = nil
	p.frozenProfiles = nil
}

// Close stops any active session, resets runtime profile rates, and deletes temp files.
func (p *Profiler) Close() {
	if p == nil {
		return
	}
	p.sessionMu.Lock()
	defer p.sessionMu.Unlock()
	wasActive := p.active
	p.cleanupSessionLocked()
	if wasActive {
		runtime.SetBlockProfileRate(0)
		runtime.SetMutexProfileFraction(0)
	}
}
