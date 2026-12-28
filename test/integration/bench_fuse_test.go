//go:build linux

package integration

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/control"
	"github.com/SlugZero/odmount/internal/metadb"
	"github.com/SlugZero/odmount/internal/mount"
	"github.com/SlugZero/odmount/internal/pinfs"
	"github.com/SlugZero/odmount/internal/syncer"
	"github.com/SlugZero/odmount/pkg/ipc"
	"github.com/SlugZero/odmount/test/mockgraph"
	"github.com/SlugZero/odmount/test/mockremote"
)

func skipBenchIfFUSEUnavailable(b *testing.B, err error) {
	b.Helper()
	if err == nil {
		return
	}
	msg := err.Error()
	if strings.Contains(msg, "fusermount") || strings.Contains(msg, "operation not permitted") || strings.Contains(msg, "Function not implemented") {
		b.Skipf("FUSE mount not permitted in current sandbox/container namespace: %v", err)
	}
	b.Fatalf("mount.Mount failed: %v", err)
}

type benchMountOpts struct {
	putChunkDelay time.Duration
	writeBack     time.Duration
	attrTimeout   time.Duration
	maxCacheBytes int64
	withControl   bool
	withSyncer    bool
}

type benchFUSEEnv struct {
	ctx      context.Context
	tmp      string
	mountDir string
	store    *metadb.SQLiteStore
	cache    *blobcache.Manager
	remote   *mockremote.Fs
	graphSrv *mockgraph.Server
	pfs      *pinfs.Fs
	mounted  *mount.MountedFS
	sy       *syncer.Syncer
	cli      *ipc.Client
}

func newBenchFUSEMount(b *testing.B, opts benchMountOpts) *benchFUSEEnv {
	b.Helper()
	if _, err := os.Stat("/dev/fuse"); err != nil {
		b.Skipf("/dev/fuse not available: %v", err)
	}
	if opts.maxCacheBytes == 0 {
		opts.maxCacheBytes = 256 * 1024 * 1024
	}
	if opts.attrTimeout == 0 {
		opts.attrTimeout = 50 * time.Millisecond
	}
	if opts.writeBack == 0 {
		opts.writeBack = 50 * time.Millisecond
	}

	ctx, cancel := context.WithCancel(context.Background())
	b.Cleanup(cancel)

	tmp := b.TempDir()
	dbPath := filepath.Join(tmp, "meta.db")
	cacheDir := filepath.Join(tmp, "cache")
	mountDir := filepath.Join(tmp, "mnt")

	graphSrv := mockgraph.NewServer("drive-bench", 200)
	b.Cleanup(graphSrv.Close)

	remote := mockremote.New("onedrive", true)
	remote.IDPrefix = graphSrv.DriveID + "#"
	remote.PutChunkDelay = opts.putChunkDelay

	store, err := metadb.OpenSQLite(dbPath)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = store.Close() })

	cache, err := blobcache.NewManager(cacheDir, store, opts.maxCacheBytes)
	if err != nil {
		b.Fatal(err)
	}

	pfs, err := pinfs.New(ctx, pinfs.Config{
		Name:                  "onedrive",
		Store:                 store,
		Cache:                 cache,
		Upstream:              remote,
		Online:                true,
		Bootstrapped:          true,
		WriteBack:             opts.writeBack,
		DeleteDelay:           30 * time.Millisecond,
		DownloadPriorityGrace: 10 * time.Millisecond,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { pfs.Shutdown() })

	mounted, err := mount.Mount(ctx, pfs, mount.Options{
		MountPoint:  mountDir,
		AttrTimeout: opts.attrTimeout,
		WriteBack:   opts.writeBack,
	})
	skipBenchIfFUSEUnavailable(b, err)
	b.Cleanup(func() { _ = mounted.Unmount() })

	env := &benchFUSEEnv{
		ctx:      ctx,
		tmp:      tmp,
		mountDir: mountDir,
		store:    store,
		cache:    cache,
		remote:   remote,
		graphSrv: graphSrv,
		pfs:      pfs,
		mounted:  mounted,
	}

	if opts.withSyncer {
		env.sy = syncer.New(syncer.Config{
			PinFS: pfs,
			Connector: &fixedConnector{conn: &syncer.RemoteConnection{
				Upstream: remote,
				Delta: &syncer.HTTPGraphDeltaClient{
					HTTPClient:   http.DefaultClient,
					GraphBaseURL: graphSrv.BaseURL(),
					DriveID:      graphSrv.DriveID,
				},
			}},
		})
	}

	if opts.withControl {
		sockPath := filepath.Join(tmp, "odmntd.sock")
		ctrlSrv := control.NewServer(control.Config{
			Version:    "bench",
			Remote:     "onedrive:",
			MountPoint: mountDir,
			CacheDir:   cacheDir,
			SocketPath: sockPath,
			PinFS:      pfs,
			Syncer:     env.sy,
		}, nil)
		ctrlCtx, ctrlCancel := context.WithCancel(ctx)
		ctrlDone := make(chan error, 1)
		go func() { ctrlDone <- ctrlSrv.Run(ctrlCtx) }()
		b.Cleanup(func() {
			ctrlCancel()
			<-ctrlDone
		})
		env.cli = ipc.NewClient(sockPath)
		for range 50 {
			if _, sErr := env.cli.Status(ctx); sErr == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	return env
}

func seedBenchFUSETree(b *testing.B, env *benchFUSEEnv, dirs, filesPerDir, fileSize int, hydrate bool, permOverrides int, withPinsAndRoot bool) []string {
	b.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	payload := bytes.Repeat([]byte("D"), fileSize)
	qxh, _, err := blobcache.ComputeQuickXorHash(bytes.NewReader(payload))
	if err != nil {
		b.Fatal(err)
	}

	entries := make([]metadb.Entry, 0, dirs+dirs*filesPerDir+42)
	paths := make([]string, 0, dirs*filesPerDir)

	if withPinsAndRoot {
		entries = append(entries,
			metadb.Entry{ItemID: "d-rootvault", Path: "RootVault", IsDir: true, ModTime: now},
			metadb.Entry{ItemID: "d-rv-shared", ParentID: "d-rootvault", Path: "RootVault/Shared", Name: "Shared", IsDir: true, ModTime: now},
		)
		for i := range 40 {
			pd := fmt.Sprintf("PinDir-%02d", i)
			entries = append(entries, metadb.Entry{ItemID: fmt.Sprintf("d-pin-%02d", i), Path: pd, Name: pd, IsDir: true, ModTime: now})
		}
	}

	for d := range dirs {
		dirPath := fmt.Sprintf("dir-%02d", d)
		dirID := env.graphSrv.DriveID + "#" + fmt.Sprintf("d-%02d", d)
		entries = append(entries, metadb.Entry{
			ItemID:    dirID,
			Path:      dirPath,
			Name:      dirPath,
			IsDir:     true,
			ModTime:   now,
			SyncState: metadb.SyncClean,
		})
		env.graphSrv.UpsertFolder(fmt.Sprintf("d-%02d", d), "root-id", dirPath, now)

		for f := range filesPerDir {
			name := fmt.Sprintf("file-%03d.bin", f)
			rel := dirPath + "/" + name
			rawID := fmt.Sprintf("f-%02d-%03d", d, f)
			itemID := env.graphSrv.DriveID + "#" + rawID
			entries = append(entries, metadb.Entry{
				ItemID:       itemID,
				ParentID:     dirID,
				Path:         rel,
				Name:         name,
				Size:         int64(fileSize),
				ModTime:      now,
				QuickXorHash: qxh,
				SyncState:    metadb.SyncClean,
				RemoteHash:   qxh,
				RemoteSize:   int64(fileSize),
			})
			env.remote.SeedFile(rel, payload, now)
			env.graphSrv.UpsertFile(rawID, fmt.Sprintf("d-%02d", d), name, payload, now)
			paths = append(paths, rel)
			if hydrate {
				if _, pErr := env.cache.PutStream(env.ctx, itemID, bytes.NewReader(payload), int64(fileSize), qxh); pErr != nil {
					b.Fatal(pErr)
				}
			}
		}
	}

	if err := env.store.UpsertEntries(env.ctx, entries); err != nil {
		b.Fatal(err)
	}
	if withPinsAndRoot {
		if _, err := env.store.UpdateEntryPermissions(env.ctx, "d-rootvault", metadb.EncodeExplicitPermMode(0o700), "root", "root", 100); err != nil {
			b.Fatal(err)
		}
		if _, err := env.store.UpdateEntryPermissions(env.ctx, "d-rv-shared", metadb.EncodeExplicitPermMode(0o755), "alice", "users", 200); err != nil {
			b.Fatal(err)
		}
		for i := range 40 {
			if err := env.store.SetPin(env.ctx, fmt.Sprintf("PinDir-%02d", i), true); err != nil {
				b.Fatal(err)
			}
		}
	}
	for i := 0; i < permOverrides && i < len(paths); i++ {
		if e, gErr := env.store.GetByPath(env.ctx, paths[i]); gErr == nil && e != nil {
			_, _ = env.store.UpdateEntryPermissions(env.ctx, e.ItemID, metadb.EncodeExplicitPermMode(0o755), "", "", int64(1000+i))
		}
	}
	if err := env.pfs.ReloadPermCache(env.ctx); err != nil {
		b.Fatal(err)
	}
	return paths
}

func seedNativeTree(b *testing.B, root string, dirs, filesPerDir, fileSize int) []string {
	b.Helper()
	payload := bytes.Repeat([]byte("D"), fileSize)
	paths := make([]string, 0, dirs*filesPerDir)
	for d := range dirs {
		dirPath := fmt.Sprintf("dir-%02d", d)
		if err := os.MkdirAll(filepath.Join(root, dirPath), 0o755); err != nil {
			b.Fatal(err)
		}
		for f := range filesPerDir {
			rel := fmt.Sprintf("%s/file-%03d.bin", dirPath, f)
			if err := os.WriteFile(filepath.Join(root, rel), payload, 0o644); err != nil {
				b.Fatal(err)
			}
			paths = append(paths, rel)
		}
	}
	return paths
}

func BenchmarkFUSETreeWalkStat(b *testing.B) {
	const (
		dirs        = 25
		filesPerDir = 20
		fileSize    = 1024
		totalNodes  = dirs + dirs*filesPerDir
	)

	walk := func(b *testing.B, root string) {
		b.Helper()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			seen := 0
			err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if p == root {
					return nil
				}
				if _, sErr := os.Lstat(p); sErr != nil {
					return sErr
				}
				seen++
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
			if seen < totalNodes {
				b.Fatalf("expected at least %d nodes walked, got %d", totalNodes, seen)
			}
		}
		b.ReportMetric(float64(totalNodes*b.N)/b.Elapsed().Seconds(), "nodes/s")
	}

	b.Run("odmnt", func(b *testing.B) {
		env := newBenchFUSEMount(b, benchMountOpts{})
		seedBenchFUSETree(b, env, dirs, filesPerDir, fileSize, true, 100, true)
		// Warm FUSE/read caches once before timing.
		_ = filepath.WalkDir(env.mountDir, func(_ string, _ fs.DirEntry, _ error) error { return nil })
		walk(b, env.mountDir)
	})

	b.Run("native", func(b *testing.B) {
		root := b.TempDir()
		seedNativeTree(b, root, dirs, filesPerDir, fileSize)
		walk(b, root)
	})
}

func BenchmarkFUSEBulkReadCached(b *testing.B) {
	const (
		dirs        = 15
		filesPerDir = 20
		fileSize    = 4096
		totalFiles  = dirs * filesPerDir
	)

	readAll := func(b *testing.B, root string, paths []string) {
		b.Helper()
		b.SetBytes(int64(totalFiles * fileSize))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for _, rel := range paths {
				data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
				if err != nil || len(data) != fileSize {
					b.Fatalf("ReadFile(%s): len=%d err=%v", rel, len(data), err)
				}
			}
		}
		b.ReportMetric(float64(totalFiles*b.N)/b.Elapsed().Seconds(), "files/s")
	}

	b.Run("odmnt", func(b *testing.B) {
		env := newBenchFUSEMount(b, benchMountOpts{})
		paths := seedBenchFUSETree(b, env, dirs, filesPerDir, fileSize, true, 0, true)
		readAll(b, env.mountDir, paths)
	})

	b.Run("native", func(b *testing.B) {
		root := b.TempDir()
		paths := seedNativeTree(b, root, dirs, filesPerDir, fileSize)
		readAll(b, root, paths)
	})
}

func BenchmarkFUSEBulkOpenFstatCloseUncached(b *testing.B) {
	const (
		dirs        = 10
		filesPerDir = 20
		fileSize    = 4096
		totalFiles  = dirs * filesPerDir
	)

	env := newBenchFUSEMount(b, benchMountOpts{})
	paths := seedBenchFUSETree(b, env, dirs, filesPerDir, fileSize, false, 0, true)
	env.remote.ResetCalls()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for _, rel := range paths {
			f, err := os.Open(filepath.Join(env.mountDir, filepath.FromSlash(rel)))
			if err != nil {
				b.Fatalf("Open(%s): %v", rel, err)
			}
			if st, sErr := f.Stat(); sErr != nil || st.Size() != fileSize {
				_ = f.Close()
				b.Fatalf("Stat(%s): st=%v err=%v", rel, st, sErr)
			}
			if err := f.Close(); err != nil {
				b.Fatalf("Close(%s): %v", rel, err)
			}
		}
	}
	calls := env.remote.RemoteCalls()
	if calls != 0 {
		b.Fatalf("expected 0 remote calls for uncached open+fstat+close, got %d", calls)
	}
	b.ReportMetric(float64(totalFiles*b.N)/b.Elapsed().Seconds(), "files/s")
	b.ReportMetric(float64(calls)/float64(b.N), "remote-calls/op")
}

func BenchmarkFUSEBulkWriteSmallFiles(b *testing.B) {
	const (
		dirs        = 10
		filesPerDir = 20
		fileSize    = 4096
		totalFiles  = dirs * filesPerDir
	)
	payload := bytes.Repeat([]byte("W"), fileSize)
	mtime := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	writeAll := func(b *testing.B, root string, onCleanup func(string)) {
		b.Helper()
		b.SetBytes(int64(totalFiles * fileSize))
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			b.StopTimer()
			iterDir := fmt.Sprintf("write-%d", i)
			base := filepath.Join(root, iterDir)
			for d := range dirs {
				if err := os.MkdirAll(filepath.Join(base, fmt.Sprintf("d-%02d", d)), 0o755); err != nil {
					b.Fatal(err)
				}
			}
			b.StartTimer()
			for d := range dirs {
				for f := range filesPerDir {
					p := filepath.Join(base, fmt.Sprintf("d-%02d/f-%03d.bin", d, f))
					if err := os.WriteFile(p, payload, 0o644); err != nil {
						b.Fatal(err)
					}
					if err := os.Chmod(p, 0o644); err != nil {
						b.Fatal(err)
					}
					if err := os.Chtimes(p, mtime, mtime); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.StopTimer()
			if onCleanup != nil {
				onCleanup(base)
			}
			b.StartTimer()
		}
		b.ReportMetric(float64(totalFiles*b.N)/b.Elapsed().Seconds(), "files/s")
	}

	b.Run("odmnt", func(b *testing.B) {
		env := newBenchFUSEMount(b, benchMountOpts{
			putChunkDelay: 5 * time.Millisecond,
			writeBack:     50 * time.Millisecond,
		})
		writeAll(b, env.mountDir, func(base string) {
			_ = os.RemoveAll(base)
		})
	})

	b.Run("native", func(b *testing.B) {
		root := b.TempDir()
		writeAll(b, root, func(base string) {
			_ = os.RemoveAll(base)
		})
	})
}

func BenchmarkFUSEWriteAndUploadDrain(b *testing.B) {
	const (
		dirs        = 5
		filesPerDir = 20
		fileSize    = 4096
		totalFiles  = dirs * filesPerDir
	)
	payload := bytes.Repeat([]byte("U"), fileSize)
	env := newBenchFUSEMount(b, benchMountOpts{
		putChunkDelay: 2 * time.Millisecond,
		writeBack:     10 * time.Millisecond,
	})

	b.SetBytes(int64(totalFiles * fileSize))
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		b.StopTimer()
		base := filepath.Join(env.mountDir, fmt.Sprintf("drain-%d", i))
		for d := range dirs {
			if err := os.MkdirAll(filepath.Join(base, fmt.Sprintf("d-%02d", d)), 0o755); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()

		for d := range dirs {
			for f := range filesPerDir {
				p := filepath.Join(base, fmt.Sprintf("d-%02d/u-%03d.bin", d, f))
				if err := os.WriteFile(p, payload, 0o644); err != nil {
					b.Fatal(err)
				}
			}
		}
		if err := env.pfs.FlushPendingMutations(env.ctx); err != nil {
			b.Fatalf("FlushPendingMutations: %v", err)
		}
	}
	b.ReportMetric(float64(totalFiles*b.N)/b.Elapsed().Seconds(), "files/s")
}

func BenchmarkFUSEChmodChownRenameBurst(b *testing.B) {
	const (
		dirs        = 10
		filesPerDir = 20
		fileSize    = 2048
		totalFiles  = dirs * filesPerDir
	)
	payload := bytes.Repeat([]byte("R"), fileSize)
	mtime := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)

	burst := func(b *testing.B, root string, paths []string) {
		b.Helper()
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for i, rel := range paths {
				dst := filepath.Join(root, filepath.FromSlash(rel))
				tmp := filepath.Join(filepath.Dir(dst), "."+filepath.Base(dst)+".tmp")
				if err := os.WriteFile(tmp, payload, 0o600); err != nil {
					b.Fatal(err)
				}
				mode := os.FileMode(0o644)
				if i%2 == 1 {
					mode = 0o755
				}
				if err := os.Chmod(tmp, mode); err != nil {
					b.Fatal(err)
				}
				if err := os.Chtimes(tmp, mtime, mtime); err != nil {
					b.Fatal(err)
				}
				if err := os.Rename(tmp, dst); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.ReportMetric(float64(totalFiles*b.N)/b.Elapsed().Seconds(), "files/s")
	}

	b.Run("odmnt", func(b *testing.B) {
		env := newBenchFUSEMount(b, benchMountOpts{
			putChunkDelay: 5 * time.Millisecond,
			writeBack:     50 * time.Millisecond,
		})
		// Seed 500 permission overrides across 25 dirs x 20 files, then operate on the first 200.
		allPaths := seedBenchFUSETree(b, env, 25, 20, fileSize, true, 500, true)
		burst(b, env.mountDir, allPaths[:totalFiles])
	})

	b.Run("native", func(b *testing.B) {
		root := b.TempDir()
		paths := seedNativeTree(b, root, dirs, filesPerDir, fileSize)
		burst(b, root, paths)
	})
}

func BenchmarkFUSECombinedWorkload(b *testing.B) {
	const (
		dirs        = 50
		filesPerDir = 30
		fileSize    = 2048
	)
	env := newBenchFUSEMount(b, benchMountOpts{
		putChunkDelay: 2 * time.Millisecond,
		writeBack:     20 * time.Millisecond,
		withControl:   true,
		withSyncer:    true,
	})
	paths := seedBenchFUSETree(b, env, dirs, filesPerDir, fileSize, true, 200, true)
	// Add 10 uncached remote files for basis-file open+fstat+close probes.
	uncached := make([]string, 10)
	now := time.Now().UTC().Truncate(time.Second)
	uncachedPayload := bytes.Repeat([]byte("C"), fileSize)
	qxh, _, _ := blobcache.ComputeQuickXorHash(bytes.NewReader(uncachedPayload))
	var uncachedEntries []metadb.Entry
	for i := range uncached {
		rel := fmt.Sprintf("dir-00/uncached-%02d.bin", i)
		rawID := fmt.Sprintf("f-unc-%02d", i)
		itemID := env.graphSrv.DriveID + "#" + rawID
		uncached[i] = rel
		uncachedEntries = append(uncachedEntries, metadb.Entry{
			ItemID:       itemID,
			ParentID:     env.graphSrv.DriveID + "#d-00",
			Path:         rel,
			Name:         fmt.Sprintf("uncached-%02d.bin", i),
			Size:         fileSize,
			ModTime:      now,
			QuickXorHash: qxh,
			SyncState:    metadb.SyncClean,
			RemoteHash:   qxh,
			RemoteSize:   fileSize,
		})
		env.remote.SeedFile(rel, uncachedPayload, now)
		env.graphSrv.UpsertFile(rawID, "d-00", fmt.Sprintf("uncached-%02d.bin", i), uncachedPayload, now)
	}
	if err := env.store.UpsertEntries(env.ctx, uncachedEntries); err != nil {
		b.Fatal(err)
	}
	if err := env.sy.SyncOnce(env.ctx); err != nil {
		b.Fatal(err)
	}

	writePayload := bytes.Repeat([]byte("M"), fileSize)
	mtime := time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC)

	var totalStatusPolls atomic.Int64
	var maxStatusLatencyNs atomic.Int64

	b.ReportAllocs()
	b.ResetTimer()
	for iter := range b.N {
		workDone := make(chan struct{})
		errCh := make(chan error, 4)
		var rwWG sync.WaitGroup
		var auxWG sync.WaitGroup

		// 1. Reader: reads 100 cached files via FUSE.
		rwWG.Add(1)
		go func() {
			defer rwWG.Done()
			for i := range 100 {
				rel := paths[i]
				data, err := os.ReadFile(filepath.Join(env.mountDir, filepath.FromSlash(rel)))
				if err != nil {
					errCh <- fmt.Errorf("read %s: %w", rel, err)
					return
				}
				if len(data) == 0 {
					errCh <- fmt.Errorf("read %s: empty", rel)
					return
				}
			}
		}()

		// 2. Writer: 50 rsync-style temp-write + chmod + chtimes + rename + 10 uncached open+fstat+close.
		rwWG.Add(1)
		go func() {
			defer rwWG.Done()
			for i := range 50 {
				dst := filepath.Join(env.mountDir, filepath.FromSlash(paths[200+i]))
				tmp := filepath.Join(filepath.Dir(dst), "."+filepath.Base(dst)+".tmp")
				if err := os.WriteFile(tmp, writePayload, 0o600); err != nil {
					errCh <- fmt.Errorf("write %s: %w", tmp, err)
					return
				}
				mode := os.FileMode(0o644)
				if i%2 == 1 {
					mode = 0o755
				}
				if err := os.Chmod(tmp, mode); err != nil {
					errCh <- fmt.Errorf("chmod %s: %w", tmp, err)
					return
				}
				if err := os.Chtimes(tmp, mtime, mtime); err != nil {
					errCh <- fmt.Errorf("chtimes %s: %w", tmp, err)
					return
				}
				if err := os.Rename(tmp, dst); err != nil {
					errCh <- fmt.Errorf("rename %s -> %s: %w", tmp, dst, err)
					return
				}
			}
			for _, rel := range uncached {
				f, err := os.Open(filepath.Join(env.mountDir, filepath.FromSlash(rel)))
				if err != nil {
					errCh <- fmt.Errorf("open uncached %s: %w", rel, err)
					return
				}
				if _, err := f.Stat(); err != nil {
					_ = f.Close()
					errCh <- fmt.Errorf("stat uncached %s: %w", rel, err)
					return
				}
				_ = f.Close()
			}
		}()

		// 3. Status poller: calls IPC Status every 20ms until reader/writer complete.
		auxWG.Add(1)
		go func() {
			defer auxWG.Done()
			ticker := time.NewTicker(20 * time.Millisecond)
			defer ticker.Stop()
			for {
				sStart := time.Now()
				if _, err := env.cli.Status(env.ctx); err != nil {
					errCh <- fmt.Errorf("status: %w", err)
					return
				}
				lat := time.Since(sStart).Nanoseconds()
				for {
					cur := maxStatusLatencyNs.Load()
					if lat <= cur || maxStatusLatencyNs.CompareAndSwap(cur, lat) {
						break
					}
				}
				totalStatusPolls.Add(1)
				select {
				case <-workDone:
					return
				case <-ticker.C:
				}
			}
		}()

		// 4. Delta syncer: runs 2 /delta cycles with a remote file + .odmnt.perm update.
		auxWG.Add(1)
		go func() {
			defer auxWG.Done()
			for c := range 2 {
				updTime := now.Add(time.Duration(iter*10+c+1) * time.Second)
				body := []byte(fmt.Sprintf("remote update iter=%d cycle=%d", iter, c))
				env.graphSrv.UpsertFile("f-49-000", "d-49", "file-000.bin", body, updTime)
				env.remote.SeedFile("dir-49/file-000.bin", body, updTime)
				permBytes, err := pinfs.MarshalPermFile(pinfs.PermFile{
					Version: 1,
					Self:    &pinfs.PermRule{Mode: "0750", UpdatedAt: updTime.UnixNano()},
				})
				if err != nil {
					errCh <- fmt.Errorf("marshal perm: %w", err)
					return
				}
				env.graphSrv.UpsertFile("f-49-perm", "d-49", pinfs.PermMetaFileName, permBytes, updTime)
				env.remote.SeedFile("dir-49/"+pinfs.PermMetaFileName, permBytes, updTime)
				if err := env.sy.SyncOnce(env.ctx); err != nil {
					errCh <- fmt.Errorf("SyncOnce cycle %d: %w", c, err)
					return
				}
			}
		}()

		rwWG.Wait()
		close(workDone)
		auxWG.Wait()
		close(errCh)
		for err := range errCh {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(totalStatusPolls.Load())/float64(b.N), "status-polls/op")
	b.ReportMetric(float64(maxStatusLatencyNs.Load())/1e6, "max-status-ms")
}

func BenchmarkFUSEDirPermRenameRmdir(b *testing.B) {
	const numDirs = 50

	run := func(b *testing.B, root string) {
		b.Helper()
		b.ReportAllocs()
		b.ResetTimer()
		for iter := range b.N {
			for d := range numDirs {
				dirA := filepath.Join(root, fmt.Sprintf("bench-dir-%d-%02d-a", iter, d))
				dirB := filepath.Join(root, fmt.Sprintf("bench-dir-%d-%02d-b", iter, d))
				if err := os.Mkdir(dirA, 0o755); err != nil {
					b.Fatal(err)
				}
				if err := os.Chmod(dirA, 0o750); err != nil {
					b.Fatal(err)
				}
				if err := os.Chmod(dirA, 0o755); err != nil {
					b.Fatal(err)
				}
				if err := os.Rename(dirA, dirB); err != nil {
					b.Fatal(err)
				}
				if err := os.Remove(dirB); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.ReportMetric(float64(numDirs*b.N)/b.Elapsed().Seconds(), "dirs/s")
	}

	b.Run("odmnt", func(b *testing.B) {
		env := newBenchFUSEMount(b, benchMountOpts{})
		seedBenchFUSETree(b, env, 25, 20, 1024, true, 500, true)
		run(b, env.mountDir)
	})

	b.Run("native", func(b *testing.B) {
		root := b.TempDir()
		seedNativeTree(b, root, 25, 20, 1024)
		run(b, root)
	})
}

func BenchmarkFUSEUncachedReadOverQuota(b *testing.B) {
	const (
		dirs          = 20
		filesPerDir   = 20
		fileSize      = 4096
		baselineCount = 40  // 160 KiB > 128 KiB cap
		readCount     = 100 // paths[40:140]
	)

	env := newBenchFUSEMount(b, benchMountOpts{
		maxCacheBytes: 128 * 1024,
		writeBack:     50 * time.Millisecond,
	})
	paths := seedBenchFUSETree(b, env, dirs, filesPerDir, fileSize, false, 0, true)
	payload := bytes.Repeat([]byte("D"), fileSize)
	qxh, _, err := blobcache.ComputeQuickXorHash(bytes.NewReader(payload))
	if err != nil {
		b.Fatal(err)
	}
	old := time.Now().UTC().Add(-time.Hour)

	seedBaseline := func() {
		for _, rel := range paths[:baselineCount] {
			e, gErr := env.store.GetByPath(env.ctx, rel)
			if gErr != nil || e == nil {
				b.Fatalf("GetByPath(%s): %v", rel, gErr)
			}
			if !env.cache.HasValidBlob(env.ctx, e.ItemID, "") {
				blobPath, rec, bErr := env.cache.EnsureWritableBlob(env.ctx, e.ItemID, true)
				if bErr != nil {
					b.Fatal(bErr)
				}
				if wErr := os.WriteFile(blobPath, payload, 0o600); wErr != nil {
					b.Fatal(wErr)
				}
				rec.DiskSize = fileSize
				rec.QuickXorHash = qxh
				rec.State = metadb.BlobHydrated
				rec.LastAccess = old
				rec.UpdatedAt = old
				if uErr := env.store.UpsertBlob(env.ctx, *rec); uErr != nil {
					b.Fatal(uErr)
				}
			} else {
				_ = env.store.TouchBlob(env.ctx, e.ItemID, old)
			}
		}
	}
	seedBaseline()

	churnA := filepath.Join(env.mountDir, "churn-a")
	churnB := filepath.Join(env.mountDir, "churn-b")
	if err := os.Mkdir(churnA, 0o755); err != nil {
		b.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(churnA, "c.bin"), []byte("x"), 0o644); err != nil {
		b.Fatal(err)
	}

	var maxReadNs atomic.Int64
	b.SetBytes(int64(readCount * fileSize))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		stopChurn := make(chan struct{})
		churnDone := make(chan struct{})
		churnErr := make(chan error, 1)
		go func() {
			defer close(churnDone)
			toB := true
			for {
				select {
				case <-stopChurn:
					return
				default:
				}
				var err error
				if toB {
					err = os.Rename(churnA, churnB)
				} else {
					err = os.Rename(churnB, churnA)
				}
				if err != nil {
					churnErr <- err
					return
				}
				toB = !toB
			}
		}()

		for _, rel := range paths[baselineCount : baselineCount+readCount] {
			rStart := time.Now()
			data, rErr := os.ReadFile(filepath.Join(env.mountDir, filepath.FromSlash(rel)))
			if rErr != nil || len(data) != fileSize {
				close(stopChurn)
				<-churnDone
				b.Fatalf("ReadFile(%s): len=%d err=%v", rel, len(data), rErr)
			}
			lat := time.Since(rStart).Nanoseconds()
			for {
				cur := maxReadNs.Load()
				if lat <= cur || maxReadNs.CompareAndSwap(cur, lat) {
					break
				}
			}
		}

		close(stopChurn)
		<-churnDone
		select {
		case err := <-churnErr:
			b.Fatalf("churn rename failed: %v", err)
		default:
		}

		b.StopTimer()
		if _, statErr := os.Stat(churnB); statErr == nil {
			_ = os.Rename(churnB, churnA)
		}
		for _, rel := range paths[baselineCount : baselineCount+readCount] {
			if e, gErr := env.store.GetByPath(env.ctx, rel); gErr == nil && e != nil {
				_ = env.cache.RemoveBlob(env.ctx, e.ItemID)
			}
		}
		seedBaseline()
		b.StartTimer()
	}
	b.ReportMetric(float64(readCount*b.N)/b.Elapsed().Seconds(), "files/s")
	b.ReportMetric(float64(maxReadNs.Load())/1e6, "max-read-ms")
}
