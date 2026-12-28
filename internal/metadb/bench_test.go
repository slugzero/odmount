package metadb

import (
	"context"
	"fmt"
	"path"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func seedBenchStore(b *testing.B, numFiles int) *SQLiteStore {
	b.Helper()
	ctx := context.Background()
	store, err := OpenSQLite(filepath.Join(b.TempDir(), "bench.db"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = store.Close() })

	now := time.Now().UTC().Truncate(time.Second)
	old := now.Add(-10 * time.Minute)

	const numDirs = 50
	entries := make([]Entry, 0, numDirs+numFiles+44)
	blobs := make([]BlobRecord, 0, numFiles+2)

	// Root-owned ancestor dir + non-root child override.
	entries = append(entries,
		Entry{ItemID: "d-rootvault", Path: "RootVault", IsDir: true, ModTime: now},
		Entry{ItemID: "d-rootvault-shared", ParentID: "d-rootvault", Path: "RootVault/Shared", Name: "Shared", IsDir: true, ModTime: now},
		Entry{ItemID: "f-rootvault-key", ParentID: "d-rootvault", Path: "RootVault/secret.key", Name: "secret.key", Size: 2048, ModTime: now, SyncState: SyncClean},
		Entry{ItemID: "f-rootvault-pub", ParentID: "d-rootvault-shared", Path: "RootVault/Shared/public.txt", Name: "public.txt", Size: 2048, ModTime: now, SyncState: SyncClean},
	)
	blobs = append(blobs,
		BlobRecord{ItemID: "f-rootvault-key", BlobKey: "bk-rv-key", DiskSize: 2048, State: BlobHydrated, LastAccess: old, UpdatedAt: old},
		BlobRecord{ItemID: "f-rootvault-pub", BlobKey: "bk-rv-pub", DiskSize: 2048, State: BlobHydrated, LastAccess: old, UpdatedAt: old},
	)

	for d := range numDirs {
		dirPath := fmt.Sprintf("Dir-%02d", d)
		entries = append(entries, Entry{
			ItemID:  fmt.Sprintf("d-%02d", d),
			Path:    dirPath,
			Name:    dirPath,
			IsDir:   true,
			ModTime: now,
		})
	}

	// 40 uncached pinned files across PinDir-00..39 (> 32 threshold).
	for i := range 40 {
		dir := fmt.Sprintf("PinDir-%02d", i)
		p := dir + "/missing.bin"
		entries = append(entries,
			Entry{ItemID: fmt.Sprintf("d-pin-%02d", i), Path: dir, Name: dir, IsDir: true, ModTime: now},
			Entry{ItemID: fmt.Sprintf("f-pin-%02d", i), ParentID: fmt.Sprintf("d-pin-%02d", i), Path: p, Name: "missing.bin", Size: 1024, ModTime: now, SyncState: SyncClean},
		)
	}

	for i := range numFiles {
		d := i % numDirs
		dirID := fmt.Sprintf("d-%02d", d)
		p := fmt.Sprintf("Dir-%02d/file-%05d.bin", d, i)
		itemID := fmt.Sprintf("f-%05d", i)
		syncState := SyncClean
		switch {
		case i%100 == 1:
			syncState = SyncDirtyContent
		case i%100 == 2:
			itemID = fmt.Sprintf("local:f-%05d", i)
		case i%100 == 3:
			itemID = fmt.Sprintf("pending:f-%05d", i)
			syncState = SyncDirtyNew
		}
		entries = append(entries, Entry{
			ItemID:       itemID,
			ParentID:     dirID,
			Path:         p,
			Name:         path.Base(p),
			Size:         4096,
			ModTime:      now,
			QuickXorHash: "0123456789abcdef0123456789abcdef01234567",
			SyncState:    syncState,
		})
		if i%100 == 4 {
			// Stale orphan blob with no matching entry row.
			blobs = append(blobs, BlobRecord{
				ItemID:     fmt.Sprintf("orphan-%05d", i),
				BlobKey:    fmt.Sprintf("bk-orph-%05d", i),
				DiskSize:   512,
				State:      BlobHydrated,
				LastAccess: old,
				UpdatedAt:  old,
			})
			continue
		}
		blobs = append(blobs, BlobRecord{
			ItemID:       itemID,
			BlobKey:      fmt.Sprintf("bk-%05d", i),
			DiskSize:     4096,
			QuickXorHash: "0123456789abcdef0123456789abcdef01234567",
			State:        BlobHydrated,
			LastAccess:   old.Add(time.Duration(i%600) * time.Second),
			UpdatedAt:    old,
		})
	}

	if err := store.UpsertEntries(ctx, entries); err != nil {
		b.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, "d-rootvault", EncodeExplicitPermMode(0o700), "root", "root", 100); err != nil {
		b.Fatal(err)
	}
	if _, err := store.UpdateEntryPermissions(ctx, "d-rootvault-shared", EncodeExplicitPermMode(0o755), "alice", "users", 200); err != nil {
		b.Fatal(err)
	}
	for i := range 40 {
		if err := store.SetPin(ctx, fmt.Sprintf("PinDir-%02d", i), true); err != nil {
			b.Fatal(err)
		}
	}
	// Seed 500 explicit permission overrides using idx_entries_perm_overrides_cov.
	tx, err := store.writeDB.BeginTx(ctx, nil)
	if err != nil {
		b.Fatal(err)
	}
	for i := range 500 {
		idx := i * (numFiles / 500)
		if idx%100 == 2 || idx%100 == 3 {
			idx++
		}
		id := fmt.Sprintf("f-%05d", idx)
		if _, err := tx.ExecContext(ctx, `UPDATE entries SET perm_mode = ?, perm_updated_ns = ? WHERE item_id = ?`, int64(EncodeExplicitPermMode(0o755)), int64(1000+i), id); err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	tx, err = store.writeDB.BeginTx(ctx, nil)
	if err != nil {
		b.Fatal(err)
	}
	stmt, err := tx.PrepareContext(ctx, `
INSERT INTO blobs (item_id, blob_key, disk_size, quick_xor_hash, state, last_access_ns, updated_at_ns)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(item_id) DO UPDATE SET
	blob_key = excluded.blob_key,
	disk_size = excluded.disk_size,
	quick_xor_hash = excluded.quick_xor_hash,
	state = excluded.state,
	last_access_ns = excluded.last_access_ns,
	updated_at_ns = excluded.updated_at_ns`)
	if err != nil {
		_ = tx.Rollback()
		b.Fatal(err)
	}
	for _, rec := range blobs {
		if _, err := stmt.ExecContext(ctx, rec.ItemID, rec.BlobKey, rec.DiskSize, rec.QuickXorHash, string(rec.State), rec.LastAccess.UnixNano(), rec.UpdatedAt.UnixNano()); err != nil {
			_ = stmt.Close()
			_ = tx.Rollback()
			b.Fatal(err)
		}
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	if err := store.reloadPinsAndRootOwner(ctx); err != nil {
		b.Fatal(err)
	}
	store.invalidateStatsCache()
	return store
}

func BenchmarkMetadbGetCacheStatsCold(b *testing.B) {
	ctx := context.Background()
	store := seedBenchStore(b, 10000)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		store.invalidateStatsCache()
		b.StartTimer()
		if _, err := store.GetCacheStats(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMetadbGetCacheStatsWarm(b *testing.B) {
	ctx := context.Background()
	store := seedBenchStore(b, 10000)
	if _, err := store.GetCacheStats(ctx); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := store.GetCacheStats(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMetadbGetCacheStatsConcurrentCold(b *testing.B) {
	ctx := context.Background()
	store := seedBenchStore(b, 10000)
	const callers = 8
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		store.invalidateStatsCache()
		store.cacheStatsScans.Store(0)
		start := make(chan struct{})
		var wg sync.WaitGroup
		errCh := make(chan error, callers)
		b.StartTimer()
		for range callers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if _, err := store.GetCacheStats(ctx); err != nil {
					errCh <- err
				}
			}()
		}
		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			b.Fatal(err)
		}
		if scans := store.cacheStatsScans.Load(); scans != 1 {
			b.Fatalf("expected 1 singleflight scan across %d callers, got %d", callers, scans)
		}
	}
}

func BenchmarkMetadbListEvictableBlobsLRU(b *testing.B) {
	ctx := context.Background()
	store := seedBenchStore(b, 10000)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		out, err := store.ListEvictableBlobsLRU(ctx)
		if err != nil || len(out) == 0 {
			b.Fatalf("ListEvictableBlobsLRU: len=%d err=%v", len(out), err)
		}
	}
}

func BenchmarkMetadbCountPendingPinnedFilesCold(b *testing.B) {
	ctx := context.Background()
	store := seedBenchStore(b, 10000)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		store.invalidateStatsCache()
		b.StartTimer()
		cnt, err := store.CountPendingPinnedFiles(ctx)
		if err != nil || cnt != 40 {
			b.Fatalf("CountPendingPinnedFiles: cnt=%d err=%v", cnt, err)
		}
	}
}

func BenchmarkMetadbListPendingPinnedFiles(b *testing.B) {
	ctx := context.Background()
	store := seedBenchStore(b, 10000)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		list, err := store.ListPendingPinnedFiles(ctx)
		if err != nil || len(list) != 40 {
			b.Fatalf("ListPendingPinnedFiles: len=%d err=%v", len(list), err)
		}
	}
}

func BenchmarkMetadbListPermissionOverrides(b *testing.B) {
	ctx := context.Background()
	store := seedBenchStore(b, 10000)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		ov, err := store.ListPermissionOverrides(ctx)
		if err != nil || len(ov) < 500 {
			b.Fatalf("ListPermissionOverrides: len=%d err=%v", len(ov), err)
		}
	}
}

func BenchmarkMetadbLookupChildWarm(b *testing.B) {
	ctx := context.Background()
	store := seedBenchStore(b, 10000)
	// Warm hit and miss.
	_, _, _ = store.LookupChild(ctx, "Dir-00/file-00000.bin", "Dir-00/file-00000.bin.rclonelink")
	_, _, _ = store.LookupChild(ctx, "Dir-00/missing.bin", "Dir-00/missing.bin.rclonelink")
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if d, _, err := store.LookupChild(ctx, "Dir-00/file-00000.bin", "Dir-00/file-00000.bin.rclonelink"); err != nil || d == nil {
			b.Fatalf("LookupChild hit: d=%v err=%v", d, err)
		}
		if d, _, err := store.LookupChild(ctx, "Dir-00/missing.bin", "Dir-00/missing.bin.rclonelink"); err != nil || d != nil {
			b.Fatalf("LookupChild miss: d=%v err=%v", d, err)
		}
	}
}

func BenchmarkMetadbListChildrenWithBlobs(b *testing.B) {
	ctx := context.Background()
	store := seedBenchStore(b, 10000)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		children, err := store.ListChildrenWithBlobs(ctx, "Dir-00", ".rclonelink")
		if err != nil || len(children) != 200 {
			b.Fatalf("ListChildrenWithBlobs: len=%d err=%v", len(children), err)
		}
	}
}

func BenchmarkMetadbStatsUnderInvalidationChurn(b *testing.B) {
	ctx := context.Background()
	store := seedBenchStore(b, 10000)
	now := time.Now().UTC().Truncate(time.Second)
	if err := store.UpsertEntries(ctx, []Entry{
		{ItemID: "d-churn", Path: "ChurnDirA", Name: "ChurnDirA", IsDir: true, ModTime: now},
		{ItemID: "f-churn", ParentID: "d-churn", Path: "ChurnDirA/c.bin", Name: "c.bin", Size: 16, ModTime: now, SyncState: SyncClean},
	}); err != nil {
		b.Fatal(err)
	}

	const (
		readers       = 4
		pairsPerRead  = 4
		queriesPerRun = readers * pairsPerRead * 2
	)
	var maxQueryNs atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		stopChurn := make(chan struct{})
		churnDone := make(chan struct{})
		churnErr := make(chan error, 1)
		go func() {
			defer close(churnDone)
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			toB := true
			for {
				select {
				case <-stopChurn:
					return
				case <-ticker.C:
					nextName := "ChurnDirA"
					if toB {
						nextName = "ChurnDirB"
					}
					if _, err := store.RenameEntry(ctx, "d-churn", nextName, nextName); err != nil {
						churnErr <- err
						return
					}
					toB = !toB
				}
			}
		}()

		var wg sync.WaitGroup
		readErr := make(chan error, readers)
		for range readers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range pairsPerRead {
					t0 := time.Now()
					if _, err := store.GetCacheStats(ctx); err != nil {
						readErr <- fmt.Errorf("GetCacheStats: %w", err)
						return
					}
					lat := time.Since(t0).Nanoseconds()
					for {
						cur := maxQueryNs.Load()
						if lat <= cur || maxQueryNs.CompareAndSwap(cur, lat) {
							break
						}
					}

					t1 := time.Now()
					cnt, err := store.CountPendingPinnedFiles(ctx)
					if err != nil || cnt != 40 {
						readErr <- fmt.Errorf("CountPendingPinnedFiles: cnt=%d err=%v", cnt, err)
						return
					}
					lat = time.Since(t1).Nanoseconds()
					for {
						cur := maxQueryNs.Load()
						if lat <= cur || maxQueryNs.CompareAndSwap(cur, lat) {
							break
						}
					}
				}
			}()
		}
		wg.Wait()
		close(stopChurn)
		<-churnDone
		close(readErr)
		for err := range readErr {
			b.Fatal(err)
		}
		select {
		case err := <-churnErr:
			b.Fatalf("churn rename failed: %v", err)
		default:
		}

		b.StopTimer()
		if e, gErr := store.GetByID(ctx, "d-churn"); gErr == nil && e != nil && e.Path != "ChurnDirA" {
			_, _ = store.RenameEntry(ctx, "d-churn", "ChurnDirA", "ChurnDirA")
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(queriesPerRun*b.N)/b.Elapsed().Seconds(), "queries/s")
	b.ReportMetric(float64(maxQueryNs.Load())/1e6, "max-query-ms")
}
