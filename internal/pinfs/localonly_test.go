package pinfs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"

	"github.com/SlugZero/odmount/internal/blobcache"
	"github.com/SlugZero/odmount/internal/metadb"
)

func TestIsLocalOnlyPath(t *testing.T) {
	for p, want := range map[string]bool{
		".Trash-1000":              true,
		".trash-0/files/a.txt":     true,
		"/.Trash-1000/info/x":      true,
		"Docs/.Trash-1000":         false,
		".Trash":                   false,
		".Trash-abc":               false,
		"Docs/file.txt":            false,
		"":                         false,
		".Trash-1000-backup/x.txt": false,
	} {
		if got := IsLocalOnlyPath(p); got != want {
			t.Errorf("IsLocalOnlyPath(%q) = %v, want %v", p, got, want)
		}
	}
}

func TestLocalOnlyTrashNeverTouchesRemoteAndRoundTrips(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, cache := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)
	remote.SeedFile("Docs/report.txt", []byte("quarterly numbers"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}
	remote.ResetCalls()

	// Local-only directories and files are created without any remote call.
	if err := pfs.Mkdir(ctx, ".Trash-1000/files"); err != nil {
		t.Fatalf("Mkdir trash: %v", err)
	}
	payload := []byte("trashinfo")
	info := object.NewStaticObjectInfo(".Trash-1000/info/x.trashinfo", now, int64(len(payload)), true, nil, nil)
	created, err := pfs.Put(ctx, bytes.NewReader(payload), info)
	if err != nil {
		t.Fatalf("Put into trash: %v", err)
	}
	if remote.RemoteCalls() != 0 {
		t.Fatalf("expected zero remote calls for local-only trash, got %d", remote.RemoteCalls())
	}
	if !strings.HasPrefix(created.(fs.IDer).ID(), blobcache.LocalItemPrefix) {
		t.Fatalf("expected local item id, got %q", created.(fs.IDer).ID())
	}
	if _, ok := remote.ReadSeededFile(".Trash-1000/info/x.trashinfo"); ok {
		t.Fatal("local-only file leaked to remote")
	}

	// Hydrate Docs/report.txt locally first so trashing tests the local-copy path.
	src, err := pfs.NewObject(ctx, "Docs/report.txt")
	if err != nil {
		t.Fatal(err)
	}
	hrc, err := src.Open(ctx)
	if err != nil {
		t.Fatalf("hydrate report.txt: %v", err)
	}
	_, _ = io.ReadAll(hrc)
	_ = hrc.Close()
	if !pfs.isEntryAvailableLocally(ctx, mustGetByPath(t, store, "Docs/report.txt")) {
		t.Fatal("expected Docs/report.txt hydrated locally before trashing")
	}

	trashed, err := pfs.Move(ctx, src, ".Trash-1000/files/report.txt")
	if err != nil {
		t.Fatalf("Move into trash: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations after trashing: %v", err)
	}
	if _, ok := remote.ReadSeededFile("Docs/report.txt"); ok {
		t.Fatal("expected remote copy removed after trashing")
	}
	rc, err := trashed.Open(ctx)
	if err != nil {
		t.Fatalf("Open trashed: %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != "quarterly numbers" {
		t.Fatalf("unexpected trashed content %q", got)
	}

	// Local blobs are never LRU-evictable.
	evictable, err := store.ListEvictableBlobsLRU(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range evictable {
		if strings.HasPrefix(b.ItemID, blobcache.LocalItemPrefix) {
			t.Fatalf("local-only blob %s must not be evictable", b.ItemID)
		}
	}
	if _, err := cache.EvictPath(ctx, ".Trash-1000"); err != nil {
		t.Fatalf("EvictPath: %v", err)
	}
	if !cache.HasValidBlob(ctx, trashed.(fs.IDer).ID(), "") {
		t.Fatal("EvictPath must not delete local-only blobs")
	}

	// Renaming a directory inside the trash is metadata-only.
	remote.ResetCalls()
	if err := pfs.DirMove(ctx, pfs, ".Trash-1000/files", ".Trash-1000/files2"); err != nil {
		t.Fatalf("DirMove inside trash: %v", err)
	}
	if remote.RemoteCalls() != 0 {
		t.Fatalf("expected zero remote calls renaming inside trash, got %d", remote.RemoteCalls())
	}
	// Crossing the boundary requests per-file fallback.
	if err := pfs.DirMove(ctx, pfs, ".Trash-1000/files2", "Restored"); !errors.Is(err, fs.ErrorCantDirMove) {
		t.Fatalf("expected ErrorCantDirMove across boundary, got %v", err)
	}

	// Restore uploads the file again and drops the local copy.
	inTrash, err := pfs.NewObject(ctx, ".Trash-1000/files2/report.txt")
	if err != nil {
		t.Fatal(err)
	}
	restored, err := pfs.Move(ctx, inTrash, "Docs/report.txt")
	if err != nil {
		t.Fatalf("restore Move: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatalf("FlushPendingMutations after restore: %v", err)
	}
	if data, ok := remote.ReadSeededFile("Docs/report.txt"); !ok || string(data) != "quarterly numbers" {
		t.Fatalf("expected restored remote file, got ok=%v data=%q", ok, data)
	}
	restoredObj, err := pfs.NewObject(ctx, "Docs/report.txt")
	if err != nil {
		t.Fatalf("NewObject restored: %v", err)
	}
	if strings.HasPrefix(restoredObj.(fs.IDer).ID(), blobcache.LocalItemPrefix) || strings.HasPrefix(restoredObj.(fs.IDer).ID(), blobcache.PendingItemPrefix) {
		t.Fatalf("restored file must have a permanent remote item id, got %q", restoredObj.(fs.IDer).ID())
	}
	_ = restored
	if _, err := pfs.NewObject(ctx, ".Trash-1000/files2/report.txt"); !errors.Is(err, fs.ErrorObjectNotFound) {
		t.Fatalf("expected trash entry gone after restore, got %v", err)
	}

	// Emptying the trash removes local files and directories without remote calls.
	remote.ResetCalls()
	infoObj, err := pfs.NewObject(ctx, ".Trash-1000/info/x.trashinfo")
	if err != nil {
		t.Fatal(err)
	}
	if err := infoObj.Remove(ctx); err != nil {
		t.Fatalf("Remove local file: %v", err)
	}
	if err := pfs.Rmdir(ctx, ".Trash-1000/info"); err != nil {
		t.Fatalf("Rmdir local dir: %v", err)
	}
	if _, err := store.GetByPath(ctx, ".Trash-1000/info"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected local dir removed, got %v", err)
	}
	if remote.RemoteCalls() != 0 {
		t.Fatalf("expected zero remote calls emptying trash, got %d", remote.RemoteCalls())
	}
}

type fakeRemoteRestorer struct {
	calls        int
	lastID       string
	lastParentID string
	lastName     string
	returnErr    error
	returnEntry  *metadb.Entry
}

func (f *fakeRemoteRestorer) RestoreItem(_ context.Context, remoteItemID, targetParentID, targetName string) (*metadb.Entry, error) {
	f.calls++
	f.lastID = remoteItemID
	f.lastParentID = targetParentID
	f.lastName = targetName
	if f.returnErr != nil {
		return nil, f.returnErr
	}
	if f.returnEntry != nil {
		cp := *f.returnEntry
		return &cp, nil
	}
	return &metadb.Entry{ItemID: remoteItemID, Name: targetName, SyncState: metadb.SyncClean}, nil
}

func mustGetByPath(t *testing.T, store metadb.Store, p string) metadb.Entry {
	t.Helper()
	e, err := store.GetByPath(context.Background(), p)
	if err != nil {
		t.Fatalf("GetByPath(%q): %v", p, err)
	}
	return *e
}

func TestRemoteTrashReferenceNoDownloadRestoreAndRetention(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, cache := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	restorer := &fakeRemoteRestorer{}
	pfs.SetRemoteRestorer(restorer)

	remote.SeedFile("Cloud/big.bin", bytes.Repeat([]byte("CLOUD"), 100), now)
	remote.SeedFile("Cloud/pending.bin", []byte("undo-offline"), now)
	remote.SeedFile("Cloud/gone.bin", []byte("purged-on-web"), now)
	remote.SeedFile("Cloud/expire.bin", []byte("expired-item"), now)
	remote.SeedFile("Mixed/cached.txt", []byte("local-data"), now)
	remote.SeedFile("Mixed/uncached.txt", []byte("remote-only-data"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}

	// Hydrate only Mixed/cached.txt locally.
	cachedEntry := mustGetByPath(t, store, "Mixed/cached.txt")
	if fh, _, err := pfs.OpenLocalFD(ctx, cachedEntry.ItemID, syscall.O_RDONLY); err != nil {
		t.Fatal(err)
	} else {
		_ = fh.Close()
	}

	// 1. Trashing uncached remote file does NOT download it, creates remote_trash ref, returns ENODATA on open.
	remote.ResetCalls()
	bigEntry := mustGetByPath(t, store, "Cloud/big.bin")
	trashedBig, err := pfs.RenameEntryAsync(ctx, "Cloud/big.bin", ".Trash-1000/files/big.bin")
	if err != nil {
		t.Fatalf("trash Cloud/big.bin: %v", err)
	}
	if remote.RemoteCalls() != 0 {
		t.Fatalf("expected 0 synchronous remote calls when trashing uncached file (no download!), got %d", remote.RemoteCalls())
	}
	if cache.HasValidBlob(ctx, trashedBig.ItemID, "") {
		t.Fatal("uncached trashed file must NOT create a local blob")
	}
	ref, err := store.GetRemoteTrash(ctx, trashedBig.ItemID)
	if err != nil || ref.RemoteItemID != bigEntry.ItemID || ref.RemotePath != "Cloud/big.bin" {
		t.Fatalf("unexpected remote_trash record: %+v err=%v", ref, err)
	}
	if d := ref.ExpiresAt.Sub(ref.TrashedAt); d < 29*24*time.Hour || d > 31*24*time.Hour {
		t.Fatalf("expected ~30d personal retention window, got %v", d)
	}
	if _, _, err := pfs.OpenLocalFD(ctx, trashedBig.ItemID, syscall.O_RDONLY); !errors.Is(err, syscall.ENODATA) {
		t.Fatalf("expected ENODATA opening remote-trashed reference, got %v", err)
	}

	// 2. Restore after tombstone flush calls RemoteRestorer.RestoreItem (no download, no upload).
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := remote.ReadSeededFile("Cloud/big.bin"); ok {
		t.Fatal("expected Cloud/big.bin deleted into OneDrive recycle bin")
	}
	restorer.returnEntry = &metadb.Entry{ItemID: bigEntry.ItemID, Size: 500, ModTime: now, QuickXorHash: bigEntry.QuickXorHash}
	restoredBig, err := pfs.RenameEntryAsync(ctx, ".Trash-1000/files/big.bin", "Cloud/big.bin")
	if err != nil {
		t.Fatalf("restore big.bin: %v", err)
	}
	if restorer.calls != 1 || restorer.lastID != bigEntry.ItemID || restorer.lastName != "big.bin" {
		t.Fatalf("unexpected RestoreItem call: %+v", restorer)
	}
	if restoredBig.SyncState != metadb.SyncClean || restoredBig.ItemID != bigEntry.ItemID {
		t.Fatalf("expected clean restored hollow entry with original remote ID, got %+v", restoredBig)
	}
	if cache.HasValidBlob(ctx, restoredBig.ItemID, "") {
		t.Fatal("remote-only restore must not download file content")
	}
	if n, _ := store.CountRemoteTrash(ctx); n != 0 {
		t.Fatalf("expected remote_trash empty after restore, got %d", n)
	}

	// 3. Restoring BEFORE tombstone flushes works offline by canceling the tombstone directly.
	remote.SetOnline(false)
	pfs.SetOnline(false)
	pendingEntry := mustGetByPath(t, store, "Cloud/pending.bin")
	if _, err := pfs.RenameEntryAsync(ctx, "Cloud/pending.bin", ".Trash-1000/files/pending.bin"); err != nil {
		t.Fatalf("trash pending.bin offline: %v", err)
	}
	restoredPending, err := pfs.RenameEntryAsync(ctx, ".Trash-1000/files/pending.bin", "Cloud/pending.bin")
	if err != nil {
		t.Fatalf("restore pending.bin offline: %v", err)
	}
	if restoredPending.ItemID != pendingEntry.ItemID || restoredPending.SyncState != metadb.SyncClean {
		t.Fatalf("expected pending tombstone canceled back to clean original ID, got %+v", restoredPending)
	}
	if restorer.calls != 1 {
		t.Fatalf("offline pending-tombstone restore must not call RemoteRestorer, calls=%d", restorer.calls)
	}

	// 4. 404 on restore cleans up stale placeholder and matching .trashinfo.
	remote.SetOnline(true)
	pfs.SetOnline(true)
	if _, err := pfs.RenameEntryAsync(ctx, "Cloud/gone.bin", ".Trash-1000/files/gone.bin"); err != nil {
		t.Fatal(err)
	}
	infoObj := object.NewStaticObjectInfo(".Trash-1000/info/gone.bin.trashinfo", now, 4, true, nil, nil)
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("info")), infoObj); err != nil {
		t.Fatal(err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	restorer.returnErr = fs.ErrorObjectNotFound
	if _, err := pfs.RenameEntryAsync(ctx, ".Trash-1000/files/gone.bin", "Cloud/gone.bin"); !errors.Is(err, fs.ErrorObjectNotFound) {
		t.Fatalf("expected ErrorObjectNotFound on 404 restore, got %v", err)
	}
	restorer.returnErr = nil
	if _, err := store.GetByPath(ctx, ".Trash-1000/files/gone.bin"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected stale placeholder removed after 404 restore, err=%v", err)
	}
	if _, err := store.GetByPath(ctx, ".Trash-1000/info/gone.bin.trashinfo"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected matching .trashinfo removed after 404 restore, err=%v", err)
	}

	// 5. Trashing & restoring a mixed directory (1 clean cached + 1 dirty cached + 1 uncached child).
	remote.ResetCalls()
	mixedDir := mustGetByPath(t, store, "Mixed")
	cachedOrig := mustGetByPath(t, store, "Mixed/cached.txt")
	uncachedChild := mustGetByPath(t, store, "Mixed/uncached.txt")
	// Add a dirty local-only file inside Mixed/ (stay offline until after trashing so it remains dirty).
	remote.SetOnline(false)
	pfs.SetOnline(false)
	dirtyObj := object.NewStaticObjectInfo("Mixed/dirty.txt", now, 10, true, nil, nil)
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("dirty-data")), dirtyObj); err != nil {
		t.Fatalf("put Mixed/dirty.txt: %v", err)
	}
	if _, err := pfs.RenameEntryAsync(ctx, "Mixed", ".Trash-1000/files/Mixed"); err != nil {
		t.Fatalf("trash Mixed dir: %v", err)
	}
	remote.SetOnline(true)
	pfs.SetOnline(true)
	trCached := mustGetByPath(t, store, ".Trash-1000/files/Mixed/cached.txt")
	trUncached := mustGetByPath(t, store, ".Trash-1000/files/Mixed/uncached.txt")
	trDirty := mustGetByPath(t, store, ".Trash-1000/files/Mixed/dirty.txt")
	if !cache.HasValidBlob(ctx, trCached.ItemID, "") {
		t.Fatal("expected clean cached child blob preserved in local trash")
	}
	if !cache.HasValidBlob(ctx, trDirty.ItemID, "") {
		t.Fatal("expected dirty cached child blob preserved in local trash")
	}
	if cache.HasValidBlob(ctx, trUncached.ItemID, "") {
		t.Fatal("expected uncached child NOT downloaded when trashing folder")
	}
	if _, err := store.GetRemoteTrash(ctx, trCached.ItemID); err != nil {
		t.Fatalf("expected clean cached child in mixed dir to keep remote_trash link: %v", err)
	}
	if _, err := store.GetRemoteTrash(ctx, trDirty.ItemID); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected dirty child in mixed dir to have no remote_trash link, err=%v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	trCachedBlob, err := store.GetBlob(ctx, trCached.ItemID)
	if err != nil {
		t.Fatal(err)
	}
	restorer.calls = 0
	restorer.returnEntry = &metadb.Entry{ItemID: mixedDir.ItemID, IsDir: true, ModTime: now}
	if _, err := pfs.RenameEntryAsync(ctx, ".Trash-1000/files/Mixed", "Mixed"); err != nil {
		t.Fatalf("restore Mixed dir: %v", err)
	}
	if restorer.calls != 1 {
		t.Fatalf("expected 1 RestoreItem call for Mixed dir, got %d", restorer.calls)
	}
	restoredCached := mustGetByPath(t, store, "Mixed/cached.txt")
	if restoredCached.ItemID != cachedOrig.ItemID || restoredCached.SyncState != metadb.SyncClean {
		t.Fatalf("expected clean cached child restored with original remote ID and SyncClean, got %+v", restoredCached)
	}
	if movedBlob, err := store.GetBlob(ctx, restoredCached.ItemID); err != nil || movedBlob.BlobKey != trCachedBlob.BlobKey {
		t.Fatalf("expected clean cached child blob re-attached in place (blob_key=%s), rec=%+v err=%v", trCachedBlob.BlobKey, movedBlob, err)
	}
	restoredUncached := mustGetByPath(t, store, "Mixed/uncached.txt")
	if restoredUncached.ItemID != uncachedChild.ItemID || restoredUncached.SyncState != metadb.SyncClean {
		t.Fatalf("expected uncached child restored as hollow clean remote entry, got %+v", restoredUncached)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := remote.ReadSeededFile("Mixed/cached.txt"); ok {
		t.Fatal("clean cached child must NOT be re-uploaded on folder restore")
	}
	if got, ok := remote.ReadSeededFile("Mixed/dirty.txt"); !ok || string(got) != "dirty-data" {
		t.Fatalf("expected dirty child re-uploaded on folder restore, ok=%v got=%q", ok, got)
	}

	// 6. PruneExpiredRemoteTrash cleans expired entries + matching .trashinfo.
	trExp, err := pfs.RenameEntryAsync(ctx, "Cloud/expire.bin", ".Trash-1000/files/expire.bin")
	if err != nil {
		t.Fatal(err)
	}
	expInfo := object.NewStaticObjectInfo(".Trash-1000/info/expire.bin.trashinfo", now, 4, true, nil, nil)
	if _, err := pfs.Put(ctx, bytes.NewReader([]byte("info")), expInfo); err != nil {
		t.Fatal(err)
	}
	refExp, err := store.GetRemoteTrash(ctx, trExp.ItemID)
	if err != nil {
		t.Fatal(err)
	}
	refExp.ExpiresAt = now.Add(-time.Hour)
	if err := store.UpsertRemoteTrash(ctx, *refExp); err != nil {
		t.Fatal(err)
	}
	pruned, err := pfs.PruneExpiredRemoteTrash(ctx)
	if err != nil || pruned != 1 {
		t.Fatalf("PruneExpiredRemoteTrash = %d err=%v, want 1", pruned, err)
	}
	if _, err := store.GetByPath(ctx, ".Trash-1000/files/expire.bin"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected expired trash entry pruned, err=%v", err)
	}
	if _, err := store.GetByPath(ctx, ".Trash-1000/info/expire.bin.trashinfo"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected expired .trashinfo pruned, err=%v", err)
	}
}

func TestCachedFileHybridTrashRestoreAndFallbacks(t *testing.T) {
	ctx := context.Background()
	pfs, remote, store, cache := setupPinFSTest(t, true)
	now := time.Now().UTC().Truncate(time.Second)

	restorer := &fakeRemoteRestorer{}
	pfs.SetRemoteRestorer(restorer)

	files := map[string][]byte{
		"Docs/online.txt":   []byte("online-restore-zero-xfer"),
		"Docs/pending.txt":  []byte("pending-tombstone-cancel"),
		"Docs/offline.txt":  []byte("offline-fallback-upload"),
		"Docs/gone.txt":     []byte("gone-fallback-upload"),
		"Docs/business.txt": []byte("business-fallback-upload"),
		"Docs/edited.txt":   []byte("original-content"),
		"Docs/expire.txt":   []byte("keep-local-after-expiry"),
	}
	for p, data := range files {
		remote.SeedFile(p, data, now)
	}
	remote.SeedFile("Docs/uncached_expire.txt", []byte("prune-me"), now)
	if err := pfs.BootstrapWalk(ctx); err != nil {
		t.Fatal(err)
	}
	// Hydrate every file except uncached_expire.txt.
	for p := range files {
		e := mustGetByPath(t, store, p)
		fh, _, err := pfs.OpenLocalFD(ctx, e.ItemID, syscall.O_RDONLY)
		if err != nil {
			t.Fatalf("hydrate %s: %v", p, err)
		}
		_ = fh.Close()
	}

	readLocal := func(t *testing.T, itemID string) string {
		t.Helper()
		fh, err := cache.OpenRead(ctx, itemID, "")
		if err != nil {
			t.Fatalf("OpenRead(%s): %v", itemID, err)
		}
		defer fh.Close()
		b, err := io.ReadAll(fh)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}

	// 1. Clean cached file trashed & flushed -> restored online on Personal: 0 upload, 0 download.
	origOnline := mustGetByPath(t, store, "Docs/online.txt")
	trOnline, err := pfs.RenameEntryAsync(ctx, "Docs/online.txt", ".Trash-1000/files/online.txt")
	if err != nil {
		t.Fatal(err)
	}
	trBlob, err := store.GetBlob(ctx, trOnline.ItemID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetRemoteTrash(ctx, trOnline.ItemID); err != nil {
		t.Fatalf("expected clean cached trashed file to record remote_trash ref: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	remote.ResetCalls()
	restorer.calls = 0
	restorer.returnEntry = &metadb.Entry{
		ItemID:       origOnline.ItemID,
		Size:         origOnline.Size,
		ModTime:      now,
		QuickXorHash: origOnline.QuickXorHash,
	}
	restoredOnline, err := pfs.RenameEntryAsync(ctx, ".Trash-1000/files/online.txt", "Docs/online.txt")
	if err != nil {
		t.Fatalf("restore Docs/online.txt: %v", err)
	}
	if restorer.calls != 1 {
		t.Fatalf("expected 1 RestoreItem call, got %d", restorer.calls)
	}
	if remote.RemoteCalls() != 0 {
		t.Fatalf("expected 0 upload/download calls on hybrid restore, got %d", remote.RemoteCalls())
	}
	if restoredOnline.ItemID != origOnline.ItemID || restoredOnline.SyncState != metadb.SyncClean {
		t.Fatalf("expected original remote ID and SyncClean, got %+v", restoredOnline)
	}
	if got := readLocal(t, restoredOnline.ItemID); got != "online-restore-zero-xfer" {
		t.Fatalf("unexpected local blob content %q", got)
	}
	if movedBlob, err := store.GetBlob(ctx, restoredOnline.ItemID); err != nil || movedBlob.BlobKey != trBlob.BlobKey {
		t.Fatalf("expected trashed blob re-attached in place (blob_key=%s), rec=%+v err=%v", trBlob.BlobKey, movedBlob, err)
	}
	if n, _ := store.CountRemoteTrash(ctx); n != 0 {
		t.Fatalf("expected remote_trash empty, got %d", n)
	}

	// 2. Clean cached file trashed & restored BEFORE tombstone flush (offline): cancel tombstone + re-attach blob.
	origPending := mustGetByPath(t, store, "Docs/pending.txt")
	remote.SetOnline(false)
	pfs.SetOnline(false)
	if _, err := pfs.RenameEntryAsync(ctx, "Docs/pending.txt", ".Trash-1000/files/pending.txt"); err != nil {
		t.Fatal(err)
	}
	restorer.calls = 0
	restoredPending, err := pfs.RenameEntryAsync(ctx, ".Trash-1000/files/pending.txt", "Docs/pending.txt")
	if err != nil {
		t.Fatalf("restore pending cached file offline: %v", err)
	}
	if restorer.calls != 0 {
		t.Fatalf("pending tombstone cancel must not call RestoreItem, calls=%d", restorer.calls)
	}
	if restoredPending.ItemID != origPending.ItemID || restoredPending.SyncState != metadb.SyncClean {
		t.Fatalf("expected original remote ID and SyncClean, got %+v", restoredPending)
	}
	if got := readLocal(t, restoredPending.ItemID); got != "pending-tombstone-cancel" {
		t.Fatalf("unexpected local content %q", got)
	}

	// 3. Clean cached file trashed, flushed, then restored offline -> falls back to SyncDirtyNew and uploads on reconnect.
	remote.SetOnline(true)
	pfs.SetOnline(true)
	if _, err := pfs.RenameEntryAsync(ctx, "Docs/offline.txt", ".Trash-1000/files/offline.txt"); err != nil {
		t.Fatal(err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	remote.SetOnline(false)
	pfs.SetOnline(false)
	restoredOffline, err := pfs.RenameEntryAsync(ctx, ".Trash-1000/files/offline.txt", "Docs/offline.txt")
	if err != nil {
		t.Fatalf("offline restore fallback failed: %v", err)
	}
	if restoredOffline.SyncState != metadb.SyncDirtyNew || !strings.HasPrefix(restoredOffline.ItemID, blobcache.PendingItemPrefix) {
		t.Fatalf("expected SyncDirtyNew pending fallback, got %+v", restoredOffline)
	}
	if got := readLocal(t, restoredOffline.ItemID); got != "offline-fallback-upload" {
		t.Fatalf("unexpected local fallback content %q", got)
	}
	remote.SetOnline(true)
	pfs.SetOnline(true)
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if got, ok := remote.ReadSeededFile("Docs/offline.txt"); !ok || string(got) != "offline-fallback-upload" {
		t.Fatalf("expected offline fallback uploaded on reconnect, ok=%v got=%q", ok, got)
	}

	// 4. RestoreItem returns 404 or EOPNOTSUPP -> falls back to SyncDirtyNew and uploads cleanly.
	for _, tc := range []struct {
		name string
		path string
		err  error
	}{
		{"404", "Docs/gone.txt", fs.ErrorObjectNotFound},
		{"EOPNOTSUPP", "Docs/business.txt", syscall.EOPNOTSUPP},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trashPath := ".Trash-1000/files/" + tc.name + ".txt"
			if _, err := pfs.RenameEntryAsync(ctx, tc.path, trashPath); err != nil {
				t.Fatal(err)
			}
			if err := pfs.FlushPendingMutations(ctx); err != nil {
				t.Fatal(err)
			}
			restorer.returnErr = tc.err
			restored, err := pfs.RenameEntryAsync(ctx, trashPath, tc.path)
			restorer.returnErr = nil
			if err != nil {
				t.Fatalf("fallback restore on %v failed: %v", tc.err, err)
			}
			if restored.SyncState != metadb.SyncDirtyNew {
				t.Fatalf("expected SyncDirtyNew fallback, got %+v", restored)
			}
			if err := pfs.FlushPendingMutations(ctx); err != nil {
				t.Fatal(err)
			}
			if got, ok := remote.ReadSeededFile(tc.path); !ok || string(got) != string(files[tc.path]) {
				t.Fatalf("expected uploaded fallback for %s, ok=%v got=%q", tc.path, ok, got)
			}
		})
	}

	// 5. File edited locally while in Trash -> detects hash mismatch and uploads edited bytes.
	trEdited, err := pfs.RenameEntryAsync(ctx, "Docs/edited.txt", ".Trash-1000/files/edited.txt")
	if err != nil {
		t.Fatal(err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	fh, _, err := pfs.OpenLocalFD(ctx, trEdited.ItemID, syscall.O_RDWR|syscall.O_TRUNC)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.Write([]byte("edited-in-trash")); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	_ = fh.Close()
	restorer.calls = 0
	restoredEdited, err := pfs.RenameEntryAsync(ctx, ".Trash-1000/files/edited.txt", "Docs/edited.txt")
	if err != nil {
		t.Fatalf("restore edited file: %v", err)
	}
	if restorer.calls != 0 {
		t.Fatalf("edited-in-trash file must NOT call RestoreItem, calls=%d", restorer.calls)
	}
	if restoredEdited.SyncState != metadb.SyncDirtyNew {
		t.Fatalf("expected SyncDirtyNew for edited-in-trash file, got %+v", restoredEdited)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if got, ok := remote.ReadSeededFile("Docs/edited.txt"); !ok || string(got) != "edited-in-trash" {
		t.Fatalf("expected edited bytes uploaded, ok=%v got=%q", ok, got)
	}

	// 6. PruneExpiredRemoteTrash prunes uncached placeholder but keeps cached file (+ blob + .trashinfo).
	trKeep, err := pfs.RenameEntryAsync(ctx, "Docs/expire.txt", ".Trash-1000/files/expire.txt")
	if err != nil {
		t.Fatal(err)
	}
	trDrop, err := pfs.RenameEntryAsync(ctx, "Docs/uncached_expire.txt", ".Trash-1000/files/uncached_expire.txt")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"expire.txt", "uncached_expire.txt"} {
		info := object.NewStaticObjectInfo(".Trash-1000/info/"+name+".trashinfo", now, 4, true, nil, nil)
		if _, err := pfs.Put(ctx, bytes.NewReader([]byte("info")), info); err != nil {
			t.Fatal(err)
		}
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{trKeep.ItemID, trDrop.ItemID} {
		rec, err := store.GetRemoteTrash(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		rec.ExpiresAt = now.Add(-time.Hour)
		if err := store.UpsertRemoteTrash(ctx, *rec); err != nil {
			t.Fatal(err)
		}
	}
	pruned, err := pfs.PruneExpiredRemoteTrash(ctx)
	if err != nil || pruned != 1 {
		t.Fatalf("PruneExpiredRemoteTrash = %d err=%v, want 1 (uncached only)", pruned, err)
	}
	if _, err := store.GetByPath(ctx, ".Trash-1000/files/uncached_expire.txt"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected uncached expired entry removed, err=%v", err)
	}
	if _, err := store.GetByPath(ctx, ".Trash-1000/info/uncached_expire.txt.trashinfo"); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected uncached expired .trashinfo removed, err=%v", err)
	}
	if _, err := store.GetRemoteTrash(ctx, trKeep.ItemID); !errors.Is(err, metadb.ErrNotFound) {
		t.Fatalf("expected cached expired remote_trash ref dropped, err=%v", err)
	}
	if _, err := store.GetByPath(ctx, ".Trash-1000/files/expire.txt"); err != nil {
		t.Fatalf("expected cached expired trash entry preserved: %v", err)
	}
	if _, err := store.GetByPath(ctx, ".Trash-1000/info/expire.txt.trashinfo"); err != nil {
		t.Fatalf("expected cached expired .trashinfo preserved: %v", err)
	}
	if !cache.HasValidBlob(ctx, trKeep.ItemID, "") {
		t.Fatal("expected cached expired blob preserved")
	}
	// Restoring the expired cached file falls back cleanly to upload.
	if _, err := pfs.RenameEntryAsync(ctx, ".Trash-1000/files/expire.txt", "Docs/expire.txt"); err != nil {
		t.Fatalf("restore expired cached file: %v", err)
	}
	if err := pfs.FlushPendingMutations(ctx); err != nil {
		t.Fatal(err)
	}
	if got, ok := remote.ReadSeededFile("Docs/expire.txt"); !ok || string(got) != "keep-local-after-expiry" {
		t.Fatalf("expected expired cached file re-uploaded, ok=%v got=%q", ok, got)
	}
}
