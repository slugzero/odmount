package metadb

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/SlugZero/odmount/internal/profiler"
	"github.com/SlugZero/odmount/pkg/ipc"
)

func TestWrapProfiledRecordsReadWriteAndNotFound(t *testing.T) {
	raw, err := OpenSQLite(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()

	if WrapProfiled(raw, nil) != raw {
		t.Fatal("expected WrapProfiled with nil profiler to return inner store unchanged")
	}

	prof := profiler.New()
	defer prof.Close()
	prof.SetDBPoolStatsFunc(raw.DBPoolStats)
	store := WrapProfiled(raw, prof)

	ctx := context.Background()
	// Calls while disabled must pass through without error or recording.
	if _, err := store.GetByPath(ctx, "missing.txt"); err == nil {
		t.Fatal("expected ErrNotFound")
	}
	if st := prof.Status(); st.Report != nil {
		t.Fatalf("did not expect report while disabled, got %+v", st)
	}

	if _, err := prof.StartSession(ipc.ProfileStartRequest{}); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	if err := store.UpsertEntries(ctx, []Entry{{
		ItemID:   "item-1",
		ParentID: "root",
		Path:     "hello.txt",
		Name:     "hello.txt",
		Size:     5,
		ModTime:  now,
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetByPath(ctx, "hello.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetByPath(ctx, "nope.txt"); err != ErrNotFound {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	_, rep, err := prof.StopSession(nil)
	if err != nil {
		t.Fatal(err)
	}
	if rep.DBPool == nil {
		t.Fatal("expected DBPool stats in report")
	}

	byOp := make(map[string]ipc.ProfileOpStat, len(rep.DBOps))
	for _, op := range rep.DBOps {
		byOp[op.Op] = op
	}
	if up, ok := byOp["UpsertEntries"]; !ok || !up.IsWrite || up.Count != 1 {
		t.Fatalf("unexpected UpsertEntries stat: %+v (all: %+v)", up, rep.DBOps)
	}
	if gb, ok := byOp["GetByPath"]; !ok || gb.IsWrite || gb.Count != 2 || gb.NotFound != 1 || gb.Errors != 0 {
		t.Fatalf("unexpected GetByPath stat: %+v (all: %+v)", gb, rep.DBOps)
	}
}
