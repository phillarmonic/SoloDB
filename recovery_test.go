package solodb

import (
	"bytes"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

var never = time.Unix(math.MaxInt64, 0)

func mustOpen(t *testing.T, opts Options) *DB {
	t.Helper()
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentUse(t *testing.T) {
	db := mustOpen(t, Options{Path: filepath.Join(t.TempDir(), "test.solo"), Durability: SyncNever})
	must(t, db.SetInt("shared", 1, never))

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for range 50 {
				if _, err := db.GetInt("shared"); err != nil {
					t.Error(err)
				}
				if err := db.SetInt("expiring", int64(i), time.Now().Add(-time.Minute)); err != nil {
					t.Error(err)
				}
				if _, err := db.GetInt("expiring"); !errors.Is(err, ErrExpired) && !errors.Is(err, ErrNotFound) {
					t.Errorf("got %v, want ErrExpired or ErrNotFound", err)
				}
			}
		})
	}
	wg.Go(func() {
		for range 5 {
			if err := db.Compact(); err != nil {
				t.Error(err)
			}
		}
	})
	wg.Wait()
}

func TestSupersededValuesStayGone(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.solo")
	db := mustOpen(t, Options{Path: path})
	must(t, db.SetString("expired", "old", never))
	must(t, db.SetString("expired", "new", time.Now().Add(-time.Minute)))
	must(t, db.SetString("deleted", "old", never))
	must(t, db.Delete("deleted"))
	must(t, db.Close())

	// The read-only pass sees the raw log, the writable pass compacts it.
	for _, readOnly := range []bool{true, false} {
		db := mustOpen(t, Options{Path: path, ReadOnly: readOnly})
		for _, key := range []string{"expired", "deleted"} {
			if _, _, _, err := db.Get(key); !errors.Is(err, ErrNotFound) {
				t.Errorf("ReadOnly=%v Get(%q): got %v, want ErrNotFound", readOnly, key, err)
			}
		}
		must(t, db.Close())
	}
}

func TestCorruptTailIsTruncated(t *testing.T) {
	record, err := encodeRecord(record{typ: StringT, key: "torn", value: []byte("value"), invalidAfter: noExpiry})
	must(t, err)

	tails := map[string][]byte{
		"zeros":       make([]byte, 64),
		"short":       {1, 2},
		"torn record": record[:len(record)-1],
		"huge length": {0xff, 0xff, 0xff, 0xff, 0},
	}
	for name, tail := range tails {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "test.solo")
			db := mustOpen(t, Options{Path: path})
			must(t, db.SetInt("kept", 7, never))
			size := db.Stats().FileBytes
			must(t, db.Close())

			file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
			must(t, err)
			_, err = file.Write(tail)
			must(t, err)
			must(t, file.Close())

			db = mustOpen(t, Options{Path: path})
			if got := db.Stats().FileBytes; got != size {
				t.Errorf("file is %d bytes, want %d", got, size)
			}
			if got, err := db.GetInt("kept"); err != nil || got != 7 {
				t.Errorf("GetInt = %d, %v", got, err)
			}
		})
	}
}

// TestCompactWhileFileIsOpenElsewhere covers the reported Windows failure. The
// second handle blocks the replacement there and is harmless on Unix.
func TestCompactWhileFileIsOpenElsewhere(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.solo")
	db := mustOpen(t, Options{Path: path})
	must(t, db.SetInt("k", 1, never))
	must(t, db.SetInt("k", 2, never))

	other, err := os.Open(path)
	must(t, err)
	if err := db.Compact(); err != nil {
		t.Logf("Compact: %v", err)
	}
	assertUsable(t, db)
	must(t, db.Close())

	db = mustOpen(t, Options{Path: path})
	must(t, other.Close())
	assertUsable(t, db)
	must(t, db.Compact())
	assertUsable(t, db)
}

func TestFailedCompactKeepsHandleUsable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.solo")
	db := mustOpen(t, Options{Path: path})
	must(t, db.SetInt("k", 2, never))

	// A non-empty directory in the way cannot be removed.
	blocker := filepath.Join(path+".compact", "blocker")
	must(t, os.MkdirAll(blocker, 0o755))
	if err := db.Compact(); err == nil {
		t.Fatal("Compact succeeded, want an error")
	}
	assertUsable(t, db)

	must(t, os.RemoveAll(path+".compact"))
	must(t, db.Compact())
	assertUsable(t, db)
}

func assertUsable(t *testing.T, db *DB) {
	t.Helper()
	if got, err := db.GetInt("k"); err != nil || got != 2 {
		t.Errorf("GetInt = %d, %v, want 2", got, err)
	}
	if err := db.SetInt("k", 2, never); err != nil {
		t.Errorf("SetInt: %v", err)
	}
}

func TestOpenCompactsOnlyWhenWorthwhile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.solo")
	db := mustOpen(t, Options{Path: path})
	for _, key := range []string{"a", "b", "c"} {
		must(t, db.SetInt(key, 1, never))
	}
	must(t, db.SetInt("a", 2, never))
	size := db.Stats().FileBytes
	must(t, db.Close())

	db = mustOpen(t, Options{Path: path})
	if got := db.Stats().FileBytes; got != size {
		t.Errorf("a quarter garbage: file is %d bytes, want %d untouched", got, size)
	}
	must(t, db.Delete("b"))
	must(t, db.Close())

	db = mustOpen(t, Options{Path: path})
	if got := db.Stats().FileBytes; got >= size {
		t.Errorf("mostly garbage: file is %d bytes, want less than %d", got, size)
	}
}

func TestCompactKeepsCreationTimeAndMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.solo")
	db := mustOpen(t, Options{Path: path})
	must(t, os.Chmod(path, 0o600))
	before, err := os.Stat(path)
	must(t, err)
	db.header.createdAt = 12345
	must(t, db.SetInt("k", 1, never))
	must(t, db.Compact())
	must(t, db.Close())

	after, err := os.Stat(path)
	must(t, err)
	if before.Mode() != after.Mode() {
		t.Errorf("mode changed from %v to %v", before.Mode(), after.Mode())
	}
	db = mustOpen(t, Options{Path: path})
	if db.header.createdAt != 12345 || db.header.recordCount != 1 {
		t.Errorf("unexpected header: %+v", db.header)
	}
}

func TestRecoverBackup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.solo")
	must(t, recoverBackup(path)) // nothing to recover

	must(t, os.WriteFile(path+".bak", []byte("backup"), 0o600))
	must(t, recoverBackup(path))
	must(t, os.WriteFile(path+".bak", []byte("stale"), 0o600))
	must(t, recoverBackup(path))

	got, err := os.ReadFile(path)
	must(t, err)
	if string(got) != "backup" {
		t.Errorf("got %q, want the first backup", got)
	}
}

func TestDurability(t *testing.T) {
	pendingAfter := func(mode DurabilityMode, writes int) int {
		db := mustOpen(t, Options{Path: filepath.Join(t.TempDir(), "test.solo"), Durability: mode})
		db.lastSync = time.Now().Add(time.Hour) // keep the interval out of the way
		for range writes {
			must(t, db.SetInt("k", 1, never))
		}
		pending := db.unsynced
		must(t, db.Sync())
		if db.unsynced != 0 {
			t.Errorf("mode %d: %d writes pending after Sync", mode, db.unsynced)
		}
		return pending
	}

	if got := pendingAfter(SyncAlways, 1); got != 0 {
		t.Errorf("SyncAlways left %d writes pending", got)
	}
	if got := pendingAfter(SyncBatch, syncBatchWrites-1); got != syncBatchWrites-1 {
		t.Errorf("SyncBatch synced early, %d writes pending", got)
	}
	if got := pendingAfter(SyncBatch, syncBatchWrites); got != 0 {
		t.Errorf("SyncBatch left %d writes pending", got)
	}
	if got := pendingAfter(SyncNever, syncBatchWrites); got != syncBatchWrites {
		t.Errorf("SyncNever synced, %d writes pending", got)
	}

	db := mustOpen(t, Options{Path: filepath.Join(t.TempDir(), "test.solo")})
	db.lastSync = time.Now().Add(-syncBatchInterval)
	must(t, db.SetInt("k", 1, never))
	if db.unsynced != 0 {
		t.Error("SyncBatch did not sync after the interval")
	}
}

func TestSetBlobRejectsBadSizes(t *testing.T) {
	db := mustOpen(t, Options{Path: filepath.Join(t.TempDir(), "test.solo")})
	if err := db.SetBlob("k", bytes.NewReader(nil), -1, never); err == nil {
		t.Error("negative size accepted")
	}
	if err := db.SetBlob("k", bytes.NewReader(nil), maxRecordLen+1, never); !errors.Is(err, ErrTooLarge) {
		t.Errorf("oversized blob: got %v, want ErrTooLarge", err)
	}
	if err := db.SetBlob("k", bytes.NewReader([]byte("ab")), 3, never); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("short reader: got %v, want ErrUnexpectedEOF", err)
	}
}

func FuzzDecodeRecord(f *testing.F) {
	seed, err := encodeRecord(record{typ: StringT, key: "key", value: []byte("value"), invalidAfter: noExpiry})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add(make([]byte, 64))
	f.Fuzz(func(t *testing.T, data []byte) {
		rec, length, err := readRecord(bytes.NewReader(data), 0, int64(len(data)))
		if err != nil {
			return
		}
		again, err := encodeRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(again, data[:length]) {
			t.Errorf("round trip changed the record: %x became %x", data[:length], again)
		}
	})
}
