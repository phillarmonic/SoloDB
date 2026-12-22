package solodb

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

const (
	envLockDB     = "SOLODB_TEST_DB"
	envLockWorker = "SOLODB_TEST_WORKER"

	lockWorkers       = 4
	lockKeysPerWorker = 15
)

// TestLockWorker is the child process of TestProcessesDoNotLoseWrites.
func TestLockWorker(t *testing.T) {
	path := os.Getenv(envLockDB)
	if path == "" {
		t.Skip("helper process only")
	}
	for i := range lockKeysPerWorker {
		db, err := Open(Options{Path: path, LockTimeout: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.SetInt(os.Getenv(envLockWorker)+"-"+strconv.Itoa(i), int64(i), never); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProcessesDoNotLoseWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.solo")
	var wg sync.WaitGroup
	for i := range lockWorkers {
		wg.Go(func() {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestLockWorker$")
			cmd.Env = append(os.Environ(), envLockDB+"="+path, fmt.Sprintf("%s=%d", envLockWorker, i))
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Errorf("worker %d: %v\n%s", i, err, out)
			}
		})
	}
	wg.Wait()

	db := mustOpen(t, Options{Path: path})
	if got, want := db.Stats().Keys, lockWorkers*lockKeysPerWorker; got != want {
		t.Errorf("got %d keys, want %d", got, want)
	}
}

func TestLockExclusion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.solo")
	writer := mustOpen(t, Options{Path: path})

	for _, readOnly := range []bool{false, true} {
		_, err := Open(Options{Path: path, ReadOnly: readOnly, LockTimeout: -1})
		if !errors.Is(err, ErrLocked) {
			t.Errorf("ReadOnly=%v beside a writer: got %v, want ErrLocked", readOnly, err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	mustOpen(t, Options{Path: path, ReadOnly: true, LockTimeout: -1})
	mustOpen(t, Options{Path: path, ReadOnly: true, LockTimeout: -1})
	if _, err := Open(Options{Path: path, LockTimeout: -1}); !errors.Is(err, ErrLocked) {
		t.Errorf("writer beside readers: got %v, want ErrLocked", err)
	}
}

func TestOpenWaitsForLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.solo")
	first := mustOpen(t, Options{Path: path})

	var wg sync.WaitGroup
	wg.Go(func() {
		time.Sleep(50 * time.Millisecond)
		if err := first.Close(); err != nil {
			t.Error(err)
		}
	})
	mustOpen(t, Options{Path: path, LockTimeout: time.Minute})
	wg.Wait()
}

func TestReadOnlyMissingDatabaseLeavesNothingBehind(t *testing.T) {
	dir := t.TempDir()
	_, err := Open(Options{Path: filepath.Join(dir, "missing.solo"), ReadOnly: true})
	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("got %v, want ErrNotExist", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("unexpected files: %v", entries)
	}
}
