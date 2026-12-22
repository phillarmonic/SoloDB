package solodb

import (
	"errors"
	"fmt"
	"os"
	"time"
)

const (
	lockMinDelay = 5 * time.Millisecond
	lockMaxDelay = 50 * time.Millisecond
)

// errLockHeld is returned by tryLock when another handle holds the lock.
var errLockHeld = errors.New("lock held")

// fileLock is an advisory lock between database handles. It lives in its own
// file because compaction replaces the data file, and a lock on a replaced
// file excludes nobody. The lock file is never deleted, for the same reason.
type fileLock struct {
	file *os.File
}

// acquireLock locks the file at path, retrying until timeout has passed. It
// returns a nil lock when a reader finds no lock file and cannot create one,
// as on read-only media.
func acquireLock(path string, shared bool, timeout time.Duration) (*fileLock, error) {
	file, err := openLockFile(path, shared)
	if err != nil {
		return nil, fmt.Errorf("solodb: failed to open lock file: %w", err)
	}
	if file == nil {
		return nil, nil //nolint:nilnil // a nil lock is valid and documented
	}

	deadline := time.Now().Add(timeout)
	for delay := lockMinDelay; ; delay = min(delay*2, lockMaxDelay) {
		err := tryLock(file, shared)
		if err == nil {
			return &fileLock{file: file}, nil
		}
		if !errors.Is(err, errLockHeld) {
			_ = file.Close()
			return nil, fmt.Errorf("solodb: failed to lock %s: %w", path, err)
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			_ = file.Close()
			return nil, fmt.Errorf("%w: %s", ErrLocked, path)
		}
		time.Sleep(min(delay, remaining))
	}
}

func openLockFile(path string, shared bool) (*os.File, error) {
	if !shared {
		// #nosec G302 G304 -- same path and permissions as the database file.
		return os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	}

	// #nosec G302 G304 -- same path and permissions as the database file.
	file, err := os.OpenFile(path, os.O_RDONLY|os.O_CREATE, 0o644)
	if err == nil {
		return file, nil
	}
	file, err = os.Open(path) // #nosec G304 -- same path as above
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil //nolint:nilnil // documented on acquireLock
	}
	return file, err
}

// release drops the lock. Closing the file is what unlocks it.
func (l *fileLock) release() error {
	if l == nil {
		return nil
	}
	return l.file.Close()
}
