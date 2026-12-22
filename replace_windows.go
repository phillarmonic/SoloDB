package solodb

import (
	"errors"
	"os"
	"time"

	"golang.org/x/sys/windows"
)

// replaceTimeout bounds how long replaceFile waits for another program, such
// as a virus scanner, to let go of the file.
const replaceTimeout = time.Second

// replaceFile moves oldPath over newPath. os.Rename replaces an existing
// destination on Windows, but fails while any other program has it open.
func replaceFile(oldPath, newPath string) error {
	deadline := time.Now().Add(replaceTimeout)
	for {
		err := os.Rename(oldPath, newPath)
		busy := errors.Is(err, windows.ERROR_SHARING_VIOLATION) || errors.Is(err, windows.ERROR_ACCESS_DENIED)
		if !busy || time.Now().After(deadline) {
			return err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// syncDir does nothing: Windows has no way to sync a directory.
func syncDir(string) error { return nil }
