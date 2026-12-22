//go:build !windows

package solodb

import (
	"errors"
	"os"
)

// replaceFile atomically moves oldPath over newPath
func replaceFile(oldPath, newPath string) error {
	return os.Rename(oldPath, newPath)
}

// syncDir makes a rename inside dir durable
func syncDir(dir string) error {
	d, err := os.Open(dir) // #nosec G304 -- the directory of the database the caller opened
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
