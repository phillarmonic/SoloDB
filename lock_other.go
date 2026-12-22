//go:build !(darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || windows)

package solodb

import "os"

// tryLock always succeeds: these platforms have no supported file lock, so
// callers must keep a database to one handle at a time.
func tryLock(_ *os.File, _ bool) error { return nil }
