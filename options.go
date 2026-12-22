package solodb

import (
	"errors"
	"time"
)

// ValueType represents the type of value stored
type ValueType uint8

const (
	Int64T ValueType = iota
	Float64T
	BoolT
	StringT
	JSONT
	BlobT
	TombstoneT
)

// DurabilityMode controls sync behavior
type DurabilityMode int

const (
	// SyncBatch syncs once 64 writes are pending, on a write made at least one
	// second after the previous sync, and on Sync, Compact, and Close.
	SyncBatch DurabilityMode = iota
	// SyncAlways syncs after every write.
	SyncAlways
	// SyncNever leaves syncing to the operating system or to explicit Sync calls.
	SyncNever
)

const (
	syncBatchWrites   = 64
	syncBatchInterval = time.Second

	// DefaultLockTimeout is how long Open waits for another handle by default.
	DefaultLockTimeout = 5 * time.Second
)

// Errors
var (
	ErrNotFound     = errors.New("solodb: key not found")
	ErrExpired      = errors.New("solodb: key expired")
	ErrTypeMismatch = errors.New("solodb: type mismatch")
	ErrReadOnly     = errors.New("solodb: database is read-only")
	ErrCorrupt      = errors.New("solodb: data corruption detected")
	ErrClosed       = errors.New("solodb: database is closed")
	ErrLocked       = errors.New("solodb: database is locked by another handle")
	ErrTooLarge     = errors.New("solodb: record is too large")
)

// Options for opening a database
type Options struct {
	Path       string
	Durability DurabilityMode
	// PreallocateMiB is reserved for future use and has no effect.
	PreallocateMiB int
	// LockTimeout is how long Open waits while another handle holds the
	// database. Zero means DefaultLockTimeout, a negative value means do not
	// wait. Open returns ErrLocked when the wait runs out.
	LockTimeout time.Duration
	// ReadOnly opens an existing database for reading. Read-only handles can
	// share a database with each other, but not with a writable handle.
	ReadOnly bool
}

// Stats provides database statistics
type Stats struct {
	FileBytes         int64
	Keys              int
	LiveRecords       int
	LastCompactedUnix int64
}
