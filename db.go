// Package solodb is a single-file, embedded key-value store with optional
// expiration.
package solodb

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"time"
)

// DB is the main database handle. It is safe for concurrent use. A writable
// handle has exclusive use of the database across processes until Close.
type DB struct {
	file     *os.File
	lock     *fileLock
	index    index
	lastSync time.Time
	opts     Options
	header   header
	fileSize int64
	unsynced int
	mu       sync.RWMutex
	closed   bool
}

// Open opens or creates a SoloDB database, waiting up to Options.LockTimeout
// for other handles to release it.
func Open(opts Options) (*DB, error) {
	if opts.Path == "" {
		return nil, errors.New("solodb: path cannot be empty")
	}
	if opts.ReadOnly {
		// Checked first so that a missing database leaves no lock file behind.
		if _, err := os.Stat(opts.Path); err != nil {
			return nil, fmt.Errorf("solodb: failed to open file: %w", err)
		}
	}

	timeout := opts.LockTimeout
	if timeout == 0 {
		timeout = DefaultLockTimeout
	}
	lock, err := acquireLock(opts.Path+".lock", opts.ReadOnly, timeout)
	if err != nil {
		return nil, err
	}

	db := &DB{opts: opts, lock: lock, lastSync: time.Now()}
	if err := db.load(); err != nil {
		_ = db.shutdown()
		return nil, err
	}
	return db, nil
}

// load opens the data file and brings the in-memory state up to date. The
// lock must be held.
func (db *DB) load() error {
	flags := os.O_RDWR | os.O_CREATE
	if db.opts.ReadOnly {
		flags = os.O_RDONLY
	} else if runtime.GOOS == "windows" {
		if err := recoverBackup(db.opts.Path); err != nil {
			return err
		}
	}

	// #nosec G302 G304 -- the caller chooses the path, and existing databases are world-readable.
	file, err := os.OpenFile(db.opts.Path, flags, 0o644)
	if err != nil {
		return fmt.Errorf("solodb: failed to open file: %w", err)
	}
	db.file = file

	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("solodb: failed to stat file: %w", err)
	}
	db.fileSize = info.Size()

	if db.fileSize == 0 {
		if db.opts.ReadOnly {
			db.index = newIndex()
			return nil
		}
		return db.initialize()
	}

	if db.header, err = readHeader(file); err != nil {
		return err
	}
	if err := db.buildIndex(); err != nil {
		return err
	}

	if !db.opts.ReadOnly && db.worthCompacting() {
		// Compaction only reclaims space, so a failure matters here only when
		// it cost us the data file.
		if err := db.compact(); err != nil && db.closed {
			return err
		}
	}
	return nil
}

// initialize writes the header of a new database
func (db *DB) initialize() error {
	now := time.Now().Unix()
	db.header = header{createdAt: now, lastCompacted: now}
	db.index = newIndex()
	if _, err := db.file.WriteAt(db.header.encode(), 0); err != nil {
		return fmt.Errorf("solodb: failed to write header: %w", err)
	}
	db.fileSize = headerSize
	return db.sync()
}

// recoverBackup restores the database when v1.0.2 crashed on Windows between
// moving the original to .bak and moving the compacted file into place.
func recoverBackup(path string) error {
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := replaceFile(path+".bak", path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("solodb: failed to recover backup: %w", err)
	}
	return nil
}

// Close syncs pending writes unless the mode is SyncNever, then closes the
// database and releases its lock.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return ErrClosed
	}

	var syncErr error
	if db.unsynced > 0 && db.opts.Durability != SyncNever {
		syncErr = db.sync()
	}
	return errors.Join(syncErr, db.shutdown())
}

// shutdown releases the file and then the lock, in that order, so that the
// next holder never finds the data file still open.
func (db *DB) shutdown() error {
	db.closed = true
	var err error
	if db.file != nil {
		err = db.file.Close()
		db.file = nil
	}
	return errors.Join(err, db.lock.release())
}

// Sync flushes pending writes to stable storage
func (db *DB) Sync() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return ErrClosed
	}
	if db.unsynced == 0 {
		return nil
	}
	return db.sync()
}

func (db *DB) sync() error {
	if err := db.file.Sync(); err != nil {
		return fmt.Errorf("solodb: failed to sync: %w", err)
	}
	db.unsynced = 0
	db.lastSync = time.Now()
	return nil
}

// writable reports why the database cannot be written, if it cannot
func (db *DB) writable() error {
	if db.closed {
		return ErrClosed
	}
	if db.opts.ReadOnly {
		return ErrReadOnly
	}
	return nil
}

// write appends a record and points the index at it
func (db *DB) write(rec record) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if err := db.writable(); err != nil {
		return err
	}
	buf, err := encodeRecord(rec)
	if err != nil {
		return err
	}
	if _, err := db.file.WriteAt(buf, db.fileSize); err != nil {
		return fmt.Errorf("solodb: failed to write record: %w", err)
	}

	length := int64(len(buf))
	if rec.typ == TombstoneT {
		db.index.remove(rec.key)
	} else {
		db.index.put(rec.key, recordMeta{offset: db.fileSize, length: length, invalidAfter: rec.invalidAfter})
	}
	db.fileSize += length
	db.unsynced++

	if db.syncDue() {
		return db.sync()
	}
	return nil
}

func (db *DB) syncDue() bool {
	switch db.opts.Durability {
	case SyncAlways:
		return true
	case SyncNever:
		return false
	default:
		return db.unsynced >= syncBatchWrites || time.Since(db.lastSync) >= syncBatchInterval
	}
}

// read returns the current record for key
func (db *DB) read(key string) (record, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.closed {
		return record{}, ErrClosed
	}
	meta, ok := db.index.entries[key]
	if !ok {
		return record{}, ErrNotFound
	}
	if expired(meta.invalidAfter, time.Now().Unix()) {
		return record{}, ErrExpired
	}
	rec, _, err := readRecord(db.file, meta.offset, db.fileSize)
	return rec, err
}

// evictExpired drops key from the index if it is still expired once the write
// lock is held.
func (db *DB) evictExpired(key string) {
	db.mu.Lock()
	defer db.mu.Unlock()

	if meta, ok := db.index.entries[key]; ok && expired(meta.invalidAfter, time.Now().Unix()) {
		db.index.remove(key)
	}
}

// Stats returns database statistics
func (db *DB) Stats() Stats {
	db.mu.RLock()
	defer db.mu.RUnlock()

	keys := len(db.index.entries)
	return Stats{
		FileBytes:         db.fileSize,
		Keys:              keys,
		LiveRecords:       keys,
		LastCompactedUnix: db.header.lastCompacted,
	}
}
