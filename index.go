package solodb

import (
	"errors"
	"fmt"
	"time"
)

// recordMeta locates a record on disk
type recordMeta struct {
	offset       int64
	length       int64
	invalidAfter int64
}

// index maps each key to its latest record and tracks how many bytes of the
// file those records occupy.
type index struct {
	entries   map[string]recordMeta
	liveBytes int64
}

func newIndex() index {
	return index{entries: make(map[string]recordMeta)}
}

func (ix *index) put(key string, meta recordMeta) {
	ix.remove(key)
	ix.entries[key] = meta
	ix.liveBytes += meta.length
}

func (ix *index) remove(key string) {
	if old, ok := ix.entries[key]; ok {
		ix.liveBytes -= old.length
		delete(ix.entries, key)
	}
}

// buildIndex scans the file and indexes the latest record per key. A corrupt
// record ends the scan, and a writable database is truncated there.
func (db *DB) buildIndex() error {
	db.index = newIndex()
	now := time.Now().Unix()

	for offset := int64(headerSize); offset < db.fileSize; {
		rec, length, err := readRecord(db.file, offset, db.fileSize)
		if errors.Is(err, ErrCorrupt) {
			if db.opts.ReadOnly {
				return nil
			}
			if err = db.file.Truncate(offset); err != nil {
				return fmt.Errorf("solodb: failed to truncate corrupted tail: %w", err)
			}
			db.fileSize = offset
			return nil
		}
		if err != nil {
			// The data may be fine, so a failed read must never truncate it.
			return fmt.Errorf("solodb: failed to read record at offset %d: %w", offset, err)
		}

		// A tombstone or an expired record still supersedes older versions.
		if rec.typ == TombstoneT || expired(rec.invalidAfter, now) {
			db.index.remove(rec.key)
		} else {
			db.index.put(rec.key, recordMeta{offset: offset, length: length, invalidAfter: rec.invalidAfter})
		}
		offset += length
	}
	return nil
}
