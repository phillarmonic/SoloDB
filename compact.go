package solodb

import (
	"bufio"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// Compact rewrites the database without expired and superseded records. Open
// does this too once such records take up at least half of the record space.
// If Compact fails, the handle stays usable on the original file unless that
// file can no longer be opened, in which case the handle is closed.
func (db *DB) Compact() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if err := db.writable(); err != nil {
		return err
	}
	return db.compact()
}

func (db *DB) worthCompacting() bool {
	garbage := db.fileSize - headerSize - db.index.liveBytes
	return garbage > 0 && garbage >= db.index.liveBytes
}

// compact replaces the data file with a compacted copy. The caller must hold
// db.mu or have sole use of db.
func (db *DB) compact() error {
	tmpPath := db.opts.Path + ".compact"
	compacted, err := db.writeCompacted(tmpPath)
	if err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("solodb: failed to write compact file: %w", err)
	}

	// Windows refuses to replace a file that is open, so close ours first and
	// reopen whichever file ends up at the path.
	_ = db.file.Close()
	db.file = nil
	replaceErr := replaceFile(tmpPath, db.opts.Path)

	file, err := os.OpenFile(db.opts.Path, os.O_RDWR, 0)
	if err != nil {
		return errors.Join(
			replaceErr,
			fmt.Errorf("solodb: failed to reopen file: %w", err),
			db.shutdown(),
		)
	}
	db.file = file

	if replaceErr != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("solodb: failed to replace database file: %w", replaceErr)
	}

	db.index = compacted.index
	db.header = compacted.header
	db.fileSize = compacted.fileSize
	db.unsynced = 0
	db.lastSync = time.Now()

	if err := syncDir(filepath.Dir(db.opts.Path)); err != nil {
		return fmt.Errorf("solodb: failed to sync directory: %w", err)
	}
	return nil
}

// compactedFile describes a freshly written compact file
type compactedFile struct {
	index    index
	header   header
	fileSize int64
}

// writeCompacted copies the live records to a new, synced file at path
func (db *DB) writeCompacted(path string) (out compactedFile, err error) {
	info, err := db.file.Stat()
	if err != nil {
		return out, err
	}
	// A crash can leave an old compact file behind.
	if err = os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return out, err
	}
	// #nosec G304 -- the path is derived from the database path the caller chose.
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, info.Mode().Perm())
	if err != nil {
		return out, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()

	now := time.Now().Unix()
	keys := slices.SortedFunc(maps.Keys(db.index.entries), func(a, b string) int {
		return cmp.Compare(db.index.entries[a].offset, db.index.entries[b].offset)
	})
	keys = slices.DeleteFunc(keys, func(key string) bool {
		return expired(db.index.entries[key].invalidAfter, now)
	})

	out.index = newIndex()
	out.header = header{createdAt: db.header.createdAt, lastCompacted: now, recordCount: uint64(len(keys))}
	out.fileSize = headerSize

	w := bufio.NewWriter(file)
	if _, err = w.Write(out.header.encode()); err != nil {
		return out, err
	}
	for _, key := range keys {
		// Dropping an unreadable record would lose it for good, so give up and
		// keep the original file instead.
		rec, length, readErr := readRecord(db.file, db.index.entries[key].offset, db.fileSize)
		if readErr != nil {
			return out, readErr
		}
		buf, encodeErr := encodeRecord(rec)
		if encodeErr != nil {
			return out, encodeErr
		}
		if _, err = w.Write(buf); err != nil {
			return out, err
		}
		out.index.put(key, recordMeta{offset: out.fileSize, length: length, invalidAfter: rec.invalidAfter})
		out.fileSize += length
	}
	if err = w.Flush(); err != nil {
		return out, err
	}
	return out, file.Sync()
}
