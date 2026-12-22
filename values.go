package solodb

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"time"
)

func (db *DB) set(typ ValueType, key string, value []byte, invalidAfter time.Time) error {
	return db.write(record{typ: typ, key: key, value: value, invalidAfter: invalidAfter.Unix()})
}

// SetInt stores an int64 value
func (db *DB) SetInt(key string, v int64, invalidAfter time.Time) error {
	return db.set(Int64T, key, binary.LittleEndian.AppendUint64(nil, uint64(v)), invalidAfter) // #nosec G115 -- keeps the bit pattern
}

// SetFloat stores a float64 value
func (db *DB) SetFloat(key string, v float64, invalidAfter time.Time) error {
	return db.set(Float64T, key, binary.LittleEndian.AppendUint64(nil, math.Float64bits(v)), invalidAfter)
}

// SetBool stores a bool value
func (db *DB) SetBool(key string, v bool, invalidAfter time.Time) error {
	value := []byte{0}
	if v {
		value[0] = 1
	}
	return db.set(BoolT, key, value, invalidAfter)
}

// SetString stores a string value
func (db *DB) SetString(key, v string, invalidAfter time.Time) error {
	return db.set(StringT, key, []byte(v), invalidAfter)
}

// SetJSON stores a JSON value
func (db *DB) SetJSON(key string, v json.RawMessage, invalidAfter time.Time) error {
	return db.set(JSONT, key, v, invalidAfter)
}

// SetBlob stores size bytes read from r
func (db *DB) SetBlob(key string, r io.Reader, size int64, invalidAfter time.Time) error {
	if size < 0 {
		return errors.New("solodb: blob size cannot be negative")
	}
	if size > maxRecordLen {
		return ErrTooLarge
	}

	db.mu.RLock()
	err := db.writable()
	db.mu.RUnlock()
	if err != nil {
		return err
	}

	// Read before taking the write lock, so a slow reader blocks nobody else.
	value := make([]byte, size)
	if _, err := io.ReadFull(r, value); err != nil {
		return fmt.Errorf("solodb: failed to read blob: %w", err)
	}
	return db.set(BlobT, key, value, invalidAfter)
}

// Delete marks a key as deleted (tombstone)
func (db *DB) Delete(key string) error {
	return db.write(record{typ: TombstoneT, key: key, invalidAfter: noExpiry})
}

// Get retrieves a value by key (generic)
func (db *DB) Get(key string) (typ ValueType, data []byte, invalidAfter time.Time, err error) {
	rec, err := db.read(key)
	if err != nil {
		if errors.Is(err, ErrExpired) {
			db.evictExpired(key)
		}
		return 0, nil, time.Time{}, err
	}
	return rec.typ, rec.value, time.Unix(rec.invalidAfter, 0), nil
}

func (db *DB) getTyped(key string, want ValueType) (data []byte, invalidAfter time.Time, err error) {
	typ, data, invalidAfter, err := db.Get(key)
	if err != nil {
		return nil, time.Time{}, err
	}
	if typ != want {
		return nil, time.Time{}, ErrTypeMismatch
	}
	return data, invalidAfter, nil
}

// getFixed retrieves a value whose encoding is always size bytes
func (db *DB) getFixed(key string, want ValueType, size int) ([]byte, error) {
	data, _, err := db.getTyped(key, want)
	if err != nil {
		return nil, err
	}
	if len(data) != size {
		return nil, ErrCorrupt
	}
	return data, nil
}

// GetInt retrieves an int64 value
func (db *DB) GetInt(key string) (int64, error) {
	data, err := db.getFixed(key, Int64T, 8)
	if err != nil {
		return 0, err
	}
	return int64(binary.LittleEndian.Uint64(data)), nil // #nosec G115 -- keeps the bit pattern
}

// GetFloat retrieves a float64 value
func (db *DB) GetFloat(key string) (float64, error) {
	data, err := db.getFixed(key, Float64T, 8)
	if err != nil {
		return 0, err
	}
	return math.Float64frombits(binary.LittleEndian.Uint64(data)), nil
}

// GetBool retrieves a bool value
func (db *DB) GetBool(key string) (bool, error) {
	data, err := db.getFixed(key, BoolT, 1)
	if err != nil {
		return false, err
	}
	return data[0] == 1, nil
}

// GetString retrieves a string value
func (db *DB) GetString(key string) (string, error) {
	data, _, err := db.getTyped(key, StringT)
	return string(data), err
}

// GetJSON retrieves a JSON value
func (db *DB) GetJSON(key string) (json.RawMessage, error) {
	data, _, err := db.getTyped(key, JSONT)
	return data, err
}

// GetBlob retrieves a blob value
func (db *DB) GetBlob(key string) (rc io.ReadCloser, size int64, invalidAfter time.Time, err error) {
	data, invalidAfter, err := db.getTyped(key, BlobT)
	if err != nil {
		return nil, 0, time.Time{}, err
	}
	return io.NopCloser(bytes.NewReader(data)), int64(len(data)), invalidAfter, nil
}
