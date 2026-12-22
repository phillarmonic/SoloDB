# 🎵 SoloDB

**SoloDB** is a single-file, embedded key-value store for Go with optional expiration support. Simple, fast, and crash-safe.

## Features

- ✨ **Single file** - One append-only file with automatic compaction
- 🎯 **Type-safe** - Native support for `int64`, `float64`, `bool`, `string`, `json.RawMessage`, and binary blobs
- ⏰ **Optional expiration** - Every record can have an expiration time (or use `math.MaxInt64` for no expiration)
- 🔄 **Automatic GC** - Lazy GC on reads, compaction on open when it pays off, and manual `Compact()`
- 💾 **Crash-safe** - Append-only writes with CRC32C checksums, and compaction that swaps files in one rename
- 🚀 **Fast** - In-memory index for O(1) lookups, sequential writes for performance
- 🔒 **Concurrent** - A handle is safe to share between goroutines, and a file lock keeps processes apart
- 🎛️ **Configurable durability** - Choose between SyncAlways, SyncBatch, or SyncNever

## Installation

```bash
go get github.com/phillarmonic/SoloDB
```

Requires Go 1.27 or later.

## Quick Start

```go
package main

import (
    "math"
    "time"
    "github.com/phillarmonic/SoloDB"
)


func main() {
    // Open database
    db, err := solodb.Open(solodb.Options{
        Path:       "app.solo",
        Durability: solodb.SyncBatch,
    })
    if err != nil {
        panic(err)
    }
    defer db.Close()

    // No expiration (recommended default)
    noExpire := time.Unix(math.MaxInt64, 0)

    // Store values
    db.SetString("greeting", "Hello, World!", noExpire)
    db.SetInt("counter", 42, noExpire)
    db.SetBool("enabled", true, noExpire)

    // Retrieve values
    greeting, _ := db.GetString("greeting")
    counter, _ := db.GetInt("counter")
    enabled, _ := db.GetBool("enabled")

    // With expiration (1 hour)
    expiry := time.Now().Add(1 * time.Hour)
    db.SetString("session:123", "active", expiry)

    // Delete a key
    db.Delete("counter")

    // Get stats
    stats := db.Stats()
}
```

## API Reference

### Opening a Database

```go
type Options struct {
    Path           string         // File path for the database
    Durability     DurabilityMode // SyncAlways, SyncBatch, or SyncNever
    PreallocateMiB int            // Reserved for future use, has no effect
    LockTimeout    time.Duration  // Wait for other handles: 0 = 5 seconds, negative = do not wait
    ReadOnly       bool           // Open in read-only mode
}

db, err := solodb.Open(solodb.Options{Path: "data.solo"})
```

### Sharing a Database Between Processes

A writable handle has exclusive use of the database until it is closed. Read-only handles can share it with each other, but not with a writer. The lock is held on `<path>.lock`, which stays on disk after `Close()`. Do not delete it while the database is in use.

`Open` waits up to `LockTimeout` and then returns `ErrLocked`. Two handles in the same process exclude each other in the same way, so share one handle between goroutines. If several processes use one database, keep handles short-lived: open, do the work, close.

Locking needs Windows, Linux, macOS, a BSD, or illumos. On other platforms, use one handle at a time. SoloDB v1.0.2 and earlier ignore the lock, so upgrade every program that shares a database.

### Setting Values

All `Set*` methods require an expiration time. Use `time.Unix(math.MaxInt64, 0)` for no expiration (recommended default).

```go
noExpire := time.Unix(math.MaxInt64, 0)

db.SetInt(key string, v int64, invalidAfter time.Time) error
db.SetFloat(key string, v float64, invalidAfter time.Time) error
db.SetBool(key string, v bool, invalidAfter time.Time) error
db.SetString(key string, v string, invalidAfter time.Time) error
db.SetJSON(key string, v json.RawMessage, invalidAfter time.Time) error
db.SetBlob(key string, r io.Reader, size int64, invalidAfter time.Time) error
```

### Getting Values

```go
db.GetInt(key string) (int64, error)
db.GetFloat(key string) (float64, error)
db.GetBool(key string) (bool, error)
db.GetString(key string) (string, error)
db.GetJSON(key string) (json.RawMessage, error)
db.GetBlob(key string) (io.ReadCloser, int64, time.Time, error)

// Generic get (returns type, bytes, expiration)
db.Get(key string) (ValueType, []byte, time.Time, error)
```

### Other Operations

```go
// Delete a key (writes tombstone)
db.Delete(key string) error

// Manually trigger compaction (GC)
// Note: Open() also compacts once at least half of the record space is garbage
db.Compact() error

// Flush pending writes to disk
db.Sync() error

// Get database statistics
stats := db.Stats()
// Stats{ FileBytes, Keys, LiveRecords, LastCompactedUnix }

// Close the database
db.Close() error
```

### Errors

```go
solodb.ErrNotFound      // Key does not exist
solodb.ErrExpired       // Key has expired
solodb.ErrTypeMismatch  // Wrong type for Get* operation
solodb.ErrReadOnly      // Cannot write in read-only mode
solodb.ErrCorrupt       // Data corruption detected
solodb.ErrClosed        // Database is closed
solodb.ErrLocked        // Another handle kept the database past LockTimeout
solodb.ErrTooLarge      // Record is over 1 GiB
```

## How It Works

### File Format

SoloDB uses a simple, efficient file format:

```
[Header: 64 bytes] [Record 1] [Record 2] ...
```

**Header (64 bytes):**
- Magic: `SOLODB\0\0` (8 bytes)
- Version: u32
- Flags: u32 (reserved)
- CreatedAtUnix: i64
- LastCompactedUnix: i64
- RecordCount: u64
- Padding to 64 bytes

**Record format (append-only):**
- `record_len`: u32 (bytes from here to end)
- `crc32c`: u32 (CRC32C of payload)
- `type`: u8 (0=int64, 1=float64, 2=bool, 3=string, 4=json, 5=blob, 6=tombstone)
- `invalid_after_unix`: i64 (expiration timestamp)
- `key_len`: u32
- `val_len`: u64
- `key`: bytes
- `value`: bytes

All integers are little-endian. Checksums use CRC32C.

### Lifecycle

1. **Open**: Takes the lock, scans file, validates records, builds in-memory index
2. **Compact**: If at least half of the record space is garbage, writes the live records to a `.compact` temp file
3. **Rename**: Swaps compacted file with original
4. **Serve**: Ready for reads/writes with in-memory index
5. **Lazy GC**: Expired keys are automatically removed from index on read
6. **Manual Compact**: Call `db.Compact()` anytime to reclaim disk space

### Durability Modes

- **SyncAlways**: `fsync` after every write (safest, slowest)
- **SyncBatch**: `fsync` once 64 writes are pending, on a write made at least one second after the last sync, and on `Close()` (default, balanced)
- **SyncNever**: No automatic sync of writes (fastest, call `Sync()` yourself)

There is no background timer, so with `SyncBatch` a power loss can cost up to 63 recent writes, however long ago they were made. Call `Sync()` when a write has to be durable.

### Crash Safety

- Append-only writes with CRC32C validation
- Startup scanner truncates corrupted tail records
- Compaction syncs a temporary file and renames it over the original
- Original file remains valid until rename completes, and a failed compaction keeps using it
- On Unix that rename is atomic. Windows does not document the same guarantee

## Examples

See the [example](./example/) directory for complete working examples:

### Basic Usage
```bash
cd example/basic
go run main.go
```

### Expiration Demo
Watch keys expire in real-time with automatic GC:
```bash
cd example/expiration
go run main.go
```

This demo:
- Sets a key with 5-second expiration
- Queries it every 500ms until it expires
- Shows lazy GC removing expired keys from index automatically
- Demonstrates manual compaction to reclaim disk space
- No database restarts needed!

## Testing

```bash
# Run all tests
go test -v

# Run benchmarks
go test -bench=.

# Run with race detector
go test -race
```

## Performance Considerations

- **Sequential writes** - Fast on SSDs due to append-only design
- **O(1) lookups** - In-memory index for fast reads
- **Compaction** - O(n) with single pass, run on open only when at least half of the record space is garbage
- **No background threads** - Simple, predictable behavior

## Limitations

- One writable handle at a time, and no readers beside it
- Records are limited to 1 GiB
- No range scans (yet - see roadmap)
- No compression (yet - see roadmap)
- Large blobs stored inline (may split in future)

## Roadmap (Post v0.1)

- [ ] AES-GCM encryption at rest
- [ ] zstd compression per record
- [ ] Range/prefix scans
- [ ] `SetWithTTL` convenience method
- [ ] Optional mmap for larger datasets
- [ ] Background compaction option

## License

See [LICENSE](./LICENSE) file.

## Why "SoloDB"?

A play on "solo" (single-file) with a musical touch 🎵. Simple, standalone, and gets the job done.

---

Built with ❤️ for Go developers who need a simple, embedded key-value store.
