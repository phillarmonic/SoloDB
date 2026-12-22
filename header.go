package solodb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
)

const (
	headerSize = 64
	version    = uint32(1)
)

// Magic header bytes: "SOLODB\0\0"
var magicBytes = [8]byte{'S', 'O', 'L', 'O', 'D', 'B', 0, 0}

// header holds the fields of the 64-byte file header that change over time
type header struct {
	createdAt     int64
	lastCompacted int64
	recordCount   uint64
}

// encode lays the header out as magic, version, flags, creation time, last
// compaction time, and record count, padded with zeros to headerSize.
func (h header) encode() []byte {
	buf := make([]byte, headerSize)
	copy(buf, magicBytes[:])
	binary.LittleEndian.PutUint32(buf[8:], version)
	binary.LittleEndian.PutUint64(buf[16:], uint64(h.createdAt))     // #nosec G115 -- keeps the bit pattern
	binary.LittleEndian.PutUint64(buf[24:], uint64(h.lastCompacted)) // #nosec G115 -- keeps the bit pattern
	binary.LittleEndian.PutUint64(buf[32:], h.recordCount)
	return buf
}

func readHeader(r io.ReaderAt) (header, error) {
	buf := make([]byte, headerSize)
	if _, err := r.ReadAt(buf, 0); err != nil {
		return header{}, fmt.Errorf("solodb: failed to read header: %w", err)
	}
	if !bytes.Equal(buf[:8], magicBytes[:]) {
		return header{}, ErrCorrupt
	}
	if v := binary.LittleEndian.Uint32(buf[8:]); v != version {
		return header{}, fmt.Errorf("solodb: unsupported version %d", v)
	}
	return header{
		createdAt:     int64(binary.LittleEndian.Uint64(buf[16:])), // #nosec G115 -- keeps the bit pattern
		lastCompacted: int64(binary.LittleEndian.Uint64(buf[24:])), // #nosec G115 -- keeps the bit pattern
		recordCount:   binary.LittleEndian.Uint64(buf[32:]),
	}, nil
}
