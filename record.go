package solodb

import (
	"encoding/binary"
	"hash/crc32"
	"io"
	"math"
)

const (
	recordLenSize = 4 // record_len, which does not count itself
	recordCRCSize = 4
	// recordMetaSize covers type, invalid_after, key_len, and val_len.
	recordMetaSize = 1 + 8 + 4 + 8
	recordOverhead = recordLenSize + recordCRCSize + recordMetaSize

	minRecordLen = recordCRCSize + recordMetaSize
	maxRecordLen = 1 << 30

	// noExpiry marks a record that never expires.
	noExpiry = math.MaxInt64
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// record represents a single database record
type record struct {
	key          string
	value        []byte
	invalidAfter int64
	typ          ValueType
}

func expired(invalidAfter, now int64) bool {
	return invalidAfter != noExpiry && invalidAfter < now
}

// encodeRecord encodes a record into its on-disk form
func encodeRecord(rec record) ([]byte, error) {
	size := int64(recordOverhead) + int64(len(rec.key)) + int64(len(rec.value))
	if size-recordLenSize > maxRecordLen {
		return nil, ErrTooLarge
	}

	buf := make([]byte, recordLenSize+recordCRCSize, size)
	buf = append(buf, byte(rec.typ))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(rec.invalidAfter)) // #nosec G115 -- keeps the bit pattern
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(rec.key)))     // #nosec G115 -- bounded by maxRecordLen
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(rec.value)))
	buf = append(buf, rec.key...)
	buf = append(buf, rec.value...)

	binary.LittleEndian.PutUint32(buf, uint32(size-recordLenSize))
	binary.LittleEndian.PutUint32(buf[recordLenSize:], crc32.Checksum(buf[recordLenSize+recordCRCSize:], crcTable))
	return buf, nil
}

// decodeRecord parses everything that follows the record_len field. The
// returned value aliases body.
func decodeRecord(body []byte) (record, error) {
	if len(body) < minRecordLen {
		return record{}, ErrCorrupt
	}

	payload := body[recordCRCSize:]
	if crc32.Checksum(payload, crcTable) != binary.LittleEndian.Uint32(body) {
		return record{}, ErrCorrupt
	}

	keyLen := uint64(binary.LittleEndian.Uint32(payload[9:]))
	valLen := binary.LittleEndian.Uint64(payload[13:])
	data := payload[recordMetaSize:]
	if keyLen > uint64(len(data)) || valLen != uint64(len(data))-keyLen {
		return record{}, ErrCorrupt
	}

	return record{
		typ:          ValueType(payload[0]),
		invalidAfter: int64(binary.LittleEndian.Uint64(payload[1:])), // #nosec G115 -- keeps the bit pattern
		key:          string(data[:keyLen]),
		value:        data[keyLen:],
	}, nil
}

// readRecord reads the record at offset in a file of fileSize bytes and
// returns it with its total length on disk. It reports ErrCorrupt only for bad
// content, so a caller can tell damage from a failed read.
func readRecord(r io.ReaderAt, offset, fileSize int64) (rec record, length int64, err error) {
	if fileSize-offset < recordLenSize {
		return record{}, 0, ErrCorrupt
	}
	var lenBuf [recordLenSize]byte
	if _, err = r.ReadAt(lenBuf[:], offset); err != nil {
		return record{}, 0, err
	}

	bodyLen := int64(binary.LittleEndian.Uint32(lenBuf[:]))
	if bodyLen < minRecordLen || bodyLen > maxRecordLen || bodyLen > fileSize-offset-recordLenSize {
		return record{}, 0, ErrCorrupt
	}
	body := make([]byte, bodyLen)
	if _, err = r.ReadAt(body, offset+recordLenSize); err != nil {
		return record{}, 0, err
	}

	rec, err = decodeRecord(body)
	return rec, recordLenSize + bodyLen, err
}
