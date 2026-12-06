// Package logstore implements the durable append-only log that backs every
// topic partition. Records are stored in segment files with a CRC32-C checksum,
// a sparse offset index and crash-safe recovery of partially written tails.
package logstore

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"time"
	"unicode/utf8"
)

const (
	recordHeaderSize = 32

	maxHeaders     = 100
	maxHeaderKey   = 1024
	maxHeaderValue = 64 << 10

	// NilKey and NilValue are encoded as -1 in the record header.
	lengthNil int32 = -1
)

var (
	// ErrCorrupt indicates a record that does not match its checksum or has
	// invalid lengths.
	ErrCorrupt = errors.New("logstore: corrupt record")
	// ErrTooLarge indicates a record bigger than the configured maximum.
	ErrTooLarge = errors.New("logstore: record too large")
	// ErrOffsetOutOfRange indicates an offset older than the first retained
	// record.
	ErrOffsetOutOfRange = errors.New("logstore: offset out of range")
	// ErrClosed is returned after the log has been closed.
	ErrClosed = errors.New("logstore: closed")
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Header is a single key/value metadata pair attached to a record.
type Header struct {
	Key   string
	Value string
}

// Record is a single message in a partition log.
type Record struct {
	Offset    int64
	Timestamp time.Time
	Key       []byte
	Value     []byte
	Headers   []Header
}

// RecordSize returns the exact number of bytes the record occupies on disk.
func RecordSize(r *Record) int64 {
	return int64(recordHeaderSize) + int64(len(r.Key)) + int64(len(r.Value)) + int64(encodedHeadersSize(r.Headers))
}

func encodedHeadersSize(headers []Header) int {
	if len(headers) == 0 {
		return 0
	}
	n := 4
	for _, h := range headers {
		n += 4 + len(h.Key) + 4 + len(h.Value)
	}
	return n
}

func encodeRecord(dst []byte, r *Record) (int, error) {
	keyLen := len(r.Key)
	valLen := len(r.Value)
	headersLen := encodedHeadersSize(r.Headers)
	if keyLen > math.MaxInt32 || valLen > math.MaxInt32 || headersLen > math.MaxInt32 {
		return 0, ErrTooLarge
	}
	total := recordHeaderSize + keyLen + valLen + headersLen
	if total > len(dst) {
		return 0, ErrTooLarge
	}

	binary.BigEndian.PutUint64(dst[0:8], uint64(r.Offset))
	binary.BigEndian.PutUint64(dst[8:16], uint64(r.Timestamp.UnixMilli()))
	if r.Key == nil {
		binary.BigEndian.PutUint32(dst[16:20], 0xFFFFFFFF)
	} else {
		binary.BigEndian.PutUint32(dst[16:20], uint32(keyLen))
	}
	if r.Value == nil {
		binary.BigEndian.PutUint32(dst[20:24], 0xFFFFFFFF)
	} else {
		binary.BigEndian.PutUint32(dst[20:24], uint32(valLen))
	}
	binary.BigEndian.PutUint32(dst[24:28], uint32(headersLen))

	pos := recordHeaderSize
	pos += copy(dst[pos:], r.Key)
	pos += copy(dst[pos:], r.Value)
	pos += encodeHeaders(dst[pos:], r.Headers)

	crc := crc32.Update(0, crcTable, dst[0:28])
	crc = crc32.Update(crc, crcTable, dst[recordHeaderSize:pos])
	binary.BigEndian.PutUint32(dst[28:32], crc)
	return pos, nil
}

func encodeHeaders(dst []byte, headers []Header) int {
	if len(headers) == 0 {
		return 0
	}
	pos := 0
	binary.BigEndian.PutUint32(dst[pos:], uint32(len(headers)))
	pos += 4
	for _, h := range headers {
		binary.BigEndian.PutUint32(dst[pos:], uint32(len(h.Key)))
		pos += 4
		pos += copy(dst[pos:], h.Key)
		binary.BigEndian.PutUint32(dst[pos:], uint32(len(h.Value)))
		pos += 4
		pos += copy(dst[pos:], h.Value)
	}
	return pos
}

func decodeHeaders(b []byte) ([]Header, error) {
	if len(b) == 0 {
		return nil, nil
	}
	if len(b) < 4 {
		return nil, ErrCorrupt
	}
	count := int(binary.BigEndian.Uint32(b[0:4]))
	if count < 0 || count > maxHeaders {
		return nil, ErrCorrupt
	}
	pos := 4
	headers := make([]Header, 0, count)
	for i := 0; i < count; i++ {
		if pos+4 > len(b) {
			return nil, ErrCorrupt
		}
		klen := int(binary.BigEndian.Uint32(b[pos : pos+4]))
		pos += 4
		if klen < 0 || pos+klen > len(b) {
			return nil, ErrCorrupt
		}
		key := string(b[pos : pos+klen])
		pos += klen

		if pos+4 > len(b) {
			return nil, ErrCorrupt
		}
		vlen := int(binary.BigEndian.Uint32(b[pos : pos+4]))
		pos += 4
		if vlen < 0 || pos+vlen > len(b) {
			return nil, ErrCorrupt
		}
		value := string(b[pos : pos+vlen])
		pos += vlen
		headers = append(headers, Header{Key: key, Value: value})
	}
	if pos != len(b) {
		return nil, ErrCorrupt
	}
	return headers, nil
}

// decodeRecord reads one record from r. It returns the record, the number of
// bytes consumed and an error. io.EOF at a clean boundary is returned as is.
func decodeRecord(r *bufio.Reader, maxRecord int64) (*Record, int64, error) {
	var hdr [recordHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, 0, err
	}

	offset := int64(binary.BigEndian.Uint64(hdr[0:8]))
	ts := int64(binary.BigEndian.Uint64(hdr[8:16]))
	keyLen := int32(binary.BigEndian.Uint32(hdr[16:20]))
	valLen := int32(binary.BigEndian.Uint32(hdr[20:24]))
	headersLen := int32(binary.BigEndian.Uint32(hdr[24:28]))
	storedCRC := binary.BigEndian.Uint32(hdr[28:32])

	if keyLen < lengthNil || valLen < lengthNil || headersLen < 0 || headersLen > int32(maxHeaderValue*maxHeaders) {
		return nil, 0, ErrCorrupt
	}
	payload := int64(0)
	if keyLen > 0 {
		payload += int64(keyLen)
	}
	if valLen > 0 {
		payload += int64(valLen)
	}
	payload += int64(headersLen)
	total := int64(recordHeaderSize) + payload
	if total > maxRecord || total < recordHeaderSize {
		return nil, 0, ErrCorrupt
	}

	body := make([]byte, payload)
	if _, err := io.ReadFull(r, body); err != nil {
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil, 0, io.ErrUnexpectedEOF
		}
		return nil, 0, err
	}

	crc := crc32.Update(0, crcTable, hdr[0:28])
	crc = crc32.Update(crc, crcTable, body)
	if crc != storedCRC {
		return nil, 0, ErrCorrupt
	}

	pos := 0
	var key, value []byte
	if keyLen >= 0 {
		key = body[pos : pos+int(keyLen)]
		pos += int(keyLen)
	}
	if valLen >= 0 {
		value = body[pos : pos+int(valLen)]
		pos += int(valLen)
	}
	headers, err := decodeHeaders(body[pos:])
	if err != nil {
		return nil, 0, err
	}

	return &Record{
		Offset:    offset,
		Timestamp: time.UnixMilli(ts),
		Key:       key,
		Value:     value,
		Headers:   headers,
	}, total, nil
}

// ValidUTF8 reports whether b can be represented as text without loss.
func ValidUTF8(b []byte) bool { return utf8.Valid(b) }

// FormatOffset renders an offset as an immutable identifier used by clients.
func FormatOffset(partition int, offset int64) string {
	return fmt.Sprintf("%d:%d", partition, offset)
}
