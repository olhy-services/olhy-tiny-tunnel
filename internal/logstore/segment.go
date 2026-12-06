package logstore

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
)

const (
	indexEntrySize       = 16
	readBufferSize       = 64 << 10
	segmentFileExtension = ".log"
	indexFileExtension   = ".index"
)

type indexEntry struct {
	offset int64
	pos    int64
}

// segment is one immutable-after-rotation file of a partition log.
type segment struct {
	baseOffset int64
	dataPath   string
	data       *os.File
	dataSize   int64

	indexPath     string
	indexFile     *os.File
	index         []indexEntry
	lastIndexedAt int64

	nextOffset    int64
	maxTimestamp  int64
	indexInterval int64
}

func segmentName(base int64) string { return fmt.Sprintf("%020d", base) }

func openSegment(dir string, base int64, indexInterval int64, maxRecord int64) (*segment, error) {
	s := &segment{
		baseOffset:    base,
		dataPath:      filepath.Join(dir, segmentName(base)+segmentFileExtension),
		indexPath:     filepath.Join(dir, segmentName(base)+indexFileExtension),
		nextOffset:    base,
		indexInterval: indexInterval,
	}

	data, err := os.OpenFile(s.dataPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	s.data = data

	info, err := data.Stat()
	if err != nil {
		data.Close()
		return nil, err
	}
	s.dataSize = info.Size()

	indexFile, err := os.OpenFile(s.indexPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		data.Close()
		return nil, err
	}
	s.indexFile = indexFile

	if err := s.recover(maxRecord); err != nil {
		s.closeFiles()
		return nil, err
	}
	return s, nil
}

// recover validates the segment from the last indexed position (or the start)
// to the end of the file, truncating a partially written tail. It then rewrites
// the sparse index so it exactly matches the data on disk.
func (s *segment) recover(maxRecord int64) error {
	entries, err := readIndex(s.indexFile, s.dataSize)
	if err != nil {
		return err
	}
	s.index = entries

	start := int64(0)
	expected := s.baseOffset
	if len(entries) > 0 {
		last := entries[len(entries)-1]
		start = last.pos
		expected = last.offset
	}
	s.lastIndexedAt = start

	pos := start
	if start < s.dataSize {
		sr := io.NewSectionReader(s.data, start, s.dataSize-start)
		br := bufio.NewReaderSize(sr, readBufferSize)
		for pos < s.dataSize {
			recStart := pos
			rec, n, err := decodeRecord(br, maxRecord)
			if err != nil {
				// Torn write or corruption at the tail: keep everything before it.
				break
			}
			if rec.Offset != expected {
				break
			}
			pos += n
			expected++
			if ts := rec.Timestamp.UnixMilli(); ts > s.maxTimestamp {
				s.maxTimestamp = ts
			}
			if pos-s.lastIndexedAt >= s.indexInterval || len(s.index) == 0 {
				if err := s.appendIndexLocked(rec.Offset, recStart); err != nil {
					return err
				}
			}
		}
	}

	// Discard anything past the last valid record.
	if pos < s.dataSize {
		if err := s.data.Truncate(pos); err != nil {
			return err
		}
		s.dataSize = pos
	}

	// Remove index entries that point past the (possibly truncated) data.
	kept := s.index[:0]
	for _, e := range s.index {
		if e.pos < s.dataSize || (e.pos == 0 && s.dataSize == 0) {
			kept = append(kept, e)
		}
	}
	s.index = kept
	s.lastIndexedAt = 0
	if len(s.index) > 0 {
		s.lastIndexedAt = s.index[len(s.index)-1].pos
	}
	s.nextOffset = expected

	return s.rewriteIndex()
}

func readIndex(f *os.File, dataSize int64) ([]indexEntry, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := info.Size()
	usable := size - size%indexEntrySize
	if usable != size {
		if err := f.Truncate(usable); err != nil {
			return nil, err
		}
	}
	if usable == 0 {
		return nil, nil
	}
	buf := make([]byte, usable)
	if _, err := f.ReadAt(buf, 0); err != nil && err != io.EOF {
		return nil, err
	}
	entries := make([]indexEntry, 0, usable/indexEntrySize)
	for i := int64(0); i < usable; i += indexEntrySize {
		e := indexEntry{
			offset: int64(binary.BigEndian.Uint64(buf[i : i+8])),
			pos:    int64(binary.BigEndian.Uint64(buf[i+8 : i+16])),
		}
		if e.pos < 0 || e.pos >= dataSize {
			continue
		}
		if len(entries) > 0 && (e.offset <= entries[len(entries)-1].offset || e.pos <= entries[len(entries)-1].pos) {
			continue
		}
		entries = append(entries, e)
	}
	return entries, nil
}

func (s *segment) appendIndexLocked(offset, pos int64) error {
	entry := indexEntry{offset: offset, pos: pos}
	s.index = append(s.index, entry)
	s.lastIndexedAt = pos

	var buf [indexEntrySize]byte
	binary.BigEndian.PutUint64(buf[0:8], uint64(offset))
	binary.BigEndian.PutUint64(buf[8:16], uint64(pos))
	if _, err := s.indexFile.Write(buf[:]); err != nil {
		return err
	}
	return nil
}

func (s *segment) rewriteIndex() error {
	// Drop any entries beyond the current data size before rewriting.
	kept := s.index[:0]
	for _, e := range s.index {
		if e.pos < s.dataSize || (e.pos == 0 && s.dataSize == 0) {
			kept = append(kept, e)
		}
	}
	s.index = kept

	if err := s.indexFile.Truncate(0); err != nil {
		return err
	}
	if _, err := s.indexFile.Seek(0, io.SeekStart); err != nil {
		return err
	}
	buf := make([]byte, 0, len(s.index)*indexEntrySize)
	for _, e := range s.index {
		var entry [indexEntrySize]byte
		binary.BigEndian.PutUint64(entry[0:8], uint64(e.offset))
		binary.BigEndian.PutUint64(entry[8:16], uint64(e.pos))
		buf = append(buf, entry[:]...)
	}
	if len(buf) > 0 {
		if _, err := s.indexFile.Write(buf); err != nil {
			return err
		}
	}
	return nil
}

func (s *segment) append(rec *Record) (int64, error) {
	buf := make([]byte, RecordSize(rec))
	nInt, err := encodeRecord(buf, rec)
	if err != nil {
		return 0, err
	}
	n := int64(nInt)
	pos := s.dataSize
	if _, err := s.data.WriteAt(buf[:n], pos); err != nil {
		return 0, err
	}
	if _, err := s.data.Seek(pos+n, io.SeekStart); err != nil {
		return 0, err
	}
	s.dataSize += n
	if ts := rec.Timestamp.UnixMilli(); ts > s.maxTimestamp {
		s.maxTimestamp = ts
	}
	s.nextOffset = rec.Offset + 1
	if s.dataSize-s.lastIndexedAt >= s.indexInterval || len(s.index) == 0 {
		if err := s.appendIndexLocked(rec.Offset, pos); err != nil {
			return 0, err
		}
	}
	return n, nil
}

// positionFor returns the closest known file position at or before offset.
func (s *segment) positionFor(offset int64) int64 {
	i := sort.Search(len(s.index), func(i int) bool { return s.index[i].offset > offset })
	if i == 0 {
		return 0
	}
	return s.index[i-1].pos
}

func (s *segment) read(start int64, maxRecords int, maxBytes int64, maxRecord int64) ([]Record, error) {
	if start < s.baseOffset {
		return nil, ErrOffsetOutOfRange
	}
	if start >= s.nextOffset || maxRecords <= 0 {
		return nil, nil
	}
	pos := s.positionFor(start)
	if pos >= s.dataSize {
		return nil, nil
	}
	sr := io.NewSectionReader(s.data, pos, s.dataSize-pos)
	br := bufio.NewReaderSize(sr, readBufferSize)
	out := make([]Record, 0, minInt(maxRecords, 64))
	var readBytes int64
	for pos < s.dataSize && len(out) < maxRecords {
		rec, n, err := decodeRecord(br, maxRecord)
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			return out, err
		}
		pos += n
		if rec.Offset < start {
			continue
		}
		out = append(out, *rec)
		readBytes += n
		if readBytes >= maxBytes {
			break
		}
	}
	return out, nil
}

func (s *segment) sync() error { return s.data.Sync() }

func (s *segment) closeFiles() error {
	var first error
	if s.data != nil {
		if err := s.data.Close(); err != nil && first == nil {
			first = err
		}
	}
	if s.indexFile != nil {
		if err := s.indexFile.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (s *segment) close() error {
	_ = s.sync()
	return s.closeFiles()
}

func (s *segment) remove() error {
	_ = s.close()
	err1 := os.Remove(s.dataPath)
	err2 := os.Remove(s.indexPath)
	if err1 != nil && !os.IsNotExist(err1) {
		return err1
	}
	if err2 != nil && !os.IsNotExist(err2) {
		return err2
	}
	return nil
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
