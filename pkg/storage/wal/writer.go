package wal

import (
	"encoding/binary"
	"errors"
	"sync"

	"github.com/Aneesh495/meridian/pkg/core"
)

// RecordHeaderSize is the size in bytes of an individual WAL record header (25 bytes).
const RecordHeaderSize = 25

// SyncMode determines disk durability frequency.
type SyncMode uint8

const (
	SyncEveryWrite SyncMode = iota
	SyncPeriodic
	SyncNone
)

// Record represents a single persistent WAL entry.
type Record struct {
	Type    core.OpType
	Term    core.Term
	Index   core.Index
	Payload []byte
}

// Writer appends records to the current active segment.
type Writer struct {
	mu          sync.Mutex
	dir         string
	currSegment *Segment
	maxSegSize  uint64
	syncMode    SyncMode
	lastIndex   core.Index
	lastTerm    core.Term
	uncertain   error
	syncRecord  func(*Segment) error
}

// NewWriter creates a new WAL Writer in the specified directory starting with segment 1.
func NewWriter(dir string, maxSegSize uint64, mode SyncMode) (*Writer, error) {
	return NewWriterWithStartID(dir, 1, maxSegSize, mode)
}

// NewWriterWithStartID creates a WAL Writer starting at startID.
func NewWriterWithStartID(dir string, startID uint64, maxSegSize uint64, mode SyncMode) (*Writer, error) {
	if maxSegSize == 0 {
		maxSegSize = DefaultSegmentSize
	}

	seg, err := CreateSegment(dir, startID)
	if err != nil {
		return nil, err
	}

	return &Writer{
		dir:         dir,
		currSegment: seg,
		maxSegSize:  maxSegSize,
		syncMode:    mode,
	}, nil
}

// Append writes a single record to the WAL, rolling over segments if necessary.
func (w *Writer) Append(rec Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.uncertain != nil {
		return w.uncertain
	}

	payloadLen := uint32(len(rec.Payload))
	recordTotalSize := uint64(RecordHeaderSize + payloadLen)

	if w.currSegment.size+recordTotalSize > w.maxSegSize {
		if err := w.rollSegmentLocked(); err != nil {
			return err
		}
	}

	var header [RecordHeaderSize]byte
	binary.BigEndian.PutUint32(header[0:4], payloadLen)
	header[4] = byte(rec.Type)
	binary.BigEndian.PutUint64(header[5:13], uint64(rec.Term))
	binary.BigEndian.PutUint64(header[13:21], uint64(rec.Index))

	crc := core.ChecksumCRC32(rec.Payload)
	binary.BigEndian.PutUint32(header[21:25], crc)

	if _, err := w.currSegment.file.Write(header[:]); err != nil {
		return w.markUncertain(err)
	}
	if payloadLen > 0 {
		if _, err := w.currSegment.file.Write(rec.Payload); err != nil {
			return w.markUncertain(err)
		}
	}

	w.currSegment.size += recordTotalSize
	w.lastIndex = rec.Index
	w.lastTerm = rec.Term

	if w.syncMode == SyncEveryWrite {
		sync := w.syncRecord
		if sync == nil {
			sync = (*Segment).Sync
		}
		if err := sync(w.currSegment); err != nil {
			return w.markUncertain(err)
		}
	}

	return nil
}

func (w *Writer) markUncertain(err error) error {
	// A partial write or unconfirmed sync may have left durable bytes.
	// Do not append another record on a possibly torn or uncertain prefix.
	w.uncertain = errors.Join(core.ErrWriteOutcomeUnknown, err)
	return w.uncertain
}

// AppendBatch serializes the writes under one lock. A partial batch may persist on failure;
// it is not a crash-atomic transaction.
func (w *Writer) AppendBatch(records []Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.uncertain != nil {
		return w.uncertain
	}

	for _, rec := range records {
		payloadLen := uint32(len(rec.Payload))
		recordTotalSize := uint64(RecordHeaderSize + payloadLen)

		if w.currSegment.size+recordTotalSize > w.maxSegSize {
			if err := w.rollSegmentLocked(); err != nil {
				return err
			}
		}

		var header [RecordHeaderSize]byte
		binary.BigEndian.PutUint32(header[0:4], payloadLen)
		header[4] = byte(rec.Type)
		binary.BigEndian.PutUint64(header[5:13], uint64(rec.Term))
		binary.BigEndian.PutUint64(header[13:21], uint64(rec.Index))

		crc := core.ChecksumCRC32(rec.Payload)
		binary.BigEndian.PutUint32(header[21:25], crc)

		if _, err := w.currSegment.file.Write(header[:]); err != nil {
			return err
		}
		if payloadLen > 0 {
			if _, err := w.currSegment.file.Write(rec.Payload); err != nil {
				return err
			}
		}

		w.currSegment.size += recordTotalSize
		w.lastIndex = rec.Index
		w.lastTerm = rec.Term
	}

	if w.syncMode == SyncEveryWrite {
		return w.currSegment.Sync()
	}

	return nil
}

func (w *Writer) rollSegmentLocked() error {
	if err := w.currSegment.Sync(); err != nil {
		return err
	}
	// Do not close the only usable handle until the successor exists.
	// A failed exclusive create leaves the synced prefix and handle intact.
	old := w.currSegment
	nextID := old.id + 1
	newSeg, err := CreateSegment(w.dir, nextID)
	if err != nil {
		return err
	}

	// The previous segment is already synced. Install the new handle even
	// if closing the old descriptor reports an error; no record was appended
	// by this rollover, and the next call can use the successor.
	w.currSegment = newSeg
	return old.Close()
}

// Sync flushes data to disk.
func (w *Writer) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.uncertain != nil {
		return w.uncertain
	}
	if err := w.currSegment.Sync(); err != nil { return w.markUncertain(err) }
	return nil
}

// Close gracefully closes the active segment.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.currSegment.Close()
}
