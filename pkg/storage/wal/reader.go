package wal

import (
	"encoding/binary"
	"fmt"
	"io"

	"github.com/Aneesh495/meridian/pkg/core"
)

// Reader sequentially scans records from a segment file.
type Reader struct {
	segment *Segment
	offset  int64
}

// NewReader creates a Reader for a given Segment.
func NewReader(segment *Segment) *Reader {
	return &Reader{
		segment: segment,
		offset:  int64(SegmentHeaderSize),
	}
}

// Next reads the next record. EOF denotes the exact segment boundary;
// an incomplete header or payload is reported separately as io.ErrUnexpectedEOF.
func (r *Reader) Next() (*Record, error) {
	if r.offset >= int64(r.segment.size) {
		return nil, io.EOF
	}

	remaining := int64(r.segment.size) - r.offset
	if remaining < RecordHeaderSize {
		return nil, fmt.Errorf("incomplete record header at offset %d: %w", r.offset, io.ErrUnexpectedEOF)
	}
	var header [RecordHeaderSize]byte
	if _, err := r.segment.file.ReadAt(header[:], r.offset); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("read record header at offset %d: %w", r.offset, err)
	}

	payloadLen := binary.BigEndian.Uint32(header[0:4])
	opType := core.OpType(header[4])
	term := core.Term(binary.BigEndian.Uint64(header[5:13]))
	index := core.Index(binary.BigEndian.Uint64(header[13:21]))
	expectedCRC := binary.BigEndian.Uint32(header[21:25])

	if int64(payloadLen) > remaining-int64(RecordHeaderSize) {
		return nil, fmt.Errorf("incomplete record payload at offset %d: %w", r.offset, io.ErrUnexpectedEOF)
	}
	var payload []byte
	if payloadLen > 0 {
		payload = make([]byte, payloadLen)
		payloadOffset := r.offset + int64(RecordHeaderSize)
		if _, err := r.segment.file.ReadAt(payload, payloadOffset); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, fmt.Errorf("read record payload at offset %d: %w", r.offset, err)
		}
	}
	actualCRC := core.ChecksumCRC32(payload)
	if actualCRC != expectedCRC {
		return nil, fmt.Errorf("%w: at offset %d (term=%d, index=%d)", core.ErrCRC32Mismatch, r.offset, term, index)
	}

	r.offset += int64(RecordHeaderSize) + int64(payloadLen)

	return &Record{
		Type:    opType,
		Term:    term,
		Index:   index,
		Payload: payload,
	}, nil
}

// Offset returns the current scan offset.
func (r *Reader) Offset() int64 {
	return r.offset
}
