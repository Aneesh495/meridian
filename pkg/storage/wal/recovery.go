package wal

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/Aneesh495/meridian/pkg/core"
)

// RecoveryResult contains the state recovered from WAL replay.
type RecoveryResult struct {
	Records   []Record
	LastTerm  core.Term
	LastIndex core.Index
	Segments  []*Segment
}

// Recover scans all WAL segments and repairs only an incomplete final record.
// Checksums and incomplete records before the final segment fail without truncation.
func Recover(dir string) (*RecoveryResult, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return &RecoveryResult{}, nil
		}
		return nil, err
	}

	var segIDs []uint64
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasSuffix(name, ".wal") && !entry.IsDir() {
			base := strings.TrimSuffix(name, ".wal")
			id, err := strconv.ParseUint(base, 10, 64)
			if err == nil {
				segIDs = append(segIDs, id)
			}
		}
	}

	sort.Slice(segIDs, func(i, j int) bool { return segIDs[i] < segIDs[j] })

	var recovered []Record
	var lastTerm core.Term
	var lastIndex core.Index
	var openedSegments []*Segment
	succeeded := false
	defer func() {
		if !succeeded {
			for _, seg := range openedSegments {
				_ = seg.Close()
			}
		}
	}()

	for i, id := range segIDs {
		seg, err := OpenSegment(dir, id, false)
		if err != nil {
			return nil, fmt.Errorf("failed to open segment %d: %w", id, err)
		}
		openedSegments = append(openedSegments, seg)

		reader := NewReader(seg)
		for {
			rec, err := reader.Next()
			if err != nil {
				if err == io.EOF {
					break
				}
				if i != len(segIDs)-1 || !errors.Is(err, io.ErrUnexpectedEOF) {
					return nil, fmt.Errorf("recover segment %d: %w", id, err)
				}
				// Incomplete final record: preserve the last fully verified prefix.
				validOffset := reader.Offset()
				if err := seg.file.Truncate(validOffset); err != nil {
					return nil, fmt.Errorf("repair final segment %d: %w", id, err)
				}
				if err := seg.Sync(); err != nil {
					return nil, fmt.Errorf("sync repaired segment %d: %w", id, err)
				}
				seg.size = uint64(validOffset)
				break
			}

			recovered = append(recovered, *rec)
			if rec.Term > lastTerm {
				lastTerm = rec.Term
			}
			if rec.Index > lastIndex {
				lastIndex = rec.Index
			}
		}
	}

	succeeded = true
	return &RecoveryResult{
		Records:   recovered,
		LastTerm:  lastTerm,
		LastIndex: lastIndex,
		Segments:  openedSegments,
	}, nil
}
