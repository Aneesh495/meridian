package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/Aneesh495/meridian/pkg/core"
)

func TestWALAppendAndReadSequential(t *testing.T) {
	dir, err := os.MkdirTemp("", "meridian-wal-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	// Use small 1KB segment size to force frequent rollovers
	writer, err := NewWriter(dir, 1024, SyncEveryWrite)
	if err != nil {
		t.Fatalf("failed to create writer: %v", err)
	}

	const totalRecords = 50
	for i := 1; i <= totalRecords; i++ {
		rec := Record{
			Type:    core.OpPut,
			Term:    1,
			Index:   core.Index(i),
			Payload: []byte(fmt.Sprintf("key-%04d=val-%04d", i, i)),
		}
		if err := writer.Append(rec); err != nil {
			t.Fatalf("failed to append record %d: %v", i, err)
		}
	}
	_ = writer.Close()

	// Recover and verify
	result, err := Recover(dir)
	if err != nil {
		t.Fatalf("recovery failed: %v", err)
	}
	defer func() {
		for _, s := range result.Segments {
			_ = s.Close()
		}
	}()

	if len(result.Records) != totalRecords {
		t.Fatalf("expected %d records, got %d", totalRecords, len(result.Records))
	}

	if result.LastIndex != totalRecords {
		t.Fatalf("expected last index %d, got %d", totalRecords, result.LastIndex)
	}

	for i, rec := range result.Records {
		expectedIdx := core.Index(i + 1)
		if rec.Index != expectedIdx {
			t.Fatalf("index mismatch: expected %d, got %d", expectedIdx, rec.Index)
		}
		expectedPayload := fmt.Sprintf("key-%04d=val-%04d", i+1, i+1)
		if !bytes.Equal(rec.Payload, []byte(expectedPayload)) {
			t.Fatalf("payload mismatch at %d: %s vs %s", i, string(rec.Payload), expectedPayload)
		}
	}
}

func TestWALRecoveryTornWrite(t *testing.T) {
	dir, err := os.MkdirTemp("", "meridian-wal-torn-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	writer, err := NewWriter(dir, 1024*1024, SyncEveryWrite)
	if err != nil {
		t.Fatalf("failed to create writer: %v", err)
	}

	for i := 1; i <= 10; i++ {
		rec := Record{
			Type:    core.OpPut,
			Term:    2,
			Index:   core.Index(i),
			Payload: []byte(fmt.Sprintf("stable-record-%d", i)),
		}
		if err := writer.Append(rec); err != nil {
			t.Fatalf("failed to append: %v", err)
		}
	}
	_ = writer.Close()

	// Simulate a torn partial write by appending 10 bytes of garbage to segment file
	segPath := filepath.Join(dir, "0000000000000001.wal")
	f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("failed to open segment: %v", err)
	}
	_, _ = f.Write([]byte("torn-garba"))
	_ = f.Close()

	// Recover should detect and repair the torn write
	result, err := Recover(dir)
	if err != nil {
		t.Fatalf("recovery failed: %v", err)
	}
	defer func() {
		for _, s := range result.Segments {
			_ = s.Close()
		}
	}()

	if len(result.Records) != 10 {
		t.Fatalf("expected 10 records after torn write recovery, got %d", len(result.Records))
	}
}

func TestRecoveryRepairsOnlyIncompleteFinalRecords(t *testing.T) {
	for _, scenario := range []string{"partial header", "partial payload", "empty checksum", "middle checksum", "nonfinal partial header"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			seg, err := CreateSegment(dir, 1)
			if err != nil {
				t.Fatal(err)
			}
			writer := &Writer{currSegment: seg, maxSegSize: DefaultSegmentSize, syncMode: SyncEveryWrite}
			if err := writer.Append(Record{Type: core.OpPut, Term: 1, Index: 1, Payload: []byte("first")}); err != nil {
				t.Fatal(err)
			}
			prefix := seg.Size()
			if err := writer.Append(Record{Type: core.OpPut, Term: 1, Index: 2}); err != nil {
				t.Fatal(err)
			}
			if err := writer.Append(Record{Type: core.OpPut, Term: 1, Index: 3, Payload: []byte("third")}); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			original, err := os.ReadFile(seg.path)
			if err != nil {
				t.Fatal(err)
			}
			switch scenario {
			case "partial header", "nonfinal partial header":
				original = original[:prefix+10]
			case "partial payload":
				original = original[:len(original)-2]
			case "empty checksum":
				original[prefix+21] ^= 1
			case "middle checksum":
				original[SegmentHeaderSize+RecordHeaderSize] ^= 1
			}
			if err := os.WriteFile(seg.path, original, 0644); err != nil {
				t.Fatal(err)
			}
			if scenario == "nonfinal partial header" {
				next, err := CreateSegment(dir, 2)
				if err != nil {
					t.Fatal(err)
				}
				if err := next.Close(); err != nil {
					t.Fatal(err)
				}
			}
			result, err := Recover(dir)
			if result != nil {
				defer func() {
					for _, s := range result.Segments {
						_ = s.Close()
					}
				}()
			}
			actual, readErr := os.ReadFile(seg.path)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if scenario == "partial header" || scenario == "partial payload" {
				wantSize, wantCount := prefix, 1
				if scenario == "partial payload" {
					wantSize += RecordHeaderSize
					wantCount++
				}
				if err != nil || result == nil || len(result.Records) != wantCount {
					t.Errorf("expected %d valid records, got %v, %v", wantCount, result, err)
				}
				if !bytes.Equal(actual, original[:wantSize]) {
					t.Errorf("repaired length = %d, expected %d", len(actual), wantSize)
				}
			} else {
				if err == nil {
					t.Error("corrupt or nonfinal record should fail recovery")
				}
				if scenario != "nonfinal partial header" && !errors.Is(err, core.ErrCRC32Mismatch) {
					t.Errorf("expected checksum error, got %v", err)
				}
				if !bytes.Equal(actual, original) {
					t.Error("failed recovery modified segment bytes")
				}
			}
		})
	}
}

func TestWALRolloverCanRetryAfterCreateFailure(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(fmt.Sprintf("batch=%t", batch), func(t *testing.T) {
			dir := t.TempDir()
			writer, err := NewWriter(dir, SegmentHeaderSize+RecordHeaderSize+5, SyncEveryWrite)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			first := Record{Type: core.OpPut, Term: 1, Index: 1, Payload: []byte("first")}
			second := Record{Type: core.OpPut, Term: 1, Index: 2, Payload: []byte("other")}
			if err := writer.Append(first); err != nil {
				t.Fatal(err)
			}
			// A real exclusive-create failure, followed by removing the obstruction.
			block := filepath.Join(dir, "0000000000000002.wal")
			if err := os.Mkdir(block, 0700); err != nil {
				t.Fatal(err)
			}
			appendSecond := func() error {
				if batch {
					return writer.AppendBatch([]Record{second})
				}
				return writer.Append(second)
			}
			if err := appendSecond(); err == nil {
				t.Fatal("expected rollover to fail")
			}
			if writer.lastIndex != 1 || writer.currSegment.ID() != 1 {
				t.Fatal("failed rollover advanced the durable prefix")
			}
			if err := os.Remove(block); err != nil {
				t.Fatal(err)
			}
			if err := appendSecond(); err != nil {
				t.Fatalf("retry after removing obstruction: %v", err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			result, err := Recover(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				for _, s := range result.Segments {
					_ = s.Close()
				}
			}()
			if len(result.Records) != 2 || result.LastIndex != 2 ||
				!bytes.Equal(result.Records[0].Payload, first.Payload) ||
				!bytes.Equal(result.Records[1].Payload, second.Payload) {
				t.Fatalf("unexpected recovered prefix: %+v", result.Records)
			}
		})
	}
}

func TestWALUncertainSyncStopsFurtherWritesAndPreservesRecoveredRecord(t *testing.T) {
	dir := t.TempDir()
	writer, err := NewWriter(dir, 4096, SyncEveryWrite)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	// Model loss of the sync receipt after an actual successful disk sync.
	writer.syncRecord = func(segment *Segment) error {
		if err := segment.Sync(); err != nil {
			return err
		}
		return errors.New("fixture lost sync receipt")
	}
	first := Record{Type: core.OpPut, Term: 1, Index: 1, Payload: []byte("committed")}
	if err := writer.Append(first); !errors.Is(err, core.ErrWriteOutcomeUnknown) {
		t.Fatalf("expected uncertain append outcome: %v", err)
	}
	second := Record{Type: core.OpPut, Term: 1, Index: 2, Payload: []byte("must not append")}
	if err := writer.Append(second); !errors.Is(err, core.ErrWriteOutcomeUnknown) {
		t.Fatalf("writer continued after uncertain prefix: %v", err)
	}
	if err := writer.AppendBatch([]Record{second}); !errors.Is(err, core.ErrWriteOutcomeUnknown) {
		t.Fatalf("batch bypassed uncertain prefix: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	result, err := Recover(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, segment := range result.Segments {
			_ = segment.Close()
		}
	}()
	if len(result.Records) != 1 || result.LastIndex != 1 || !bytes.Equal(result.Records[0].Payload, first.Payload) {
		t.Fatalf("unexpected recovered prefix: %+v", result.Records)
	}
}
