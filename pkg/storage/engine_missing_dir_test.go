package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Aneesh495/meridian/pkg/storage/wal"
)

// meridian start with a data directory that does not exist yet failed with
// "failed to initialize WAL writer: open ...: no such file or directory".
func TestOpenCreatesMissingDataDirectory(t *testing.T) {
	root, err := os.MkdirTemp("", "meridian-storage-missing-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)

	dir := filepath.Join(root, "data", "node-1")
	opts := DefaultOptions
	opts.DataDir = dir
	opts.SyncMode = wal.SyncEveryWrite

	engine, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(%s) failed: %v", dir, err)
	}
	defer engine.Close()

	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		t.Fatalf("data directory %s was not created: %v", dir, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatalf("no WAL segment created in %s", dir)
	}
}
