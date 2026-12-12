package main

import (
	"strings"
	"testing"
	"time"
)

// The --id flag is documented as a 1-based integer, but 0 and negative values
// were accepted and converted to a uint64 node id.
func TestStartRejectsNonPositiveNodeID(t *testing.T) {
	for _, id := range []string{"0", "-2"} {
		t.Run(id, func(t *testing.T) {
			done := make(chan error, 1)
			args := []string{"--id", id, "--data", t.TempDir(), "--listen", "127.0.0.1:0"}
			go func() { done <- runStart(args) }()
			select {
			case err := <-done:
				if err == nil || !strings.Contains(err.Error(), "--id must be a positive integer") {
					t.Fatalf("runStart(--id %s) returned %v; want a positive-integer error", id, err)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("runStart(--id %s) did not reject the node id and kept running", id)
			}
		})
	}
}
