package main

import (
	"strings"
	"testing"
)

// Malformed --peers entries were skipped, so a node could start with fewer
// peers than the operator listed.
func TestStartRejectsMalformedPeers(t *testing.T) {
	for _, tt := range []struct{ peers, want string }{
		{"2=127.0.0.1:8001,garbage", "expected id=address"},
		{"x=127.0.0.1:8001", "peer id must be a positive integer"},
		{"0=127.0.0.1:8001", "peer id must be a positive integer"},
		{"2=", "expected id=address"},
	} {
		t.Run(tt.peers, func(t *testing.T) {
			err := runStart([]string{"--peers", tt.peers, "--data", t.TempDir(), "--listen", "127.0.0.1:0"})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("runStart(--peers %q) returned %v; want %q", tt.peers, err, tt.want)
			}
		})
	}
}
