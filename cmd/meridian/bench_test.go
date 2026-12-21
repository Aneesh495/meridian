package main

import (
	"strings"
	"testing"
)

func TestBenchRejectsInvalidWorkloadBeforeConnecting(t *testing.T) {
	for _, tt := range []struct{ argument, want string }{
		{"--concurrency=0", "--concurrency must be positive"},
		{"--concurrency=-1", "--concurrency must be positive"},
		{"--duration=0s", "--duration must be positive"},
		{"--duration=-1s", "--duration must be positive"},
		{"--valsize=-1", "--valsize must be non-negative"},
		{"--readpct=-1", "--readpct must be between 0 and 100"},
		{"--readpct=101", "--readpct must be between 0 and 100"},
		{"trailing", "unexpected positional argument"},
	} {
		t.Run(tt.argument, func(t *testing.T) {
			// The invalid endpoint cannot reach a cluster. A workload error must
			// take precedence over the endpoint pre-flight error.
			err := runBench([]string{"--addr=127.0.0.1:not-a-port", tt.argument})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("runBench(%s) returned %v; want %q", tt.argument, err, tt.want)
			}
		})
	}
}
