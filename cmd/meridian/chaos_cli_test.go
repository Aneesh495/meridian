package main

import (
	"strings"
	"testing"
)

func TestChaosRejectsEmptyOrInvalidWorkloads(t *testing.T) {
	for _, tt := range []struct{ argument, want string }{
		{"--ops=0", "--ops must be positive"},
		{"--ops=-1", "--ops must be positive"},
		{"--droprate=-0.1", "--droprate must be between 0 and 1"},
		{"--droprate=1.1", "--droprate must be between 0 and 1"},
		{"--droprate=NaN", "--droprate must be between 0 and 1"},
	} {
		t.Run(tt.argument, func(t *testing.T) {
			err := runChaos([]string{"--nodes=5", "--seed=42", tt.argument})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("runChaos(%s) returned %v; want %q", tt.argument, err, tt.want)
			}
		})
	}
}

func TestChaosRejectsNonPositiveNodeCount(t *testing.T) {
	for _, argument := range []string{"--nodes=0", "--nodes=-1"} {
		t.Run(argument, func(t *testing.T) {
			err := runChaos([]string{argument, "--ops=5", "--seed=42"})
			if err == nil || !strings.Contains(err.Error(), "--nodes must be positive") {
				t.Fatalf("runChaos(%s) returned %v; want %q", argument, err, "--nodes must be positive")
			}
		})
	}
}
