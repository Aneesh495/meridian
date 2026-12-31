//go:build !(linux || darwin || freebsd || netbsd || openbsd || dragonfly)

package raft

import (
	"errors"
	"os"
)

func acquireStableLock(path string) (*os.File,error) {
	return nil,errors.New("raft: persistent mode requires a supported Unix file lock")
}
