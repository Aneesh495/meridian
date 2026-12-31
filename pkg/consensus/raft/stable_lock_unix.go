//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package raft

import (
	"fmt"
	"os"
	"syscall"
)

// The file remains on disk; the kernel releases the lock on close or process death.
func acquireStableLock(path string) (*os.File,error) {
	f,err:=os.OpenFile(path,os.O_CREATE|os.O_RDWR,0600)
	if err!=nil { return nil,err }
	if err=syscall.Flock(int(f.Fd()),syscall.LOCK_EX|syscall.LOCK_NB); err!=nil {
		_ = f.Close(); return nil,fmt.Errorf("raft: stable image already in use: %w",err)
	}
	return f,nil
}
