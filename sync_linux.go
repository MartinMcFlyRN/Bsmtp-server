//go:build linux

package main

import (
	"os"
	"syscall"
)

// On Linux one syncfs(2) flushes every pending write of the filesystem,
// so a whole batch costs a single call. The queue must live on a single
// filesystem.

func syncData(files []*os.File) error {
	if len(files) == 0 {
		return nil
	}
	return syncfs(files[0])
}

func syncDirs(dirs []string) error {
	if len(dirs) == 0 {
		return nil
	}
	d, err := os.Open(dirs[0])
	if err != nil {
		return err
	}
	defer d.Close()
	return syncfs(d)
}

func syncfs(f *os.File) error {
	if _, _, e := syscall.Syscall(syscall.SYS_SYNCFS, f.Fd(), 0, 0); e != 0 {
		return e
	}
	return nil
}
