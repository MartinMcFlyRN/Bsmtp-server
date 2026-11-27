//go:build darwin

package main

import (
	"os"
	"syscall"
)

// On macOS plain fsync(2) only hands data to the drive; F_FULLFSYNC also
// flushes the drive's cache, for everything already handed to it. So each
// file gets a cheap fsync and the batch pays for one F_FULLFSYNC.

func syncData(files []*os.File) error {
	if len(files) == 0 {
		return nil
	}
	for _, f := range files {
		if err := syscall.Fsync(int(f.Fd())); err != nil {
			return err
		}
	}
	return fullFsync(files[0])
}

func syncDirs(dirs []string) error {
	if len(dirs) == 0 {
		return nil
	}
	var last *os.File
	for _, dir := range dirs {
		d, err := os.Open(dir)
		if err != nil {
			return err
		}
		if err := syscall.Fsync(int(d.Fd())); err != nil {
			d.Close()
			return err
		}
		if last != nil {
			last.Close()
		}
		last = d
	}
	defer last.Close()
	return fullFsync(last)
}

func fullFsync(f *os.File) error {
	if _, _, e := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), syscall.F_FULLFSYNC, 0); e != 0 {
		return e
	}
	return nil
}
