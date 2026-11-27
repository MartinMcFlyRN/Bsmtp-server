//go:build !unix

package main

import (
	"os"
	"path/filepath"
)

// lockDir has no locking on this platform: run one bsmtp per queue.
func lockDir(dir string) (*os.File, error) {
	return os.OpenFile(filepath.Join(dir, ".lock"), os.O_CREATE|os.O_RDWR, 0o644)
}
