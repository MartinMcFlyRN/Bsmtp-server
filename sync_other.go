//go:build !linux && !darwin

package main

import "os"

// Portable fallback: one sync per file and per directory.

func syncData(files []*os.File) error {
	for _, f := range files {
		if err := f.Sync(); err != nil {
			return err
		}
	}
	return nil
}

func syncDirs(dirs []string) error {
	for _, dir := range dirs {
		d, err := os.Open(dir)
		if err != nil {
			return err
		}
		d.Sync() // not supported for directories everywhere (e.g. Windows)
		d.Close()
	}
	return nil
}
