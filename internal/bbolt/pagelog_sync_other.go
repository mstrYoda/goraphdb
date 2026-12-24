//go:build !linux

package bbolt

import "os"

func fdatasyncFile(f *os.File) error { return f.Sync() }
