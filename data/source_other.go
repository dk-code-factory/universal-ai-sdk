//go:build !linux

package data

import "os"

func openSourceFile(path string) (*os.File, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, ErrInvalidConfig
	}
	return os.Open(path)
}
