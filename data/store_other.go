//go:build !linux

package data

func openFileLock(string) (fileLocker, error) { return nil, ErrInvalidConfig }
