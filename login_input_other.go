//go:build !linux

package agents

import "os"

// Native runtime preparation rejects non-Linux platforms before login.
func loginTerminalInput(file *os.File) (*os.File, error) { return nil, nil }
