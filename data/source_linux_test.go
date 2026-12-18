//go:build linux

package data

import "testing"

func TestSigned32BitFilesystemMagic(t *testing.T) {
	t.Parallel()
	var signed int32 = -1859950530 // Btrfs magic 0x9123683e stored in a 32-bit statfs field.
	if !supportedFilesystem(uint32(signed)) {
		t.Fatal("Btrfs filesystem rejected")
	}
	if supportedFilesystem(0) {
		t.Fatal("unknown filesystem accepted")
	}
}
