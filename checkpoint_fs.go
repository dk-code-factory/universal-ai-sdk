package agents

import (
	"crypto/rand"
	"encoding/hex"
	"io"
)

type checkpointFileIdentity struct{ device, inode uint64 }
type checkpointTemporary interface {
	io.Writer
	Sync() error
	Close() error
	name() string
}

// Operations own directory-relative descriptors. Fault tests decorate these
// concrete filesystem boundaries; production never reads a callback from data.
type checkpointFileOperations interface {
	readTarget(int64) ([]byte, bool, checkpointFileIdentity, error)
	createTemp() (checkpointTemporary, error)
	verifyTarget(bool, checkpointFileIdentity) error
	rename(string) error
	syncTarget(checkpointFileIdentity) error
	syncDirectory() error
	removeTemp(string) error
	checkIdentity() error
	close() error
}

func checkpointWriteAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if n < 0 || n > len(b) {
			return io.ErrShortWrite
		}
		b = b[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func checkpointRandomSuffix() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", checkpointFailure(errCheckpointIO, "temporary_identity", nil)
	}
	return hex.EncodeToString(b[:]), nil
}
