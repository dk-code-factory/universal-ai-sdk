package agents

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

type checkpointFSWriter func([]byte) (int, error)

func (w checkpointFSWriter) Write(b []byte) (int, error) { return w(b) }

func TestCheckpointFSCompleteWrites(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	partial := checkpointFSWriter(func(b []byte) (int, error) {
		if len(b) > 2 {
			b = b[:2]
		}
		return out.Write(b)
	})
	if err := checkpointWriteAll(partial, []byte("complete bytes")); err != nil || out.String() != "complete bytes" {
		t.Fatal("partial writes lost bytes", err, out.String())
	}
	for _, count := range []int{-1, 0, 9} {
		err := checkpointWriteAll(checkpointFSWriter(func([]byte) (int, error) { return count, nil }), []byte("abc"))
		if !errors.Is(err, io.ErrShortWrite) {
			t.Fatal("invalid writer progress accepted", count, err)
		}
	}
	calls := 0
	err := checkpointWriteAll(checkpointFSWriter(func([]byte) (int, error) {
		calls++
		return 1, io.ErrUnexpectedEOF
	}), []byte("abc"))
	if !errors.Is(err, io.ErrUnexpectedEOF) || calls != 1 {
		t.Fatal("write continued after partial error", err, calls)
	}
	if err := checkpointWriteAll(checkpointFSWriter(func([]byte) (int, error) { t.Fatal("empty write invoked writer"); return 0, nil }), nil); err != nil {
		t.Fatal(err)
	}
}
