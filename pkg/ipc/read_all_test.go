//go:build !android

package ipc

import (
	"context"
	"testing"

	"github.com/gofsd/shmring"
	"github.com/gofsd/shmring/backend"
)

// closingStorage runs onClosedLoad just before the reader learns whether the
// ring is closed: the moment between its look at tail and its look at closed.
type closingStorage struct {
	backend.Storage
	onClosedLoad func()
}

// closedOffset is shmring's header offset of the closed flag.
const closedOffset = 32

func (s *closingStorage) ReadAt(p []byte, off int64) (int, error) {
	if off == closedOffset && s.onClosedLoad != nil {
		f := s.onClosedLoad
		s.onClosedLoad = nil
		f()
	}
	return s.Storage.ReadAt(p, off)
}

// TestReadAllKeepsBytesWrittenJustBeforeClose lands a whole message and the
// close between a reader's two looks at the ring, which shmring reports as
// io.EOF on a ring that still holds the message.
func TestReadAllKeepsBytesWrittenJustBeforeClose(t *testing.T) {
	const size = 1024
	mem := backend.NewMemStorage(size + 64)
	w, err := shmring.NewWriter(mem, size)
	if err != nil {
		t.Fatal(err)
	}
	st := &closingStorage{Storage: mem, onClosedLoad: func() {
		if _, err := w.Write([]byte("the whole response")); err != nil {
			t.Error(err)
		}
		if err := w.Close(); err != nil {
			t.Error(err)
		}
	}}
	r, err := shmring.NewReader(st, size)
	if err != nil {
		t.Fatal(err)
	}
	got, err := readAll(context.Background(), r)
	if err != nil || string(got) != "the whole response" {
		t.Fatalf("readAll = %q, %v", got, err)
	}
}
