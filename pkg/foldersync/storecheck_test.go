package foldersync

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestTheDirectoryStoreConforms(t *testing.T) {
	for name, traits := range map[string]StoreTraits{"plain": {}, "restricted names": {CaseInsensitive: true, WindowsNames: true}} {
		store, err := NewOSStore(t.TempDir(), traits)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range CheckStore(context.Background(), store) {
			t.Errorf("%s: %s", name, p)
		}
	}
}

// The check is only worth having if a store that is wrong fails it. Each of
// these is a mistake a second implementation could plausibly make.
func TestTheCheckCatchesAStoreThatIsWrong(t *testing.T) {
	cases := map[string]func(*brokenStore){
		"lists half-received files":    func(b *brokenStore) { b.listTemps = true },
		"rename overwrites":            func(b *brokenStore) { b.renameOverwrites = true },
		"ignores the offset":           func(b *brokenStore) { b.ignoreOffset = true },
		"abort keeps the partial":      func(b *brokenStore) { b.abortKeeps = true },
		"versions share one temp file": func(b *brokenStore) { b.sharedTemp = true },
		"reopened temp starts empty":   func(b *brokenStore) { b.truncateOnReopen = true },
	}
	for name, breakIt := range cases {
		inner, err := NewOSStore(t.TempDir(), StoreTraits{})
		if err != nil {
			t.Fatal(err)
		}
		b := &brokenStore{OSStore: inner}
		breakIt(b)
		if problems := CheckStore(context.Background(), b); len(problems) == 0 {
			t.Errorf("a store that %s passed the check", name)
		}
	}
}

type brokenStore struct {
	*OSStore
	listTemps, renameOverwrites, ignoreOffset, abortKeeps, sharedTemp, truncateOnReopen bool
}

func (b *brokenStore) List(ctx context.Context) ([]FileInfo, error) {
	out, err := b.OSStore.List(ctx)
	if b.listTemps {
		filepath.WalkDir(b.Root(), func(p string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() && strings.HasSuffix(p, TempSuffix) {
				rel, _ := filepath.Rel(b.Root(), p)
				out = append(out, FileInfo{Path: filepath.ToSlash(rel)})
			}
			return nil
		})
	}
	return out, err
}

func (b *brokenStore) Rename(from, to string) error {
	if b.renameOverwrites {
		os.Remove(filepath.Join(b.Root(), filepath.FromSlash(to)))
	}
	return b.OSStore.Rename(from, to)
}

func (b *brokenStore) Open(p string, offset int64) (io.ReadCloser, error) {
	if b.ignoreOffset {
		offset = 0
	}
	return b.OSStore.Open(p, offset)
}

type keepOnAbort struct{ TempFile }

func (k keepOnAbort) Abort() error { return k.Close() }

func (b *brokenStore) OpenTemp(p, digest string) (TempFile, error) {
	if b.sharedTemp {
		digest = strings.Repeat("0", 64)
	}
	if b.truncateOnReopen {
		if t, err := b.OSStore.OpenTemp(p, digest); err == nil {
			_ = t.Abort()
		}
	}
	t, err := b.OSStore.OpenTemp(p, digest)
	if err == nil && b.abortKeeps {
		return keepOnAbort{t}, nil
	}
	return t, err
}
