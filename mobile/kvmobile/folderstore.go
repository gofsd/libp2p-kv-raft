package kvmobile

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/gofsd/libp2p-kv-raft/pkg/foldersync"
)

// FolderStore is a shared folder that Go cannot open itself: on Android, one
// the person chose with the system folder picker, which is reachable only
// through the platform's document API. The app implements this interface and
// the engine uses the folder through it.
//
// Every path is relative to the folder, with "/" separators, and has already
// been checked by this package: it is never absolute and never contains a
// ".." segment. Every method may be called from any goroutine.
//
// A temp file is the half-received form of one version of one path, named by
// the pair (path, digest). It must not be visible to List, must survive the
// app being stopped, and is private to its pair: two versions of one path
// never share one.
type FolderStore interface {
	// List returns every regular file under the folder as a JSON array of
	// {"path","size","mtime_ns"}, temp files left out.
	List() (string, error)
	// Read returns up to max bytes of path starting at offset, and nothing
	// at or past the end.
	Read(path string, offset int64, max int) ([]byte, error)
	// TempSize is how many bytes of the temp file exist; 0 if there is none.
	TempSize(path, digest string) (int64, error)
	// TempRead is Read, of the temp file.
	TempRead(path, digest string, offset int64, max int) ([]byte, error)
	// TempWrite appends chunk to the temp file, creating it, and any
	// directory on the way to path, as needed.
	TempWrite(path, digest string, chunk []byte) error
	// TempCommit makes the temp file the file at path, replacing one that is
	// there. With no temp file it creates an empty file.
	TempCommit(path, digest string) error
	// TempAbort discards the temp file. With none, it does nothing.
	TempAbort(path, digest string) error
	// Rename moves a file, creating directories on the way. It must refuse
	// when a file already exists at to.
	Rename(from, to string) error
	// Remove deletes a file. One that is already gone is not an error.
	Remove(path string) error
	// Free is the bytes available to the folder, or -1 if it cannot be known.
	Free() int64
	// Total is the size of the folder's volume, or 0 if it cannot be known.
	Total() int64
}

// readStep is how much one Read asks the app for. It is pkg/chandata's chunk
// cap, so a file read for serving crosses the binding once per chunk sent.
const readStep = 256 * 1024

// callbackStore is a foldersync.Store over a FolderStore.
type callbackStore struct {
	fs FolderStore
}

func (c callbackStore) Traits() foldersync.StoreTraits {
	// Anything reached through a document provider is treated as unable to
	// tell names apart by case and as refusing the characters Windows
	// refuses: that is true of Android's own storage, and assuming it of a
	// provider that could do better only costs a file being skipped with a
	// stated reason.
	return foldersync.StoreTraits{CaseInsensitive: true, WindowsNames: true}
}

func (c callbackStore) List(ctx context.Context) ([]foldersync.FileInfo, error) {
	raw, err := c.fs.List()
	if err != nil {
		return nil, err
	}
	var entries []struct {
		Path    string `json:"path"`
		Size    int64  `json:"size"`
		MTimeNS int64  `json:"mtime_ns"`
	}
	if err := json.Unmarshal([]byte(raw), &entries); err != nil {
		return nil, fmt.Errorf("kvmobile: the folder's listing is not JSON: %w", err)
	}
	out := make([]foldersync.FileInfo, 0, len(entries))
	for _, e := range entries {
		if strings.HasSuffix(e.Path, foldersync.TempSuffix) {
			continue
		}
		out = append(out, foldersync.FileInfo{Path: e.Path, Size: e.Size, MTimeNS: e.MTimeNS})
	}
	return out, nil
}

// checked is the one gate every path passes on its way to the app.
func checked(p string) (string, error) {
	norm, err := foldersync.NormalizePath(p)
	if err != nil {
		return "", err
	}
	return norm, nil
}

type callbackReader struct {
	read   func(offset int64, max int) ([]byte, error)
	offset int64
	buf    []byte
	done   bool
}

func (r *callbackReader) Read(p []byte) (int, error) {
	if len(r.buf) == 0 {
		if r.done {
			return 0, io.EOF
		}
		chunk, err := r.read(r.offset, readStep)
		if err != nil {
			return 0, err
		}
		if len(chunk) == 0 {
			r.done = true
			return 0, io.EOF
		}
		r.offset += int64(len(chunk))
		r.buf = chunk
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

func (r *callbackReader) Close() error { return nil }

func (c callbackStore) Open(path string, offset int64) (io.ReadCloser, error) {
	p, err := checked(path)
	if err != nil {
		return nil, err
	}
	// Asked for up front, so a file that is not there fails at Open and not
	// at the first Read, which is what the engine expects of a store.
	first, err := c.fs.Read(p, offset, readStep)
	if err != nil {
		return nil, err
	}
	r := &callbackReader{read: func(off int64, max int) ([]byte, error) { return c.fs.Read(p, off, max) },
		offset: offset + int64(len(first)), buf: first, done: len(first) == 0}
	return r, nil
}

type callbackTemp struct {
	fs           FolderStore
	path, digest string
	reader       *callbackReader
}

func (t *callbackTemp) Read(p []byte) (int, error) { return t.reader.Read(p) }
func (t *callbackTemp) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := t.fs.TempWrite(t.path, t.digest, p); err != nil {
		return 0, err
	}
	return len(p), nil
}
func (t *callbackTemp) Commit() error { return t.fs.TempCommit(t.path, t.digest) }
func (t *callbackTemp) Abort() error  { return t.fs.TempAbort(t.path, t.digest) }
func (t *callbackTemp) Close() error  { return nil }

func (c callbackStore) OpenTemp(path, digest string) (foldersync.TempFile, error) {
	p, err := checked(path)
	if err != nil {
		return nil, err
	}
	if len(digest) < 12 {
		return nil, fmt.Errorf("kvmobile: digest %q", digest)
	}
	// The size is read now and bounds what Read yields: bytes appended
	// through this same handle are not read back by it.
	size, err := c.fs.TempSize(p, digest)
	if err != nil {
		return nil, err
	}
	reader := &callbackReader{done: size == 0}
	reader.read = func(off int64, max int) ([]byte, error) {
		if off >= size {
			return nil, nil
		}
		if int64(max) > size-off {
			max = int(size - off)
		}
		return c.fs.TempRead(p, digest, off, max)
	}
	return &callbackTemp{fs: c.fs, path: p, digest: digest, reader: reader}, nil
}

func (c callbackStore) Rename(from, to string) error {
	f, err := checked(from)
	if err != nil {
		return err
	}
	t, err := checked(to)
	if err != nil {
		return err
	}
	return c.fs.Rename(f, t)
}

func (c callbackStore) Remove(path string) error {
	p, err := checked(path)
	if err != nil {
		return err
	}
	return c.fs.Remove(p)
}

func (c callbackStore) Free() (free, total int64) {
	free = c.fs.Free()
	if free < 0 {
		return foldersync.FreeUnknown, 0
	}
	return free, c.fs.Total()
}

// FolderSyncCheckStore runs pkg/foldersync's store conformance check against
// an app-implemented folder, which must be empty. It returns "" when the
// folder behaves as the engine needs, and otherwise one line per way it does
// not. The same check passes against an ordinary directory on the host, so a
// line here is a fault in the app's implementation.
func FolderSyncCheckStore(store FolderStore) string {
	if store == nil {
		return "no store"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*callTimeout)
	defer cancel()
	return strings.Join(foldersync.CheckStore(ctx, callbackStore{fs: store}), "\n")
}

// FolderSyncShareStore is FolderSyncShare for a folder the app reaches
// itself: it adds store to the set alias as this device's folder. where is
// how the folder is shown to a person (its name, or its URI); it is only
// remembered and displayed.
func FolderSyncShareStore(alias, label, mode, where string, store FolderStore) error {
	f, err := running()
	if err != nil {
		return err
	}
	if store == nil {
		return fmt.Errorf("kvmobile: FolderSyncShareStore: no store")
	}
	m, err := parseMode(mode)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	if err := f.eng.Share(ctx, alias, label, m, callbackStore{fs: store}); err != nil {
		return fmt.Errorf("kvmobile: FolderSyncShareStore: %w", err)
	}
	fsMu.Lock()
	f.locations[alias] = where
	err = f.saveLocations()
	fsMu.Unlock()
	f.eng.Nudge(alias)
	return err
}

// FolderSyncAttachStore gives the engine back a folder it cannot reopen by
// itself after a restart. The app calls it once per picked folder after every
// FolderSyncStart; nothing is written to the replicated store.
func FolderSyncAttachStore(alias string, store FolderStore) error {
	f, err := running()
	if err != nil {
		return err
	}
	if store == nil {
		return fmt.Errorf("kvmobile: FolderSyncAttachStore: no store")
	}
	if err := f.eng.Attach(alias, callbackStore{fs: store}); err != nil {
		return fmt.Errorf("kvmobile: FolderSyncAttachStore: %w", err)
	}
	f.eng.Nudge(alias)
	return nil
}
