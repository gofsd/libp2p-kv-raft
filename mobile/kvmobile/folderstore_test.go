package kvmobile

import (
	"encoding/json"
	"errors"
	iofs "io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gofsd/libp2p-kv-raft/pkg/foldersync"
)

// dirFolderStore is a FolderStore over a directory: what the app writes in
// Kotlin over the document API, written here in Go over os, so the adapter
// between the two can be held to the engine's own conformance check on the
// host. It is deliberately naive about paths -- the adapter is what must
// keep a hostile one from ever reaching it.
type dirFolderStore struct {
	root string
	free int64
	// sawHostile records any path that should never have been let through.
	sawHostile []string
}

func (d *dirFolderStore) full(p string) string {
	if strings.Contains(p, "..") || strings.HasPrefix(p, "/") {
		d.sawHostile = append(d.sawHostile, p)
	}
	return filepath.Join(d.root, filepath.FromSlash(p))
}

func (d *dirFolderStore) temp(p, digest string) string {
	full := d.full(p)
	return filepath.Join(filepath.Dir(full), "."+filepath.Base(full)+"."+digest[:12]+foldersync.TempSuffix)
}

func (d *dirFolderStore) List() (string, error) {
	type entry struct {
		Path    string `json:"path"`
		Size    int64  `json:"size"`
		MTimeNS int64  `json:"mtime_ns"`
	}
	out := []entry{}
	err := filepath.WalkDir(d.root, func(p string, de os.DirEntry, err error) error {
		if err != nil || de.IsDir() {
			return nil
		}
		info, err := de.Info()
		if err != nil {
			return nil
		}
		rel, _ := filepath.Rel(d.root, p)
		// Temp files are listed on purpose: the adapter must drop them even
		// if an app's implementation forgets to.
		out = append(out, entry{Path: filepath.ToSlash(rel), Size: info.Size(), MTimeNS: info.ModTime().UnixNano()})
		return nil
	})
	raw, _ := json.Marshal(out)
	return string(raw), err
}

func readAt(path string, offset int64, max int) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, max)
	n, err := f.ReadAt(buf, offset)
	if n == 0 {
		return nil, nil
	}
	_ = err
	return buf[:n], nil
}

func (d *dirFolderStore) Read(p string, offset int64, max int) ([]byte, error) {
	return readAt(d.full(p), offset, max)
}

func (d *dirFolderStore) TempSize(p, digest string) (int64, error) {
	info, err := os.Stat(d.temp(p, digest))
	if errors.Is(err, iofs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (d *dirFolderStore) TempRead(p, digest string, offset int64, max int) ([]byte, error) {
	return readAt(d.temp(p, digest), offset, max)
}

func (d *dirFolderStore) TempWrite(p, digest string, chunk []byte) error {
	tmp := d.temp(p, digest)
	if err := os.MkdirAll(filepath.Dir(tmp), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(chunk)
	return err
}

func (d *dirFolderStore) TempCommit(p, digest string) error {
	tmp := d.temp(p, digest)
	if _, err := os.Stat(tmp); errors.Is(err, iofs.ErrNotExist) {
		if err := os.MkdirAll(filepath.Dir(tmp), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(tmp, nil, 0o644); err != nil {
			return err
		}
	}
	return os.Rename(tmp, d.full(p))
}

func (d *dirFolderStore) TempAbort(p, digest string) error {
	err := os.Remove(d.temp(p, digest))
	if errors.Is(err, iofs.ErrNotExist) {
		return nil
	}
	return err
}

func (d *dirFolderStore) Rename(from, to string) error {
	if _, err := os.Stat(d.full(to)); err == nil {
		return errors.New("already exists")
	}
	if err := os.MkdirAll(filepath.Dir(d.full(to)), 0o755); err != nil {
		return err
	}
	return os.Rename(d.full(from), d.full(to))
}

func (d *dirFolderStore) Remove(p string) error {
	err := os.Remove(d.full(p))
	if errors.Is(err, iofs.ErrNotExist) {
		return nil
	}
	return err
}

func (d *dirFolderStore) Free() int64  { return d.free }
func (d *dirFolderStore) Total() int64 { return 1 << 40 }

// The adapter between the engine and an app-implemented folder, held to the
// engine's own conformance check. On a device the same check runs against
// the app's real implementation through FolderSyncCheckStore.
func TestAnAppImplementedFolderConformsThroughTheAdapter(t *testing.T) {
	d := &dirFolderStore{root: t.TempDir(), free: 1 << 30}
	if problems := FolderSyncCheckStore(d); problems != "" {
		t.Fatalf("the adapter over a well-behaved folder does not conform:\n%s", problems)
	}
	if len(d.sawHostile) != 0 {
		t.Fatalf("a path that leaves the folder reached the app's implementation: %v", d.sawHostile)
	}
	if got := FolderSyncCheckStore(nil); got == "" {
		t.Fatal("no store must not pass")
	}
}

func TestAFolderThatCannotSayItsFreeSpaceIsReportedAsUnknown(t *testing.T) {
	c := callbackStore{fs: &dirFolderStore{root: t.TempDir(), free: -1}}
	if free, total := c.Free(); free != foldersync.FreeUnknown || total != 0 {
		t.Fatalf("Free() = %d, %d", free, total)
	}
	if tr := c.Traits(); !tr.CaseInsensitive || !tr.WindowsNames {
		t.Fatalf("a folder behind a document provider is treated as name-restricted, got %+v", tr)
	}
}

func TestSharingAnAppFolderNeedsSyncRunningAndAStore(t *testing.T) {
	FolderSyncStop()
	d := &dirFolderStore{root: t.TempDir(), free: 1 << 30}
	if err := FolderSyncShareStore("labels", "x", "", "somewhere", d); err == nil {
		t.Fatal("ShareStore must fail when sync is not started")
	}
	if err := FolderSyncAttachStore("labels", d); err == nil {
		t.Fatal("AttachStore must fail when sync is not started")
	}
}
