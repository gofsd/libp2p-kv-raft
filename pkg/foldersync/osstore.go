package foldersync

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// OSStore is a Store over an ordinary directory: a desktop path, or a
// phone's app-private folder.
type OSStore struct {
	root   string
	traits StoreTraits
	// FreeFunc overrides the volume query. Tests use it to make a node full.
	FreeFunc func() (free, total int64)
}

// NewOSStore returns a store over dir, which must exist and be a directory.
func NewOSStore(dir string, traits StoreTraits) (*OSStore, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	real, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return nil, fmt.Errorf("foldersync: folder %q: %w", dir, err)
	}
	info, err := os.Stat(real)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("foldersync: %q is not a folder", dir)
	}
	return &OSStore{root: real, traits: traits}, nil
}

// Root is the directory this store serves.
func (s *OSStore) Root() string { return s.root }

func (s *OSStore) Traits() StoreTraits { return s.traits }

// resolve turns a normalised relative path into a real one, and refuses
// anything that would land outside the folder -- including through a
// symlinked directory inside it.
func (s *OSStore) resolve(p string) (string, error) {
	norm, err := NormalizePath(p)
	if err != nil {
		return "", err
	}
	full := filepath.Join(s.root, filepath.FromSlash(norm))
	dir := filepath.Dir(full)
	for dir != s.root {
		info, err := os.Lstat(dir)
		if err == nil && info.Mode()&fs.ModeSymlink != 0 {
			return "", fmt.Errorf("foldersync: %q passes through a symlink", p)
		}
		if len(dir) <= len(s.root) {
			return "", fmt.Errorf("foldersync: %q is outside the folder", p)
		}
		dir = filepath.Dir(dir)
	}
	return full, nil
}

func (s *OSStore) List(ctx context.Context) ([]FileInfo, error) {
	var out []FileInfo
	err := filepath.WalkDir(s.root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if p == s.root {
				return err
			}
			return nil // a file that vanished mid-walk is simply not there
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() || !d.Type().IsRegular() || strings.HasSuffix(d.Name(), TempSuffix) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		rel, err := filepath.Rel(s.root, p)
		if err != nil {
			return nil
		}
		out = append(out, FileInfo{Path: filepath.ToSlash(rel), Size: info.Size(), MTimeNS: info.ModTime().UnixNano()})
		return nil
	})
	return out, err
}

func (s *OSStore) Open(p string, offset int64) (io.ReadCloser, error) {
	full, err := s.resolve(p)
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(full)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("foldersync: %q is not a regular file", p)
	}
	f, err := os.Open(full)
	if err != nil {
		return nil, err
	}
	if offset > 0 {
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			f.Close()
			return nil, err
		}
	}
	return f, nil
}

type osTemp struct {
	f         *os.File
	tmp, dest string
}

func (t *osTemp) Read(p []byte) (int, error)  { return t.f.Read(p) }
func (t *osTemp) Write(p []byte) (int, error) { return t.f.Write(p) }
func (t *osTemp) Close() error                { return t.f.Close() }
func (t *osTemp) Abort() error {
	t.f.Close()
	return os.Remove(t.tmp)
}
func (t *osTemp) Commit() error {
	if err := t.f.Sync(); err != nil {
		t.f.Close()
		return err
	}
	if err := t.f.Close(); err != nil {
		return err
	}
	return os.Rename(t.tmp, t.dest)
}

func (s *OSStore) OpenTemp(p, digest string) (TempFile, error) {
	full, err := s.resolve(p)
	if err != nil {
		return nil, err
	}
	if len(digest) < 12 {
		return nil, fmt.Errorf("foldersync: digest %q", digest)
	}
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return nil, err
	}
	tmp := filepath.Join(filepath.Dir(full), "."+filepath.Base(full)+"."+digest[:12]+TempSuffix)
	// O_APPEND: reads start at the beginning, writes always land at the end,
	// which is exactly the resume contract of TempFile.
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &osTemp{f: f, tmp: tmp, dest: full}, nil
}

func (s *OSStore) Rename(from, to string) error {
	src, err := s.resolve(from)
	if err != nil {
		return err
	}
	dst, err := s.resolve(to)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(dst); err == nil {
		return fmt.Errorf("foldersync: %q already exists", to)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	if err := os.Rename(src, dst); err != nil {
		return err
	}
	s.pruneEmpty(filepath.Dir(src))
	return nil
}

func (s *OSStore) Remove(p string) error {
	full, err := s.resolve(p)
	if err != nil {
		return err
	}
	if err := os.Remove(full); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	s.pruneEmpty(filepath.Dir(full))
	return nil
}

// pruneEmpty removes directories a delete or a rename left empty, up to but
// never including the folder itself. os.Remove refuses a non-empty one, which
// is the whole check.
func (s *OSStore) pruneEmpty(dir string) {
	for dir != s.root && strings.HasPrefix(dir, s.root) {
		if os.Remove(dir) != nil {
			return
		}
		dir = filepath.Dir(dir)
	}
}

func (s *OSStore) Free() (free, total int64) {
	if s.FreeFunc != nil {
		return s.FreeFunc()
	}
	return volumeFree(s.root)
}
