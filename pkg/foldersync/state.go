package foldersync

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
)

func newAliasState() *AliasState {
	return &AliasState{Synced: map[string]Synced{}, Hashes: map[string]HashEntry{}}
}

// MemoryState keeps AliasState for the life of the process.
type MemoryState struct {
	mu sync.Mutex
	m  map[string][]byte
}

// NewMemoryState returns an empty MemoryState.
func NewMemoryState() *MemoryState { return &MemoryState{m: map[string][]byte{}} }

func (s *MemoryState) Load(alias string) (*AliasState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := newAliasState()
	if raw, ok := s.m[alias]; ok {
		if err := json.Unmarshal(raw, st); err != nil {
			return nil, err
		}
	}
	return st, nil
}

func (s *MemoryState) Save(alias string, state *AliasState) error {
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[alias] = raw
	return nil
}

// FileState keeps one JSON file per alias under a directory of the node's
// own -- never inside a shared folder.
type FileState struct{ Dir string }

func (s FileState) path(alias string) string { return filepath.Join(s.Dir, alias+".json") }

func (s FileState) Load(alias string) (*AliasState, error) {
	st := newAliasState()
	raw, err := os.ReadFile(s.path(alias))
	if errors.Is(err, fs.ErrNotExist) {
		return st, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, st); err != nil {
		// A state file that cannot be read is treated as lost, which is safe:
		// the folder meets its set as if for the first time.
		return newAliasState(), nil
	}
	if st.Synced == nil {
		st.Synced = map[string]Synced{}
	}
	if st.Hashes == nil {
		st.Hashes = map[string]HashEntry{}
	}
	return st, nil
}

func (s FileState) Save(alias string, state *AliasState) error {
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return err
	}
	tmp := s.path(alias) + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path(alias))
}
