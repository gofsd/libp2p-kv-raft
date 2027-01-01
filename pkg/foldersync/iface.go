package foldersync

import (
	"context"
	"io"
)

// What the engine needs from the world. Each is an interface so that the
// same engine runs against a real node and a real disk, a phone's picker
// folder implemented on the other side of the binding, and the in-memory
// cluster its own tests use.

// OpKind is one operation of a transaction.
type OpKind int

const (
	// OpSet writes Key = Value.
	OpSet OpKind = iota
	// OpDelete removes Key.
	OpDelete
	// OpIfEquals is a precondition: Key must hold exactly Value.
	OpIfEquals
	// OpIfAbsent is a precondition: Key must not exist.
	OpIfAbsent
)

// Op is one operation of a transaction.
type Op struct {
	Kind  OpKind
	Key   string
	Value string
}

// KV is the replicated store. Txn applies every write or none; applied is
// false, with no error, when a precondition did not hold -- which is the
// ordinary "somebody else got there first", not a failure.
type KV interface {
	Getter
	Scan(ctx context.Context, prefix string) (map[string]string, error)
	Txn(ctx context.Context, ops []Op) (applied bool, err error)
}

// Conn is one channel to another node. A chunk is either a control frame or
// file bytes, told apart by the channel's own per-chunk tag.
type Conn interface {
	Send(ctx context.Context, control bool, chunk []byte) error
	Recv(ctx context.Context) (control bool, chunk []byte, err error)
	Close() error
}

// Transport opens channels to other nodes. Incoming channels are handed to
// Engine.Serve by whoever owns the node's accept loop.
type Transport interface {
	Dial(ctx context.Context, peerID string) (Conn, error)
}

// FileInfo is one file of a folder.
type FileInfo struct {
	Path    string // relative, "/" separators; not yet normalised
	Size    int64
	MTimeNS int64
}

// TempFile is a file being received. Read yields what an earlier, interrupted
// attempt already wrote, from the start; Write appends. Commit swaps it in
// under its real name; Abort discards it; Close keeps it for a later resume.
type TempFile interface {
	io.Reader
	io.Writer
	Commit() error
	Abort() error
	Close() error
}

// Store is one shared folder.
type Store interface {
	Traits() StoreTraits
	// List returns every regular file under the folder. Temp files, symlinks
	// and anything that is not a regular file are left out.
	List(ctx context.Context) ([]FileInfo, error)
	Open(path string, offset int64) (io.ReadCloser, error)
	// OpenTemp opens (or reopens) the temp file for receiving the version of
	// path with this digest.
	OpenTemp(path, digest string) (TempFile, error)
	Rename(from, to string) error
	Remove(path string) error
	// Free reports the bytes available to this folder and the size of its
	// volume. free is FreeUnknown when the store cannot say.
	Free() (free, total int64)
}

// HashEntry remembers a file's digest for as long as its size and
// modification time stay the same, so a pass does not re-read every file.
type HashEntry struct {
	Size    int64  `json:"size"`
	MTimeNS int64  `json:"mtime"`
	SHA256  string `json:"sha256"`
}

// AliasState is what one node remembers about one of its folders between
// passes. It is local: it never enters the replicated store.
type AliasState struct {
	// Member names the membership these notes are about: the folder record's
	// AddedAt and AddedBy. A node that leaves a set and comes back has a new
	// record, and what it remembered under the old one no longer applies --
	// see Engine.Pass. Empty in notes written before this field existed.
	Member string               `json:"member,omitempty"`
	Synced map[string]Synced    `json:"synced"`
	Hashes map[string]HashEntry `json:"hashes"`
}

// StateStore persists AliasState. Losing it is safe and only costs work: the
// folder is then treated as meeting its set for the first time, which
// deletes nothing.
type StateStore interface {
	Load(alias string) (*AliasState, error)
	Save(alias string, state *AliasState) error
}
