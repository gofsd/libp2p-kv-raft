package foldersync

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// RecordVersion is the version this code writes into every record, and the
// only one it reads.
const RecordVersion = 1

// KeyPrefix is the root of everything this package writes to the replicated
// store. A prefix watch on it sees every change that concerns folder sync.
const KeyPrefix = "sync/"

// ErrUnknownVersion is returned for a record or frame whose version this code
// does not know. The caller leaves that folder or channel alone and says so.
var ErrUnknownVersion = errors.New("foldersync: unknown version")

// Mode is a folder's direction within its set.
type Mode string

const (
	// ModeBoth publishes local changes and applies the set's.
	ModeBoth Mode = "both"
	// ModeSend publishes local changes and applies nothing. It stores no
	// files on the set's behalf, so it is not asked whether it has room.
	ModeSend Mode = "send"
	// ModeReceive applies the set's changes and publishes none of its own.
	ModeReceive Mode = "receive"
)

// Valid reports whether m is one of the three modes.
func (m Mode) Valid() bool { return m == ModeBoth || m == ModeSend || m == ModeReceive }

// Stores reports whether a folder in this mode holds the set's files, which is
// what decides whether it must answer a proposal.
func (m Mode) Stores() bool { return m == ModeBoth || m == ModeReceive }

// Publishes reports whether a folder in this mode sends its own changes out.
func (m Mode) Publishes() bool { return m == ModeBoth || m == ModeSend }

// FolderState is where a folder stands in joining its set.
type FolderState string

const (
	// FolderJoining is written first: the newcomer has named what it would
	// bring, and the space check has not yet passed in both directions.
	FolderJoining FolderState = "joining"
	// FolderActive is a folder that syncs.
	FolderActive FolderState = "active"
)

// Folder is one node's folder in one set: the value under FolderKey.
//
// It deliberately does not say where the folder is. A picker URI means
// nothing on another device and a desktop path is nobody else's business, so
// the location stays on the node that owns it and Label is what people read.
type Folder struct {
	V       int         `json:"v"`
	Label   string      `json:"label"`
	Mode    Mode        `json:"mode"`
	State   FolderState `json:"state"`
	Brings  int64       `json:"brings"` // bytes this node holds that the set does not, while joining
	AddedBy string      `json:"addedBy"`
	AddedAt string      `json:"addedAt"` // RFC 3339 with nanoseconds; with AddedBy it names one membership (AliasState.Member)
}

// EntryState is where a version of a file stands.
type EntryState string

const (
	// EntryProposed is a new or larger file whose room has not yet been
	// confirmed by every node that would store it.
	EntryProposed EntryState = "proposed"
	// EntryCommitted is the only state that is ever fetched or applied.
	EntryCommitted EntryState = "committed"
	// EntryRejected is a proposal some node had no room for. It reaches no
	// node; the file stays where it was made.
	EntryRejected EntryState = "rejected"
)

// Version is the part of an entry that identifies one committed state of a
// file. An entry that is proposed or rejected over an existing file carries
// that file's last committed Version as Prev, so a refused proposal does not
// erase what the set still agrees on.
type Version struct {
	SHA256  string `json:"sha256"`
	Size    int64  `json:"size"`
	Rev     int64  `json:"rev"`
	Deleted bool   `json:"deleted"`
}

// Entry is the set's word on one file: the value under IndexKey.
type Entry struct {
	V       int        `json:"v"`
	Path    string     `json:"path"`
	SHA256  string     `json:"sha256"`
	Size    int64      `json:"size"`
	MTime   int64      `json:"mtime"` // unix milliseconds; recorded, never decides anything
	Rev     int64      `json:"rev"`
	By      string     `json:"by"`
	Deleted bool       `json:"deleted"`
	State   EntryState `json:"state"`
	Prev    *Version   `json:"prev,omitempty"`
}

// Committed returns the version of this file the set agrees on, or nil if
// there is none: the entry itself when it is committed, otherwise whatever it
// was proposed over.
func (e *Entry) Committed() *Version {
	if e == nil {
		return nil
	}
	if e.State == EntryCommitted {
		return &Version{SHA256: e.SHA256, Size: e.Size, Rev: e.Rev, Deleted: e.Deleted}
	}
	return e.Prev
}

// Ack is one node's answer to one proposal: the value under AckKey.
type Ack struct {
	V     int    `json:"v"`
	Rev   int64  `json:"rev"`
	OK    bool   `json:"ok"`
	Short int64  `json:"short,omitempty"` // bytes missing, when OK is false and the figure is known
	Why   string `json:"why,omitempty"`   // e.g. "free space unknown"
}

// Status is the small, rate-limited summary a node publishes about one of its
// folders: the value under StatusKey. Per-file progress is never written to
// the log.
type Status struct {
	V       int    `json:"v"`
	State   string `json:"state"`
	Pending int    `json:"pending"`
	Skipped int    `json:"skipped"`
	Free    int64  `json:"free"` // -1 when the store cannot say
	At      string `json:"at"`
	Note    string `json:"note,omitempty"`
}

// ValidateAlias reports why alias cannot name a set, or nil. An alias is a
// key segment, so it is kept to what is safe in one.
func ValidateAlias(alias string) error {
	if len(alias) < 1 || len(alias) > 32 {
		return fmt.Errorf("foldersync: alias must be 1 to 32 characters, got %d", len(alias))
	}
	for _, r := range alias {
		if !(r >= 'a' && r <= 'z') && !(r >= '0' && r <= '9') && r != '-' {
			return fmt.Errorf("foldersync: alias %q may hold only a-z, 0-9 and '-'", alias)
		}
	}
	return nil
}

// PathHash is the key segment that stands for a normalised relative path. The
// path itself lives in the entry, so no file name has to be legal as a key.
func PathHash(normalisedPath string) string {
	sum := sha256.Sum256([]byte(normalisedPath))
	return hex.EncodeToString(sum[:])
}

// FolderPrefix is the prefix under which every folder of alias is listed.
func FolderPrefix(alias string) string { return KeyPrefix + "folder/" + alias + "/" }

// FolderKey is where peerID's folder in alias is recorded.
func FolderKey(alias, peerID string) string { return FolderPrefix(alias) + peerID }

// IndexPrefix is the prefix under which every file of alias is listed.
func IndexPrefix(alias string) string { return KeyPrefix + "index/" + alias + "/" }

// IndexKey is where the set's word on one file is recorded.
func IndexKey(alias, normalisedPath string) string {
	return IndexPrefix(alias) + PathHash(normalisedPath)
}

// AckPrefix is the prefix under which the answers to one proposal are listed.
func AckPrefix(alias, normalisedPath string) string {
	return KeyPrefix + "ack/" + alias + "/" + PathHash(normalisedPath) + "/"
}

// AckKey is where peerID answers the proposal for one file.
func AckKey(alias, normalisedPath, peerID string) string {
	return AckPrefix(alias, normalisedPath) + peerID
}

// JoinAckPrefix is the prefix under which the set's nodes answer whether they
// have room for what joiner would bring.
func JoinAckPrefix(alias, joiner string) string {
	return KeyPrefix + "joinack/" + alias + "/" + joiner + "/"
}

// JoinAckKey is where peerID answers joiner's join.
func JoinAckKey(alias, joiner, peerID string) string {
	return JoinAckPrefix(alias, joiner) + peerID
}

// StatusKey is where peerID publishes the state of its folder in alias.
func StatusKey(alias, peerID string) string {
	return KeyPrefix + "status/" + alias + "/" + peerID
}

// ParsedKey is what a key under KeyPrefix names.
type ParsedKey struct {
	Kind     string // "folder", "index", "ack", "joinack", "status", "seq" or "invite"
	Alias    string
	PathHash string // index and ack
	PeerID   string // folder, ack, joinack and status
	Joiner   string // joinack: the node whose join is being answered
}

// ParseKey takes apart a key a prefix watch delivered. ok is false for a key
// that is not one of this package's, which a watcher skips.
func ParseKey(key string) (parsed ParsedKey, ok bool) {
	rest, found := strings.CutPrefix(key, KeyPrefix)
	if !found {
		return ParsedKey{}, false
	}
	parts := strings.Split(rest, "/")
	for _, p := range parts {
		if p == "" {
			return ParsedKey{}, false
		}
	}
	switch {
	case len(parts) == 3 && parts[0] == "folder":
		return ParsedKey{Kind: "folder", Alias: parts[1], PeerID: parts[2]}, true
	case len(parts) == 3 && parts[0] == "index":
		return ParsedKey{Kind: "index", Alias: parts[1], PathHash: parts[2]}, true
	case len(parts) == 4 && parts[0] == "ack":
		return ParsedKey{Kind: "ack", Alias: parts[1], PathHash: parts[2], PeerID: parts[3]}, true
	case len(parts) == 4 && parts[0] == "joinack":
		return ParsedKey{Kind: "joinack", Alias: parts[1], Joiner: parts[2], PeerID: parts[3]}, true
	case len(parts) == 2 && parts[0] == "invite":
		return ParsedKey{Kind: "invite", PeerID: parts[1]}, true
	case len(parts) == 2 && parts[0] == "seq":
		return ParsedKey{Kind: "seq", Alias: parts[1]}, true
	case len(parts) == 3 && parts[0] == "status":
		return ParsedKey{Kind: "status", Alias: parts[1], PeerID: parts[2]}, true
	}
	return ParsedKey{}, false
}

type versioned struct {
	V int `json:"v"`
}

// decode unmarshals a record after checking its version, so an unknown
// version is reported as such and never as a half-filled struct.
func decode(data []byte, into any) error {
	var v versioned
	if err := json.Unmarshal(data, &v); err != nil {
		return fmt.Errorf("foldersync: not a record: %w", err)
	}
	if v.V != RecordVersion {
		return fmt.Errorf("%w: record version %d, this code reads %d", ErrUnknownVersion, v.V, RecordVersion)
	}
	return json.Unmarshal(data, into)
}

// Encode returns the stored form of a Folder. Field order is the struct's, so
// the bytes are stable and a golden test can pin them.
func (f Folder) Encode() ([]byte, error) {
	f.V = RecordVersion
	if !f.Mode.Valid() {
		return nil, fmt.Errorf("foldersync: folder mode %q", f.Mode)
	}
	if f.State != FolderJoining && f.State != FolderActive {
		return nil, fmt.Errorf("foldersync: folder state %q", f.State)
	}
	return json.Marshal(f)
}

// DecodeFolder reads a stored Folder.
func DecodeFolder(data []byte) (Folder, error) {
	var f Folder
	if err := decode(data, &f); err != nil {
		return Folder{}, err
	}
	if !f.Mode.Valid() {
		return Folder{}, fmt.Errorf("foldersync: folder mode %q", f.Mode)
	}
	if f.State != FolderJoining && f.State != FolderActive {
		return Folder{}, fmt.Errorf("foldersync: folder state %q", f.State)
	}
	return f, nil
}

func (e Entry) check() error {
	if norm, err := NormalizePath(e.Path); err != nil {
		return err
	} else if norm != e.Path {
		return fmt.Errorf("foldersync: entry path %q is not in normal form (%q)", e.Path, norm)
	}
	switch e.State {
	case EntryProposed, EntryCommitted, EntryRejected:
	default:
		return fmt.Errorf("foldersync: entry state %q", e.State)
	}
	if e.Rev < 1 {
		return fmt.Errorf("foldersync: entry rev %d", e.Rev)
	}
	if e.Size < 0 {
		return fmt.Errorf("foldersync: entry size %d", e.Size)
	}
	if e.Deleted {
		if e.SHA256 != "" || e.Size != 0 {
			return errors.New("foldersync: a tombstone carries no digest and no size")
		}
		if e.State != EntryCommitted {
			return errors.New("foldersync: a tombstone needs no room, so it is never proposed or rejected")
		}
	} else if !validDigest(e.SHA256) {
		return fmt.Errorf("foldersync: entry digest %q", e.SHA256)
	}
	if e.Prev != nil {
		if e.State == EntryCommitted {
			return errors.New("foldersync: a committed entry carries no prev")
		}
		if e.Prev.Rev >= e.Rev {
			return fmt.Errorf("foldersync: prev rev %d is not below rev %d", e.Prev.Rev, e.Rev)
		}
	}
	return nil
}

func validDigest(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if !(r >= '0' && r <= '9') && !(r >= 'a' && r <= 'f') {
			return false
		}
	}
	return true
}

// Encode returns the stored form of an Entry, refusing one that breaks the
// rules a reader relies on.
func (e Entry) Encode() ([]byte, error) {
	e.V = RecordVersion
	if err := e.check(); err != nil {
		return nil, err
	}
	return json.Marshal(e)
}

// DecodeEntry reads a stored Entry, holding it to the same rules as Encode.
func DecodeEntry(data []byte) (Entry, error) {
	var e Entry
	if err := decode(data, &e); err != nil {
		return Entry{}, err
	}
	if err := e.check(); err != nil {
		return Entry{}, err
	}
	return e, nil
}

// Encode returns the stored form of an Ack.
func (a Ack) Encode() ([]byte, error) {
	a.V = RecordVersion
	if a.OK && (a.Short != 0 || a.Why != "") {
		return nil, errors.New("foldersync: an ack that says yes gives no shortfall and no reason")
	}
	return json.Marshal(a)
}

// DecodeAck reads a stored Ack.
func DecodeAck(data []byte) (Ack, error) {
	var a Ack
	if err := decode(data, &a); err != nil {
		return Ack{}, err
	}
	return a, nil
}

// Encode returns the stored form of a Status.
func (s Status) Encode() ([]byte, error) {
	s.V = RecordVersion
	return json.Marshal(s)
}

// DecodeStatus reads a stored Status.
func DecodeStatus(data []byte) (Status, error) {
	var s Status
	if err := decode(data, &s); err != nil {
		return Status{}, err
	}
	return s, nil
}
