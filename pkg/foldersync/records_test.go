package foldersync

import (
	"errors"
	"strings"
	"testing"
)

const (
	digA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	digB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

// The stored bytes are a contract between every build that will ever share a
// cluster. These goldens are the contract; a change here is a new
// RecordVersion, not an edit.
func TestRecordGoldenBytes(t *testing.T) {
	folder, err := Folder{Label: "Pictures/Labels", Mode: ModeBoth, State: FolderJoining, Brings: 1024,
		AddedBy: "12D3KooWA", AddedAt: "2027-01-01T10:00:00Z"}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	entry, err := Entry{Path: "a/b.txt", SHA256: digB, Size: 20, MTime: 1700000000000, Rev: 2, By: "12D3KooWA",
		State: EntryProposed, Prev: &Version{SHA256: digA, Size: 10, Rev: 1}}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	tomb, err := Entry{Path: "a/b.txt", Rev: 3, By: "12D3KooWB", Deleted: true, State: EntryCommitted}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	ackNo, _ := Ack{Rev: 2, OK: false, Short: 4096}.Encode()
	ackYes, _ := Ack{Rev: 2, OK: true}.Encode()
	status, _ := Status{State: "in-sync", Free: -1, At: "2027-01-01T10:00:00Z"}.Encode()

	for name, c := range map[string]struct{ got, want string }{
		"folder": {string(folder), `{"v":1,"label":"Pictures/Labels","mode":"both","state":"joining","brings":1024,"addedBy":"12D3KooWA","addedAt":"2027-01-01T10:00:00Z"}`},
		"entry":  {string(entry), `{"v":1,"path":"a/b.txt","sha256":"` + digB + `","size":20,"mtime":1700000000000,"rev":2,"by":"12D3KooWA","deleted":false,"state":"proposed","prev":{"sha256":"` + digA + `","size":10,"rev":1,"deleted":false}}`},
		"tomb":   {string(tomb), `{"v":1,"path":"a/b.txt","sha256":"","size":0,"mtime":0,"rev":3,"by":"12D3KooWB","deleted":true,"state":"committed"}`},
		"ackNo":  {string(ackNo), `{"v":1,"rev":2,"ok":false,"short":4096}`},
		"ackYes": {string(ackYes), `{"v":1,"rev":2,"ok":true}`},
		"status": {string(status), `{"v":1,"state":"in-sync","pending":0,"skipped":0,"free":-1,"at":"2027-01-01T10:00:00Z"}`},
	} {
		if c.got != c.want {
			t.Errorf("%s:\n got  %s\n want %s", name, c.got, c.want)
		}
	}

	back, err := DecodeEntry(entry)
	if err != nil || back.Prev == nil || back.Prev.Rev != 1 || back.State != EntryProposed {
		t.Fatalf("entry did not round-trip: %+v, %v", back, err)
	}
	if f, err := DecodeFolder(folder); err != nil || f.Brings != 1024 || f.State != FolderJoining {
		t.Fatalf("folder did not round-trip: %+v, %v", f, err)
	}
}

func TestUnknownRecordVersionIsNamedNotGuessed(t *testing.T) {
	for _, raw := range []string{
		`{"v":2,"label":"x","mode":"both","state":"active"}`,
		`{"label":"x","mode":"both","state":"active"}`,
	} {
		if _, err := DecodeFolder([]byte(raw)); !errors.Is(err, ErrUnknownVersion) {
			t.Errorf("DecodeFolder(%s) = %v, want ErrUnknownVersion", raw, err)
		}
	}
	if _, err := DecodeEntry([]byte(`{"v":9}`)); !errors.Is(err, ErrUnknownVersion) {
		t.Errorf("DecodeEntry v9 = %v", err)
	}
	if _, err := DecodeAck([]byte(`not json`)); err == nil || errors.Is(err, ErrUnknownVersion) {
		t.Errorf("garbage must be an error that is not a version error, got %v", err)
	}
}

func TestEntryRulesAreEnforcedBothWays(t *testing.T) {
	good := Entry{Path: "a.txt", SHA256: digA, Size: 1, Rev: 1, By: "p", State: EntryCommitted}
	if _, err := good.Encode(); err != nil {
		t.Fatalf("a plain committed entry must encode: %v", err)
	}
	bad := map[string]func(e *Entry){
		"path not normal":         func(e *Entry) { e.Path = "a//b" },
		"path escapes":            func(e *Entry) { e.Path = "../a" },
		"no digest":               func(e *Entry) { e.SHA256 = "" },
		"upper-case digest":       func(e *Entry) { e.SHA256 = strings.ToUpper(digA) },
		"rev zero":                func(e *Entry) { e.Rev = 0 },
		"negative size":           func(e *Entry) { e.Size = -1 },
		"unknown state":           func(e *Entry) { e.State = "maybe" },
		"tombstone with a digest": func(e *Entry) { e.Deleted = true },
		"proposed tombstone":      func(e *Entry) { e.Deleted, e.SHA256, e.Size, e.State = true, "", 0, EntryProposed },
		"committed with a prev":   func(e *Entry) { e.Rev, e.Prev = 2, &Version{SHA256: digB, Rev: 1} },
		"prev not below the rev":  func(e *Entry) { e.State, e.Prev = EntryProposed, &Version{SHA256: digB, Rev: 1} },
	}
	for name, breakIt := range bad {
		e := good
		breakIt(&e)
		if _, err := e.Encode(); err == nil {
			t.Errorf("%s: Encode accepted it", name)
		}
		// The same entry arriving from another build must be refused as well.
		e.V = RecordVersion
		raw := mustJSON(t, e)
		if _, err := DecodeEntry(raw); err == nil {
			t.Errorf("%s: DecodeEntry accepted it", name)
		}
	}
}

func TestCommittedViewSurvivesARefusedProposal(t *testing.T) {
	var none *Entry
	if none.Committed() != nil {
		t.Fatal("no entry has no committed version")
	}
	prev := &Version{SHA256: digA, Size: 10, Rev: 1}
	for _, state := range []EntryState{EntryProposed, EntryRejected} {
		e := &Entry{Path: "a", SHA256: digB, Size: 99, Rev: 2, State: state, Prev: prev}
		if got := e.Committed(); got == nil || got.SHA256 != digA || got.Rev != 1 {
			t.Errorf("%s over an existing file must still show rev 1, got %+v", state, got)
		}
	}
	brandNew := &Entry{Path: "a", SHA256: digB, Rev: 1, State: EntryRejected}
	if brandNew.Committed() != nil {
		t.Error("a refused new file was never committed anywhere")
	}
}

func TestKeysRoundTripAndForeignKeysAreSkipped(t *testing.T) {
	p, _ := NormalizePath("dir/file name.txt")
	cases := map[string]ParsedKey{
		FolderKey("labels", "peerA"):           {Kind: "folder", Alias: "labels", PeerID: "peerA"},
		IndexKey("labels", p):                  {Kind: "index", Alias: "labels", PathHash: PathHash(p)},
		AckKey("labels", p, "peerB"):           {Kind: "ack", Alias: "labels", PathHash: PathHash(p), PeerID: "peerB"},
		JoinAckKey("labels", "peerN", "peerA"): {Kind: "joinack", Alias: "labels", Joiner: "peerN", PeerID: "peerA"},
		InviteKey("peerA"):                     {Kind: "invite", PeerID: "peerA"},
		SeqKey("labels"):                       {Kind: "seq", Alias: "labels"},
		StatusKey("labels", "peerA"):           {Kind: "status", Alias: "labels", PeerID: "peerA"},
	}
	for key, want := range cases {
		got, ok := ParseKey(key)
		if !ok || got != want {
			t.Errorf("ParseKey(%q) = %+v, %v; want %+v", key, got, ok, want)
		}
		if !strings.HasPrefix(key, KeyPrefix) {
			t.Errorf("%q is outside the watched prefix", key)
		}
	}
	if !strings.HasPrefix(AckKey("labels", p, "x"), AckPrefix("labels", p)) ||
		!strings.HasPrefix(IndexKey("labels", p), IndexPrefix("labels")) ||
		!strings.HasPrefix(FolderKey("labels", "x"), FolderPrefix("labels")) {
		t.Error("a key is not under its own prefix")
	}
	// One alias must not be a prefix of another's keys.
	if strings.HasPrefix(FolderKey("labels-2", "x"), FolderPrefix("labels")) {
		t.Error("alias 'labels' would list the folders of 'labels-2'")
	}
	for _, foreign := range []string{"mes/enroll/roster", "sync/", "sync/folder/a", "sync/folder//p", "sync/other/a/b", "sync/ack/a/b"} {
		if _, ok := ParseKey(foreign); ok {
			t.Errorf("ParseKey(%q) claimed a key that is not ours", foreign)
		}
	}
}

func TestAliasRule(t *testing.T) {
	for _, ok := range []string{"a", "labels", "site-2", strings.Repeat("x", 32)} {
		if err := ValidateAlias(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "Labels", "a/b", "a b", "ярлик", strings.Repeat("x", 33)} {
		if ValidateAlias(bad) == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}
