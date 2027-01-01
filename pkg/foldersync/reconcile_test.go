package foldersync

import (
	"fmt"
	"reflect"
	"testing"
)

const me, other = "peer-me", "peer-other"

func committedEntry(rev int64, digest string, by string) *Entry {
	return &Entry{V: 1, Path: "f", SHA256: digest, Size: 1, Rev: rev, By: by, State: EntryCommitted}
}

func tombstone(rev int64) *Entry {
	return &Entry{V: 1, Path: "f", Rev: rev, By: other, Deleted: true, State: EntryCommitted}
}

func pending(state EntryState, rev int64, digest, by string, prev *Version) *Entry {
	return &Entry{V: 1, Path: "f", SHA256: digest, Size: 1, Rev: rev, By: by, State: state, Prev: prev}
}

// The rows a person would write down, each with the sentence that justifies
// it. The sweep below then holds every combination to the three rules.
func TestDecideNamedRows(t *testing.T) {
	A, B := &Local{SHA256: digA, Size: 1}, &Local{SHA256: digB, Size: 1}
	syncedA := &Synced{Rev: 1, SHA256: digA}
	syncedGone := &Synced{Rev: 2, Deleted: true}
	prevA := &Version{SHA256: digA, Size: 1, Rev: 1}

	rows := []struct {
		name   string
		local  *Local
		synced *Synced
		entry  *Entry
		mode   Mode
		want   Action
	}{
		// In step.
		{"nothing anywhere", nil, nil, nil, ModeBoth, ActNothing},
		{"in sync", A, syncedA, committedEntry(1, digA, other), ModeBoth, ActNothing},
		{"both know it is gone", nil, syncedGone, tombstone(2), ModeBoth, ActNothing},

		// Local changes going out.
		{"a new local file", A, nil, nil, ModeBoth, ActPublish},
		{"a local edit", B, syncedA, committedEntry(1, digA, other), ModeBoth, ActPublish},
		{"a local delete", nil, syncedA, committedEntry(1, digA, other), ModeBoth, ActPublishDelete},
		{"a file recreated after the set deleted it", A, syncedGone, tombstone(2), ModeBoth, ActPublish},

		// The set's changes coming in.
		{"a file the set has and I never had", nil, nil, committedEntry(1, digA, other), ModeBoth, ActFetch},
		{"the set's edit", A, syncedA, committedEntry(2, digB, other), ModeBoth, ActFetch},
		{"the set's delete of a file I had not touched", A, syncedA, tombstone(2), ModeBoth, ActDeleteLocal},
		{"the set's delete of a file I also deleted", nil, syncedA, tombstone(2), ModeBoth, ActAdopt},
		{"the set's edit, and the bytes are already here", B, syncedA, committedEntry(2, digB, other), ModeBoth, ActAdopt},

		// First meeting: union, and nothing deleted.
		{"first meeting, same bytes", A, nil, committedEntry(3, digA, other), ModeBoth, ActAdopt},
		{"first meeting, different bytes", B, nil, committedEntry(3, digA, other), ModeBoth, ActConflict},
		{"first meeting, the set deleted what I still have", A, nil, tombstone(3), ModeBoth, ActPublish},
		{"first meeting, a tombstone for a file I never had", nil, nil, tombstone(3), ModeBoth, ActAdopt},

		// Both changed.
		{"both edited", B, syncedA, committedEntry(2, "c"+digA[1:], other), ModeBoth, ActConflict},
		{"I deleted, the set edited", nil, syncedA, committedEntry(2, digB, other), ModeBoth, ActFetch},
		{"I edited, the set deleted", B, syncedA, tombstone(2), ModeBoth, ActPublish},

		// Proposals: only a committed version is acted on.
		{"my proposal is still collecting answers", B, syncedA, pending(EntryProposed, 2, digB, me, prevA), ModeBoth, ActWait},
		{"my proposal was refused", B, syncedA, pending(EntryRejected, 2, digB, me, prevA), ModeBoth, ActRejected},
		{"my refused file then changed again", &Local{SHA256: "c" + digA[1:], Size: 1}, syncedA, pending(EntryRejected, 2, digB, me, prevA), ModeBoth, ActPublish},
		{"my brand-new file is waiting", A, nil, pending(EntryProposed, 1, digA, me, nil), ModeBoth, ActWait},
		{"my brand-new file was refused", A, nil, pending(EntryRejected, 1, digA, me, nil), ModeBoth, ActRejected},
		{"someone else's new file is only proposed", nil, nil, pending(EntryProposed, 1, digA, other, nil), ModeBoth, ActNothing},
		{"someone else's new file was refused", nil, nil, pending(EntryRejected, 1, digA, other, nil), ModeBoth, ActNothing},
		{"someone else's larger version is only proposed", A, syncedA, pending(EntryProposed, 2, digB, other, prevA), ModeBoth, ActNothing},
		{"my edit while someone else's proposal is open", B, syncedA, pending(EntryProposed, 2, "c"+digA[1:], other, prevA), ModeBoth, ActYield},
		{"my delete while someone else's proposal is open", nil, syncedA, pending(EntryProposed, 2, digB, other, prevA), ModeBoth, ActYield},
		{"my new file where someone else is proposing one", A, nil, pending(EntryProposed, 1, digB, other, nil), ModeBoth, ActYield},
		{"my edit after someone else's proposal was refused", B, syncedA, pending(EntryRejected, 2, "c"+digA[1:], other, prevA), ModeBoth, ActPublish},
		{"someone else's proposal, and I never had the file", nil, nil, pending(EntryProposed, 2, digB, other, prevA), ModeBoth, ActFetch}, // fetches rev 1, the committed one

		// Receive-only: the set's changes come in, mine stay here.
		{"receive: my new file", A, nil, nil, ModeReceive, ActLocalOnly},
		{"receive: my edit", B, syncedA, committedEntry(1, digA, other), ModeReceive, ActLocalOnly},
		{"receive: my delete", nil, syncedA, committedEntry(1, digA, other), ModeReceive, ActLocalOnly},
		{"receive: the set's edit", A, syncedA, committedEntry(2, digB, other), ModeReceive, ActFetch},
		{"receive: the set's delete", A, syncedA, tombstone(2), ModeReceive, ActDeleteLocal},
		{"receive: both edited", B, syncedA, committedEntry(2, "c"+digA[1:], other), ModeReceive, ActConflict},

		// Send-only: mine go out, nothing comes in.
		{"send: my new file", A, nil, nil, ModeSend, ActPublish},
		{"send: a file the set has and I do not", nil, nil, committedEntry(1, digA, other), ModeSend, ActNothing},
		{"send: the set's edit is not taken; mine goes back out", A, syncedA, committedEntry(2, digB, other), ModeSend, ActPublish},
		{"send: the set's delete is not taken", A, syncedA, tombstone(2), ModeSend, ActPublish},
		{"send: my delete", nil, syncedA, committedEntry(1, digA, other), ModeSend, ActPublishDelete},
		{"send: first meeting, different bytes", B, nil, committedEntry(3, digA, other), ModeSend, ActPublish},
		{"send: first meeting, same bytes", A, nil, committedEntry(3, digA, other), ModeSend, ActAdopt},
	}
	for _, r := range rows {
		if got := Decide(r.local, r.synced, r.entry, me, r.mode); got != r.want {
			t.Errorf("%s: got %v, want %v", r.name, got, r.want)
		}
	}
}

// Every combination of local file, last-synced record, index entry and mode,
// held to the rules the package doc promises. A row nobody thought to write
// is exactly where such a rule would break.
func TestDecideNeverBreaksTheRules(t *testing.T) {
	digC := "c" + digA[1:]
	locals := []*Local{nil, {SHA256: digA, Size: 1}, {SHA256: digB, Size: 1}, {SHA256: digC, Size: 1}}
	synceds := []*Synced{nil, {Rev: 1, SHA256: digA}, {Rev: 2, SHA256: digB}, {Rev: 1, Deleted: true}, {Rev: 2, Deleted: true}}
	prevs := []*Version{nil, {SHA256: digA, Size: 1, Rev: 1}, {Rev: 1, Deleted: true}}
	entries := []*Entry{nil, committedEntry(1, digA, other), committedEntry(2, digB, other), committedEntry(2, digB, me),
		committedEntry(3, digC, other), tombstone(1), tombstone(2), tombstone(3)}
	for _, state := range []EntryState{EntryProposed, EntryRejected} {
		for _, by := range []string{me, other} {
			for _, d := range []string{digB, digC} {
				for _, prev := range prevs {
					entries = append(entries, pending(state, 2, d, by, prev))
				}
			}
		}
	}

	checked := 0
	for _, mode := range []Mode{ModeBoth, ModeSend, ModeReceive} {
		for _, local := range locals {
			for _, synced := range synceds {
				for _, entry := range entries {
					act := Decide(local, synced, entry, me, mode)
					checked++
					where := fmt.Sprintf("mode=%s local=%s synced=%s entry=%s -> %v", mode, showLocal(local), showSynced(synced), showEntry(entry), act)
					committed := entry.Committed()

					// Rule 1: nothing is deleted on a first meeting -- here or anywhere.
					if synced == nil && (act == ActDeleteLocal || act == ActPublishDelete) {
						t.Errorf("deletes at a first meeting: %s", where)
					}
					// A tombstone is only ever written for a file this node really had and removed.
					if act == ActPublishDelete && (local != nil || synced == nil || synced.Deleted) {
						t.Errorf("tombstones a file it did not delete: %s", where)
					}
					// Rule 2: nothing is silently overwritten or removed. Bytes may be
					// replaced or deleted in place only if they are the very bytes this
					// node last synced, which the set therefore already had.
					if (act == ActFetch || act == ActDeleteLocal) && local != nil {
						if synced == nil || synced.Deleted || synced.SHA256 != local.SHA256 {
							t.Errorf("destroys bytes the set never had: %s", where)
						}
					}
					// Rule 3: only a committed version is fetched, applied or adopted.
					switch act {
					case ActFetch, ActConflict, ActDeleteLocal, ActAdopt:
						if committed == nil {
							t.Errorf("acts on a version that was never committed: %s", where)
						}
					}
					if act == ActFetch && committed != nil && committed.Deleted {
						t.Errorf("fetches a tombstone: %s", where)
					}
					if act == ActDeleteLocal && (committed == nil || !committed.Deleted) {
						t.Errorf("deletes without a committed tombstone: %s", where)
					}
					if act == ActAdopt && committed != nil && !committed.Deleted && (local == nil || local.SHA256 != committed.SHA256) {
						t.Errorf("adopts a version whose bytes are not here: %s", where)
					}
					// Publishing needs something to publish.
					if (act == ActPublish || act == ActWait || act == ActRejected) && local == nil {
						t.Errorf("publishes a file that is not there: %s", where)
					}
					// The modes mean what they say.
					if mode == ModeReceive && (act == ActPublish || act == ActPublishDelete || act == ActWait || act == ActRejected) {
						t.Errorf("a receive-only folder published: %s", where)
					}
					if mode == ModeSend && (act == ActFetch || act == ActDeleteLocal || act == ActConflict) {
						t.Errorf("a send-only folder took something in: %s", where)
					}
					if act == ActLocalOnly && mode != ModeReceive {
						t.Errorf("local-only outside a receive-only folder: %s", where)
					}
					// Yielding is only ever to somebody else's open proposal, and only with a change in hand.
					if act == ActYield && (entry == nil || entry.By == me || entry.State != EntryProposed || mode == ModeReceive) {
						t.Errorf("yields to nothing: %s", where)
					}
					// Nobody writes over an open proposal that is not theirs.
					if entry != nil && entry.State == EntryProposed && entry.By != me && (act == ActPublish || act == ActPublishDelete) {
						t.Errorf("writes over another node's open proposal: %s", where)
					}
					// Waiting and rejected are only ever about this node's own proposal of these bytes.
					if act == ActWait || act == ActRejected {
						if entry == nil || entry.By != me || entry.SHA256 != local.SHA256 || entry.State == EntryCommitted {
							t.Errorf("waits on a proposal that is not its own: %s", where)
						}
					}
					// Settled means settled: in step on both sides must be a no-op.
					if synced != nil && committed != nil && synced.Rev == committed.Rev && synced.Deleted == committed.Deleted &&
						((local == nil && synced.Deleted) || (local != nil && !synced.Deleted && local.SHA256 == synced.SHA256)) &&
						act != ActNothing {
						t.Errorf("in step, yet it acts: %s", where)
					}
				}
			}
		}
	}
	if checked < 1000 {
		t.Fatalf("the sweep covered only %d combinations; it has been cut down by accident", checked)
	}
}

func showLocal(l *Local) string {
	if l == nil {
		return "none"
	}
	return l.SHA256[:1]
}

func showSynced(s *Synced) string {
	switch {
	case s == nil:
		return "never"
	case s.Deleted:
		return fmt.Sprintf("rev%d:gone", s.Rev)
	}
	return fmt.Sprintf("rev%d:%s", s.Rev, s.SHA256[:1])
}

func showEntry(e *Entry) string {
	if e == nil {
		return "none"
	}
	d := "gone"
	if !e.Deleted {
		d = e.SHA256[:1]
	}
	prev := ""
	if e.Prev != nil {
		prev = fmt.Sprintf(" over rev%d", e.Prev.Rev)
	}
	return fmt.Sprintf("%s rev%d:%s by %s%s", e.State, e.Rev, d, e.By, prev)
}

func TestPairRenames(t *testing.T) {
	deletes := map[string]string{"old/a.txt": digA, "old/b.txt": digB, "dup1.txt": "c" + digA[1:], "dup2.txt": "c" + digA[1:], "really-gone.txt": "d" + digA[1:]}
	fetches := map[string]string{"new/a.txt": digA, "z-copy-of-a.txt": digA, "new/b.txt": digB, "kept1.txt": "c" + digA[1:], "brand-new.txt": "e" + digA[1:]}
	got := PairRenames(deletes, fetches)
	want := []Rename{
		{From: "dup1.txt", To: "kept1.txt"},
		{From: "old/a.txt", To: "new/a.txt"}, // the first target in byte order gets the one local copy
		{From: "old/b.txt", To: "new/b.txt"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
	if len(PairRenames(nil, fetches)) != 0 || len(PairRenames(deletes, nil)) != 0 {
		t.Error("nothing to pair")
	}
}
