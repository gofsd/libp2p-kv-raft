package foldersync

import "sort"

// Local is what this node's folder holds at one path right now.
type Local struct {
	SHA256 string
	Size   int64
}

// Synced is this node's own record of what it last brought into agreement
// with the set at one path. It is kept locally, never in the replicated
// store, and it is what tells "the set deleted a file I had" from "I have
// never seen this file" -- the difference the first-meeting rule rests on.
type Synced struct {
	Rev     int64  `json:"rev"`
	SHA256  string `json:"sha256,omitempty"`
	Deleted bool   `json:"deleted,omitempty"`
}

// Action is the one thing to do about one path.
type Action int

const (
	// ActNothing: this node and the set agree, or there is nothing to agree on.
	ActNothing Action = iota
	// ActPublish: write this node's file to the index as the next rev -- as
	// a proposal when NeedsAcks says so, committed otherwise.
	ActPublish
	// ActPublishDelete: write a tombstone as the next rev.
	ActPublishDelete
	// ActFetch: bring the set's committed version here.
	ActFetch
	// ActDeleteLocal: the set deleted a file this node had synced and has
	// not changed since; remove it here.
	ActDeleteLocal
	// ActAdopt: the bytes already agree; only record the set's rev as synced.
	ActAdopt
	// ActConflict: both sides changed. Keep this node's file as a conflict
	// copy beside the name, then fetch the set's version under the name.
	ActConflict
	// ActLocalOnly: this folder is receive-only and holds a change of its
	// own; it is listed, not published.
	ActLocalOnly
	// ActWait: this node's own proposal for exactly this content is still
	// collecting answers.
	ActWait
	// ActYield: another node's proposal for this path is still collecting
	// answers, and this node has a change of its own. The change waits:
	// writing over an open proposal would only make the two nodes take turns
	// replacing each other's for ever. Once the proposal settles, the change
	// is decided against whatever it settled as -- which, if both changed
	// the file, is a conflict, with both versions kept.
	ActYield
	// ActRejected: this node's own proposal for exactly this content was
	// refused. The file stays, unshared, until it changes, a person retries
	// or the node that refused has more room.
	ActRejected
)

var actionNames = map[Action]string{
	ActNothing: "nothing", ActPublish: "publish", ActPublishDelete: "publish-delete",
	ActFetch: "fetch", ActDeleteLocal: "delete-local", ActAdopt: "adopt",
	ActConflict: "conflict", ActLocalOnly: "local-only", ActWait: "wait", ActRejected: "rejected",
	ActYield: "yield",
}

func (a Action) String() string { return actionNames[a] }

// Decide returns what this node does about one path.
//
//   - local is the file in the folder now, or nil.
//   - synced is what this node last agreed with the set on, or nil if never.
//   - entry is the index entry, or nil if the set has never heard of the path.
//   - self is this node's peer id; mode is its folder's direction.
//
// It is a pure function of those five things, which is what lets one table
// test hold every ordering the engine can meet.
func Decide(local *Local, synced *Synced, entry *Entry, self string, mode Mode) Action {
	committed := entry.Committed()

	localChanged := false
	switch {
	case synced == nil || synced.Deleted:
		localChanged = local != nil
	case local == nil:
		localChanged = true
	default:
		localChanged = local.SHA256 != synced.SHA256
	}
	remoteChanged := committed != nil && (synced == nil || synced.Rev != committed.Rev)

	// publish is every place a local file goes out: a receive-only folder
	// keeps it to itself, and a proposal of this node's own for this very
	// content is not made twice.
	publish := func() Action {
		if !mode.Publishes() {
			return ActLocalOnly
		}
		if entry != nil && entry.By != self && entry.State == EntryProposed {
			return ActYield
		}
		if entry != nil && entry.By == self && !entry.Deleted && local != nil && entry.SHA256 == local.SHA256 {
			switch entry.State {
			case EntryProposed:
				return ActWait
			case EntryRejected:
				return ActRejected
			}
		}
		return ActPublish
	}

	if !remoteChanged {
		if !localChanged {
			return ActNothing
		}
		if local != nil {
			return publish()
		}
		// This node deleted a file it had synced.
		if !mode.Publishes() {
			return ActLocalOnly
		}
		if entry != nil && entry.By != self && entry.State == EntryProposed {
			return ActYield
		}
		return ActPublishDelete
	}

	same := local != nil && !committed.Deleted && local.SHA256 == committed.SHA256

	// A send-only folder takes nothing in. Where its own file differs from
	// what the set holds, its file is the one that goes out; it never
	// deletes on the set's word, and never tombstones a file merely because
	// it does not have it.
	if mode == ModeSend {
		switch {
		case local == nil && synced != nil && !synced.Deleted:
			if entry.By != self && entry.State == EntryProposed {
				return ActYield
			}
			return ActPublishDelete // it deleted a file it had published
		case local == nil:
			return ActNothing
		case same:
			return ActAdopt
		}
		return publish()
	}

	switch {
	case synced == nil:
		// A first meeting at this path: nothing is deleted.
		switch {
		case local == nil && committed.Deleted:
			return ActAdopt
		case local == nil:
			return ActFetch
		case committed.Deleted:
			return publish() // a file only this node has
		case same:
			return ActAdopt
		}
		return ActConflict

	case !localChanged:
		switch {
		case committed.Deleted && local != nil:
			return ActDeleteLocal
		case committed.Deleted:
			return ActAdopt
		case same:
			return ActAdopt
		}
		return ActFetch
	}

	// Both changed since they last agreed.
	switch {
	case local == nil && committed.Deleted:
		return ActAdopt
	case local == nil:
		return ActFetch // an edit there outlives a delete here; nothing is lost
	case committed.Deleted:
		return publish() // an edit here outlives a delete there
	case same:
		return ActAdopt
	}
	return ActConflict
}

// Rename pairs a delete with a fetch of the same bytes.
type Rename struct {
	From, To string
}

// PairRenames finds, in one reconcile pass, every file the set moved: a path
// this node is about to delete whose bytes are exactly what another path is
// about to fetch. Such a pair is applied as a local rename and no bytes
// travel. deletes maps each path with ActDeleteLocal to the digest of the
// local file; fetches maps each path with ActFetch to the wanted digest.
//
// Each delete is used once. Where several paths want the same bytes, the
// first in byte order gets the rename and the rest are fetched (or copied
// locally, which is the engine's business), so every node pairs the same way.
func PairRenames(deletes, fetches map[string]string) []Rename {
	byDigest := map[string][]string{}
	for p, d := range deletes {
		byDigest[d] = append(byDigest[d], p)
	}
	for _, ps := range byDigest {
		sort.Strings(ps)
	}
	targets := make([]string, 0, len(fetches))
	for p := range fetches {
		targets = append(targets, p)
	}
	sort.Strings(targets)
	var out []Rename
	for _, to := range targets {
		from := byDigest[fetches[to]]
		if len(from) == 0 {
			continue
		}
		out = append(out, Rename{From: from[0], To: to})
		byDigest[fetches[to]] = from[1:]
	}
	return out
}
