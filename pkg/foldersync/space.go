package foldersync

import "sort"

// The arithmetic of "a file is on every node or on none".
//
// A new version of a file is written next to the old one and swapped in only
// once its digest has been checked, so while it arrives a node holds both.
// The room a node must have is therefore the whole new size, not the growth.

const (
	mib = int64(1024 * 1024)

	// ReserveFloor is the least a node keeps free whatever is proposed. A
	// phone filled to its last byte stops working in ways that have nothing
	// to do with folder sync.
	ReserveFloor = 200 * mib

	// SmallChange is the size up to which a file that did not grow is
	// replaced without asking anyone: the transient second copy fits inside
	// the reserve every node already keeps, several times over.
	SmallChange = 32 * mib

	// FreeUnknown is what a store reports when it cannot say how much room
	// it has. A node in that position answers no, with the reason, because
	// the rule cannot be kept on a guess.
	FreeUnknown = int64(-1)

	// WhyFreeUnknown is the reason such a node gives.
	WhyFreeUnknown = "this folder cannot report its free space"
)

// Reserve is what a node on a volume of this size keeps free: the larger of
// ReserveFloor and 2% of the volume. An unknown total gets the floor.
func Reserve(volumeTotal int64) int64 {
	if r := volumeTotal / 50; r > ReserveFloor {
		return r
	}
	return ReserveFloor
}

// NeedsAcks reports whether a change must be confirmed by every storing node
// before it is committed. A delete never does. A change that does not grow
// the file and is no larger than SmallChange does not. Everything else does:
// a new file, a file that grew, and a large file replaced by one as large.
func NeedsAcks(prev *Version, newSize int64, deleted bool) bool {
	if deleted {
		return false
	}
	if prev != nil && !prev.Deleted && newSize <= prev.Size && newSize <= SmallChange {
		return false
	}
	return true
}

// CanHold is one node's answer for size bytes: whether they fit in what it
// has free, less what it has already promised to other proposals, less its
// reserve. When they do not, short is by how much.
func CanHold(free, promised, volumeTotal, size int64) (ok bool, short int64, why string) {
	if free < 0 {
		return false, 0, WhyFreeUnknown
	}
	avail := free - promised - Reserve(volumeTotal)
	if avail >= size {
		return true, 0, ""
	}
	return false, size - avail, ""
}

// AnswerFor builds the Ack a node writes for a proposal at rev.
func AnswerFor(rev, free, promised, volumeTotal, size int64) Ack {
	ok, short, why := CanHold(free, promised, volumeTotal, size)
	return Ack{V: RecordVersion, Rev: rev, OK: ok, Short: short, Why: why}
}

// Outcome is what a proposer does next about its proposal.
type Outcome int

const (
	// OutcomeWait: some storing node has not answered. There is no timeout
	// that commits without it; that would break the rule.
	OutcomeWait Outcome = iota
	// OutcomeCommit: every storing node has room.
	OutcomeCommit
	// OutcomeReject: some storing node has not.
	OutcomeReject
)

// Verdict is the result of tallying the answers to one proposal.
type Verdict struct {
	Outcome Outcome
	// Waiting lists, in order, the nodes still to answer (OutcomeWait).
	Waiting []string
	// Refuser is the node that said no, with its Ack (OutcomeReject). When
	// several did, it is the first in byte order, so every reader names the
	// same one.
	Refuser string
	Refusal Ack
}

// Tally decides a proposal at rev from the answers so far. storing is every
// node of the set whose folder holds files, other than the proposer; answers
// is what is under AckPrefix, by peer. An answer for another rev is a stale
// one from an earlier proposal of the same path and counts as no answer. A
// refusal decides at once, whoever else is still silent.
func Tally(rev int64, storing []string, answers map[string]Ack) Verdict {
	peers := append([]string(nil), storing...)
	sort.Strings(peers)
	var waiting []string
	for _, p := range peers {
		a, answered := answers[p]
		if !answered || a.Rev != rev {
			waiting = append(waiting, p)
			continue
		}
		if !a.OK {
			return Verdict{Outcome: OutcomeReject, Refuser: p, Refusal: a}
		}
	}
	if len(waiting) > 0 {
		return Verdict{Outcome: OutcomeWait, Waiting: waiting}
	}
	return Verdict{Outcome: OutcomeCommit}
}

// JoinNeeds is what a join moves in each direction: the bytes the newcomer
// holds that the set does not (every existing storing node must have room for
// them) and the bytes the set holds that the newcomer does not (the newcomer
// must have room for those). Files are matched by digest, so a file both
// sides already have costs neither.
//
// setFiles and newcomerFiles map a normalised path to its committed or local
// version. A path both have with different digests counts in both
// directions: the newcomer's copy is kept as a conflict copy and travels to
// the set, and the set's version travels to the newcomer.
func JoinNeeds(setFiles, newcomerFiles map[string]Version) (newcomerBrings, setBrings int64) {
	setDigests := map[string]bool{}
	for _, v := range setFiles {
		if !v.Deleted {
			setDigests[v.SHA256] = true
		}
	}
	newDigests := map[string]bool{}
	for _, v := range newcomerFiles {
		if !v.Deleted {
			newDigests[v.SHA256] = true
		}
	}
	for _, v := range newcomerFiles {
		if !v.Deleted && !setDigests[v.SHA256] {
			newcomerBrings += v.Size
		}
	}
	for _, v := range setFiles {
		if !v.Deleted && !newDigests[v.SHA256] {
			setBrings += v.Size
		}
	}
	return newcomerBrings, setBrings
}
