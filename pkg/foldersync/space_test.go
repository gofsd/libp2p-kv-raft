package foldersync

import (
	"reflect"
	"testing"
)

const gib = 1024 * mib

func TestReserve(t *testing.T) {
	for total, want := range map[int64]int64{
		0:         ReserveFloor,
		-1:        ReserveFloor, // unknown volume size
		6 * gib:   ReserveFloor, // 2% would be 123 MiB
		10 * gib:  10 * gib / 50,
		225 * gib: 225 * gib / 50,
	} {
		if got := Reserve(total); got != want {
			t.Errorf("Reserve(%d) = %d, want %d", total, got, want)
		}
	}
}

func TestNeedsAcks(t *testing.T) {
	live := func(size int64) *Version { return &Version{SHA256: digA, Size: size, Rev: 1} }
	cases := []struct {
		name    string
		prev    *Version
		size    int64
		deleted bool
		want    bool
	}{
		{"a new file", nil, 1, false, true},
		{"a new empty file", nil, 0, false, true},
		{"a file recreated over a tombstone", &Version{Rev: 1, Deleted: true}, 1, false, true},
		{"a file that grew by a byte", live(10), 11, false, true},
		{"a small file that shrank", live(10), 9, false, false},
		{"a small file rewritten at the same size", live(10), 10, false, false},
		{"exactly the small-change size", live(SmallChange), SmallChange, false, false},
		// Replaced by temp-then-swap: for a moment a node holds both copies.
		{"a large file rewritten at the same size", live(5 * gib), 5 * gib, false, true},
		{"a large file that shrank but is still large", live(5 * gib), 4 * gib, false, true},
		{"a large file cut down to a small one", live(5 * gib), mib, false, false},
		{"a delete", live(5 * gib), 0, true, false},
	}
	for _, c := range cases {
		if got := NeedsAcks(c.prev, c.size, c.deleted); got != c.want {
			t.Errorf("%s: NeedsAcks = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestCanHold(t *testing.T) {
	total := int64(64 * gib) // reserve: 2% = 1.28 GiB
	reserve := Reserve(total)
	if ok, _, _ := CanHold(reserve+100, 0, total, 100); !ok {
		t.Error("exactly enough is enough")
	}
	if ok, short, _ := CanHold(reserve+99, 0, total, 100); ok || short != 1 {
		t.Errorf("one byte short must say so, got ok=%v short=%d", ok, short)
	}
	// What was promised to another proposal is not available to this one.
	if ok, short, _ := CanHold(reserve+150, 100, total, 100); ok || short != 50 {
		t.Errorf("promised space was counted twice: ok=%v short=%d", ok, short)
	}
	// A node below its reserve is short by the whole file and the gap.
	if ok, short, _ := CanHold(reserve-10, 0, total, 100); ok || short != 110 {
		t.Errorf("below the reserve: ok=%v short=%d", ok, short)
	}
	if ok, short, why := CanHold(FreeUnknown, 0, total, 1); ok || short != 0 || why != WhyFreeUnknown {
		t.Errorf("unknown free space must refuse with its reason, got ok=%v short=%d why=%q", ok, short, why)
	}
	a := AnswerFor(7, FreeUnknown, 0, total, 1)
	if a.OK || a.Rev != 7 || a.Why != WhyFreeUnknown {
		t.Errorf("AnswerFor: %+v", a)
	}
	if _, err := AnswerFor(7, 10*gib, 0, total, 1).Encode(); err != nil {
		t.Errorf("a yes must encode: %v", err)
	}
}

func TestTally(t *testing.T) {
	yes := func(rev int64) Ack { return Ack{Rev: rev, OK: true} }
	no := func(rev, short int64) Ack { return Ack{Rev: rev, OK: false, Short: short} }

	// Nobody else stores files (a set of one, or the rest are send-only).
	if v := Tally(1, nil, nil); v.Outcome != OutcomeCommit {
		t.Errorf("with no storing node there is nobody to wait for: %+v", v)
	}
	// All yes.
	if v := Tally(3, []string{"b", "c"}, map[string]Ack{"b": yes(3), "c": yes(3)}); v.Outcome != OutcomeCommit {
		t.Errorf("all yes: %+v", v)
	}
	// A switched-off node holds the proposal open, and is named.
	v := Tally(3, []string{"c", "b", "d"}, map[string]Ack{"c": yes(3)})
	if v.Outcome != OutcomeWait || !reflect.DeepEqual(v.Waiting, []string{"b", "d"}) {
		t.Errorf("waiting: %+v", v)
	}
	// An answer to an earlier proposal of the same path is not an answer to this one.
	v = Tally(3, []string{"b"}, map[string]Ack{"b": yes(2)})
	if v.Outcome != OutcomeWait || len(v.Waiting) != 1 {
		t.Errorf("a stale yes was counted: %+v", v)
	}
	v = Tally(3, []string{"b"}, map[string]Ack{"b": no(2, 5)})
	if v.Outcome != OutcomeWait {
		t.Errorf("a stale no was counted: %+v", v)
	}
	// One no decides, even while another node is silent.
	v = Tally(3, []string{"b", "c", "d"}, map[string]Ack{"c": no(3, 4096), "b": yes(3)})
	if v.Outcome != OutcomeReject || v.Refuser != "c" || v.Refusal.Short != 4096 {
		t.Errorf("one no must reject and name the node: %+v", v)
	}
	// Two refusers: every reader names the same one.
	v = Tally(3, []string{"d", "c"}, map[string]Ack{"d": no(3, 1), "c": no(3, 2)})
	if v.Refuser != "c" {
		t.Errorf("the refuser must be chosen the same way everywhere, got %q", v.Refuser)
	}
	// An answer from a node that is not a storing member changes nothing.
	v = Tally(3, []string{"b"}, map[string]Ack{"b": yes(3), "stranger": no(3, 1)})
	if v.Outcome != OutcomeCommit {
		t.Errorf("a non-member's no was counted: %+v", v)
	}
}

func TestJoinNeeds(t *testing.T) {
	set := map[string]Version{
		"shared.txt":   {SHA256: digA, Size: 100},
		"only-set.bin": {SHA256: digB, Size: 1000},
		"clash.txt":    {SHA256: "c" + digA[1:], Size: 10},
		"gone.txt":     {Rev: 4, Deleted: true},
	}
	newcomer := map[string]Version{
		"renamed-here.txt": {SHA256: digA, Size: 100}, // same bytes under another name: costs nobody
		"only-new.bin":     {SHA256: "d" + digA[1:], Size: 5000},
		"clash.txt":        {SHA256: "e" + digA[1:], Size: 20},
		"gone.txt":         {SHA256: "f" + digA[1:], Size: 7}, // the set deleted it; a first meeting deletes nothing
	}
	brings, receives := JoinNeeds(set, newcomer)
	if brings != 5000+20+7 {
		t.Errorf("the newcomer brings %d, want %d", brings, 5000+20+7)
	}
	if receives != 1000+10 {
		t.Errorf("the newcomer must hold %d more, want %d", receives, 1000+10)
	}
	if b, r := JoinNeeds(nil, nil); b != 0 || r != 0 {
		t.Error("two empty folders move nothing")
	}
}
