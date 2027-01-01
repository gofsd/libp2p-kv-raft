package foldersync

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAFileAddedOnOneNodeReachesTheOther(t *testing.T) {
	c, a, b := pair(t)
	a.write("notes.txt", "hello")
	a.write("deep/er/photo.jpg", strings.Repeat("x", 200_000)) // several chunks
	c.settle(a, b)
	c.same(a, b)
	if got := b.files(); got["notes.txt"] != "hello" || len(got["deep/er/photo.jpg"]) != 200_000 {
		t.Fatalf("b holds:\n%s", show(got))
	}
	if en := c.entry("notes.txt"); en == nil || en.State != EntryCommitted || en.By != "peer-a" || en.Prev != nil {
		t.Fatalf("index entry: %+v", en)
	}
	if left := c.hasKeys(KeyPrefix + "ack/"); len(left) != 0 {
		t.Fatalf("answers to a settled proposal were left behind: %v", left)
	}
}

func TestEditsAndDeletesTravelBothWays(t *testing.T) {
	c, a, b := pair(t)
	a.write("a.txt", "one")
	c.settle(a, b)

	b.write("a.txt", "two, edited on b and longer") // any node may change a file
	c.settle(a, b)
	if a.files()["a.txt"] != "two, edited on b and longer" {
		t.Fatalf("b's edit did not reach a:\n%s", show(a.files()))
	}

	b.write("made-on-b.txt", "b made this")
	c.settle(a, b)
	a.remove("made-on-b.txt") // and any node may remove one
	c.settle(a, b)
	c.same(a, b)
	if _, still := b.files()["made-on-b.txt"]; still {
		t.Fatal("a's delete did not reach b")
	}
	if en := c.entry("made-on-b.txt"); en == nil || !en.Deleted {
		t.Fatalf("a delete is a tombstone, not a missing key: %+v", en)
	}

	// A file recreated after a delete is a new file, not a ghost.
	b.write("made-on-b.txt", "back again")
	c.settle(a, b)
	if a.files()["made-on-b.txt"] != "back again" {
		t.Fatalf("recreated file did not travel:\n%s", show(a.files()))
	}
}

func TestARenameMovesNoBytes(t *testing.T) {
	c, a, b := pair(t)
	a.write("old/name.bin", strings.Repeat("r", 300_000))
	c.settle(a, b)
	c.net.dataChunks = 0

	a.write("new/name.bin", strings.Repeat("r", 300_000))
	a.remove("old/name.bin")
	c.settle(a, b)
	c.same(a, b)
	if c.net.dataChunks != 0 {
		t.Fatalf("a rename sent %d chunks of file data", c.net.dataChunks)
	}
	if _, still := b.files()["old/name.bin"]; still {
		t.Fatal("the old name is still there")
	}
}

func TestTwoEditsAtOnceKeepBoth(t *testing.T) {
	c, a, b := pair(t)
	a.write("plan.txt", "v1")
	c.settle(a, b)

	a.write("plan.txt", "a's version")
	b.write("plan.txt", "b's version!")
	c.settle(a, b)
	c.same(a, b)

	files := a.files()
	var kept []string
	for name := range files {
		if strings.Contains(name, ".conflict-") {
			kept = append(kept, name)
		}
	}
	if len(kept) != 1 {
		t.Fatalf("exactly one conflict copy is expected:\n%s", show(files))
	}
	both := files["plan.txt"] + "|" + files[kept[0]]
	if both != "a's version|b's version!" && both != "b's version!|a's version" {
		t.Fatalf("one version won the name and the other was kept; instead:\n%s", show(files))
	}
}

// Two folders that already hold files meet: the union, nothing deleted.
func TestFirstMeetingOfTwoNonEmptyFolders(t *testing.T) {
	c := newCluster(t)
	a, b := c.add("peer-a"), c.add("peer-b")
	a.write("only-a.txt", "from a")
	a.write("same.txt", "identical")
	a.write("clash.txt", "a says")
	a.write("was-deleted.txt", "old")
	a.share(ModeBoth)
	c.settle(a)
	a.remove("was-deleted.txt") // the set now holds a tombstone for this name
	c.settle(a)

	b.write("only-b.txt", "from b")
	b.write("same.txt", "identical")
	b.write("clash.txt", "b says something else")
	b.write("was-deleted.txt", "b still has it")
	b.share(ModeBoth)
	c.settle(a, b)
	c.same(a, b)

	files := a.files()
	for name, want := range map[string]string{
		"only-a.txt": "from a", "only-b.txt": "from b", "same.txt": "identical",
		"clash.txt":       "a says",         // the set's version keeps the name
		"was-deleted.txt": "b still has it", // a tombstone deletes nothing at a first meeting
	} {
		if files[name] != want {
			t.Errorf("%s = %q, want %q", name, files[name], want)
		}
	}
	conflicts := 0
	for name, content := range files {
		if strings.Contains(name, ".conflict-") {
			conflicts++
			if content != "b says something else" {
				t.Errorf("the conflict copy holds %q", content)
			}
		}
	}
	if conflicts != 1 || len(files) != 6 {
		t.Fatalf("expected five files and one conflict copy:\n%s", show(files))
	}
}

// The rule the user set: a file is on every node or on none.
func TestAFileOneNodeHasNoRoomForReachesNobody(t *testing.T) {
	c, a, b := pair(t)
	d := c.add("peer-d")
	d.share(ModeBoth)
	c.settle(a, b, d)

	b.free = Reserve(volume) + 100 // b can take 100 bytes and no more
	a.write("small.txt", strings.Repeat("s", 80))
	a.write("big.bin", strings.Repeat("B", 5000))
	c.settle(a, b, d)

	if _, ok := b.files()["small.txt"]; !ok {
		t.Fatal("the file that fits must still arrive")
	}
	for _, n := range []*node{b, d} {
		if _, got := n.files()["big.bin"]; got {
			t.Fatalf("%s fetched a file that b has no room for", n.id)
		}
	}
	if en := c.entry("big.bin"); en == nil || en.State != EntryRejected {
		t.Fatalf("the proposal must end rejected: %+v", en)
	}
	why := a.last.Rejected["big.bin"]
	if !strings.Contains(why, "peer-b") || !strings.Contains(why, "short by") {
		t.Fatalf("the error must name the node and the shortfall, got %q", why)
	}
	if a.files()["big.bin"] == "" {
		t.Fatal("the file stays where it was made")
	}
	if left := c.hasKeys(KeyPrefix + "ack/"); len(left) != 0 {
		t.Fatalf("answers left behind: %v", left)
	}

	// It is not proposed again on its own ...
	c.settle(a, b, d)
	if c.entry("big.bin").State != EntryRejected {
		t.Fatal("a refused file was proposed again without being asked")
	}
	// ... but once b has room and somebody asks, it goes everywhere.
	b.free = bigFree
	a.eng.Retry(alias, "big.bin")
	c.settle(a, b, d)
	c.same(a, b, d)
	if len(d.files()["big.bin"]) != 5000 {
		t.Fatal("after a retry with room, the file must reach every node")
	}
}

func TestRoomPromisedToOneFileIsNotPromisedTwice(t *testing.T) {
	c, a, b := pair(t)
	b.free = Reserve(volume) + 1000
	a.write("first.bin", strings.Repeat("1", 700))
	a.write("second.bin", strings.Repeat("2", 700))
	// One pass each: a proposes both, b answers both before either arrives.
	a.pass()
	b.pass()
	a.pass()
	committed, rejected := 0, 0
	for _, p := range []string{"first.bin", "second.bin"} {
		switch c.entry(p).State {
		case EntryCommitted:
			committed++
		case EntryRejected:
			rejected++
		}
	}
	if committed != 1 || rejected != 1 {
		t.Fatalf("1000 bytes of room holds one 700-byte file, not two: committed=%d rejected=%d", committed, rejected)
	}
}

func TestAFolderThatCannotReportFreeSpaceRefuses(t *testing.T) {
	c, a, b := pair(t)
	b.free = FreeUnknown
	a.write("f.txt", "content")
	c.settle(a, b)
	if _, got := b.files()["f.txt"]; got {
		t.Fatal("the rule cannot be kept on a guess")
	}
	if why := a.last.Rejected["f.txt"]; !strings.Contains(why, WhyFreeUnknown) {
		t.Fatalf("the reason must be given, got %q", why)
	}
}

// A switched-off node holds every new file back, and is named.
func TestAnAbsentNodeHoldsAProposalOpen(t *testing.T) {
	c, a, b := pair(t)
	d := c.add("peer-d")
	d.share(ModeBoth)
	c.settle(a, b, d)

	a.write("report.pdf", "pages")
	c.settle(a, b) // d is switched off
	if _, got := b.files()["report.pdf"]; got {
		t.Fatal("b fetched before every node had answered")
	}
	if en := c.entry("report.pdf"); en.State != EntryProposed {
		t.Fatalf("the proposal must stay open: %+v", en)
	}
	if w := a.last.Waiting["report.pdf"]; len(w) != 1 || w[0] != "peer-d" {
		t.Fatalf("the node being waited for must be named, got %v", w)
	}

	// A small change to a file everybody already has does not wait for d.
	// (Set up before d went away would be the same; here a.txt is new, so
	// use a delete, which never needs room.)
	c.settle(a, b, d)
	c.same(a, b, d)
	a.remove("report.pdf")
	c.settle(a, b) // d off again
	if _, still := b.files()["report.pdf"]; still {
		t.Fatal("a delete needs no room and must not wait for an absent node")
	}

	// Unsharing the absent node is the way out the status offers.
	a.write("next.pdf", "more pages")
	c.settle(a, b)
	if _, got := b.files()["next.pdf"]; got {
		t.Fatal("still waiting for d")
	}
	if err := a.eng.Unshare(context.Background(), alias, "peer-d"); err != nil {
		t.Fatal(err)
	}
	c.settle(a, b)
	if b.files()["next.pdf"] != "more pages" {
		t.Fatalf("with d out of the set the file must go through:\n%s", show(b.files()))
	}
}

func TestASmallChangeThatDoesNotGrowNeedsNoAnswers(t *testing.T) {
	c, a, b := pair(t)
	d := c.add("peer-d")
	d.share(ModeBoth)
	c.settle(a, b, d)
	a.write("status.txt", "running!")
	c.settle(a, b, d)

	a.write("status.txt", "stopped!") // same size, d switched off
	c.settle(a, b)
	if b.files()["status.txt"] != "stopped!" {
		t.Fatal("a same-size edit of a small file commits at once")
	}
	if c.entry("status.txt").State != EntryCommitted {
		t.Fatal("it must not have been proposed")
	}
}

func TestAJoinThatDoesNotFitCopiesNothing(t *testing.T) {
	// The newcomer has no room for the set.
	c := newCluster(t)
	a, n := c.add("peer-a"), c.add("peer-n")
	a.write("archive.bin", strings.Repeat("A", 4000))
	a.share(ModeBoth)
	c.settle(a)
	n.free = Reserve(volume) + 100
	n.write("mine.txt", "n's own file")
	n.share(ModeBoth)
	c.settle(a, n)
	if n.last.State != "join-refused" || !strings.Contains(n.last.JoinError, "peer-n") {
		t.Fatalf("the join must fail naming the node: state=%s err=%q", n.last.State, n.last.JoinError)
	}
	if len(n.files()) != 1 || len(a.files()) != 1 {
		t.Fatalf("nothing may be copied either way:\na:\n%sn:\n%s", show(a.files()), show(n.files()))
	}
	if keys := c.hasKeys(FolderKey(alias, "peer-n")); len(keys) != 0 {
		t.Fatal("the refused folder's key must be gone")
	}

	// The set has no room for what the newcomer brings.
	c2 := newCluster(t)
	a2, n2 := c2.add("peer-a"), c2.add("peer-n")
	a2.share(ModeBoth)
	c2.settle(a2)
	a2.free = Reserve(volume) + 100
	n2.write("huge.bin", strings.Repeat("H", 4000))
	n2.share(ModeBoth)
	c2.settle(a2, n2)
	if n2.last.State != "join-refused" || !strings.Contains(n2.last.JoinError, "peer-a") {
		t.Fatalf("state=%s err=%q", n2.last.State, n2.last.JoinError)
	}
	if len(a2.files()) != 0 {
		t.Fatalf("a received files from a refused join:\n%s", show(a2.files()))
	}
	if left := c2.hasKeys(KeyPrefix + "joinack/"); len(left) != 0 {
		t.Fatalf("join answers left behind: %v", left)
	}
}

func TestSendOnlyAndReceiveOnly(t *testing.T) {
	c := newCluster(t)
	phone, desk := c.add("phone"), c.add("desk")
	desk.write("already-on-desk.txt", "desk file")
	desk.share(ModeReceive)
	c.settle(desk)
	phone.share(ModeSend)
	c.settle(phone, desk)

	phone.write("IMG_0001.jpg", "photo bytes")
	c.settle(phone, desk)
	if desk.files()["IMG_0001.jpg"] != "photo bytes" {
		t.Fatalf("the photo must reach the desk:\n%s", show(desk.files()))
	}
	if _, got := phone.files()["already-on-desk.txt"]; got {
		t.Fatal("a send-only folder takes nothing in")
	}

	// The desk's own edit stays on the desk, and is listed.
	desk.write("IMG_0001.jpg", "edited on the desk!!")
	c.settle(phone, desk)
	if phone.files()["IMG_0001.jpg"] != "photo bytes" {
		t.Fatal("a receive-only folder published a change")
	}
	listed := strings.Join(desk.last.LocalOnly, ",")
	if !strings.Contains(listed, "IMG_0001.jpg") || !strings.Contains(listed, "already-on-desk.txt") {
		t.Fatalf("local-only changes must be listed, got %q", listed)
	}
	// A send-only folder answers no proposal, so nobody waits for it.
	if len(c.hasKeys(KeyPrefix+"ack/")) != 0 {
		t.Fatal("answers left behind")
	}
}

func TestAnInterruptedFetchResumes(t *testing.T) {
	c, a, b := pair(t)
	content := strings.Repeat("0123456789abcdef", 40_000) // 640 KB: ten chunks
	a.write("video.mp4", content)
	a.pass() // propose
	b.pass() // answer
	a.pass() // commit

	c.net.cutAfter = c.net.dataChunks + 4
	rep := b.pass()
	if len(rep.Errors) != 1 || len(rep.Fetched) != 0 {
		t.Fatalf("the cut must surface as an error and no file: %+v", rep)
	}
	if _, visible := b.files()["video.mp4"]; visible {
		t.Fatal("a half-received file must never be visible under its name")
	}
	before := c.net.dataChunks
	c.settle(a, b)
	if b.files()["video.mp4"] != content {
		t.Fatal("the file did not complete")
	}
	if sent := c.net.dataChunks - before; sent >= 10 {
		t.Fatalf("the second attempt sent %d chunks; it started over instead of resuming", sent)
	}
}

func TestTheIgnoreFileIsHonouredAndItselfSynced(t *testing.T) {
	c, a, b := pair(t)
	a.write(".syncignore", "*.tmp\ncache/\n")
	a.write("keep.txt", "kept")
	a.write("scratch.tmp", "not shared")
	a.write("cache/blob", "not shared either")
	c.settle(a, b)
	got := b.files()
	if got["keep.txt"] != "kept" || got[".syncignore"] != "*.tmp\ncache/\n" {
		t.Fatalf("b holds:\n%s", show(got))
	}
	if len(got) != 2 {
		t.Fatalf("ignored files travelled:\n%s", show(got))
	}
	// b now ignores the same things.
	b.write("other.tmp", "b's scratch")
	c.settle(a, b)
	if _, leaked := a.files()["other.tmp"]; leaked {
		t.Fatal("b did not take up the set's ignore file")
	}
}

func TestUnshareLeavesTheFilesWhereTheyAre(t *testing.T) {
	c, a, b := pair(t)
	a.write("doc.txt", "shared")
	c.settle(a, b)
	if err := b.eng.Unshare(context.Background(), alias, "peer-b"); err != nil {
		t.Fatal(err)
	}
	if b.files()["doc.txt"] != "shared" {
		t.Fatal("unsharing deleted a file")
	}
	a.write("later.txt", "after b left")
	c.settle(a)
	if a.last.Waiting["later.txt"] != nil || c.entry("later.txt").State != EntryCommitted {
		t.Fatalf("nobody should be waited for once b has left: %+v", a.last)
	}
	if rep := b.pass(); rep.State != "absent" {
		t.Fatalf("b's state = %s", rep.State)
	}
}

func TestANodeAddedByAnotherGetsAFolderAndIsNotAsked(t *testing.T) {
	c := newCluster(t)
	a, b := c.add("peer-a"), c.add("peer-b")
	a.write("doc.txt", "shared")
	a.share(ModeBoth)
	c.settle(a)

	// b was never told locally; a names it.
	b.eng.cfg.OpenStore = func(string, string) (Store, error) { return b.store, nil }
	if err := a.eng.Invite(context.Background(), alias, "peer-b", "b's copy", ModeBoth); err != nil {
		t.Fatal(err)
	}
	c.settle(a, b)
	if b.last.State != "active" || b.files()["doc.txt"] != "shared" {
		t.Fatalf("state=%s files:\n%s", b.last.State, show(b.files()))
	}
	if err := a.eng.Invite(context.Background(), alias, "peer-b", "again", ModeBoth); err == nil {
		t.Fatal("one folder per node per set")
	}
}

func TestANameThisFolderCannotHoldIsSkippedAndSaid(t *testing.T) {
	c, a, b := pair(t)
	b.store.traits = StoreTraits{CaseInsensitive: true, WindowsNames: true}
	a.write("what?.txt", "a question")
	a.write("fine.txt", "fine")
	c.settle(a, b)
	if b.files()["fine.txt"] != "fine" {
		t.Fatal("the other files are unaffected")
	}
	if _, got := b.files()["what?.txt"]; got {
		t.Fatal("b stored a name it says it cannot hold")
	}
	if why := b.last.Skipped["what?.txt"]; !strings.Contains(why, "cannot store") {
		t.Fatalf("the skip must be said, got %q", why)
	}
}

func TestLosingLocalStateDeletesNothing(t *testing.T) {
	c, a, b := pair(t)
	a.write("one.txt", "1")
	a.write("two.txt", "2")
	c.settle(a, b)
	a.remove("two.txt")
	c.settle(a, b)

	// b forgets everything it knew and puts the deleted file back by hand.
	b.eng.cfg.State = NewMemoryState()
	b.eng.Detach(alias)
	if err := b.eng.Attach(alias, b.store); err != nil {
		t.Fatal(err)
	}
	b.write("two.txt", "2")
	c.settle(a, b)
	c.same(a, b)
	if a.files()["two.txt"] != "2" || a.files()["one.txt"] != "1" {
		t.Fatalf("with no memory of the past, a tombstone must not be applied:\n%s", show(a.files()))
	}
}

// Whatever order the two nodes happen to look in, a rename must not send the
// file again: either both halves are seen together and it is a rename, or the
// new name is seen first and is copied from the old one before that goes.
func TestARenameMovesNoBytesInAnyOrder(t *testing.T) {
	orders := map[string]string{"alternating": "abababab", "a first": "aaabbbab", "b eager": "abbabbab", "a twice": "aabaabab"}
	for name, order := range orders {
		c, a, b := pair(t)
		a.write("old.bin", strings.Repeat("r", 300_000))
		c.settle(a, b)
		c.net.dataChunks = 0
		a.write("new.bin", strings.Repeat("r", 300_000))
		a.remove("old.bin")
		renamed, copied := 0, 0
		for _, who := range order {
			n := a
			if who == 'b' {
				n = b
			}
			rep := n.pass()
			renamed += len(rep.Renamed)
			copied += len(rep.Copied)
		}
		c.settle(a, b)
		c.same(a, b)
		if c.net.dataChunks != 0 {
			t.Errorf("%s: the rename sent %d chunks", name, c.net.dataChunks)
		}
		if renamed+copied != 1 {
			t.Errorf("%s: expected one rename or one local copy on b, got renamed=%d copied=%d", name, renamed, copied)
		}
		if got := b.files(); len(got) != 1 || len(got["new.bin"]) != 300_000 {
			t.Errorf("%s: b holds:\n%s", name, show(got))
		}
	}
}

func TestAStrangerIsServedNothing(t *testing.T) {
	c, a, b := pair(t)
	a.write("secret.txt", "for the set only")
	c.settle(a, b)
	x := c.add("peer-x") // in the cluster, not in the set
	ctx := context.Background()

	conn, err := memTransport{net: c.net, self: "peer-x"}.Dial(ctx, "peer-a")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := EncodeFrame(Hello{Proto: ProtoVersion, Alias: alias})
	conn.Send(ctx, true, raw)
	_, chunk, err := conn.Recv(ctx)
	if err != nil {
		t.Fatal(err)
	}
	frame, _ := DecodeFrame(chunk)
	if r, ok := frame.(HelloReply); !ok || r.OK || r.Why != WhyNotInSet {
		t.Fatalf("a node outside the set must be turned away at hello, got %#v", frame)
	}
	_ = x

	// A member asking for something that was never committed, or by a path
	// that is not one, gets nothing either.
	conn, _ = memTransport{net: c.net, self: "peer-b"}.Dial(ctx, "peer-a")
	conn.Send(ctx, true, raw)
	conn.Recv(ctx)
	want, _ := EncodeFrame(Want{Path: "secret.txt", SHA256: strings.Repeat("0", 64)})
	conn.Send(ctx, true, want)
	_, chunk, _ = conn.Recv(ctx)
	frame, _ = DecodeFrame(chunk)
	if r, ok := frame.(Refuse); !ok || r.Why != WhyNotCommitted {
		t.Fatalf("a digest that was never committed: %#v", frame)
	}
	conn.Send(ctx, true, []byte(`{"type":"want","path":"../../etc/passwd","sha256":"`+strings.Repeat("0", 64)+`","offset":0}`))
	if _, _, err := conn.Recv(ctx); err == nil {
		t.Fatal("a path that leaves the folder must end the channel, not be answered")
	}
}

func TestAnotherProtocolIsAnsweredWithWhatThisOneSpeaks(t *testing.T) {
	c, _, _ := pair(t)
	ctx := context.Background()
	conn, _ := memTransport{net: c.net, self: "peer-b"}.Dial(ctx, "peer-a")
	conn.Send(ctx, true, []byte(`{"type":"hello","proto":2,"alias":"labels"}`))
	_, chunk, err := conn.Recv(ctx)
	if err != nil {
		t.Fatal(err)
	}
	frame, _ := DecodeFrame(chunk)
	r, ok := frame.(HelloReply)
	if !ok || r.OK || len(r.Speaks) != 1 || r.Speaks[0] != ProtoVersion {
		t.Fatalf("got %#v", frame)
	}
}

// A node that proposed a file and then left the set must not hold that name
// hostage for everybody else.
func TestAProposalWhoseProposerLeftBlocksNobody(t *testing.T) {
	c, a, b := pair(t)
	d := c.add("peer-d")
	d.share(ModeBoth)
	c.settle(a, b, d)
	a.write("shared.txt", "from a")
	a.pass() // a proposes, and then is gone for good
	if err := b.eng.Unshare(context.Background(), alias, "peer-a"); err != nil {
		t.Fatal(err)
	}
	b.write("shared.txt", "from b, who is still here")
	c.settle(b, d)
	if d.files()["shared.txt"] != "from b, who is still here" {
		t.Fatalf("b's file must go through:\n%s", show(d.files()))
	}
}

func TestAPassOnASettledSetWritesNothing(t *testing.T) {
	c, a, b := pair(t)
	a.write("a.txt", "x")
	c.settle(a, b)
	before := len(c.kv.m)
	seq := c.kv.m[SeqKey(alias)]
	for i := 0; i < 5; i++ {
		a.pass()
		b.pass()
	}
	if c.kv.m[SeqKey(alias)] != seq || len(c.kv.m) != before {
		t.Fatal("an idle set must not write to the replicated store: every write is a raft entry on every member")
	}
}

// A proposal is for particular bytes. If the file changes while the answers
// are coming in, the old proposal must not be committed: every node would
// then be sent to fetch a version that no longer exists anywhere.
func TestAProposalIsNotCarriedForBytesThatChanged(t *testing.T) {
	c, a, b := pair(t)
	a.write("draft.txt", "first draft")
	a.pass() // proposed
	first := c.entry("draft.txt").SHA256
	a.write("draft.txt", "second draft, rewritten before anybody answered")
	b.pass() // b answers the first proposal
	a.pass()
	if en := c.entry("draft.txt"); en.State == EntryCommitted && en.SHA256 == first {
		t.Fatal("the first draft was committed although the file no longer holds it")
	}
	var errs []string
	for i := 0; i < 6; i++ {
		errs = append(errs, a.pass().Errors...)
		errs = append(errs, b.pass().Errors...)
	}
	if len(errs) != 0 {
		t.Fatalf("nobody should have been sent after bytes that are gone: %v", errs)
	}
	c.settle(a, b)
	if b.files()["draft.txt"] != "second draft, rewritten before anybody answered" {
		t.Fatalf("b holds:\n%s", show(b.files()))
	}
}

// A file that is still being written is left alone -- and then somebody has
// to come back for it. Its last write has already been reported, so without
// a second look it would wait for the slow scan, ten minutes on a phone.
func TestAFileLeftAloneWhileBeingWrittenIsComeBackFor(t *testing.T) {
	c := newCluster(t)
	a := c.add("peer-a")
	a.eng.cfg.Now = time.Now // this test is about real time
	a.eng.cfg.Quiet = 300 * time.Millisecond
	a.share(ModeBoth)
	c.settle(a)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	published := make(chan struct{}, 4)
	go a.eng.Run(ctx, RunOptions{PollInterval: 20 * time.Millisecond, ScanInterval: time.Hour,
		OnReport: func(r *Report) {
			if len(r.Published) > 0 {
				published <- struct{}{}
			}
		}})
	time.Sleep(100 * time.Millisecond) // let the first scan pass

	full := filepath.Join(a.dir, "fresh.txt")
	if err := os.WriteFile(full, []byte("just written"), 0o644); err != nil {
		t.Fatal(err)
	}
	a.eng.Nudge(alias) // what a folder watch does, once, at the write
	select {
	case <-published:
	case <-time.After(5 * time.Second):
		t.Fatal("the file was never published: nothing came back for it after it went quiet")
	}
	if en := c.entry("fresh.txt"); en == nil || en.State != EntryCommitted {
		t.Fatalf("entry: %+v", en)
	}
}

// A node that leaves a set and comes back is meeting it for the first time
// again. What it remembered from before is about a membership that ended: a
// file it had then and does not have now was not "deleted here" in any sense
// the set should act on, and treating it so removed the file from every other
// node. Found on a phone, 2027-01-01: unshare, empty the folder, share the
// same alias, and the desktop's copy was deleted.
func TestComingBackToASetDeletesNothing(t *testing.T) {
	c, a, b := pair(t)
	a.write("doc.txt", "shared")
	c.settle(a, b)
	if err := b.eng.Unshare(context.Background(), alias, "peer-b"); err != nil {
		t.Fatal(err)
	}
	b.remove("doc.txt") // no longer shared: its owner may do as they like with it
	b.share(ModeBoth)
	c.settle(a, b)
	if a.files()["doc.txt"] != "shared" {
		t.Fatalf("a lost a file because b left, emptied its folder and came back:\n%s", show(a.files()))
	}
	if b.files()["doc.txt"] != "shared" {
		t.Fatalf("b did not get the file back:\n%s", show(b.files()))
	}
}

// The same, when it was another member that removed the node and added it
// again -- the node itself ran no command either time, so nothing local ever
// had the chance to forget.
func TestBeingRemovedAndAddedAgainDeletesNothing(t *testing.T) {
	c, a, b := pair(t)
	a.write("doc.txt", "shared")
	c.settle(a, b)
	if err := a.eng.Unshare(context.Background(), alias, "peer-b"); err != nil {
		t.Fatal(err)
	}
	if rep := b.pass(); rep.State != "absent" {
		t.Fatalf("b's state = %s", rep.State)
	}
	b.remove("doc.txt")
	b.eng.cfg.OpenStore = func(string, string) (Store, error) { return b.store, nil }
	if err := a.eng.Invite(context.Background(), alias, "peer-b", "b again", ModeBoth); err != nil {
		t.Fatal(err)
	}
	c.settle(a, b)
	if a.files()["doc.txt"] != "shared" || b.files()["doc.txt"] != "shared" {
		t.Fatalf("a removed and re-added node cost the set a file:\na:\n%sb:\n%s", show(a.files()), show(b.files()))
	}
}

// And the other side of that rule: a member that simply restarts keeps what
// it remembered, so a file deleted while it was a member is still a delete.
func TestADeleteByAMemberThatNeverLeftStillCounts(t *testing.T) {
	c, a, b := pair(t)
	a.write("doc.txt", "shared")
	c.settle(a, b)
	b.remove("doc.txt")
	c.settle(a, b)
	if _, still := a.files()["doc.txt"]; still {
		t.Fatalf("a delete by a member was not carried:\n%s", show(a.files()))
	}
}
