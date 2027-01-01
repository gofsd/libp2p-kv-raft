package kvmobile

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gofsd/libp2p-kv-raft/pkg/foldersync"
	"github.com/gofsd/libp2p-kv-raft/pkg/foldersync/fsnode"
	"github.com/gofsd/libp2p-kv-raft/pkg/shmevent"
)

type fsRecorder struct {
	mu      sync.Mutex
	reports []string
	errors  []string
}

func (r *fsRecorder) OnReport(alias, summary, _ string) {
	r.mu.Lock()
	r.reports = append(r.reports, summary)
	r.mu.Unlock()
}

func (r *fsRecorder) OnError(message string) {
	r.mu.Lock()
	r.errors = append(r.errors, message)
	r.mu.Unlock()
}

func dirSnapshot(dir string) string {
	var lines []string
	filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasSuffix(p, foldersync.TempSuffix) {
			return nil
		}
		b, _ := os.ReadFile(p)
		rel, _ := filepath.Rel(dir, p)
		lines = append(lines, filepath.ToSlash(rel)+"="+string(b))
		return nil
	})
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// writeSettled writes a file whose modification time is well in the past, so
// the binding's two-second "still being written" wait does not apply to it.
func writeSettled(t *testing.T, dir, name, content string) {
	t.Helper()
	full := filepath.Join(dir, name)
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(full, old, old); err != nil {
		t.Fatal(err)
	}
}

// The binding end to end, as the app will use it: this device (kvmobile) and
// a desktop-style leader share a folder. The point of the test is the part
// only the binding has -- the app keeps its one ListenChannel loop, and a
// sync channel is taken over in Go before the app's callback sees it.
func TestFolderSyncBetweenThisDeviceAndALeader(t *testing.T) {
	leaderAddr := spawnTestLeader(t, t.TempDir())
	leaderPeerID := peerIDFromMultiaddr(t, leaderAddr)

	prevLeader := leaderMultiaddr
	leaderMultiaddr = leaderAddr
	t.Cleanup(func() {
		leaderMultiaddr = prevLeader
		FolderSyncStop()
		StopListenChannel()
		if err := Stop(); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	if _, err := Start(t.TempDir()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// The leader's side: the engine on a real node, as mes will run it.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	leaderNode, err := fsnode.Open(ctx, leaderPeerID)
	if err != nil {
		t.Fatal(err)
	}
	leaderEng, err := foldersync.NewEngine(foldersync.Config{Self: leaderPeerID, KV: leaderNode, Transport: leaderNode,
		State: foldersync.FileState{Dir: t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	var leaderProblems []string
	go leaderNode.ListenAndServe(ctx, leaderEng, func(err error) { leaderProblems = append(leaderProblems, err.Error()) })
	go leaderEng.Run(ctx, foldersync.RunOptions{PollInterval: 100 * time.Millisecond, ScanInterval: 500 * time.Millisecond})
	leaderDir := t.TempDir()
	leaderStore, err := foldersync.NewOSStore(leaderDir, foldersync.StoreTraits{})
	if err != nil {
		t.Fatal(err)
	}

	// The app's side: its accept loop, exactly as ChannelRouter runs it --
	// listen, get a channel, listen again.
	appSaw := newRecordingChannelCallback()
	go func() {
		for ctx.Err() == nil {
			if _, err := ListenChannel(appSaw); err != nil {
				return
			}
		}
	}()

	rec := &fsRecorder{}
	stateDir, privateRoot, deviceDir := t.TempDir(), t.TempDir(), t.TempDir()
	if err := FolderSyncStart(stateDir, privateRoot, false, rec); err != nil {
		t.Fatalf("FolderSyncStart: %v", err)
	}
	if !FolderSyncRunning() {
		t.Fatal("FolderSyncRunning is false after a start")
	}

	writeSettled(t, leaderDir, "from-leader.txt", "leader")
	writeSettled(t, deviceDir, "from-device.txt", "device")
	if err := leaderEng.Share(ctx, "labels", "leader's folder", foldersync.ModeBoth, leaderStore); err != nil {
		t.Fatal(err)
	}
	leaderEng.Nudge("labels")
	if err := FolderSyncShare("labels", "device's folder", "", deviceDir); err != nil {
		t.Fatalf("FolderSyncShare: %v", err)
	}

	converge := func(what string) {
		t.Helper()
		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) {
			if a, b := dirSnapshot(leaderDir), dirSnapshot(deviceDir); a == b && a != "" {
				time.Sleep(time.Second)
				if dirSnapshot(leaderDir) == a && dirSnapshot(deviceDir) == a {
					return
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		rec.mu.Lock()
		defer rec.mu.Unlock()
		t.Fatalf("%s: no convergence\nleader:\n%s\ndevice:\n%s\ndevice reports: %v\ndevice errors: %v\nleader problems: %v",
			what, dirSnapshot(leaderDir), dirSnapshot(deviceDir), rec.reports, rec.errors, leaderProblems)
	}
	converge("first meeting")
	want := "from-device.txt=device\nfrom-leader.txt=leader"
	if got := dirSnapshot(leaderDir); got != want {
		t.Fatalf("leader holds:\n%s", got)
	}
	// The leader can only have got from-device.txt by dialling this device,
	// and the app's callback must not have heard a thing about that channel.
	select {
	case ev := <-appSaw.ch:
		t.Fatalf("a sync channel leaked to the app's callback: purpose=%q closed=%v %q", ev.purpose, ev.closed, ev.chunk)
	default:
	}

	// A channel that is not folder sync's still reaches the app, with sync running.
	sess := leaderChannelSession(t, leaderPeerID)
	openCtx, openCancel := context.WithTimeout(ctx, 5*time.Second)
	id, err := sess.OpenChannel(openCtx, PeerID())
	openCancel()
	if err != nil {
		t.Fatal(err)
	}
	if err := sess.SendChannel(ctx, id, shmevent.ChannelPurposeControl, []byte(`{"type":"begin"}`)); err != nil {
		t.Fatal(err)
	}
	if ev := appSaw.next(t, 10*time.Second); ev.purpose != "control" || string(ev.chunk) != `{"type":"begin"}` {
		t.Fatalf("the app's own channel arrived as %+v", ev)
	}
	_ = sess.CloseChannel(ctx, id)

	// What a screen reads.
	setsJSON, err := FolderSyncSets()
	if err != nil {
		t.Fatal(err)
	}
	var sets []folderSyncSet
	if err := json.Unmarshal([]byte(setsJSON), &sets); err != nil {
		t.Fatal(err)
	}
	if len(sets) != 1 || sets[0].Alias != "labels" || len(sets[0].Folders) != 2 || sets[0].LocalDir == "" {
		t.Fatalf("FolderSyncSets = %s", setsJSON)
	}
	selves := 0
	for _, m := range sets[0].Folders {
		if m.State != "active" || m.Mode != "both" {
			t.Fatalf("member %+v", m)
		}
		if m.Self {
			selves++
		}
	}
	if selves != 1 {
		t.Fatalf("exactly one folder is this device's: %s", setsJSON)
	}

	// Stopped and started again, the device picks its folder up from its own
	// notes and goes on syncing -- nothing is joined twice.
	FolderSyncStop()
	writeSettled(t, leaderDir, "while-device-was-stopped.txt", "written meanwhile")
	leaderEng.Nudge("labels")
	if err := FolderSyncStart(stateDir, privateRoot, false, rec); err != nil {
		t.Fatalf("FolderSyncStart again: %v", err)
	}
	converge("after a restart")
	if !strings.Contains(dirSnapshot(deviceDir), "while-device-was-stopped.txt=written meanwhile") {
		t.Fatalf("device holds:\n%s", dirSnapshot(deviceDir))
	}

	// A set the leader adds this device to lands under privateRoot.
	otherDir := t.TempDir()
	otherStore, _ := foldersync.NewOSStore(otherDir, foldersync.StoreTraits{})
	writeSettled(t, otherDir, "invited.txt", "for a folder nobody chose a place for")
	if err := leaderEng.Share(ctx, "photos", "leader", foldersync.ModeBoth, otherStore); err != nil {
		t.Fatal(err)
	}
	leaderEng.Nudge("photos")
	time.Sleep(500 * time.Millisecond)
	if err := leaderEng.Invite(ctx, "photos", PeerID(), "device", foldersync.ModeBoth); err != nil {
		t.Fatal(err)
	}
	invited := filepath.Join(privateRoot, "photos", "invited.txt")
	deadline := time.Now().Add(45 * time.Second)
	for {
		if b, err := os.ReadFile(invited); err == nil && string(b) == "for a folder nobody chose a place for" {
			break
		}
		if time.Now().After(deadline) {
			rec.mu.Lock()
			t.Fatalf("the invited folder never filled: reports=%v errors=%v", rec.reports, rec.errors)
		}
		time.Sleep(200 * time.Millisecond)
	}

	if err := FolderSyncUnshare("labels", PeerID()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(dirSnapshot(deviceDir), "from-leader.txt=leader") {
		t.Fatal("unsharing removed files")
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.errors) > 0 {
		t.Logf("errors the device reported along the way (none failed the run): %v", rec.errors)
	}
}

func TestFolderSyncRefusesWhatItCannotDo(t *testing.T) {
	FolderSyncStop()
	if FolderSyncRunning() {
		t.Fatal("running after a stop")
	}
	if err := FolderSyncShare("labels", "x", "", t.TempDir()); err == nil {
		t.Fatal("Share must fail when sync is not started")
	}
	if _, err := FolderSyncSets(); err == nil {
		t.Fatal("Sets must fail when sync is not started")
	}
	if err := FolderSyncStart("", "", false, nil); err == nil {
		t.Fatal("Start needs its two directories")
	}
	FolderSyncRetry("labels", "a") // no-ops, not panics
	FolderSyncNudge("labels")
	if _, err := parseMode("sideways"); err == nil {
		t.Fatal("an unknown mode must be refused")
	}
}
