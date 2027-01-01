package foldersync_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gofsd/libp2p-kv-raft/pkg/foldersync"
	"github.com/gofsd/libp2p-kv-raft/pkg/kvctl"
	"github.com/gofsd/libp2p-kv-raft/pkg/registry"
	"github.com/gofsd/libp2p-kv-raft/pkg/shmclient"
	"github.com/gofsd/libp2p-kv-raft/pkg/shmevent"
)

// nodeKV reads one real node over the same IPC the engine will use.
type nodeKV struct{ peerID string }

func (n nodeKV) Get(ctx context.Context, key string) (string, bool, error) {
	v, err := shmclient.Get(ctx, n.peerID, key)
	if err != nil {
		// A key that does not exist is an answer, not a failure. The store's
		// own sentence for it is what crosses the IPC.
		if strings.Contains(err.Error(), "not found") {
			return "", false, nil
		}
		return "", false, err
	}
	return v, true, nil
}

// The claim step 2 of the shared-folders plan rests on, measured on two real
// nodes: a write made on one node of a cluster is noticed by a Watcher that
// only ever reads the *other* node's local store -- and reading it is cheap
// enough to do once a second for ever.
//
// It spawns two kvnode processes the way pkg/kvctl's own tests do, so it
// costs a `go build` and a raft election; skip it with -short.
func TestAWriteOnOneNodeIsNoticedOnAnother(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns two nodes")
	}
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(file), "..", "..")
	t.Setenv(registry.EnvHome, t.TempDir())
	reg, err := registry.Open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		nodes, _ := reg.List()
		for _, n := range nodes {
			if n.PID != 0 {
				if p, err := os.FindProcess(n.PID); err == nil {
					_ = p.Signal(syscall.SIGTERM)
				}
			}
		}
		time.Sleep(300 * time.Millisecond)
		for _, n := range nodes {
			if n.PID != 0 {
				if p, err := os.FindProcess(n.PID); err == nil {
					_ = p.Kill()
				}
			}
		}
	})
	fast := []string{"-raft-heartbeat-timeout", "300ms", "-raft-election-timeout", "300ms", "-raft-leader-lease-timeout", "250ms"}
	leader, err := kvctl.AddNodeWithArgs(root, fast)
	if err != nil {
		t.Fatalf("leader: %v", err)
	}
	follower, err := kvctl.AddNodeWithArgs(root, fast, leader)
	if err != nil {
		t.Fatalf("follower: %v", err)
	}

	const alias = "labels"
	ctx := context.Background()
	kv := nodeKV{peerID: follower}

	// A set nobody has written to reads as "not there", not as an error.
	if _, found, err := kv.Get(ctx, foldersync.SeqKey(alias)); err != nil || found {
		t.Fatalf("an unwritten set: found=%v err=%v", found, err)
	}

	w := foldersync.NewWatcher(kv)
	w.Watch(alias)
	if changed, err := w.Poll(ctx); err != nil || len(changed) != 1 {
		t.Fatalf("first poll: %v, %v", changed, err)
	}

	// What one read costs, since the design is to make one per set per second.
	const reads = 200
	start := time.Now()
	for i := 0; i < reads; i++ {
		if _, err := w.Poll(ctx); err != nil {
			t.Fatalf("poll %d: %v", i, err)
		}
	}
	perRead := time.Since(start) / reads
	t.Logf("one poll of one set over the IPC: %v", perRead)
	if perRead > 50*time.Millisecond {
		t.Errorf("a poll costs %v; once a second per set is no longer obviously free", perRead)
	}

	// Writes on the leader, each the shape the engine will use: the record
	// and the set's SeqKey in one transaction.
	var worst time.Duration
	for n := uint64(1); n <= 5; n++ {
		entry, err := foldersync.Entry{Path: "a.txt", SHA256: strings.Repeat("a", 64), Size: int64(n), Rev: int64(n),
			By: leader, State: foldersync.EntryCommitted}.Encode()
		if err != nil {
			t.Fatal(err)
		}
		ops := []shmevent.TxnOpSpec{
			{Op: shmevent.TxnOpSet, Key: []byte(foldersync.IndexKey(alias, "a.txt")), Value: entry},
			{Op: shmevent.TxnOpSet, Key: []byte(foldersync.SeqKey(alias)), Value: []byte(foldersync.SeqValue(leader, n))},
		}
		wrote := time.Now()
		if err := shmclient.Txn(ctx, leader, ops); err != nil {
			t.Fatalf("txn %d on the leader: %v", n, err)
		}
		deadline := time.Now().Add(10 * time.Second)
		for {
			changed, err := w.Poll(ctx)
			if err != nil {
				t.Fatalf("poll after write %d: %v", n, err)
			}
			if len(changed) == 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("write %d on the leader was never noticed on the follower", n)
			}
			time.Sleep(5 * time.Millisecond)
		}
		if lag := time.Since(wrote); lag > worst {
			worst = lag
		}
		// And what the watcher woke the engine for is really there to read.
		raw, found, err := kv.Get(ctx, foldersync.IndexKey(alias, "a.txt"))
		if err != nil || !found {
			t.Fatalf("the entry behind write %d: found=%v err=%v", n, found, err)
		}
		got, err := foldersync.DecodeEntry([]byte(raw))
		if err != nil || got.Rev != int64(n) {
			t.Fatalf("the follower woke for write %d but read rev %d (%v): the two keys of one transaction arrived apart", n, got.Rev, err)
		}
	}
	t.Logf("slowest write-on-leader to noticed-on-follower, polling every 5ms: %v", worst)
}
