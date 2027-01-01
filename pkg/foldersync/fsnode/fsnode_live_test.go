package fsnode_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gofsd/libp2p-kv-raft/pkg/foldersync"
	"github.com/gofsd/libp2p-kv-raft/pkg/foldersync/fsnode"
	"github.com/gofsd/libp2p-kv-raft/pkg/kvctl"
	"github.com/gofsd/libp2p-kv-raft/pkg/registry"
)

type peer struct {
	id   string
	dir  string
	node *fsnode.Node
	eng  *foldersync.Engine
}

func snapshot(t *testing.T, dir string) string {
	t.Helper()
	var lines []string
	filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasSuffix(p, foldersync.TempSuffix) {
			return nil
		}
		b, _ := os.ReadFile(p)
		rel, _ := filepath.Rel(dir, p)
		body := string(b)
		if len(body) > 20 {
			body = fmt.Sprintf("%s...(%d bytes)", body[:10], len(body))
		}
		lines = append(lines, filepath.ToSlash(rel)+" = "+body)
		return nil
	})
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// The engine on two real nodes: real raft, real transactions with
// preconditions, real channels through the daemons, real directories. What
// the in-memory cluster in the parent package stands in for, checked once
// against the thing itself.
//
// Both nodes are on this machine, so nothing here says anything about a
// relay, a phone, or a network that drops.
func TestTwoRealNodesSyncAFolder(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns two nodes")
	}
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(file), "..", "..", "..")
	t.Setenv(registry.EnvHome, t.TempDir())
	reg, err := registry.Open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		nodes, _ := reg.List()
		for _, n := range nodes {
			if p, err := os.FindProcess(n.PID); err == nil && n.PID != 0 {
				_ = p.Signal(syscall.SIGTERM)
			}
		}
		time.Sleep(300 * time.Millisecond)
		for _, n := range nodes {
			if p, err := os.FindProcess(n.PID); err == nil && n.PID != 0 {
				_ = p.Kill()
			}
		}
	})
	fast := []string{"-raft-heartbeat-timeout", "300ms", "-raft-election-timeout", "300ms", "-raft-leader-lease-timeout", "250ms"}
	leaderID, err := kvctl.AddNodeWithArgs(root, fast)
	if err != nil {
		t.Fatalf("leader: %v", err)
	}
	followerID, err := kvctl.AddNodeWithArgs(root, fast, leaderID)
	if err != nil {
		t.Fatalf("follower: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var problems []string
	start := func(id string) *peer {
		node, err := fsnode.Open(ctx, id)
		if err != nil {
			t.Fatalf("open %s: %v", id, err)
		}
		eng, err := foldersync.NewEngine(foldersync.Config{Self: id, KV: node, Transport: node,
			State: foldersync.FileState{Dir: t.TempDir()}})
		if err != nil {
			t.Fatal(err)
		}
		note := func(err error) { problems = append(problems, id[len(id)-6:]+": "+err.Error()) }
		go node.ListenAndServe(ctx, eng, note)
		go eng.Run(ctx, foldersync.RunOptions{PollInterval: 100 * time.Millisecond, ScanInterval: 500 * time.Millisecond,
			OnError: note, OnReport: func(r *foldersync.Report) { t.Logf("%s %s %v", id[len(id)-6:], r.Summary(), r.Errors) }})
		return &peer{id: id, dir: t.TempDir(), node: node, eng: eng}
	}
	a, b := start(leaderID), start(followerID)

	write := func(p *peer, name, content string) {
		full := filepath.Join(p.dir, filepath.FromSlash(name))
		os.MkdirAll(filepath.Dir(full), 0o755)
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		p.eng.Nudge("labels")
	}
	converge := func(what string) {
		t.Helper()
		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) {
			if sa, sb := snapshot(t, a.dir), snapshot(t, b.dir); sa == sb {
				// Equal is not yet settled: give a late write one more look.
				time.Sleep(700 * time.Millisecond)
				if snapshot(t, a.dir) == sa && snapshot(t, b.dir) == sa {
					return
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("%s: the folders did not converge\nleader:\n%s\nfollower:\n%s\nproblems: %v",
			what, snapshot(t, a.dir), snapshot(t, b.dir), problems)
	}
	share := func(p *peer) {
		store, err := foldersync.NewOSStore(p.dir, foldersync.StoreTraits{})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.eng.Share(ctx, "labels", "test folder", foldersync.ModeBoth, store); err != nil {
			t.Fatalf("share: %v", err)
		}
		p.eng.Nudge("labels")
	}

	// A first meeting of two folders that each hold something.
	write(a, "from-leader.txt", "leader")
	write(b, "from-follower.txt", "follower")
	big := strings.Repeat("0123456789abcdef", 64*1024) // 1 MiB: sixteen chunks through the daemons
	write(a, "dir/big.bin", big)
	share(a)
	share(b)
	began := time.Now()
	converge("first meeting")
	t.Logf("first meeting, including a 1 MiB file: %v", time.Since(began))
	if got, _ := os.ReadFile(filepath.Join(b.dir, "dir", "big.bin")); string(got) != big {
		t.Fatalf("the 1 MiB file arrived as %d bytes", len(got))
	}
	if !strings.Contains(snapshot(t, a.dir), "from-follower.txt = follower") {
		t.Fatalf("the follower's own file did not reach the leader:\n%s", snapshot(t, a.dir))
	}

	// An edit on the follower -- a write forwarded to the leader by raft.
	began = time.Now()
	write(b, "from-leader.txt", "rewritten on the follower, and longer")
	converge("edit on the follower")
	t.Logf("an edit on the follower reached the leader's folder in under %v", time.Since(began))

	// A delete.
	os.Remove(filepath.Join(a.dir, "from-follower.txt"))
	a.eng.Nudge("labels")
	converge("delete on the leader")
	if strings.Contains(snapshot(t, b.dir), "from-follower.txt") {
		t.Fatal("the delete did not reach the follower")
	}

	// What one look at the set costs on a real node, since a pass makes one.
	for i := 0; i < 40; i++ {
		write(a, fmt.Sprintf("many/file-%02d.txt", i), fmt.Sprintf("file %d", i))
	}
	converge("forty small files")
	began = time.Now()
	index, err := a.node.Scan(ctx, foldersync.IndexPrefix("labels"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("scanning an index of %d entries over the IPC: %v (%v per entry)", len(index), time.Since(began), time.Since(began)/time.Duration(len(index)))

	if len(problems) > 0 {
		t.Logf("problems reported along the way (none failed the run): %v", problems)
	}
}
