package foldersync

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// An in-memory cluster: one shared store with real compare-and-swap
// semantics, and channels that are Go channels. The engines under test are
// real, and so are their folders -- each is a directory on disk.

type memKV struct {
	mu sync.Mutex
	m  map[string]string
}

func (k *memKV) Get(_ context.Context, key string) (string, bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	v, ok := k.m[key]
	return v, ok, nil
}

func (k *memKV) Scan(_ context.Context, prefix string) (map[string]string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := map[string]string{}
	for key, v := range k.m {
		if strings.HasPrefix(key, prefix) {
			out[key] = v
		}
	}
	return out, nil
}

func (k *memKV) Txn(_ context.Context, ops []Op) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, op := range ops {
		cur, ok := k.m[op.Key]
		if op.Kind == OpIfEquals && (!ok || cur != op.Value) {
			return false, nil
		}
		if op.Kind == OpIfAbsent && ok {
			return false, nil
		}
	}
	for _, op := range ops {
		switch op.Kind {
		case OpSet:
			k.m[op.Key] = op.Value
		case OpDelete:
			delete(k.m, op.Key)
		}
	}
	return true, nil
}

type msg struct {
	control bool
	chunk   []byte
}

type memConn struct {
	in, out chan msg
	closed  chan struct{}
	once    *sync.Once
	net     *memNet
	server  bool
}

func (c *memConn) Send(ctx context.Context, control bool, chunk []byte) error {
	if c.server && !control {
		c.net.mu.Lock()
		c.net.dataChunks++
		cut := c.net.cutAfter > 0 && c.net.dataChunks >= c.net.cutAfter
		if cut {
			c.net.cutAfter = 0
		}
		c.net.mu.Unlock()
		if cut {
			c.Close()
			return errors.New("channel cut")
		}
	}
	select {
	case c.out <- msg{control, chunk}:
		return nil
	case <-c.closed:
		return errors.New("channel closed")
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *memConn) Recv(ctx context.Context) (bool, []byte, error) {
	select {
	case m := <-c.in:
		return m.control, m.chunk, nil
	case <-c.closed:
		select { // drain what was sent before the close
		case m := <-c.in:
			return m.control, m.chunk, nil
		default:
		}
		return false, nil, io.EOF
	case <-ctx.Done():
		return false, nil, ctx.Err()
	}
}

func (c *memConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

type memNet struct {
	mu         sync.Mutex
	engines    map[string]*Engine
	down       map[string]bool
	dials      int
	dataChunks int64
	cutAfter   int64 // cut the channel once this many data chunks have been served; one shot
	wg         sync.WaitGroup
}

type memTransport struct {
	net  *memNet
	self string
}

func (t memTransport) Dial(ctx context.Context, peer string) (Conn, error) {
	t.net.mu.Lock()
	target, ok := t.net.engines[peer]
	down := t.net.down[peer] || t.net.down[t.self]
	t.net.dials++
	t.net.mu.Unlock()
	if !ok || down {
		return nil, fmt.Errorf("%s is unreachable", peer)
	}
	a, b := make(chan msg, 4), make(chan msg, 4)
	closed, once := make(chan struct{}), &sync.Once{}
	client := &memConn{in: a, out: b, closed: closed, once: once, net: t.net}
	server := &memConn{in: b, out: a, closed: closed, once: once, net: t.net, server: true}
	t.net.wg.Add(1)
	go func() {
		defer t.net.wg.Done()
		_ = target.Serve(context.Background(), server, t.self)
	}()
	return client, nil
}

type cluster struct {
	t     *testing.T
	kv    *memKV
	net   *memNet
	clock time.Time
	nodes map[string]*node
}

type node struct {
	c     *cluster
	id    string
	dir   string
	store *OSStore
	eng   *Engine
	free  int64
	last  *Report
}

const (
	alias   = "labels"
	bigFree = int64(1) << 40
	volume  = int64(1) << 41
)

func newCluster(t *testing.T) *cluster {
	return &cluster{t: t, kv: &memKV{m: map[string]string{}},
		net:   &memNet{engines: map[string]*Engine{}, down: map[string]bool{}},
		clock: time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC), nodes: map[string]*node{}}
}

func (c *cluster) now() time.Time {
	c.clock = c.clock.Add(time.Second)
	return c.clock
}

// add makes a node with an empty folder. It shares nothing until told to.
func (c *cluster) add(id string) *node {
	c.t.Helper()
	dir := c.t.TempDir()
	store, err := NewOSStore(dir, StoreTraits{})
	if err != nil {
		c.t.Fatal(err)
	}
	n := &node{c: c, id: id, dir: dir, store: store, free: bigFree}
	store.FreeFunc = func() (int64, int64) { return n.free, volume }
	eng, err := NewEngine(Config{Self: id, KV: c.kv, Transport: memTransport{net: c.net, self: id},
		State: NewMemoryState(), Now: c.now})
	if err != nil {
		c.t.Fatal(err)
	}
	n.eng = eng
	c.net.mu.Lock()
	c.net.engines[id] = eng
	c.net.mu.Unlock()
	c.nodes[id] = n
	return n
}

func (n *node) share(mode Mode) {
	n.c.t.Helper()
	if err := n.eng.Share(context.Background(), alias, "folder of "+n.id, mode, n.store); err != nil {
		n.c.t.Fatalf("%s share: %v", n.id, err)
	}
}

func (n *node) pass() *Report {
	n.c.t.Helper()
	rep, err := n.eng.Pass(context.Background(), alias)
	if err != nil {
		n.c.t.Fatalf("%s pass: %v", n.id, err)
	}
	n.last = rep
	return rep
}

// write puts a file in the node's folder with a modification time of its
// own, so two writes of the same size are never mistaken for one.
func (n *node) write(path, content string) {
	n.c.t.Helper()
	full := filepath.Join(n.dir, filepath.FromSlash(path))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		n.c.t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		n.c.t.Fatal(err)
	}
	at := n.c.now()
	if err := os.Chtimes(full, at, at); err != nil {
		n.c.t.Fatal(err)
	}
}

func (n *node) remove(path string) {
	n.c.t.Helper()
	if err := os.Remove(filepath.Join(n.dir, filepath.FromSlash(path))); err != nil {
		n.c.t.Fatal(err)
	}
}

// files is the folder as a person sees it: every file and its content, temp
// files left out.
func (n *node) files() map[string]string {
	n.c.t.Helper()
	out := map[string]string{}
	infos, err := n.store.List(context.Background())
	if err != nil {
		n.c.t.Fatal(err)
	}
	for _, fi := range infos {
		b, err := os.ReadFile(filepath.Join(n.dir, filepath.FromSlash(fi.Path)))
		if err != nil {
			n.c.t.Fatal(err)
		}
		out[fi.Path] = string(b)
	}
	return out
}

func show(files map[string]string) string {
	keys := make([]string, 0, len(files))
	for k := range files {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		v := files[k]
		if len(v) > 24 {
			v = fmt.Sprintf("%s...(%d bytes)", v[:12], len(v))
		}
		fmt.Fprintf(&b, "  %s = %q\n", k, v)
	}
	return b.String()
}

// settle runs passes on the given nodes, round after round, until a whole
// round changes nothing anywhere. It fails if that does not happen: a set
// that never comes to rest is a bug even if every folder looks right.
func (c *cluster) settle(nodes ...*node) {
	c.t.Helper()
	for round := 0; round < 40; round++ {
		changed := false
		for _, n := range nodes {
			if n.pass().Changed {
				changed = true
			}
		}
		if !changed {
			c.net.wg.Wait()
			return
		}
	}
	for _, n := range nodes {
		c.t.Logf("%s: %+v", n.id, n.last)
	}
	c.t.Fatal("the set did not come to rest in 40 rounds")
}

func (c *cluster) same(nodes ...*node) {
	c.t.Helper()
	want := nodes[0].files()
	for _, n := range nodes[1:] {
		got := n.files()
		if show(got) != show(want) {
			c.t.Fatalf("%s and %s differ:\n%s:\n%s%s:\n%s", nodes[0].id, n.id, nodes[0].id, show(want), n.id, show(got))
		}
	}
}

func (c *cluster) entry(path string) *Entry {
	c.t.Helper()
	raw, ok := c.kv.m[IndexKey(alias, path)]
	if !ok {
		return nil
	}
	en, err := DecodeEntry([]byte(raw))
	if err != nil {
		c.t.Fatal(err)
	}
	return &en
}

func (c *cluster) hasKeys(prefix string) []string {
	var out []string
	for k := range c.kv.m {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// pair is two nodes that have already joined an empty set.
func pair(t *testing.T) (*cluster, *node, *node) {
	c := newCluster(t)
	a, b := c.add("peer-a"), c.add("peer-b")
	a.share(ModeBoth)
	c.settle(a)
	b.share(ModeBoth)
	c.settle(a, b)
	if a.last.State != "active" || b.last.State != "active" {
		t.Fatalf("join did not complete: a=%s b=%s", a.last.State, b.last.State)
	}
	return c, a, b
}
