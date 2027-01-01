package foldersync

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"
)

type fakeKV struct {
	mu     sync.Mutex
	values map[string]string
	broken map[string]bool
	reads  int
}

func (f *fakeKV) Get(_ context.Context, key string) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	if f.broken[key] {
		return "", false, errors.New("node unreachable")
	}
	v, ok := f.values[key]
	return v, ok, nil
}

func (f *fakeKV) set(key, value string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.values[key] = value
}

func TestWatcherReportsEachChangeOnce(t *testing.T) {
	kv := &fakeKV{values: map[string]string{}, broken: map[string]bool{}}
	w := NewWatcher(kv)
	ctx := context.Background()

	if got, err := w.Poll(ctx); err != nil || len(got) != 0 {
		t.Fatalf("watching nothing reports nothing: %v, %v", got, err)
	}
	w.Watch("labels")
	w.Watch("photos")
	w.Watch("labels") // twice is once

	// The first read of a set always reports it, written or not.
	got, _ := w.Poll(ctx)
	if !reflect.DeepEqual(got, []string{"labels", "photos"}) {
		t.Fatalf("first poll: %v", got)
	}
	if got, _ := w.Poll(ctx); len(got) != 0 {
		t.Fatalf("nothing changed, yet: %v", got)
	}

	kv.set(SeqKey("photos"), SeqValue("peerA", 1))
	if got, _ := w.Poll(ctx); !reflect.DeepEqual(got, []string{"photos"}) {
		t.Fatalf("one set changed: %v", got)
	}
	if got, _ := w.Poll(ctx); len(got) != 0 {
		t.Fatalf("a change is reported once: %v", got)
	}

	// Two writers, same counter: still a change, because the value differs.
	kv.set(SeqKey("photos"), SeqValue("peerB", 1))
	if got, _ := w.Poll(ctx); !reflect.DeepEqual(got, []string{"photos"}) {
		t.Fatalf("another writer's value is a change: %v", got)
	}

	w.Unwatch("photos")
	kv.set(SeqKey("photos"), SeqValue("peerB", 2))
	if got, _ := w.Poll(ctx); len(got) != 0 {
		t.Fatalf("an unwatched set is silent: %v", got)
	}
	// Watching again starts over, so nothing written meanwhile is missed.
	w.Watch("photos")
	if got, _ := w.Poll(ctx); !reflect.DeepEqual(got, []string{"photos"}) {
		t.Fatalf("a set watched again is reported: %v", got)
	}
}

// A node that cannot be read for a while must not lose what happened while
// it could not: the change is reported at the first read that succeeds.
func TestWatcherKeepsWhatItCouldNotRead(t *testing.T) {
	kv := &fakeKV{values: map[string]string{}, broken: map[string]bool{}}
	w := NewWatcher(kv)
	ctx := context.Background()
	w.Watch("labels")
	w.Watch("photos")
	w.Poll(ctx)

	kv.broken[SeqKey("labels")] = true
	kv.set(SeqKey("labels"), SeqValue("peerA", 1))
	kv.set(SeqKey("photos"), SeqValue("peerA", 1))
	got, err := w.Poll(ctx)
	if err == nil || !reflect.DeepEqual(got, []string{"photos"}) {
		t.Fatalf("the readable set is still reported, and the error returned: %v, %v", got, err)
	}
	kv.broken[SeqKey("labels")] = false
	got, err = w.Poll(ctx)
	if err != nil || !reflect.DeepEqual(got, []string{"labels"}) {
		t.Fatalf("the missed change must surface now: %v, %v", got, err)
	}
}

func TestWatcherRunStopsWithItsContext(t *testing.T) {
	kv := &fakeKV{values: map[string]string{}, broken: map[string]bool{}}
	w := NewWatcher(kv)
	w.Watch("labels")
	ctx, cancel := context.WithCancel(context.Background())
	seen := make(chan string, 16)
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Run(ctx, 5*time.Millisecond, func(alias string) { seen <- alias }, nil)
	}()
	expect := func(what string) {
		t.Helper()
		select {
		case a := <-seen:
			if a != "labels" {
				t.Fatalf("%s: reported %q", what, a)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s: nothing reported", what)
		}
	}
	expect("first read")
	kv.set(SeqKey("labels"), SeqValue("peerA", 1))
	expect("a write")
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop")
	}
	select {
	case a := <-seen:
		t.Fatalf("reported %q after it stopped", a)
	default:
	}
}

func TestSeqValueDiffersPerWriterAndPerWrite(t *testing.T) {
	if SeqValue("a", 1) == SeqValue("a", 2) || SeqValue("a", 1) == SeqValue("b", 1) {
		t.Error("two writes must never leave the same value")
	}
	// A peer id ending in digits must not collide with another's counter.
	if SeqValue("peer1", 1) == SeqValue("peer", 11) {
		t.Error("the separator must keep id and counter apart")
	}
}
