package foldersync

import (
	"context"
	"sort"
	"strconv"
	"sync"
	"time"
)

// Noticing that a set changed.
//
// The plan's first choice was a prefix watch inside the library: a hook in
// the state machine's apply path, delivered to the client. Step 2 looked at
// what that takes here and did not build it. A client talks to its node over
// the shared-memory IPC, so a watch is a new pair of events in the capnp
// schema, a queue in the daemon, a hook in every write path of pkg/kvfsm
// (there are seven kinds of op, and a snapshot restore), a session method, a
// kvctl call and a kvmobile export -- six layers for one signal.
//
// And the signal is cheap to get without any of it: **a Get is a local
// read.** pkg/daemon's handleGet goes straight to this node's own store; it
// does not ask the leader and does not touch the network. So every write
// this package makes to the replicated store also sets one small key for its
// set, SeqKey, in the same transaction, and each node reads that one key
// about once a second. What a watch would have bought over that is under a
// second of latency, which is less than the two seconds the engine already
// waits for a file to go quiet.
//
// A real watch stays the better design if the number of sets per node grows
// large, and nothing here stands in its way: Watcher is the only thing that
// would change.

// DefaultPollInterval is how often a node reads each of its sets' SeqKey.
const DefaultPollInterval = time.Second

// SeqKey is the one key per set that changes whenever anything about the set
// changes in the replicated store.
func SeqKey(alias string) string { return KeyPrefix + "seq/" + alias }

// InviteKey is the one key per node that changes whenever another member
// adds that node to a set. A node cannot watch the marker of a set it does
// not yet know it is in, so this is how it finds out within a poll and not
// at the next slow scan.
func InviteKey(peerID string) string { return KeyPrefix + "invite/" + peerID }

// SeqValue is what a writer puts under SeqKey: its own peer id and a counter
// of its own. It is not a sequence number of the set -- two writers never
// need to agree on it, so it can be set blindly in any transaction. All that
// matters is that it differs from whatever was there.
func SeqValue(peerID string, counter uint64) string {
	return peerID + "#" + strconv.FormatUint(counter, 10)
}

// Getter is the read a Watcher needs. found is false for a key that does not
// exist, which is an answer and not an error; err is for a node that could
// not be asked.
type Getter interface {
	Get(ctx context.Context, key string) (value string, found bool, err error)
}

// Watcher reports which of this node's sets have changed.
type Watcher struct {
	kv Getter

	mu   sync.Mutex
	last map[string]*string // alias -> last value seen; a nil pointer means "never read"
}

// NewWatcher returns a Watcher that reads through kv.
func NewWatcher(kv Getter) *Watcher {
	return &Watcher{kv: kv, last: map[string]*string{}}
}

// Watch starts reporting alias. Its first read always reports a change, even
// for a set nobody has written to yet: a node that has just started, or has
// just joined a set, has to reconcile once whatever the key says.
func (w *Watcher) Watch(alias string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, watching := w.last[alias]; !watching {
		w.last[alias] = nil
	}
}

// Unwatch stops reporting alias.
func (w *Watcher) Unwatch(alias string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.last, alias)
}

// Poll reads every watched set's SeqKey once and returns, in order, the sets
// that changed since the last Poll. A set whose key could not be read is not
// reported and is not forgotten: it is read again next time, and whatever it
// missed is reported then. The first error met is returned alongside the
// sets that were read.
func (w *Watcher) Poll(ctx context.Context) (changed []string, err error) {
	w.mu.Lock()
	aliases := make([]string, 0, len(w.last))
	for a := range w.last {
		aliases = append(aliases, a)
	}
	w.mu.Unlock()
	sort.Strings(aliases)

	for _, alias := range aliases {
		value, found, getErr := w.kv.Get(ctx, SeqKey(alias))
		if getErr != nil {
			if err == nil {
				err = getErr
			}
			continue
		}
		if !found {
			value = ""
		}
		w.mu.Lock()
		prev, watching := w.last[alias]
		if watching && (prev == nil || *prev != value) {
			v := value
			w.last[alias] = &v
			changed = append(changed, alias)
		}
		w.mu.Unlock()
	}
	return changed, err
}

// Run polls every interval until ctx is done, calling onChange for each set
// that changed and onError (if not nil) for each Poll that could not read
// every key. onChange is called from Run's goroutine, one set at a time; a
// slow reconcile delays the next poll and loses nothing, because a change
// that arrives meanwhile is still a difference at the next read.
func (w *Watcher) Run(ctx context.Context, interval time.Duration, onChange func(alias string), onError func(error)) {
	if interval <= 0 {
		interval = DefaultPollInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		changed, err := w.Poll(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil && onError != nil {
			onError(err)
		}
		for _, alias := range changed {
			onChange(alias)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
