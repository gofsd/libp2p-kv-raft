package foldersync

import (
	"context"
	"strings"
	"sync"
	"time"
)

// RunOptions says when Run looks.
type RunOptions struct {
	// PollInterval is how often each set's change marker is read.
	// Zero means DefaultPollInterval.
	PollInterval time.Duration
	// ScanInterval is how often every folder is looked at whether or not
	// anything said it changed: the net under the change marker, and under a
	// folder watch that missed something. Zero means ten minutes.
	ScanInterval time.Duration
	// OnReport, if set, is given the report of every pass that did or found
	// something worth showing.
	OnReport func(*Report)
	// OnError, if set, is given errors that are not about one file.
	OnError func(error)
}

type nudgeSet struct {
	mu   sync.Mutex
	set  map[string]bool
	wake chan struct{}
}

func newNudgeSet() *nudgeSet {
	return &nudgeSet{set: map[string]bool{}, wake: make(chan struct{}, 1)}
}

// Nudge asks Run to look at alias now. It is what a folder watch calls when
// a file changes, and what a command calls after Share or Retry, so that
// nothing waits out an interval.
func (e *Engine) Nudge(alias string) {
	n := e.nudge
	n.mu.Lock()
	n.set[alias] = true
	n.mu.Unlock()
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

// discover finds the sets this node has a folder in according to the
// replicated store -- including one another member added it to, which it has
// no folder for yet and would otherwise never look at.
func (e *Engine) discover(ctx context.Context) ([]string, error) {
	all, err := e.cfg.KV.Scan(ctx, KeyPrefix+"folder/")
	if err != nil {
		return nil, err
	}
	var out []string
	for key := range all {
		if pk, ok := ParseKey(key); ok && pk.Kind == "folder" && pk.PeerID == e.cfg.Self {
			out = append(out, pk.Alias)
		}
	}
	return out, nil
}

// Run looks at this node's sets until ctx is done: at once when a set's
// change marker moves or Nudge is called, and all of them every
// ScanInterval. It is the only thing in the package that decides *when*;
// everything it does, it does by calling Pass.
func (e *Engine) Run(ctx context.Context, opts RunOptions) {
	if opts.PollInterval <= 0 {
		opts.PollInterval = DefaultPollInterval
	}
	if opts.ScanInterval <= 0 {
		opts.ScanInterval = 10 * time.Minute
	}
	fail := func(err error) {
		if err != nil && opts.OnError != nil && ctx.Err() == nil {
			opts.OnError(err)
		}
	}
	w := NewWatcher(e.cfg.KV)
	n := e.nudge
	ticker := time.NewTicker(opts.PollInterval)
	defer ticker.Stop()
	var lastScan time.Time
	lastInvite, inviteRead := "", false

	for {
		due := map[string]bool{}
		// Has another member added this node to a set since the last look?
		invite, _, err := e.cfg.KV.Get(ctx, InviteKey(e.cfg.Self))
		fail(err)
		invited := err == nil && inviteRead && invite != lastInvite
		if err == nil {
			lastInvite, inviteRead = invite, true
		}
		if invited || time.Since(lastScan) >= opts.ScanInterval {
			lastScan = time.Now()
			found, err := e.discover(ctx)
			fail(err)
			for _, a := range append(found, e.Aliases()...) {
				w.Watch(a)
				due[a] = true
			}
		}
		for _, a := range e.Aliases() {
			w.Watch(a)
		}
		changed, err := w.Poll(ctx)
		fail(err)
		for _, a := range changed {
			due[a] = true
		}
		n.mu.Lock()
		for a := range n.set {
			due[a] = true
			w.Watch(a)
		}
		n.set = map[string]bool{}
		n.mu.Unlock()

		for a := range due {
			if ctx.Err() != nil {
				return
			}
			rep, err := e.Pass(ctx, a)
			if err != nil {
				fail(err)
				continue
			}
			if rep.State == "absent" && e.folder(a) == nil {
				w.Unwatch(a)
			}
			if len(rep.Busy) > 0 {
				// A file was still being written and was left alone. Nothing
				// else will say when it has gone quiet -- its last write has
				// already been reported -- so look again once it must have.
				alias := a
				time.AfterFunc(e.cfg.Quiet+100*time.Millisecond, func() { e.Nudge(alias) })
			}
			if opts.OnReport != nil && rep.worthShowing() {
				opts.OnReport(rep)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-n.wake:
		}
	}
}

// worthShowing is false for the pass that found a settled set, which is
// nearly every pass.
func (r *Report) worthShowing() bool {
	return r.Changed || len(r.Errors) > 0 || len(r.Waiting) > 0 || len(r.Rejected) > 0 ||
		len(r.Skipped) > 0 || len(r.LocalOnly) > 0 || r.JoinError != ""
}

// Summary is one line a person can read.
func (r *Report) Summary() string {
	var parts []string
	add := func(n int, what string) {
		if n > 0 {
			parts = append(parts, what)
		}
	}
	add(len(r.Published), plural(len(r.Published), "published"))
	add(len(r.Fetched), plural(len(r.Fetched), "fetched"))
	add(len(r.Copied), plural(len(r.Copied), "copied locally"))
	add(len(r.Renamed), plural(len(r.Renamed), "renamed"))
	add(len(r.Deleted), plural(len(r.Deleted), "deleted"))
	add(len(r.Conflicts), plural(len(r.Conflicts), "kept as a conflict copy"))
	add(len(r.Waiting), plural(len(r.Waiting), "waiting for an answer"))
	add(len(r.Rejected), plural(len(r.Rejected), "not shared for lack of room"))
	add(len(r.Skipped), plural(len(r.Skipped), "skipped"))
	add(len(r.Errors), plural(len(r.Errors), "failed"))
	if r.JoinError != "" {
		parts = append(parts, "join refused: "+r.JoinError)
	}
	if len(parts) == 0 {
		return r.Alias + ": " + r.State + ", in sync"
	}
	return r.Alias + ": " + r.State + ", " + strings.Join(parts, ", ")
}

func plural(n int, what string) string {
	return itoa(n) + " " + what
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}
