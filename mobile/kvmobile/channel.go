package kvmobile

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/gofsd/libp2p-kv-raft/pkg/shmclient"
	"github.com/gofsd/libp2p-kv-raft/pkg/shmevent"
)

// ChannelCallback is a gomobile-bindable interface Kotlin implements to
// receive a channel's incoming data -- OpenChannel/ListenChannel's
// reverse-binding counterpart to ExecuteCallback/CommandDispatchHandler
// (see kvmobile.go). See pkg/shmevent.EventChannelOpen's doc comment for
// the underlying wire design: a persistent, unreplicated, bidirectional,
// multipurpose stream to another peer, the mobile port of desktop's `mage
// openchannel`/`listenchannel`.
type ChannelCallback interface {
	// OnData delivers one received chunk, tagged with purpose
	// (shmevent.ChannelPurposeName -- "data"/"control"/"video", or a
	// plain decimal number for a custom purpose), as raw bytes -- unlike
	// ExecuteCallback's raw UTF-8 string (fine for Execute's typical text
	// payloads), an earlier version of this interface base64-encoded
	// chunk instead, on the mistaken assumption that gomobile's bindings
	// are string-only; gobind actually binds a Go []byte parameter
	// directly to a Kotlin ByteArray, so there was never a need to
	// inflate every chunk ~33% and pay an extra encode/decode pass for
	// it -- a real desktop<->android bulk-transfer benchmark confirmed
	// that round trip was a substantial share of this path's own
	// throughput ceiling. Called on the channel's own pump goroutine,
	// never the caller's -- see ExecuteCallback.OnNotification's
	// identical threading note.
	OnData(purpose string, chunk []byte)
	// OnClosed is called exactly once, when the channel itself ends
	// (either side closed it, or an error occurred) -- reason is empty
	// for a clean close. Never called just because StopChannel stopped
	// this device's own local delivery loop; that's a local-only action,
	// not necessarily the channel actually ending (see StopChannel's doc
	// comment).
	OnClosed(reason string)
}

// channelPollInterval/channelPollCallTimeout mirror
// watchExecutePollInterval/watchExecutePollCallTimeout's own reasoning in
// kvmobile.go (PollChannel is a local, non-blocking, in-memory check,
// not a store read).
const (
	channelPollInterval    = 200 * time.Millisecond
	channelPollCallTimeout = 2 * time.Second
)

// channelWatch is one active channel's pump loop stop handle -- mirrors
// dispatch.go's commandDispatch shape.
type channelWatch struct {
	cancel context.CancelFunc
	done   chan struct{}
}

var (
	channelMu      sync.Mutex
	channelWatches = map[string]channelWatch{}
	// listenedRemote holds, for a channel ListenChannel accepted and whose
	// first chunk has not arrived yet, the peer on the other end. It has a
	// lock of its own on purpose: the pump reads and clears it, and
	// stopChannelWatchLocked waits for the pump while holding channelMu --
	// sharing that lock deadlocks every StopChannel.
	listenedMu     sync.Mutex
	listenedRemote = map[string]string{}
)

// OpenChannel opens a raw, persistent, bidirectional byte pipe from this
// device to peerID (see shmevent.EventChannelOpen's doc comment) and
// starts a background pump loop delivering incoming data to cb.OnData/
// cb.OnClosed until StopChannel(channelID) is called or the channel ends
// on its own. Returns the freshly minted channelID every subsequent
// SendChannelData/CloseChannel/StopChannel call needs.
func OpenChannel(peerID string, cb ChannelCallback) (channelID string, err error) {
	if cb == nil {
		return "", fmt.Errorf("kvmobile: OpenChannel: cb must not be nil")
	}
	sess, err := currentSession()
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	channelID, err = sess.OpenChannel(ctx, peerID)
	if err != nil {
		return "", fmt.Errorf("kvmobile: open channel: %w", err)
	}
	startChannelWatch(channelID, cb)
	return channelID, nil
}

var (
	listenMu     sync.Mutex
	listenCancel context.CancelFunc
)

// ListenChannel blocks until another peer opens an incoming channel to
// this device, then starts the same background pump loop OpenChannel
// does -- the callee-side counterpart. Blocks internally polling; call
// StopListenChannel (e.g. from a Kotlin lifecycle callback like
// onPause) to cancel a still-pending call. Only one ListenChannel call
// may usefully be pending at a time -- a second call replaces the
// first's cancellation handle, mirroring WatchExecute's own "replace,
// don't stack" shape (see stopWatchExecuteLocked).
// channelAcceptResult is ListenChannel's JSON return shape -- gomobile
// bindings only support one non-error return value (see PollExecute's
// identical pollExecuteResult envelope in kvmobile.go), so channelID and
// remotePeerID can't be two separate Go return values the way
// pkg/shmclient.Session.ListenChannel's own signature has them.
type channelAcceptResult struct {
	ChannelID    string `json:"channel_id"`
	RemotePeerID string `json:"remote_peer_id"`
}

func ListenChannel(cb ChannelCallback) (string, error) {
	if cb == nil {
		return "", fmt.Errorf("kvmobile: ListenChannel: cb must not be nil")
	}

	ctx, cancel := context.WithCancel(context.Background())
	listenMu.Lock()
	listenCancel = cancel
	listenMu.Unlock()
	defer func() {
		listenMu.Lock()
		if listenCancel != nil {
			listenCancel()
			listenCancel = nil
		}
		listenMu.Unlock()
	}()

	for {
		if ctx.Err() != nil {
			return "", fmt.Errorf("kvmobile: ListenChannel: cancelled")
		}

		sess, sessErr := currentSession()
		if sessErr != nil {
			if sleepOrCancelled(ctx, channelPollInterval) {
				return "", fmt.Errorf("kvmobile: ListenChannel: cancelled")
			}
			continue
		}

		pollCtx, pollCancel := context.WithTimeout(ctx, channelPollCallTimeout)
		id, remote, ok, listenErr := sess.ListenChannel(pollCtx)
		pollCancel()
		if listenErr != nil || !ok {
			if sleepOrCancelled(ctx, channelPollInterval) {
				return "", fmt.Errorf("kvmobile: ListenChannel: cancelled")
			}
			continue
		}

		// Remembered for folder sync, which may take this channel over at
		// its first chunk (see interceptFirstChunk in foldersync.go) and
		// then needs to know who is on the other end.
		listenedMu.Lock()
		listenedRemote[id] = remote
		listenedMu.Unlock()
		startChannelWatch(id, cb)
		out, err := json.Marshal(channelAcceptResult{ChannelID: id, RemotePeerID: remote})
		if err != nil {
			return "", fmt.Errorf("kvmobile: encode listen channel result: %w", err)
		}
		return string(out), nil
	}
}

// StopListenChannel cancels a currently-blocked ListenChannel call, if
// any. Safe to call when nothing is pending (a no-op); does not affect
// already-open channels or their running pump loops.
func StopListenChannel() {
	listenMu.Lock()
	defer listenMu.Unlock()
	if listenCancel != nil {
		listenCancel()
	}
}

// SendChannelData writes one chunk of raw bytes (the inverse of
// ChannelCallback.OnData) to channelID, tagged with purpose
// (shmevent.ChannelPurposeFromName -- "" for the default data purpose,
// "control"/"video"/a numeric string for anything else) -- see
// shmevent.EventChannelSend's doc comment.
func SendChannelData(channelID, purposeName string, chunk []byte) error {
	purpose, ok := shmevent.ChannelPurposeFromName(purposeName)
	if !ok {
		return fmt.Errorf("kvmobile: send channel data: unknown purpose %q", purposeName)
	}
	sess, err := currentSession()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	if err := sess.SendChannel(ctx, channelID, purpose, chunk); err != nil {
		return fmt.Errorf("kvmobile: send channel data: %w", err)
	}
	return nil
}

// CloseChannel ends channelID outright -- see shmevent.EventChannelClose's
// doc comment -- and also stops this device's own local pump loop for it
// (see StopChannel), since there's nothing left for it to watch.
func CloseChannel(channelID string) error {
	sess, err := currentSession()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	closeErr := sess.CloseChannel(ctx, channelID)
	StopChannel(channelID)
	if closeErr != nil {
		return fmt.Errorf("kvmobile: close channel: %w", closeErr)
	}
	return nil
}

// CloseChannelWrite half-closes channelID's outgoing direction only --
// "I have nothing more to send," not "end the channel outright" (that's
// CloseChannel, which is deliberately abrupt -- see its own doc comment).
// Unlike CloseChannel, this leaves the channel registered and this
// device's own delivery loop running, so a reply the remote peer still
// has in flight is never cut short -- see
// shmevent.EventChannelCloseWrite's doc comment for the full half-close
// design (mirrors desktop's pkg/kvctl.pumpChannelSend, which calls this
// same shmclient method once its own stdin reaches EOF). Notably, this
// call doesn't return until every chunk already handed to
// SendChannelData has actually reached the wire (see
// shmevent.EventChannelDataReady's doc comment on that drain guarantee),
// so a caller that just finished a bulk SendChannelData loop can call
// this immediately afterward -- with no artificial delay -- and still be
// sure nothing trailing was lost, unlike an immediate CloseChannel.
func CloseChannelWrite(channelID string) error {
	sess, err := currentSession()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	if err := sess.CloseChannelWrite(ctx, channelID); err != nil {
		return fmt.Errorf("kvmobile: close channel write: %w", err)
	}
	return nil
}

// StopChannel stops channelID's background pump loop, if any, and waits
// for it to actually exit before returning -- a local-only action: it
// does NOT itself close the channel server-side (see CloseChannel for
// that), the same "stop watching, don't necessarily end the thing being
// watched" scope StopWatchExecute/StopCommandDispatcher already have.
// Safe to call when nothing is running for it (a no-op).
func StopChannel(channelID string) {
	channelMu.Lock()
	defer channelMu.Unlock()
	stopChannelWatchLocked(channelID)
}

// startChannelWatch registers and starts channelID's background pump
// loop -- shared by OpenChannel/ListenChannel once a channelID is in
// hand. Replaces any previous watch already running for the same
// channelID first (shouldn't normally happen, a channelID is freshly
// minted per call, but mirrors RunCommandDispatcher's own defensive
// "replace, don't stack" precedent).
func startChannelWatch(channelID string, cb ChannelCallback) {
	channelMu.Lock()
	defer channelMu.Unlock()
	stopChannelWatchLocked(channelID)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	channelWatches[channelID] = channelWatch{cancel: cancel, done: done}
	go runChannelWatch(ctx, done, channelID, cb)
}

// stopChannelWatchLocked requires channelMu already held.
func stopChannelWatchLocked(channelID string) {
	w, ok := channelWatches[channelID]
	if !ok {
		return
	}
	w.cancel()
	<-w.done
	delete(channelWatches, channelID)
}

// runChannelWatch is startChannelWatch's background loop body: polls
// PollChannel and invokes cb.OnData for each received chunk, until the
// channel reports closed (calls cb.OnClosed once
// and returns) or ctx is cancelled (StopChannel, or a replacing
// startChannelWatch call -- returns without calling OnClosed, since the
// channel itself hasn't necessarily ended, just this device's local
// delivery of it). Recovers a panicking callback the same way
// dispatch.go's runCommandHandlerSafely does, so one misbehaving Kotlin
// implementation can't take down this loop -- a deliberate improvement
// over WatchExecute's own callback loop in kvmobile.go, which has no
// such recovery.
func runChannelWatch(ctx context.Context, done chan struct{}, channelID string, cb ChannelCallback) {
	defer close(done)

	listenedMu.Lock()
	remote, listened := listenedRemote[channelID]
	delete(listenedRemote, channelID)
	listenedMu.Unlock()
	first := listened

	for {
		if ctx.Err() != nil {
			return
		}

		sess, err := currentSession()
		if err != nil {
			if sleepOrCancelled(ctx, channelPollInterval) {
				return
			}
			continue
		}

		pollCtx, cancel := context.WithTimeout(ctx, channelPollCallTimeout)
		chunk, purpose, status, pollErr := sess.PollChannel(pollCtx, channelID)
		cancel()
		if pollErr != nil {
			if sleepOrCancelled(ctx, channelPollInterval) {
				return
			}
			continue
		}

		switch status {
		case shmclient.ChannelChunk:
			if first {
				first = false
				// A channel that opens with folder sync's own purpose is
				// served here in Go and never reaches cb: the app's accept
				// loop sees a channel that delivered nothing, and goes back
				// to listening. Anything else is the app's, as before.
				if interceptFirstChunk(sess, channelID, remote, purpose, chunk) {
					go func() {
						channelMu.Lock()
						delete(channelWatches, channelID)
						channelMu.Unlock()
					}()
					return
				}
			}
			callOnDataSafely(cb, shmevent.ChannelPurposeName(purpose), chunk)
			// Loop again immediately (no wait) to drain any backlog
			// quickly -- mirrors runExecuteWatch's identical shape.
		case shmclient.ChannelClosed:
			callOnClosedSafely(cb, "")
			return
		default:
			if sleepOrCancelled(ctx, channelPollInterval) {
				return
			}
		}
	}
}

func callOnDataSafely(cb ChannelCallback, purpose string, chunk []byte) {
	defer func() { recover() }()
	cb.OnData(purpose, chunk)
}

func callOnClosedSafely(cb ChannelCallback, reason string) {
	defer func() { recover() }()
	cb.OnClosed(reason)
}

// sleepOrCancelled sleeps for d, returning true early if ctx is
// cancelled first -- the shared wait shape every poll loop in this file
// uses.
func sleepOrCancelled(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return true
	case <-time.After(d):
		return false
	}
}
