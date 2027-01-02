//go:build android

// Package ipc, on Android, implements the same Call/Serve contract as the
// desktop transport (ipc.go) but over shmring's ASharedMemory backend
// instead of name-based CreateShm/OpenShm.
//
// ASharedMemory has no name-based rendezvous at all -- see
// shmring/backend/android.go's doc comment -- so a segment can only be
// shared by handing over its raw file descriptor directly. That only works
// within a single process (or across processes via Binder, which is
// app-specific plumbing this package doesn't attempt -- see
// shmring/mobile's doc comment). Consequently this transport only supports
// a client and a Serve loop running in the same process, which is exactly
// this project's Android build: the follower daemon and the UI's Set/Get
// calls both run inside the one app process (see the mobile package),
// genuinely exercising shmring's shared-memory ring buffer even though no
// OS process boundary is crossed.
//
// Each Call hands its request segment's fd to the matching Serve loop
// through an in-process Go channel (a "mailbox" keyed by peerID, since
// there's still conceptually one daemon per peer id, same as desktop).
// Serve replies by creating a fresh response segment and handing *its* fd
// back the same way. Because every round trip gets its own fresh segments
// -- never reused, unlike desktop's fixed-name request channel -- there is
// no equivalent of the desktop transport's stale-segment race (see ipc.go)
// to guard against here by construction.
package ipc

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/gofsd/shmring"

	"github.com/gofsd/libp2p-kv-raft/pkg/shmevent"
)

// capacity is the shared-memory data region size for both channels. It must
// be a power of two and comfortably fit the largest encoded request/
// response this transport carries -- most variants are a handful of small
// fields, plus capnp framing, CRC32 and the 64-byte signature; channel
// bulk data never comes through here (see pkg/chandata).
//
// The Android segment is created once per node and lives for the whole
// process (unlike the desktop transport's transient per-call segments),
// so this headroom costs one 16KB mapping for the lifetime of the app --
// cheaper than the class of bug where a value just under the transport's
// ceiling is rejected.
const capacity = 16384

// call is what Call hands to Serve via the per-peer mailbox.
type call struct {
	reqFD    int
	respChan chan respHandoff
}

var (
	mailboxMu sync.Mutex
	mailboxes = map[string]chan call{}
)

// mailboxFor returns the (lazily created) channel Call and Serve rendezvous
// on for peerID. Unbuffered: a Call's send only completes once a Serve
// loop for the same peerID is actively waiting for it.
func mailboxFor(peerID string) chan call {
	mailboxMu.Lock()
	defer mailboxMu.Unlock()
	ch, ok := mailboxes[peerID]
	if !ok {
		ch = make(chan call)
		mailboxes[peerID] = ch
	}
	return ch
}

// Call sends m (with m.ID already set by the caller -- see pkg/shmevent's
// doc comment on why the caller, not this package, chooses it) to the
// in-process follower daemon serving peerID, signed with priv (nil only
// for EventGetPublicKey/EventGetPrivateKey -- see shmevent.Sign), and
// returns its response. It blocks until the daemon replies or ctx is done.
func Call(ctx context.Context, peerID string, m shmevent.Msg, priv shmevent.PrivateKey) (shmevent.Msg, error) {
	w, fd, err := shmring.CreateAndroidSharedMemory("kvipc-req", capacity)
	if err != nil {
		return shmevent.Msg{}, fmt.Errorf("ipc: create request shm: %w", err)
	}
	buf, err := shmevent.Encode(m, priv)
	if err != nil {
		w.CloseStorage()
		return shmevent.Msg{}, fmt.Errorf("ipc: encode request: %w", err)
	}
	if _, err := w.WriteContext(ctx, buf); err != nil {
		w.CloseStorage()
		return shmevent.Msg{}, fmt.Errorf("ipc: write request: %w", err)
	}
	if err := w.Close(); err != nil {
		w.CloseStorage()
		return shmevent.Msg{}, fmt.Errorf("ipc: close request writer: %w", err)
	}

	respChan := make(chan respHandoff, 1)
	select {
	case mailboxFor(peerID) <- call{reqFD: fd, respChan: respChan}:
	case <-ctx.Done():
		w.CloseStorage()
		return shmevent.Msg{}, ctx.Err()
	}

	var rh respHandoff
	select {
	case rh = <-respChan:
	case <-ctx.Done():
		// Serve may already have parked a response fd in this buffered channel and be waiting on
		// the ack before it may release it. Nothing else will ever read this channel, so hand the
		// drain off rather than walking away from it -- see [ackGrace] for what walking away cost.
		go releaseAbandoned(respChan)
		w.CloseStorage()
		return shmevent.Msg{}, ctx.Err()
	}

	r, openErr := shmring.OpenAndroidSharedMemory(rh.fd, capacity)
	close(rh.ack)
	if openErr != nil {
		w.CloseStorage()
		return shmevent.Msg{}, fmt.Errorf("ipc: open response shm: %w", openErr)
	}

	respBuf, err := readAll(ctx, r)
	r.Close()
	if err != nil {
		w.CloseStorage()
		return shmevent.Msg{}, fmt.Errorf("ipc: read response: %w", err)
	}

	// The response proves the daemon already fully read the request (same
	// reasoning as desktop Call, and unconditionally true here since every
	// round trip gets its own fresh segments -- see package doc comment):
	// safe to release the request segment now.
	w.CloseStorage()

	// No shmevent.Verify on this leg -- same accepted asymmetry as desktop
	// Call's identical response decode (pkg/ipc/ipc.go), for the same
	// reason: this transport is same-process-only (see package doc
	// comment), an even narrower trust boundary than desktop's
	// same-machine one.
	resp, _, _, err := shmevent.Decode(respBuf)
	if err != nil {
		return shmevent.Msg{}, err
	}
	return resp, nil
}

// readAll reads r until EOF -- a capnp message has no fixed size (unlike
// the ipcproto.Request/Response this transport used to carry).
//
// One io.EOF is not yet the end. shmring's reader looks at how much was
// written first and at whether the ring is closed second, so a writer that
// writes and closes between those two looks is reported as closed and empty.
// Nothing is written after the close, so reading once more settles it.
func readAll(ctx context.Context, r *shmring.Reader) ([]byte, error) {
	var out []byte
	chunk := make([]byte, 4096)
	closed := false
	for {
		n, err := r.ReadContext(ctx, chunk)
		if n > 0 {
			out = append(out, chunk[:n]...)
		}
		if err != nil {
			if err == io.EOF {
				if closed {
					return out, nil
				}
				closed = true
				continue
			}
			return out, err
		}
	}
}

// Handler processes one decoded request (m, with crc/sig as decoded off
// the wire for the handler to verify -- see shmevent.Verify) and returns
// the response Msg to send back.
type Handler func(ctx context.Context, m shmevent.Msg, crc uint32, sig []byte) shmevent.Msg

// Serve runs the in-process daemon side of the protocol for peerID: it
// repeatedly waits for a Call on the peer's mailbox, dispatches it to
// handle, and hands the response segment's fd back. Responses are signed
// with priv. It blocks until ctx is done. dataDir is accepted (unused)
// purely so pkg/daemon.Run's single call site compiles unchanged on both
// platforms -- desktop's Serve (ipc.go) needs it to load/generate a
// local-IPC token guarding its named shared-memory rendezvous, but that
// whole problem doesn't exist here: Call and Serve already only ever
// rendezvous through an in-process Go channel (mailboxFor), sharing
// memory space in the same Go runtime by construction (see package doc
// comment), so there is no separate, potentially-untrusted process this
// transport could ever need to gate out.
func Serve(ctx context.Context, peerID, dataDir string, priv shmevent.PrivateKey, handle Handler) error {
	_ = dataDir
	ch := mailboxFor(peerID)
	for {
		var c call
		select {
		case c = <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}

		r, err := shmring.OpenAndroidSharedMemory(c.reqFD, capacity)
		if err != nil {
			continue
		}
		reqBuf, err := readAll(ctx, r)
		r.Close()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}

		m, crc, sig, err := shmevent.Decode(reqBuf)
		if err != nil {
			continue
		}

		resp := handle(ctx, m, crc, sig)
		resp.SetId(m.Id())

		w, respFD, err := shmring.CreateAndroidSharedMemory("kvipc-resp", capacity)
		if err != nil {
			continue
		}
		respBuf, err := shmevent.Encode(resp, priv)
		if err != nil {
			w.CloseStorage()
			continue
		}
		if _, err := w.WriteContext(ctx, respBuf); err != nil {
			w.CloseStorage()
			continue
		}
		if err := w.Close(); err != nil {
			w.CloseStorage()
			continue
		}

		ack := make(chan struct{})
		select {
		case c.respChan <- respHandoff{fd: respFD, ack: ack}:
		case <-ctx.Done():
			w.CloseStorage()
			return ctx.Err()
		}
		// Past this point the fd is Call's to read, so the ack (or its grace) is the only thing
		// that may release it -- cancellation included. See awaitHandoffAck for what a ctx.Done()
		// branch here cost on a real device.
		awaitHandoffAck(ack)
		w.CloseStorage()
	}
}
