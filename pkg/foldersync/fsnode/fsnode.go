// Package fsnode puts the foldersync engine on a real node: the replicated
// store and the channels of pkg/shmclient, shaped as the interfaces the
// engine asks for. It is the only part of folder sync that knows a daemon
// exists.
package fsnode

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gofsd/libp2p-kv-raft/pkg/foldersync"
	"github.com/gofsd/libp2p-kv-raft/pkg/shmclient"
	"github.com/gofsd/libp2p-kv-raft/pkg/shmevent"
)

// syncPurpose is foldersync.ChannelPurposeName as the byte the channel
// carries. A mismatch between the two would make every node deaf to every
// other, so it is derived, not repeated.
var syncPurpose = func() byte {
	n, err := strconv.Atoi(foldersync.ChannelPurposeName)
	if err != nil || n <= int(shmevent.ChannelPurposeVideo) || n > 255 {
		panic("fsnode: foldersync.ChannelPurposeName must be a custom purpose number")
	}
	return byte(n)
}()

// Node is one local node, as the engine sees it.
type Node struct {
	peerID string
	// session yields the session to use for the next call. A desktop process
	// has one for life; a phone's changes when its node is stopped and
	// started again, so it is asked for every time.
	session func() (*shmclient.Session, error)
}

// Open connects to the local node with this peer id, through the registry.
func Open(ctx context.Context, peerID string) (*Node, error) {
	sess, err := shmclient.Open(ctx, peerID)
	if err != nil {
		return nil, err
	}
	return &Node{peerID: peerID, session: func() (*shmclient.Session, error) { return sess, nil }}, nil
}

// Over is a Node for a process that already holds its node's session and may
// replace it -- kvmobile, whose node is in the same process.
func Over(peerID string, session func() (*shmclient.Session, error)) *Node {
	return &Node{peerID: peerID, session: session}
}

// PeerID is this node's id.
func (n *Node) PeerID() string { return n.peerID }

// Get reads key from this node's own store: no leader, no network.
func (n *Node) Get(ctx context.Context, key string) (string, bool, error) {
	sess, err := n.session()
	if err != nil {
		return "", false, err
	}
	v, err := sess.Get(ctx, key)
	if err != nil {
		// A key that does not exist is an answer. The store's sentence for
		// it is what crosses the IPC; there is no typed error to match.
		if strings.Contains(err.Error(), "not found") {
			return "", false, nil
		}
		return "", false, err
	}
	return v, true, nil
}

// Scan reads every key under prefix from this node's own store.
func (n *Node) Scan(ctx context.Context, prefix string) (map[string]string, error) {
	if prefix == "" {
		return nil, errors.New("fsnode: refusing to scan the whole store")
	}
	// Every key this package writes is ASCII, so the prefix followed by the
	// highest byte bounds the range from above.
	end := append([]byte(prefix), 0xff)
	sess, err := n.session()
	if err != nil {
		return nil, err
	}
	pairs, err := sess.ScanRange(ctx, []byte(prefix), end, 0, 0, shmclient.RangeOrderAsc)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(pairs))
	for _, p := range pairs {
		if strings.HasPrefix(string(p.Key), prefix) {
			out[string(p.Key)] = string(p.Value)
		}
	}
	return out, nil
}

// Txn applies ops through raft, all or none. A precondition that did not
// hold is applied=false and no error.
func (n *Node) Txn(ctx context.Context, ops []foldersync.Op) (bool, error) {
	specs := make([]shmevent.TxnOpSpec, 0, len(ops))
	// Preconditions first: that is the order the transaction checks them in,
	// and the engine is free to list its ops in the order it thinks of them.
	for _, pre := range []bool{true, false} {
		for _, op := range ops {
			var spec shmevent.TxnOpSpec
			switch op.Kind {
			case foldersync.OpIfEquals:
				spec = shmevent.TxnOpSpec{Op: shmevent.TxnOpCompare, Key: []byte(op.Key), Value: []byte(op.Value)}
			case foldersync.OpIfAbsent:
				spec = shmevent.TxnOpSpec{Op: shmevent.TxnOpCompareAbsent, Key: []byte(op.Key)}
			case foldersync.OpSet:
				spec = shmevent.TxnOpSpec{Op: shmevent.TxnOpSet, Key: []byte(op.Key), Value: []byte(op.Value)}
			case foldersync.OpDelete:
				spec = shmevent.TxnOpSpec{Op: shmevent.TxnOpDelete, Key: []byte(op.Key)}
			default:
				return false, fmt.Errorf("fsnode: unknown op kind %d", op.Kind)
			}
			if spec.IsCompare() == pre {
				specs = append(specs, spec)
			}
		}
	}
	sess, err := n.session()
	if err != nil {
		return false, err
	}
	err = sess.Txn(ctx, specs)
	if errors.Is(err, shmclient.ErrCompareFailed) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// conn is one channel, held with the session that opened or claimed it: a
// channel's data rings belong to that session and no other can reach them.
type conn struct {
	sess *shmclient.Session
	id   string
	once sync.Once

	// first is a chunk somebody read before handing the channel over.
	first        []byte
	firstControl bool
	hasFirst     bool
}

func (c *conn) Send(ctx context.Context, control bool, chunk []byte) error {
	purpose := shmevent.ChannelPurposeData
	if control {
		purpose = syncPurpose
	}
	return c.sess.SendChannel(ctx, c.id, purpose, chunk)
}

func (c *conn) Recv(ctx context.Context) (bool, []byte, error) {
	if c.hasFirst {
		c.hasFirst = false
		return c.firstControl, c.first, nil
	}
	for {
		chunk, purpose, status, err := c.sess.PollChannel(ctx, c.id)
		if err != nil {
			return false, nil, err
		}
		switch status {
		case shmclient.ChannelChunk:
			switch purpose {
			case syncPurpose:
				return true, chunk, nil
			case shmevent.ChannelPurposeData:
				return false, chunk, nil
			}
			return false, nil, fmt.Errorf("fsnode: a chunk with purpose %d on a sync channel", purpose)
		case shmclient.ChannelClosed:
			return false, nil, io.EOF
		}
		if ctx.Err() != nil {
			return false, nil, ctx.Err()
		}
	}
}

// Close says "nothing more to send" first, which returns only once
// everything sent has reached the network, and then ends the channel. A
// plain close could drop a reply that was still in the ring -- the very
// reply that tells the other side why it was turned away.
func (c *conn) Close() error {
	var err error
	c.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = c.sess.CloseChannelWrite(ctx, c.id)
		err = c.sess.CloseChannel(ctx, c.id)
	})
	return err
}

// Dial opens a sync channel to another node of the cluster.
func (n *Node) Dial(ctx context.Context, peerID string) (foldersync.Conn, error) {
	sess, err := n.session()
	if err != nil {
		return nil, err
	}
	id, err := sess.OpenChannel(ctx, peerID)
	if err != nil {
		return nil, err
	}
	return &conn{sess: sess, id: id}, nil
}

// IsSyncPurpose reports whether a chunk's purpose byte marks a sync
// channel's control frame -- what an accept loop looks at on a channel's
// first chunk to decide whether the channel is folder sync's.
func IsSyncPurpose(purpose byte) bool { return purpose == syncPurpose }

// AdoptAfterFirst wraps a claimed channel whose first chunk has already been
// read, which is how an accept loop finds out whose channel it is. The chunk
// is given back to the engine as the first thing it receives.
func AdoptAfterFirst(sess *shmclient.Session, channelID string, purpose byte, chunk []byte) foldersync.Conn {
	return &conn{sess: sess, id: channelID, first: chunk, firstControl: purpose == syncPurpose, hasFirst: true}
}

// Adopt wraps a channel that something else already claimed -- on Android,
// the app's one accept loop, which hands over any channel whose first chunk
// carries the sync purpose. sess must be the session that claimed it.
func Adopt(sess *shmclient.Session, channelID string) foldersync.Conn {
	return &conn{sess: sess, id: channelID}
}

// ListenAndServe claims every incoming channel on this node and serves it
// with eng, until ctx is done. It is for a process that uses channels for
// nothing else: a node allows one listener, so a process that also receives
// other kinds of channel must run its own accept loop and use Adopt.
func (n *Node) ListenAndServe(ctx context.Context, eng *foldersync.Engine, onError func(error)) {
	var wg sync.WaitGroup
	defer wg.Wait()
	for ctx.Err() == nil {
		sess, id, remote, ok, err := shmclient.ListenChannel(ctx, n.peerID)
		if err != nil {
			if onError != nil && ctx.Err() == nil {
				onError(err)
			}
			ok = false
		}
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := eng.Serve(ctx, Adopt(sess, id), remote); err != nil && onError != nil && ctx.Err() == nil {
				onError(fmt.Errorf("serving %s: %w", remote, err))
			}
		}()
	}
}
