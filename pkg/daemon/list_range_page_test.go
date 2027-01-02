package daemon

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gofsd/libp2p-kv-raft/pkg/ipc"
	"github.com/gofsd/libp2p-kv-raft/pkg/logrecord"
	"github.com/gofsd/libp2p-kv-raft/pkg/shmclient"
	"github.com/gofsd/libp2p-kv-raft/pkg/shmevent"
)

// TestScanRangePages drives shmclient.ScanRange over real IPC against a node
// that understands listRange's limit and against one that doesn't, over
// enough pairs to need several pages. Both must give the same answers; only
// the number of round trips may differ.
func TestScanRangePages(t *testing.T) {
	t.Parallel()
	const pairs = 600 // more than two of ScanRange's pages

	for _, old := range []bool{false, true} {
		t.Run(fmt.Sprintf("old=%v", old), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			n := startExecuteTestNode(t, filepath.Join(t.TempDir(), "n"))
			calls := serveCountingListRange(t, ctx, n, old)

			var want []string
			for i := range pairs {
				k := fmt.Sprintf("p/%04d", i)
				if err := n.store.Set([]byte(k), []byte("v"+k)); err != nil {
					t.Fatal(err)
				}
				want = append(want, k)
			}
			if err := n.store.Set([]byte("q"), []byte("outside")); err != nil {
				t.Fatal(err)
			}
			reversed := make([]string, pairs)
			for i, k := range want {
				reversed[pairs-1-i] = k
			}

			sess, err := shmclient.Open(ctx, n.peerID)
			if err != nil {
				t.Fatalf("shmclient.Open: %v", err)
			}
			for _, tc := range []struct {
				limit, skip int
				order       string
				want        []string
				calls       int64 // against a node that pages
			}{
				{0, 0, shmclient.RangeOrderAsc, want, 3},
				{0, 0, shmclient.RangeOrderDesc, reversed, 3},
				{300, 5, shmclient.RangeOrderAsc, want[5:305], 2},
				{300, 5, shmclient.RangeOrderDesc, reversed[5:305], 2},
				{1, 0, shmclient.RangeOrderDesc, reversed[:1], 1},
			} {
				if old && tc.limit == 1 {
					continue // the same full walk as the case before it
				}
				calls.Store(0)
				got, err := sess.ScanRange(ctx, []byte("p/"), []byte("p/\xff"), tc.limit, tc.skip, tc.order)
				if err != nil {
					t.Fatalf("ScanRange(%d, %d, %s): %v", tc.limit, tc.skip, tc.order, err)
				}
				if len(got) != len(tc.want) {
					t.Fatalf("ScanRange(%d, %d, %s): %d pairs, want %d", tc.limit, tc.skip, tc.order, len(got), len(tc.want))
				}
				for i, p := range got {
					if string(p.Key) != tc.want[i] || string(p.Value) != "v"+tc.want[i] {
						t.Fatalf("ScanRange(%d, %d, %s)[%d] = %q=%q, want key %q", tc.limit, tc.skip, tc.order, i, p.Key, p.Value, tc.want[i])
					}
				}
				if !old && calls.Load() != tc.calls {
					t.Errorf("ScanRange(%d, %d, %s) took %d round trips, want %d", tc.limit, tc.skip, tc.order, calls.Load(), tc.calls)
				}
			}
			for _, order := range []string{shmclient.RangeOrderAsc, shmclient.RangeOrderDesc} {
				if got, err := sess.ScanRange(ctx, []byte("r"), []byte("s"), 0, 0, order); err != nil || len(got) != 0 {
					t.Errorf("empty range, %s: %v, %v", order, got, err)
				}
			}
		})
	}
}

// serveCountingListRange serves n over IPC, counting its listRange calls. old
// makes it answer the way a node built before limit existed does, which never
// sees the field.
func serveCountingListRange(t *testing.T, ctx context.Context, n *Node, old bool) *atomic.Int64 {
	t.Helper()
	registerTestNode(t, n)
	calls := new(atomic.Int64)
	go ipc.Serve(ctx, n.peerID, n.cfg.DataDir, n.ed25519Priv, func(ctx context.Context, m shmevent.Msg, crc uint32, sig []byte) shmevent.Msg {
		if m.Which() != shmevent.Event_Which_listRange {
			return n.handleShmEvent(ctx, m, crc, sig, n.localCaller())
		}
		calls.Add(1)
		if !old {
			return n.handleShmEvent(ctx, m, crc, sig, n.localCaller())
		}
		start, _ := m.ListRange().Start()
		end, _ := m.ListRange().End()
		plain, err := shmevent.NewListRange(start, end)
		if err != nil {
			return errorMsg(m.Id(), err)
		}
		return callLocal(t, ctx, n, plain, n.ed25519Priv)
	})
	return calls
}

// TestListRangePageIsCappedByBytes proves a page stops at maxListRangeBytes
// rather than at whatever limit asked for, and that a scan still completes,
// both ways round, when every single pair is over that cap -- where a
// descending page of one would repeat the same pair forever.
func TestListRangePageIsCappedByBytes(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	n := startChannelDataplaneTestNode(t, filepath.Join(t.TempDir(), "n"))
	big := bytes.Repeat([]byte{'x'}, maxListRangeBytes+1)
	for i := range 5 {
		if err := n.store.Set(fmt.Appendf(nil, "big/%d", i), big); err != nil {
			t.Fatal(err)
		}
	}
	sess, err := shmclient.Open(ctx, n.peerID)
	if err != nil {
		t.Fatal(err)
	}
	page, more, batched, err := sess.ListRangePage(ctx, []byte("big/"), []byte("big/\xff"), 100, false)
	if err != nil || len(page) != 2 || !more || !batched {
		t.Fatalf("page = %d pairs, more %v, batched %v, err %v; want 2, true, true", len(page), more, batched, err)
	}
	for _, order := range []string{shmclient.RangeOrderAsc, shmclient.RangeOrderDesc} {
		got, err := sess.ScanRange(ctx, []byte("big/"), []byte("big/\xff"), 0, 0, order)
		if err != nil || len(got) != 5 {
			t.Errorf("%s: %d pairs, %v; want 5", order, len(got), err)
		}
	}
}

// TestDialQueryCommandLogReadsPages reads a remote log longer than one page,
// whole and limited, as a peer with no standing at the target.
func TestDialQueryCommandLogReadsPages(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	leader := startTestLeader(t, ctx, Config{})
	stranger := startExecuteTestNode(t, filepath.Join(t.TempDir(), "stranger"))
	connectPeers(t, ctx, stranger, leader)

	const records = maxListRangePairs + 10
	base := time.Unix(1_700_000_000, 0)
	for i := range records {
		var rnd [logrecord.RandSize]byte
		ts := base.Add(time.Duration(i) * time.Second)
		key, err := logrecord.BuildKey(shmevent.CommandExecLogKind, "beef", ts, rnd)
		if err != nil {
			t.Fatal(err)
		}
		value, err := logrecord.Record{Kind: shmevent.CommandExecLogKind, UnitID: "beef", Timestamp: ts}.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := leader.store.Set(key, value); err != nil {
			t.Fatal(err)
		}
	}
	for limit, want := range map[int]int{0: records, 3: 3, records - 1: records - 1} {
		got, err := stranger.dialAndQueryCommandLog(ctx, leader.advertisedAddrs()[0], "beef", base.Add(-time.Hour), base.Add(time.Hour), limit)
		if err != nil {
			t.Fatalf("limit %d: %v", limit, err)
		}
		if len(got) != want {
			t.Fatalf("limit %d: %d records, want %d", limit, len(got), want)
		}
		for i, r := range got {
			if !r.Timestamp.Equal(base.Add(time.Duration(i) * time.Second)) {
				t.Fatalf("limit %d: record %d is from %v", limit, i, r.Timestamp)
			}
		}
	}
}
