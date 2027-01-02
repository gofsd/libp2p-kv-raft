package kvmobile

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/gofsd/libp2p-kv-raft/pkg/foldersync"
	"github.com/gofsd/libp2p-kv-raft/pkg/foldersync/fsnode"
	"github.com/gofsd/libp2p-kv-raft/pkg/shmclient"
)

// Shared folders, for the app: pkg/foldersync's engine, running against
// this process's own node. The engine, its rules and its tests are in that
// package; what is here is only what the binding needs -- a way to start and
// stop it, the handful of calls a screen makes, and where each folder is on
// this device.
//
// Two things the app does not have to do, because they are done here:
//
//   - Incoming sync channels. The app keeps its one ListenChannel loop; a
//     channel whose first chunk carries folder sync's purpose is taken over
//     in Go before the app's callback ever sees it (interceptFirstChunk).
//   - Folders another member added this device to. They are created under
//     privateRoot, named for their alias.

// FolderSyncListener receives what the engine did. Both methods are called
// from a background goroutine.
type FolderSyncListener interface {
	// OnReport is called after a look at a set that did or found something.
	// summary is one readable line; reportJSON is the whole foldersync.Report.
	OnReport(alias, summary, reportJSON string)
	// OnError is called for a failure that is not about one file.
	OnError(message string)
}

type folderSync struct {
	eng         *foldersync.Engine
	node        *fsnode.Node
	cancel      context.CancelFunc
	done        chan struct{}
	stateDir    string
	privateRoot string
	traits      foldersync.StoreTraits
	listener    FolderSyncListener
	locations   map[string]string // alias -> directory on this device
}

var (
	fsMu sync.Mutex
	fs   *folderSync
)

func (f *folderSync) locationsFile() string { return filepath.Join(f.stateDir, "folders.json") }

func (f *folderSync) saveLocations() error {
	raw, err := json.MarshalIndent(f.locations, "", "  ")
	if err != nil {
		return err
	}
	tmp := f.locationsFile() + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, f.locationsFile())
}

func callListener(fn func()) {
	defer func() { _ = recover() }()
	fn()
}

// FolderSyncStart starts folder sync for this device's node and keeps it
// running until FolderSyncStop. Starting it again replaces the running one.
//
// stateDir is a directory of the app's own for the engine's notes; it must
// not be inside a shared folder. privateRoot is where folders are created
// when nobody chose a place -- a folder another member added this device to,
// or a Share with an empty dir. restrictedNames says that folders on this
// device cannot tell names apart by case and refuse the characters Windows
// refuses, which is true of Android's shared storage.
func FolderSyncStart(stateDir, privateRoot string, restrictedNames bool, listener FolderSyncListener) error {
	if stateDir == "" || privateRoot == "" {
		return fmt.Errorf("kvmobile: FolderSyncStart: stateDir and privateRoot are required")
	}
	peerID := PeerID()
	if peerID == "" {
		return fmt.Errorf("kvmobile: FolderSyncStart: the node is not started")
	}
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return fmt.Errorf("kvmobile: FolderSyncStart: %w", err)
	}
	FolderSyncStop()

	f := &folderSync{stateDir: stateDir, privateRoot: privateRoot, listener: listener, locations: map[string]string{},
		traits: foldersync.StoreTraits{CaseInsensitive: restrictedNames, WindowsNames: restrictedNames}}
	if raw, err := os.ReadFile(f.locationsFile()); err == nil {
		_ = json.Unmarshal(raw, &f.locations)
	}
	f.node = fsnode.Over(peerID, currentSession)
	eng, err := foldersync.NewEngine(foldersync.Config{
		Self: peerID, KV: f.node, Transport: f.node,
		State: foldersync.FileState{Dir: filepath.Join(stateDir, "state")},
		Quiet: 2 * time.Second,
		OpenStore: func(alias, label string) (foldersync.Store, error) {
			fsMu.Lock()
			defer fsMu.Unlock()
			return f.openLocked(alias, "")
		},
	})
	if err != nil {
		return fmt.Errorf("kvmobile: FolderSyncStart: %w", err)
	}
	f.eng = eng
	// Pick up the folders this device already had. One whose directory has
	// gone is left unattached: the engine reports it, and nothing is deleted.
	for alias, dir := range f.locations {
		store, err := foldersync.NewOSStore(dir, f.traits)
		if err != nil {
			continue
		}
		_ = eng.Attach(alias, store)
	}

	ctx, cancel := context.WithCancel(context.Background())
	f.cancel, f.done = cancel, make(chan struct{})
	go func() {
		defer close(f.done)
		eng.Run(ctx, foldersync.RunOptions{
			OnReport: func(r *foldersync.Report) {
				if f.listener == nil {
					return
				}
				raw, _ := json.Marshal(r)
				callListener(func() { f.listener.OnReport(r.Alias, r.Summary(), string(raw)) })
			},
			OnError: func(err error) {
				if f.listener != nil {
					callListener(func() { f.listener.OnError(err.Error()) })
				}
			},
		})
	}()

	fsMu.Lock()
	fs = f
	fsMu.Unlock()
	return nil
}

// openLocked returns the store for alias at dir, creating the directory and
// remembering where it is. An empty dir means privateRoot/<alias>. fsMu held.
func (f *folderSync) openLocked(alias, dir string) (foldersync.Store, error) {
	if err := foldersync.ValidateAlias(alias); err != nil {
		return nil, err
	}
	if dir == "" {
		dir = filepath.Join(f.privateRoot, alias)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	store, err := foldersync.NewOSStore(dir, f.traits)
	if err != nil {
		return nil, err
	}
	f.locations[alias] = store.Root()
	if err := f.saveLocations(); err != nil {
		return nil, err
	}
	return store, nil
}

// FolderSyncStop stops folder sync. The replicated store and every file are
// left as they are. Safe to call when it is not running.
func FolderSyncStop() {
	fsMu.Lock()
	f := fs
	fs = nil
	fsMu.Unlock()
	if f == nil {
		return
	}
	f.cancel()
	<-f.done
}

// FolderSyncRunning reports whether folder sync is started.
func FolderSyncRunning() bool {
	fsMu.Lock()
	defer fsMu.Unlock()
	return fs != nil
}

func running() (*folderSync, error) {
	fsMu.Lock()
	defer fsMu.Unlock()
	if fs == nil {
		return nil, fmt.Errorf("kvmobile: folder sync is not started")
	}
	return fs, nil
}

func parseMode(mode string) (foldersync.Mode, error) {
	if mode == "" {
		return foldersync.ModeBoth, nil
	}
	m := foldersync.Mode(mode)
	if !m.Valid() {
		return "", fmt.Errorf("kvmobile: mode %q is not both, send or receive", mode)
	}
	return m, nil
}

// FolderSyncShare adds a folder of this device to the set alias, creating
// the set if it is the first. dir is a directory this app can read and
// write; empty means a new folder under privateRoot. mode is "both", "send"
// or "receive" (empty means both). The join then goes through the space
// check; its outcome arrives through the listener.
func FolderSyncShare(alias, label, mode, dir string) error {
	f, err := running()
	if err != nil {
		return err
	}
	m, err := parseMode(mode)
	if err != nil {
		return err
	}
	fsMu.Lock()
	store, err := f.openLocked(alias, dir)
	fsMu.Unlock()
	if err != nil {
		return fmt.Errorf("kvmobile: FolderSyncShare: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	if err := f.eng.Share(ctx, alias, label, m, store); err != nil {
		return fmt.Errorf("kvmobile: FolderSyncShare: %w", err)
	}
	f.eng.Nudge(alias)
	return nil
}

// FolderSyncInvite adds another node's folder to the set alias. It writes
// that node's record and nothing else; the node finds it and joins.
func FolderSyncInvite(alias, peerID, label, mode string) error {
	f, err := running()
	if err != nil {
		return err
	}
	m, err := parseMode(mode)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	if err := f.eng.Invite(ctx, alias, peerID, label, m); err != nil {
		return fmt.Errorf("kvmobile: FolderSyncInvite: %w", err)
	}
	return nil
}

// FolderSyncUnshare removes a node's folder -- this device's or another's --
// from the set alias. The files stay where they are.
func FolderSyncUnshare(alias, peerID string) error {
	f, err := running()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	if err := f.eng.Unshare(ctx, alias, peerID); err != nil {
		return fmt.Errorf("kvmobile: FolderSyncUnshare: %w", err)
	}
	if peerID == f.node.PeerID() {
		fsMu.Lock()
		delete(f.locations, alias)
		err = f.saveLocations()
		fsMu.Unlock()
	}
	return err
}

// FolderSyncRetry asks for a file that was refused for lack of room to be
// proposed again.
func FolderSyncRetry(alias, path string) {
	if f, err := running(); err == nil {
		f.eng.Retry(alias, path)
		f.eng.Nudge(alias)
	}
}

// FolderSyncNudge asks for alias to be looked at now -- what a folder watch
// calls when a file changes, so nothing waits out an interval.
func FolderSyncNudge(alias string) {
	if f, err := running(); err == nil {
		f.eng.Nudge(alias)
	}
}

type folderSyncMember struct {
	PeerID string `json:"peer_id"`
	Self   bool   `json:"self"`
	Label  string `json:"label"`
	Mode   string `json:"mode"`
	State  string `json:"state"`
}

type folderSyncSet struct {
	Alias   string             `json:"alias"`
	Folders []folderSyncMember `json:"folders"`
	// LocalDir is where this device's folder for the set is, or "" if it has
	// none.
	LocalDir string `json:"local_dir"`
}

// FolderSyncSets lists every set in the cluster with its folders, as JSON:
// [{"alias","folders":[{"peer_id","self","label","mode","state"}],"local_dir"}].
// It reads this node's own store, so it works whether or not this device
// has a folder in any of them.
func FolderSyncSets() (string, error) {
	f, err := running()
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	all, err := f.node.Scan(ctx, foldersync.KeyPrefix+"folder/")
	if err != nil {
		return "", fmt.Errorf("kvmobile: FolderSyncSets: %w", err)
	}
	byAlias := map[string]*folderSyncSet{}
	fsMu.Lock()
	for key, raw := range all {
		pk, ok := foldersync.ParseKey(key)
		if !ok || pk.Kind != "folder" {
			continue
		}
		set := byAlias[pk.Alias]
		if set == nil {
			set = &folderSyncSet{Alias: pk.Alias, LocalDir: f.locations[pk.Alias]}
			byAlias[pk.Alias] = set
		}
		m := folderSyncMember{PeerID: pk.PeerID, Self: pk.PeerID == f.node.PeerID(), State: "unreadable"}
		if rec, err := foldersync.DecodeFolder([]byte(raw)); err == nil {
			m.Label, m.Mode, m.State = rec.Label, string(rec.Mode), string(rec.State)
		}
		set.Folders = append(set.Folders, m)
	}
	fsMu.Unlock()
	out := make([]*folderSyncSet, 0, len(byAlias))
	for _, set := range byAlias {
		sort.Slice(set.Folders, func(i, j int) bool { return set.Folders[i].PeerID < set.Folders[j].PeerID })
		out = append(out, set)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Alias < out[j].Alias })
	raw, err := json.Marshal(out)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// interceptFirstChunk is called by the channel pump for the first chunk of a
// channel ListenChannel accepted. It reports whether folder sync took the
// channel; if it did, the pump stops and the app's callback never hears of
// the channel.
func interceptFirstChunk(sess *shmclient.Session, channelID, remote string, purpose byte, chunk []byte) bool {
	if !fsnode.IsSyncPurpose(purpose) {
		return false
	}
	fsMu.Lock()
	f := fs
	fsMu.Unlock()
	if f == nil {
		return false
	}
	go func() {
		err := f.eng.Serve(context.Background(), fsnode.AdoptAfterFirst(sess, channelID, purpose, chunk), remote)
		if err != nil && f.listener != nil {
			callListener(func() { f.listener.OnError("serving " + remote + ": " + err.Error()) })
		}
	}()
	return true
}
