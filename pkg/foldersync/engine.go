package foldersync

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"
)

// Config is what an Engine is built from.
type Config struct {
	// Self is this node's peer id.
	Self      string
	KV        KV
	Transport Transport
	State     StateStore
	// Quiet is how long a file must have gone unmodified before it is
	// published, so a file still being written is not sent half done.
	Quiet time.Duration
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// OpenStore gives this node a folder for a set another node added it to.
	// Nil means this node only takes part in sets it joined itself.
	OpenStore func(alias, label string) (Store, error)
}

// Engine syncs this node's shared folders. One Engine per node.
//
// It is driven by Pass: one look at one set, one round of whatever that look
// called for. Whatever decides when to look -- a Watcher, a folder watch, a
// timer, a test -- is outside it, which is what lets every ordering be
// replayed step by step.
type Engine struct {
	cfg Config

	mu      sync.Mutex
	folders map[string]*folder
	counter uint64
	nudge   *nudgeSet
}

type promise struct {
	rev  int64
	size int64
}

type folder struct {
	alias string
	store Store

	mu       sync.Mutex // guards state and the maps below, against Serve
	state    *AliasState
	promised map[string]promise // path hash -> room promised to a proposal
	refusals map[string]string  // path -> why this node's proposal was refused
	retry    map[string]bool    // paths a person asked to propose again
	lastJoin string             // why the last join was refused, if it was
}

// NewEngine returns an Engine. It holds no folders until Share or Attach.
func NewEngine(cfg Config) (*Engine, error) {
	if cfg.Self == "" || cfg.KV == nil || cfg.Transport == nil || cfg.State == nil {
		return nil, errors.New("foldersync: Self, KV, Transport and State are required")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Engine{cfg: cfg, folders: map[string]*folder{}, counter: uint64(cfg.Now().UnixNano()), nudge: newNudgeSet()}, nil
}

func (e *Engine) seqOp(alias string) Op {
	e.mu.Lock()
	e.counter++
	n := e.counter
	e.mu.Unlock()
	return Op{Kind: OpSet, Key: SeqKey(alias), Value: SeqValue(e.cfg.Self, n)}
}

// txn applies ops and, in the same transaction, the set's change marker --
// the one thing every other node is watching.
func (e *Engine) txn(ctx context.Context, alias string, ops ...Op) (bool, error) {
	return e.cfg.KV.Txn(ctx, append(ops, e.seqOp(alias)))
}

// Attach tells the engine where this node's folder for alias is, without
// writing anything to the replicated store. It is how a node that restarted
// picks its folders up again, and how a node another member added finds its
// folder.
func (e *Engine) Attach(alias string, store Store) error {
	if err := ValidateAlias(alias); err != nil {
		return err
	}
	st, err := e.cfg.State.Load(alias)
	if err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.folders[alias] = &folder{alias: alias, store: store, state: st,
		promised: map[string]promise{}, refusals: map[string]string{}, retry: map[string]bool{}}
	return nil
}

// Detach makes the engine forget where alias is. The replicated store and the
// files are untouched.
func (e *Engine) Detach(alias string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.folders, alias)
}

func (e *Engine) folder(alias string) *folder {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.folders[alias]
}

// Aliases lists the sets this engine holds a folder for.
func (e *Engine) Aliases() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, 0, len(e.folders))
	for a := range e.folders {
		out = append(out, a)
	}
	sort.Strings(out)
	return out
}

// Share adds this node's folder to a set, creating the set if it is the
// first. The folder is written as joining; Pass carries the join through the
// space check and either makes it active or withdraws it.
func (e *Engine) Share(ctx context.Context, alias, label string, mode Mode, store Store) error {
	if !mode.Valid() {
		return fmt.Errorf("foldersync: mode %q", mode)
	}
	if err := e.Attach(alias, store); err != nil {
		return err
	}
	return e.writeJoining(ctx, alias, e.cfg.Self, label, mode, e.cfg.Self)
}

// Invite adds another node's folder to a set. It only writes that node's
// record: the node finds it, opens a folder of its own through its
// Config.OpenStore, and joins like any other. Nothing is run there by this
// call, and the node is not asked first -- members of a cluster that shares
// folders trust each other.
func (e *Engine) Invite(ctx context.Context, alias, peerID, label string, mode Mode) error {
	if !mode.Valid() {
		return fmt.Errorf("foldersync: mode %q", mode)
	}
	if err := ValidateAlias(alias); err != nil {
		return err
	}
	return e.writeJoining(ctx, alias, peerID, label, mode, e.cfg.Self)
}

func (e *Engine) writeJoining(ctx context.Context, alias, peerID, label string, mode Mode, by string) error {
	raw, err := Folder{Label: label, Mode: mode, State: FolderJoining, Brings: -1,
		AddedBy: by, AddedAt: e.cfg.Now().UTC().Format(time.RFC3339Nano)}.Encode()
	if err != nil {
		return err
	}
	ops := []Op{{Kind: OpIfAbsent, Key: FolderKey(alias, peerID)},
		{Kind: OpSet, Key: FolderKey(alias, peerID), Value: string(raw)}}
	if peerID != e.cfg.Self {
		// Tell the node it has been added: it is not watching this set yet.
		ops = append(ops, Op{Kind: OpSet, Key: InviteKey(peerID), Value: e.seqOp(alias).Value})
	}
	applied, err := e.txn(ctx, alias, ops...)
	if err != nil {
		return err
	}
	if !applied {
		return fmt.Errorf("foldersync: %s already has a folder in %q", peerID, alias)
	}
	return nil
}

// Unshare removes a node's folder from a set -- this node's or another's. The
// files stay where they are.
func (e *Engine) Unshare(ctx context.Context, alias, peerID string) error {
	ops := []Op{{Kind: OpDelete, Key: FolderKey(alias, peerID)}, {Kind: OpDelete, Key: StatusKey(alias, peerID)}}
	if _, err := e.txn(ctx, alias, ops...); err != nil {
		return err
	}
	if peerID == e.cfg.Self {
		e.Detach(alias)
	}
	return nil
}

// Retry asks for a refused file to be proposed again at the next Pass.
func (e *Engine) Retry(alias, path string) {
	if f := e.folder(alias); f != nil {
		f.mu.Lock()
		f.retry[path] = true
		f.mu.Unlock()
	}
}

// Report is what one Pass saw and did.
type Report struct {
	Alias string
	// State is "absent" (this node has no folder in the set), "joining",
	// "join-refused", "active" or "unknown-version".
	State string
	// Changed is true when the pass wrote to the replicated store or to the
	// folder. A pass that changed nothing, on every node, is a settled set.
	Changed bool

	Published []string
	Fetched   []string
	Copied    []string // taken from bytes this folder already held under another name
	Deleted   []string
	Renamed   []Rename
	Conflicts []string // the names the losing copies were kept under

	Waiting   map[string][]string // path (or "join") -> nodes still to answer
	Rejected  map[string]string   // path -> which node is short, and by how much
	LocalOnly []string            // changes a receive-only folder keeps to itself
	Yielding  []string            // changes waiting for another node's open proposal on the same path
	Skipped   map[string]string   // path -> why this node cannot hold or read it
	Busy      []string            // files still being written
	Errors    []string
	JoinError string
}

func newReport(alias string) *Report {
	return &Report{Alias: alias, Waiting: map[string][]string{}, Rejected: map[string]string{}, Skipped: map[string]string{}}
}

func (r *Report) errf(format string, args ...any) {
	r.Errors = append(r.Errors, fmt.Sprintf(format, args...))
}

// view is one consistent-enough read of a set from the replicated store.
type view struct {
	folders  map[string]Folder // peer -> folder
	rawOwn   string
	entries  map[string]*Entry // path -> entry
	rawEntry map[string]string // path -> stored bytes, for compare-and-swap
	acks     map[string]map[string]Ack
	joinAcks map[string]map[string]Ack // joiner -> peer -> ack
	skipped  map[string]string
}

func (e *Engine) read(ctx context.Context, alias string) (*view, error) {
	v := &view{folders: map[string]Folder{}, entries: map[string]*Entry{}, rawEntry: map[string]string{},
		acks: map[string]map[string]Ack{}, joinAcks: map[string]map[string]Ack{}, skipped: map[string]string{}}
	raw, err := e.cfg.KV.Scan(ctx, FolderPrefix(alias))
	if err != nil {
		return nil, err
	}
	for key, val := range raw {
		pk, ok := ParseKey(key)
		if !ok {
			continue
		}
		if pk.PeerID == e.cfg.Self {
			v.rawOwn = val
		}
		f, err := DecodeFolder([]byte(val))
		if err != nil {
			if pk.PeerID == e.cfg.Self {
				return nil, err
			}
			continue // a folder this code cannot read is not counted on for anything
		}
		v.folders[pk.PeerID] = f
	}
	raw, err = e.cfg.KV.Scan(ctx, IndexPrefix(alias))
	if err != nil {
		return nil, err
	}
	for key, val := range raw {
		en, err := DecodeEntry([]byte(val))
		if err != nil {
			v.skipped[key] = err.Error()
			continue
		}
		if IndexKey(alias, en.Path) != key {
			v.skipped[key] = "entry is filed under a key that is not its path's"
			continue
		}
		v.entries[en.Path] = &en
		v.rawEntry[en.Path] = val
	}
	raw, err = e.cfg.KV.Scan(ctx, KeyPrefix+"ack/"+alias+"/")
	if err != nil {
		return nil, err
	}
	for key, val := range raw {
		pk, ok := ParseKey(key)
		a, err := DecodeAck([]byte(val))
		if !ok || err != nil {
			continue
		}
		if v.acks[pk.PathHash] == nil {
			v.acks[pk.PathHash] = map[string]Ack{}
		}
		v.acks[pk.PathHash][pk.PeerID] = a
	}
	raw, err = e.cfg.KV.Scan(ctx, KeyPrefix+"joinack/"+alias+"/")
	if err != nil {
		return nil, err
	}
	for key, val := range raw {
		pk, ok := ParseKey(key)
		a, err := DecodeAck([]byte(val))
		if !ok || err != nil {
			continue
		}
		if v.joinAcks[pk.Joiner] == nil {
			v.joinAcks[pk.Joiner] = map[string]Ack{}
		}
		v.joinAcks[pk.Joiner][pk.PeerID] = a
	}
	return v, nil
}

// storing lists the active folders that hold the set's files, leaving out one
// node (the proposer, or the joiner).
func (v *view) storing(except string) []string {
	var out []string
	for peer, f := range v.folders {
		if peer != except && f.State == FolderActive && f.Mode.Stores() {
			out = append(out, peer)
		}
	}
	sort.Strings(out)
	return out
}

func shortfall(peer string, a Ack) string {
	if a.Why != "" {
		return fmt.Sprintf("%s: %s", peer, a.Why)
	}
	return fmt.Sprintf("%s is short by %d bytes", peer, a.Short)
}

// Pass looks at one set once and does whatever that look calls for.
func (e *Engine) Pass(ctx context.Context, alias string) (*Report, error) {
	rep := newReport(alias)
	v, err := e.read(ctx, alias)
	if err != nil {
		if errors.Is(err, ErrUnknownVersion) {
			rep.State = "unknown-version"
			rep.errf("%v", err)
			return rep, nil
		}
		return rep, err
	}
	own, member := v.folders[e.cfg.Self]
	f := e.folder(alias)
	if !member {
		rep.State = "absent"
		if f != nil && f.lastJoin != "" {
			rep.State, rep.JoinError = "join-refused", f.lastJoin
		}
		return rep, nil
	}
	if f == nil {
		// Another member added this node. Give it a folder, if it can have one.
		if e.cfg.OpenStore == nil {
			rep.State = string(own.State)
			rep.errf("this node was added to %q but has nowhere to put it", alias)
			return rep, nil
		}
		store, err := e.cfg.OpenStore(alias, own.Label)
		if err != nil {
			rep.State = string(own.State)
			rep.errf("opening a folder for %q: %v", alias, err)
			return rep, nil
		}
		if err := e.Attach(alias, store); err != nil {
			return rep, err
		}
		f = e.folder(alias)
	}
	// Whose notes are these? "This file was in sync here" is a statement
	// about one membership. A node that left the set and came back -- by its
	// own Unshare and Share, or removed and added by another member -- holds
	// notes about a membership that ended, and acting on them turns every
	// file it no longer has into a delete for the whole set. So notes that
	// name another membership are dropped, and the folder meets the set as
	// if for the first time, which deletes nothing.
	//
	// Notes that name no membership were written before the field existed.
	// For an active folder they are adopted, so an upgrade changes nothing;
	// for a joining one they cannot be about this join and are dropped.
	membership := own.AddedAt + "|" + own.AddedBy
	f.mu.Lock()
	if f.state.Member != membership {
		if f.state.Member != "" || own.State == FolderJoining {
			f.state.Synced = map[string]Synced{}
		}
		f.state.Member = membership
	}
	f.mu.Unlock()

	for k, why := range v.skipped {
		rep.Skipped[k] = why
	}

	local, err := e.scanLocal(ctx, f, rep)
	if err != nil {
		return rep, err
	}

	if own.State == FolderJoining {
		rep.State = "joining"
		err := e.passJoin(ctx, f, v, own, local, rep)
		e.save(f, rep)
		return rep, err
	}
	rep.State = "active"
	f.lastJoin = ""

	e.answerJoins(ctx, f, v, own, rep)
	e.answerProposals(ctx, f, v, own, local, rep)
	e.driveProposals(ctx, f, v, local, rep)
	e.reconcile(ctx, f, v, own, local, rep)
	e.save(f, rep)
	return rep, nil
}

func (e *Engine) save(f *folder, rep *Report) {
	f.mu.Lock()
	err := e.cfg.State.Save(f.alias, f.state)
	f.mu.Unlock()
	if err != nil {
		rep.errf("saving local state: %v", err)
	}
}

type localFile struct {
	Local
	mtimeNS int64
}

// scanLocal lists the folder and hashes what changed since the last pass.
func (e *Engine) scanLocal(ctx context.Context, f *folder, rep *Report) (map[string]localFile, error) {
	infos, err := f.store.List(ctx)
	if err != nil {
		return nil, err
	}
	ignore := ParseIgnore("")
	for _, fi := range infos {
		if fi.Path == IgnoreFileName {
			if rc, err := f.store.Open(IgnoreFileName, 0); err == nil {
				b, _ := io.ReadAll(io.LimitReader(rc, 1<<20))
				rc.Close()
				ignore = ParseIgnore(string(b))
			}
		}
	}
	now := e.cfg.Now().UnixNano()
	out := map[string]localFile{}
	seen := map[string]bool{}
	var names []string
	for _, fi := range infos {
		p, err := NormalizePath(fi.Path)
		if err != nil {
			rep.Skipped[fi.Path] = err.Error()
			continue
		}
		if ignore.Match(p) {
			continue
		}
		names = append(names, p)
	}
	collide := CaseCollisions(names, f.store.Traits())
	for _, fi := range infos {
		p, err := NormalizePath(fi.Path)
		if err != nil || ignore.Match(p) {
			continue
		}
		if keeper, clash := collide[p]; clash {
			rep.Skipped[p] = fmt.Sprintf("differs from %q only by case, which this folder cannot tell apart", keeper)
			continue
		}
		seen[p] = true
		f.mu.Lock()
		cached, ok := f.state.Hashes[p]
		f.mu.Unlock()
		if ok && cached.Size == fi.Size && cached.MTimeNS == fi.MTimeNS {
			out[p] = localFile{Local: Local{SHA256: cached.SHA256, Size: fi.Size}, mtimeNS: fi.MTimeNS}
			continue
		}
		if e.cfg.Quiet > 0 && now-fi.MTimeNS < int64(e.cfg.Quiet) {
			rep.Busy = append(rep.Busy, p)
			if ok { // go on treating it as the version last hashed
				out[p] = localFile{Local: Local{SHA256: cached.SHA256, Size: cached.Size}, mtimeNS: cached.MTimeNS}
			}
			continue
		}
		digest, size, err := hashFile(f.store, p)
		if err != nil {
			rep.Skipped[p] = "could not be read: " + err.Error()
			continue
		}
		f.mu.Lock()
		f.state.Hashes[p] = HashEntry{Size: fi.Size, MTimeNS: fi.MTimeNS, SHA256: digest}
		f.mu.Unlock()
		out[p] = localFile{Local: Local{SHA256: digest, Size: size}, mtimeNS: fi.MTimeNS}
	}
	f.mu.Lock()
	for p := range f.state.Hashes {
		if !seen[p] {
			delete(f.state.Hashes, p)
		}
	}
	f.mu.Unlock()
	sort.Strings(rep.Busy)
	return out, nil
}

func hashFile(s Store, p string) (digest string, size int64, err error) {
	rc, err := s.Open(p, 0)
	if err != nil {
		return "", 0, err
	}
	defer rc.Close()
	h := sha256.New()
	n, err := io.Copy(h, rc)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func holdsDigest(local map[string]localFile, digest string) bool {
	for _, lf := range local {
		if lf.SHA256 == digest {
			return true
		}
	}
	return false
}

// promisedTotal is the room this node has said yes to and not yet filled.
func (f *folder) promisedTotal(exceptHash string) int64 {
	var sum int64
	for h, p := range f.promised {
		if h != exceptHash {
			sum += p.size
		}
	}
	return sum
}

// passJoin carries this node's own join through the space check, in both
// directions, before a single file moves.
func (e *Engine) passJoin(ctx context.Context, f *folder, v *view, own Folder, local map[string]localFile, rep *Report) error {
	setFiles := map[string]Version{}
	for p, en := range v.entries {
		if c := en.Committed(); c != nil {
			setFiles[p] = *c
		}
	}
	mine := map[string]Version{}
	if own.Mode.Publishes() {
		for p, lf := range local {
			mine[p] = Version{SHA256: lf.SHA256, Size: lf.Size}
		}
	}
	brings, receives := JoinNeeds(setFiles, mine)
	if !own.Mode.Stores() {
		receives = 0
	} else if !own.Mode.Publishes() {
		// A receive-only folder keeps its own files, so it needs room for
		// everything the set holds that it does not already have by digest.
		have := map[string]bool{}
		for _, lf := range local {
			have[lf.SHA256] = true
		}
		receives = 0
		for _, c := range setFiles {
			if !c.Deleted && !have[c.SHA256] {
				receives += c.Size
			}
		}
	}

	withdraw := func(why string) error {
		ops := []Op{{Kind: OpIfEquals, Key: FolderKey(f.alias, e.cfg.Self), Value: v.rawOwn},
			{Kind: OpDelete, Key: FolderKey(f.alias, e.cfg.Self)}}
		for peer := range v.joinAcks[e.cfg.Self] {
			ops = append(ops, Op{Kind: OpDelete, Key: JoinAckKey(f.alias, e.cfg.Self, peer)})
		}
		if _, err := e.txn(ctx, f.alias, ops...); err != nil {
			return err
		}
		f.lastJoin = why
		rep.State, rep.JoinError, rep.Changed = "join-refused", why, true
		return nil
	}

	// This node's own half: has it room for what the set holds?
	if receives > 0 {
		free, total := f.store.Free()
		if ok, short, why := CanHold(free, 0, total, receives); !ok {
			return withdraw("joining needs room here: " + shortfall(e.cfg.Self, Ack{Short: short, Why: why}))
		}
	}

	// Say what this node would bring, so the others can answer.
	if own.Brings != brings {
		own.Brings = brings
		raw, err := own.Encode()
		if err != nil {
			return err
		}
		ops := []Op{{Kind: OpIfEquals, Key: FolderKey(f.alias, e.cfg.Self), Value: v.rawOwn},
			{Kind: OpSet, Key: FolderKey(f.alias, e.cfg.Self), Value: string(raw)}}
		for peer := range v.joinAcks[e.cfg.Self] { // answers to an older figure are void
			ops = append(ops, Op{Kind: OpDelete, Key: JoinAckKey(f.alias, e.cfg.Self, peer)})
		}
		applied, err := e.txn(ctx, f.alias, ops...)
		if err != nil {
			return err
		}
		rep.Changed = rep.Changed || applied
		if waitFor := v.storing(e.cfg.Self); len(waitFor) > 0 {
			rep.Waiting["join"] = waitFor
			return nil
		}
		if !applied {
			return nil
		}
		v.rawOwn = string(raw)
		v.joinAcks[e.cfg.Self] = nil
	}

	verdict := Tally(joinRev(brings), v.storing(e.cfg.Self), v.joinAcks[e.cfg.Self])
	switch verdict.Outcome {
	case OutcomeWait:
		rep.Waiting["join"] = verdict.Waiting
		return nil
	case OutcomeReject:
		return withdraw("the set has no room for what this folder brings: " + shortfall(verdict.Refuser, verdict.Refusal))
	}
	own.State, own.Brings = FolderActive, 0
	raw, err := own.Encode()
	if err != nil {
		return err
	}
	ops := []Op{{Kind: OpIfEquals, Key: FolderKey(f.alias, e.cfg.Self), Value: v.rawOwn},
		{Kind: OpSet, Key: FolderKey(f.alias, e.cfg.Self), Value: string(raw)}}
	for peer := range v.joinAcks[e.cfg.Self] {
		ops = append(ops, Op{Kind: OpDelete, Key: JoinAckKey(f.alias, e.cfg.Self, peer)})
	}
	applied, err := e.txn(ctx, f.alias, ops...)
	if err != nil {
		return err
	}
	if applied {
		rep.State, rep.Changed = "active", true
	}
	return nil
}

// joinRev ties a join answer to the figure it answered: an answer to an
// earlier estimate of what the joiner brings is not an answer to this one.
func joinRev(brings int64) int64 { return brings + 1 }

// answerJoins says whether this node has room for what each joining node
// would bring.
func (e *Engine) answerJoins(ctx context.Context, f *folder, v *view, own Folder, rep *Report) {
	if !own.Mode.Stores() {
		return
	}
	for peer, jf := range v.folders {
		if peer == e.cfg.Self || jf.State != FolderJoining || jf.Brings < 0 {
			continue
		}
		rev := joinRev(jf.Brings)
		if a, ok := v.joinAcks[peer][e.cfg.Self]; ok && a.Rev == rev {
			continue
		}
		free, total := f.store.Free()
		f.mu.Lock()
		promised := f.promisedTotal("")
		f.mu.Unlock()
		raw, err := AnswerFor(rev, free, promised, total, jf.Brings).Encode()
		if err != nil {
			rep.errf("%v", err)
			continue
		}
		if _, err := e.txn(ctx, f.alias, Op{Kind: OpSet, Key: JoinAckKey(f.alias, peer, e.cfg.Self), Value: string(raw)}); err != nil {
			rep.errf("answering %s's join: %v", peer, err)
			continue
		}
		rep.Changed = true
	}
}

// answerProposals says whether this node has room for each proposed file,
// and keeps that room promised until the file arrives or the proposal dies.
func (e *Engine) answerProposals(ctx context.Context, f *folder, v *view, own Folder, local map[string]localFile, rep *Report) {
	f.mu.Lock()
	for h, p := range f.promised {
		keep := false
		for path, en := range v.entries {
			if PathHash(path) != h || en.Rev != p.rev || en.State == EntryRejected {
				continue
			}
			s, synced := f.state.Synced[path]
			keep = !(en.State == EntryCommitted && synced && s.Rev == en.Rev)
		}
		if !keep {
			delete(f.promised, h)
		}
	}
	f.mu.Unlock()
	if !own.Mode.Stores() {
		return
	}
	paths := make([]string, 0, len(v.entries))
	for p := range v.entries {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, path := range paths {
		en := v.entries[path]
		if en.State != EntryProposed || en.By == e.cfg.Self {
			continue
		}
		h := PathHash(path)
		if a, ok := v.acks[h][e.cfg.Self]; ok && a.Rev == en.Rev {
			continue
		}
		free, total := f.store.Free()
		f.mu.Lock()
		promised := f.promisedTotal(h)
		f.mu.Unlock()
		a := AnswerFor(en.Rev, free, promised, total, en.Size)
		have := holdsDigest(local, en.SHA256)
		if have {
			// The bytes are already in this folder under some name (a rename,
			// or a copy). Taking them under this one is a local copy that is
			// made before the old name goes, so ask for room only if there
			// is none for even that; a folder that cannot say how much room
			// it has can still say yes to bytes it already holds.
			a = Ack{V: RecordVersion, Rev: en.Rev, OK: true}
		}
		raw, err := a.Encode()
		if err != nil {
			rep.errf("%v", err)
			continue
		}
		// The answer is only worth writing against the proposal it answers.
		applied, err := e.txn(ctx, f.alias,
			Op{Kind: OpIfEquals, Key: IndexKey(f.alias, path), Value: v.rawEntry[path]},
			Op{Kind: OpSet, Key: AckKey(f.alias, path, e.cfg.Self), Value: string(raw)})
		if err != nil {
			rep.errf("answering the proposal for %q: %v", path, err)
			continue
		}
		if applied {
			rep.Changed = true
			if a.OK && !have {
				f.mu.Lock()
				f.promised[h] = promise{rev: en.Rev, size: en.Size}
				f.mu.Unlock()
			}
		}
	}
}

// driveProposals commits or rejects this node's own proposals once the
// answers are in.
func (e *Engine) driveProposals(ctx context.Context, f *folder, v *view, local map[string]localFile, rep *Report) {
	for path, en := range v.entries {
		if en.State != EntryProposed || en.By != e.cfg.Self {
			continue
		}
		// A proposal is only carried for the bytes it was made for. If the
		// file has changed or gone since, reconcile replaces the proposal.
		if lf, ok := local[path]; !ok || lf.SHA256 != en.SHA256 {
			continue
		}
		h := PathHash(path)
		verdict := Tally(en.Rev, v.storing(e.cfg.Self), v.acks[h])
		if verdict.Outcome == OutcomeWait {
			rep.Waiting[path] = verdict.Waiting
			continue
		}
		next := *en
		if verdict.Outcome == OutcomeCommit {
			next.State, next.Prev = EntryCommitted, nil
		} else {
			next.State = EntryRejected
		}
		raw, err := next.Encode()
		if err != nil {
			rep.errf("%v", err)
			continue
		}
		ops := []Op{{Kind: OpIfEquals, Key: IndexKey(f.alias, path), Value: v.rawEntry[path]},
			{Kind: OpSet, Key: IndexKey(f.alias, path), Value: string(raw)}}
		for peer := range v.acks[h] {
			ops = append(ops, Op{Kind: OpDelete, Key: AckKey(f.alias, path, peer)})
		}
		applied, err := e.txn(ctx, f.alias, ops...)
		if err != nil {
			rep.errf("settling the proposal for %q: %v", path, err)
			continue
		}
		if !applied {
			continue
		}
		rep.Changed = true
		v.entries[path], v.rawEntry[path] = &next, string(raw)
		if verdict.Outcome == OutcomeReject {
			f.mu.Lock()
			f.refusals[path] = shortfall(verdict.Refuser, verdict.Refusal)
			f.mu.Unlock()
		}
	}
}

func peerKey(peerID string) string {
	sum := sha256.Sum256([]byte(peerID))
	return hex.EncodeToString(sum[:4])
}

// reconcile decides and acts, one path at a time.
func (e *Engine) reconcile(ctx context.Context, f *folder, v *view, own Folder, local map[string]localFile, rep *Report) {
	busy := map[string]bool{}
	for _, p := range rep.Busy {
		busy[p] = true
	}
	f.mu.Lock()
	all := map[string]bool{}
	for p := range local {
		all[p] = true
	}
	for p := range v.entries {
		all[p] = true
	}
	for p := range f.state.Synced {
		all[p] = true
	}
	synced := map[string]Synced{}
	for p, s := range f.state.Synced {
		synced[p] = s
	}
	f.mu.Unlock()
	paths := make([]string, 0, len(all))
	for p := range all {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	setSynced := func(path string, s Synced) {
		f.mu.Lock()
		f.state.Synced[path] = s
		f.mu.Unlock()
	}
	traits := f.store.Traits()
	deletes, fetches := map[string]string{}, map[string]string{}
	var conflicts []string

	for _, path := range paths {
		if busy[path] || rep.Skipped[path] != "" {
			continue
		}
		var lp *Local
		if lf, ok := local[path]; ok {
			l := lf.Local
			lp = &l
		}
		var sp *Synced
		if s, ok := synced[path]; ok {
			sp = &s
		}
		en := v.entries[path]
		if en != nil && en.State == EntryProposed && en.By != e.cfg.Self {
			if _, member := v.folders[en.By]; !member {
				// Its proposer has left the set and will never settle it.
				// Nobody must wait on it: it counts as refused.
				gone := *en
				gone.State = EntryRejected
				en = &gone
			}
		}
		act := Decide(lp, sp, en, e.cfg.Self, own.Mode)
		if act == ActRejected {
			f.mu.Lock()
			again := f.retry[path]
			delete(f.retry, path)
			f.mu.Unlock()
			if again {
				act = ActPublish
			}
		}
		committed := en.Committed()
		switch act {
		case ActNothing:
			if sp != nil && sp.Deleted && en == nil {
				f.mu.Lock()
				delete(f.state.Synced, path)
				f.mu.Unlock()
			}
		case ActAdopt:
			setSynced(path, Synced{Rev: committed.Rev, SHA256: committed.SHA256, Deleted: committed.Deleted})
			rep.Changed = true
		case ActLocalOnly:
			rep.LocalOnly = append(rep.LocalOnly, path)
		case ActWait:
			if _, listed := rep.Waiting[path]; !listed {
				rep.Waiting[path] = nil
			}
		case ActYield:
			rep.Yielding = append(rep.Yielding, path)
		case ActRejected:
			f.mu.Lock()
			why := f.refusals[path]
			f.mu.Unlock()
			if why == "" {
				why = "a node of the set had no room for it"
			}
			rep.Rejected[path] = why
		case ActPublish:
			lf := local[path]
			next := Entry{Path: path, SHA256: lf.SHA256, Size: lf.Size, MTime: lf.mtimeNS / int64(time.Millisecond),
				Rev: 1, By: e.cfg.Self, State: EntryCommitted}
			if en != nil {
				next.Rev = en.Rev + 1
			}
			if NeedsAcks(committed, lf.Size, false) && len(v.storing(e.cfg.Self)) > 0 {
				next.State, next.Prev = EntryProposed, committed
			}
			if e.put(ctx, f, v, path, next, rep) {
				f.mu.Lock()
				delete(f.refusals, path)
				f.mu.Unlock()
				if next.State == EntryCommitted {
					setSynced(path, Synced{Rev: next.Rev, SHA256: next.SHA256})
					rep.Published = append(rep.Published, path)
				} else {
					rep.Waiting[path] = v.storing(e.cfg.Self)
				}
			}
		case ActPublishDelete:
			if sp != nil && movingAway(v, e.cfg.Self, sp.SHA256) {
				// The file was renamed here, and the new name is still a
				// proposal. Deleting the old name now would take the bytes
				// away from every node before the new name can use them, so
				// the delete waits for the proposal to settle.
				rep.Yielding = append(rep.Yielding, path)
				continue
			}
			next := Entry{Path: path, Rev: en.Rev + 1, By: e.cfg.Self, Deleted: true, State: EntryCommitted}
			if e.put(ctx, f, v, path, next, rep) {
				setSynced(path, Synced{Rev: next.Rev, Deleted: true})
				rep.Published = append(rep.Published, path)
			}
		case ActDeleteLocal:
			deletes[path] = lp.SHA256
		case ActFetch:
			if why := NameProblem(path, traits); why != "" {
				rep.Skipped[path] = why
				continue
			}
			fetches[path] = committed.SHA256
		case ActConflict:
			if why := NameProblem(path, traits); why != "" {
				rep.Skipped[path] = why
				continue
			}
			conflicts = append(conflicts, path)
		}
	}

	// A file the set moved is moved here too; no bytes travel.
	for _, r := range PairRenames(deletes, fetches) {
		if err := f.store.Rename(r.From, r.To); err != nil {
			continue // fall back to a delete and a fetch, below
		}
		from, to := v.entries[r.From].Committed(), v.entries[r.To].Committed()
		setSynced(r.From, Synced{Rev: from.Rev, Deleted: true})
		setSynced(r.To, Synced{Rev: to.Rev, SHA256: to.SHA256})
		delete(deletes, r.From)
		delete(fetches, r.To)
		rep.Renamed = append(rep.Renamed, r)
		rep.Changed = true
	}
	for _, path := range sortedKeys(deletes) {
		if err := f.store.Remove(path); err != nil {
			rep.errf("deleting %q: %v", path, err)
			continue
		}
		setSynced(path, Synced{Rev: v.entries[path].Committed().Rev, Deleted: true})
		rep.Deleted = append(rep.Deleted, path)
		rep.Changed = true
	}
	for _, path := range conflicts {
		kept := ConflictName(path, peerKey(e.cfg.Self), e.cfg.Now())
		if err := f.store.Rename(path, kept); err != nil {
			rep.errf("keeping the local copy of %q: %v", path, err)
			continue
		}
		rep.Conflicts = append(rep.Conflicts, kept)
		rep.Changed = true
		fetches[path] = v.entries[path].Committed().SHA256
	}
	for _, path := range sortedKeys(fetches) {
		c := v.entries[path].Committed()
		if from := localCopyOf(local, deletes, c.SHA256, path); from != "" && e.copyLocal(f, from, path, *c) == nil {
			setSynced(path, Synced{Rev: c.Rev, SHA256: c.SHA256})
			rep.Copied = append(rep.Copied, path)
			rep.Changed = true
			continue
		}
		if err := e.fetch(ctx, f, v, path, *c); err != nil {
			rep.errf("fetching %q: %v", path, err)
			continue
		}
		setSynced(path, Synced{Rev: c.Rev, SHA256: c.SHA256})
		rep.Fetched = append(rep.Fetched, path)
		rep.Changed = true
	}
	sort.Strings(rep.LocalOnly)
}

// movingAway reports whether this node has an open proposal for exactly
// these bytes under some name -- the sign of a rename in progress.
func movingAway(v *view, self, digest string) bool {
	if digest == "" {
		return false
	}
	for _, en := range v.entries {
		if en.State == EntryProposed && en.By == self && en.SHA256 == digest {
			return true
		}
	}
	return false
}

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// put writes an index entry if, and only if, the entry it was decided
// against is still the one in the store. Losing that race is ordinary: the
// next pass decides again against what won.
func (e *Engine) put(ctx context.Context, f *folder, v *view, path string, next Entry, rep *Report) bool {
	raw, err := next.Encode()
	if err != nil {
		rep.errf("%q: %v", path, err)
		return false
	}
	key := IndexKey(f.alias, path)
	pre := Op{Kind: OpIfAbsent, Key: key}
	if old, ok := v.rawEntry[path]; ok {
		pre = Op{Kind: OpIfEquals, Key: key, Value: old}
	}
	ops := []Op{pre, {Kind: OpSet, Key: key, Value: string(raw)}}
	for peer := range v.acks[PathHash(path)] { // answers to the entry being replaced are void
		ops = append(ops, Op{Kind: OpDelete, Key: AckKey(f.alias, path, peer)})
	}
	applied, err := e.txn(ctx, f.alias, ops...)
	if err != nil {
		rep.errf("publishing %q: %v", path, err)
		return false
	}
	if applied {
		rep.Changed = true
		v.entries[path], v.rawEntry[path] = &next, string(raw)
	}
	return applied
}
