package kvctl

import (
	"context"
	"fmt"
	"time"

	"github.com/gofsd/libp2p-kv-raft/pkg/logrecord"
	"github.com/gofsd/libp2p-kv-raft/pkg/registry"
	"github.com/gofsd/libp2p-kv-raft/pkg/shmclient"
	"github.com/gofsd/libp2p-kv-raft/pkg/shmevent"
)

// This file implements the group-based ACL catalog: Group (id, name),
// Command (id, name, peer_id -- where it may be executed), GroupCommand
// (a many-to-many command<->group link, replacing an earlier one-group-
// per-command field), and PeerGroup (a peer's group membership,
// replacing an earlier confirmed-permit-under-a-synthetic-kind
// convention) -- all daemon-enforced shmevent.SystemKeyPrefix records
// (see shmevent.KindGroup's doc comment in pkg/shmevent/system.go), not
// the pkg/logrecord convention this file used before. Any single current
// raft voter may create/update/delete any of these four kinds directly
// (no second-voter confirmation, see shmevent.EventGroupPut's doc
// comment) -- and pkg/daemon itself enforces that, unlike the old scheme,
// which nothing outside these bindings independently checked.
//
// dispatch.go's SubmitCommand/CommandRequest/CommandLog machinery is
// unaffected by this file: it's a separate, still pkg/logrecord-based
// mechanism (a durable request+response conversation, not ACL
// configuration) that now keys off commandID alone instead of groupID,
// and gates on isPermittedForCommand (this file) instead of group
// participation.

// openCurrentSession opens a pkg/shmclient.Session for the registry's
// current node, alongside its own peer id (needed as AuthorPeerID for
// dispatch.go's logrecord writes) -- the registry.Open+reg.Current()+
// shmclient.Open sequence every other kvctl function already repeats per
// call, factored out here because catalog.go/dispatch.go's functions call
// it many times each. A *shmclient.Session has no Close/teardown to worry
// about (see its own doc comment) -- it's just a signing key holder for
// per-call shmring round trips, safe to open fresh on every call the way
// kvctl's existing functions already do.
func openCurrentSession(ctx context.Context) (sess *shmclient.Session, selfPeerID string, err error) {
	reg, err := registry.Open()
	if err != nil {
		return nil, "", err
	}
	peerID, err := reg.Current()
	if err != nil {
		return nil, "", err
	}
	sess, err = shmclient.Open(ctx, peerID)
	if err != nil {
		return nil, "", fmt.Errorf("kvctl: open session: %w", err)
	}
	return sess, peerID, nil
}

// maxCatalogIDLen bounds Group/Command ids (validateCatalogID) and every
// pkg/logrecord unitID dispatch.go's still-logrecord-based mechanism
// writes -- kindPrefixBounds's fixed-width upper bound is built from this
// same constant, so it's provably wide enough to cover every possible key
// under a kind regardless of which unitIDs actually exist.
const maxCatalogIDLen = 256

func validateCatalogID(id string) error {
	if id == "" {
		return fmt.Errorf("kvctl: id must not be empty")
	}
	if len(id) > maxCatalogIDLen {
		return fmt.Errorf("kvctl: id exceeds %d bytes", maxCatalogIDLen)
	}
	return nil
}

// revisionHistory is scanRevisions' result: a unitID's latest revision,
// plus who/when first created it (kept separately since "latest"
// overwrites Timestamp/AuthorPeerID on every update). Used by
// dispatch.go's still-logrecord-based CommandRequest/CommandLog
// machinery -- Group/Command themselves no longer use it (see this file's
// doc comment).
type revisionHistory struct {
	latest    logrecord.Record
	createdAt time.Time
	createdBy string
	found     bool
}

// scanRevisions folds every logrecord.Record for (kind, unitID) down to
// its latest revision.
func scanRevisions(ctx context.Context, sess *shmclient.Session, kind, unitID string) (revisionHistory, error) {
	lo, hi := logrecord.ScanBounds(kind, unitID, time.Unix(0, 0), time.Now())
	var h revisionHistory
	pairs, err := sess.ScanRange(ctx, lo, hi, 0, 0, shmclient.RangeOrderAsc)
	if err != nil {
		return revisionHistory{}, err
	}
	for _, p := range pairs {
		rec, err := logrecord.Decode(p.Value)
		if err != nil {
			return revisionHistory{}, err
		}
		if !h.found {
			h.createdAt = rec.Timestamp
			h.createdBy = rec.AuthorPeerID
		}
		h.latest = rec
		h.found = true
	}
	return h, nil
}

// kindPrefixBounds returns the [lo, hi] key range covering every record
// of the given kind, across every unitID and timestamp -- the shared
// bound construction behind listUnitIDs and ListExecutionsByPeer's
// per-kind prefix scans.
func kindPrefixBounds(kind string) (lo, hi []byte) {
	prefix := logrecord.KindPrefix(kind)
	lo = prefix
	hi = make([]byte, len(prefix)+2+maxCatalogIDLen+8+8)
	copy(hi, prefix)
	for i := len(prefix); i < len(hi); i++ {
		hi[i] = 0xFF
	}
	return lo, hi
}

// unitIDPageSize is listUnitIDs' page: large enough to cover many units per
// round trip when each has few records, small enough not to read hundreds of
// one unit's revisions that the skip to the next unit would have avoided.
const unitIDPageSize = 64

// listUnitIDs enumerates every distinct unitID that has ever logged a
// record of kind (see logrecord.KindPrefix), in ascending key order --
// multiple revisions of the same unitID are deduplicated, keeping
// first-seen order.
func listUnitIDs(ctx context.Context, sess *shmclient.Session, kind string) ([]string, error) {
	lo, hi := kindPrefixBounds(kind)

	seen := map[string]bool{}
	var ids []string
	for {
		page, more, _, err := sess.ListRangePage(ctx, lo, hi, unitIDPageSize, false)
		if err != nil {
			return nil, err
		}
		for _, p := range page {
			_, unitID, _, err := logrecord.ParseKey(p.Key)
			if err != nil {
				return nil, err
			}
			if !seen[unitID] {
				seen[unitID] = true
				ids = append(ids, unitID)
			}
		}
		if !more || len(page) == 0 {
			return ids, nil
		}
		// Skip the rest of the last unit's revisions rather than paging through them: this
		// function wants distinct unitIDs, and every further record of that one would be
		// deduplicated away by the map above after being paid for in full. See
		// logrecord.AfterUnit for why the skip cannot run past a neighbouring unit, and for the
		// measurement that made it worth doing.
		last := page[len(page)-1].Key
		if next := logrecord.AfterUnit(last); next != nil {
			lo = next
			continue
		}
		lo = append(append([]byte{}, last...), 0x00)
	}
}

// appendRecord builds and appends one logrecord.Record, attributed to
// authorPeerID -- the shared tail end every dispatch.go write in this
// package reduces to.
func appendRecord(ctx context.Context, sess *shmclient.Session, kind, unitID, authorPeerID string, fields map[string]string, narrative string) error {
	rnd, err := logrecord.NewRand()
	if err != nil {
		return fmt.Errorf("kvctl: %w", err)
	}
	ts := time.Now()
	key, err := logrecord.BuildKey(kind, unitID, ts, rnd)
	if err != nil {
		return fmt.Errorf("kvctl: %w", err)
	}
	rec := logrecord.Record{
		Kind:         kind,
		UnitID:       unitID,
		Timestamp:    ts,
		AuthorPeerID: authorPeerID,
		Fields:       fields,
		Narrative:    narrative,
	}
	value, err := rec.Encode()
	if err != nil {
		return fmt.Errorf("kvctl: %w", err)
	}
	if err := sess.LogAppend(ctx, key, value); err != nil {
		return fmt.Errorf("kvctl: %w", err)
	}
	return nil
}

// Group is a named container Commands can be linked to via
// CreateGroupCommand -- peers become permitted to submit/execute a
// command by being added to a group linked to it (AddPeerToGroup), or
// unconditionally if Public is true (see isPermittedForCommand).
type Group struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Public bool   `json:"public"`
}

// systemKeyIDOffset is how many leading bytes of a shmevent.SystemKey
// (kind + status placeholder) precede the trailing ID field on a
// GroupKey/CommandKey/ClusterMemberKey -- mirrors ListClusterMembers'
// own key[3:] slicing in cluster_list.go.
const systemKeyIDOffset = 3

// PutGroup implements `mage creategroup`/`mage updategroup <id> <name>
// <public>`: creates or updates (single step -- see shmevent.KindGroup's
// doc comment) the Group record id=name on the current node, granting
// unconditional access to its linked commands to any peer if public is
// true (see isPermittedForCommand). Only a current raft voter may do
// this; pkg/daemon rejects it otherwise.
func PutGroup(id, name string, public bool) error {
	if err := validateCatalogID(id); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return err
	}
	if err := sess.PutGroup(ctx, id, name, public); err != nil {
		return fmt.Errorf("kvctl: put group: %w", err)
	}
	return nil
}

// DeleteGroup implements `mage deletegroup <id>`: deletes Group id,
// cascading to every GroupCommand/PeerGroup record referencing it (see
// kvfsm.OpCascadeDelete). Only a current raft voter may do this.
func DeleteGroup(id string) error {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return err
	}
	if err := sess.DeleteGroup(ctx, id); err != nil {
		return fmt.Errorf("kvctl: delete group: %w", err)
	}
	return nil
}

// GetGroup implements `mage getgroup <id>`.
func GetGroup(id string) (Group, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return Group{}, err
	}
	value, err := sess.Get(ctx, string(shmevent.GroupKey([]byte(id))))
	if err != nil {
		return Group{}, fmt.Errorf("kvctl: group %s not found", id)
	}
	name, public, err := shmevent.DecodeGroupPayload([]byte(value))
	if err != nil {
		return Group{}, fmt.Errorf("kvctl: decode group %s: %w", id, err)
	}
	return Group{ID: id, Name: name, Public: public}, nil
}

// ListGroups implements `mage listgroups`: returns every Group (nil, not
// an error, when none exist).
func ListGroups() ([]Group, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return nil, err
	}
	lo, hi := shmevent.GroupKeyBounds()
	var groups []Group
	pairs, err := sess.ScanRange(ctx, lo, hi, 0, 0, shmclient.RangeOrderAsc)
	if err != nil {
		return nil, fmt.Errorf("kvctl: list groups: %w", err)
	}
	for _, p := range pairs {
		if len(p.Key) < systemKeyIDOffset {
			return nil, fmt.Errorf("kvctl: malformed group key %x", p.Key)
		}
		name, public, err := shmevent.DecodeGroupPayload(p.Value)
		if err != nil {
			return nil, fmt.Errorf("kvctl: decode group %x: %w", p.Key, err)
		}
		groups = append(groups, Group{ID: string(p.Key[systemKeyIDOffset:]), Name: name, Public: public})
	}
	return groups, nil
}

// Command is a single submittable/executable operation: PeerID is where
// it runs, gated by whichever groups it's linked to (CreateGroupCommand).
type Command struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	PeerID string `json:"peer_id"`
	// Spec is the command's form definition, verbatim as stored -- empty for
	// a command that has none (every command predating the field, and any
	// created without one). Opaque here; see PutCommandWithSpec.
	Spec string `json:"spec,omitempty"`
}

// PutCommand implements `mage createcommand`/`mage updatecommand <id>
// <name> <peerID>`: creates or updates the Command record
// id={name, peerID}. Only a current raft voter may do this.
func PutCommand(id, name, peerID string) error {
	return PutCommandWithSpec(id, name, peerID, "")
}

// PutCommandWithSpec implements `mage createcommand <id> <name> [peerID]
// [specJSON]`: creates or updates the Command record id={name, peerID, spec}.
// Only a current raft voter may do this.
//
// peerID may be empty, unlike before: a command definition can exist before
// anyone has decided which station runs it. Dispatch is where that becomes an
// error -- SubmitCommand needs a target and says so -- rather than here,
// which would make it impossible to define a command set ahead of deploying
// the devices that serve it.
//
// spec is opaque: a client's form definition, stored and replicated verbatim.
// This package deliberately doesn't parse or validate it, because every
// validation rule it invented would be a wire change the moment an
// application wanted a field kind this repo had never heard of.
func PutCommandWithSpec(id, name, peerID, spec string) error {
	if err := validateCatalogID(id); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return err
	}
	if err := sess.PutCommandWithSpec(ctx, id, name, []byte(peerID), []byte(spec)); err != nil {
		return fmt.Errorf("kvctl: put command: %w", err)
	}
	return nil
}

// ClearCommandSpec implements `mage clearcommandspec <id> <name> <peerID|"">`:
// removes a command's form definition while keeping the command itself. A
// plain updatecommand no longer does this -- it preserves the stored spec, so
// that renaming a command doesn't silently discard one.
func ClearCommandSpec(id, name, peerID string) error {
	if err := validateCatalogID(id); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return err
	}
	if err := sess.ClearCommandSpec(ctx, id, name, []byte(peerID)); err != nil {
		return fmt.Errorf("kvctl: clear command spec: %w", err)
	}
	return nil
}

// DeleteCommand implements `mage deletecommand <id>`: deletes Command id,
// cascading to every GroupCommand record referencing it. Only a current
// raft voter may do this.
func DeleteCommand(id string) error {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return err
	}
	if err := sess.DeleteCommand(ctx, id); err != nil {
		return fmt.Errorf("kvctl: delete command: %w", err)
	}
	return nil
}

// GetCommand implements `mage getcommand <id>`.
func GetCommand(id string) (Command, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return Command{}, err
	}
	value, err := sess.Get(ctx, string(shmevent.CommandKey([]byte(id))))
	if err != nil {
		return Command{}, fmt.Errorf("kvctl: command %s not found", id)
	}
	name, peerID, spec, err := shmevent.DecodeCommandPayloadFull([]byte(value))
	if err != nil {
		return Command{}, fmt.Errorf("kvctl: decode command %s: %w", id, err)
	}
	return Command{ID: id, Name: name, PeerID: string(peerID), Spec: string(spec)}, nil
}

// ListCommands implements `mage listcommands`: returns every Command
// (nil, not an error, when none exist).
func ListCommands() ([]Command, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return nil, err
	}
	lo, hi := shmevent.CommandKeyBounds()
	var commands []Command
	pairs, err := sess.ScanRange(ctx, lo, hi, 0, 0, shmclient.RangeOrderAsc)
	if err != nil {
		return nil, fmt.Errorf("kvctl: list commands: %w", err)
	}
	for _, p := range pairs {
		if len(p.Key) < systemKeyIDOffset {
			return nil, fmt.Errorf("kvctl: malformed command key %x", p.Key)
		}
		id := string(p.Key[systemKeyIDOffset:])
		name, peerID, spec, err := shmevent.DecodeCommandPayloadFull(p.Value)
		if err != nil {
			return nil, fmt.Errorf("kvctl: list commands: decode %s: %w", id, err)
		}
		commands = append(commands, Command{ID: id, Name: name, PeerID: string(peerID), Spec: string(spec)})
	}
	return commands, nil
}

// Station is a device's operational description -- what it's called and
// whatever attributes an application attaches to it -- keyed by its peer id.
// See shmevent.KindStation for why this is separate from cluster membership.
type Station struct {
	PeerID string `json:"peer_id"`
	Name   string `json:"name"`
	// Attrs is opaque, verbatim as stored (JSON, in practice).
	Attrs string `json:"attrs,omitempty"`
}

// PutStation implements `mage createstation`/`mage updatestation <peerID>
// <name> [attrsJSON]`: creates or updates the station description for
// peerID. Only a current raft voter may do this -- a device cannot name
// itself, the same rule the rest of this catalog follows.
func PutStation(peerID, name, attrs string) error {
	if peerID == "" {
		return fmt.Errorf("kvctl: station peer_id must not be empty")
	}
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return err
	}
	if err := sess.PutStation(ctx, []byte(peerID), name, []byte(attrs)); err != nil {
		return fmt.Errorf("kvctl: put station: %w", err)
	}
	return nil
}

// DeleteStation implements `mage deletestation <peerID>`.
func DeleteStation(peerID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return err
	}
	if err := sess.DeleteStation(ctx, []byte(peerID)); err != nil {
		return fmt.Errorf("kvctl: delete station: %w", err)
	}
	return nil
}

// GetStation implements `mage getstation <peerID>`.
func GetStation(peerID string) (Station, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return Station{}, err
	}
	value, err := sess.Get(ctx, string(shmevent.StationKey([]byte(peerID))))
	if err != nil {
		return Station{}, fmt.Errorf("kvctl: station %s not found", peerID)
	}
	name, attrs, err := shmevent.DecodeStationPayload([]byte(value))
	if err != nil {
		return Station{}, fmt.Errorf("kvctl: decode station %s: %w", peerID, err)
	}
	return Station{PeerID: peerID, Name: name, Attrs: string(attrs)}, nil
}

// ListStations implements `mage liststations`: returns every station
// description (nil, not an error, when none exist).
func ListStations() ([]Station, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return nil, err
	}
	lo, hi := shmevent.StationKeyBounds()
	var stations []Station
	pairs, err := sess.ScanRange(ctx, lo, hi, 0, 0, shmclient.RangeOrderAsc)
	if err != nil {
		return nil, fmt.Errorf("kvctl: list stations: %w", err)
	}
	for _, p := range pairs {
		if len(p.Key) < systemKeyIDOffset {
			return nil, fmt.Errorf("kvctl: malformed station key %x", p.Key)
		}
		peerID := string(p.Key[systemKeyIDOffset:])
		name, attrs, err := shmevent.DecodeStationPayload(p.Value)
		if err != nil {
			return nil, fmt.Errorf("kvctl: list stations: decode %s: %w", peerID, err)
		}
		stations = append(stations, Station{PeerID: peerID, Name: name, Attrs: string(attrs)})
	}
	return stations, nil
}

// CreateGroupCommand implements `mage addcommandtogroup <commandID>
// <groupID>`: links commandID to groupID -- peers added to groupID
// (AddPeerToGroup) become permitted to submit/execute commandID. Only a
// current raft voter may do this.
func CreateGroupCommand(commandID, groupID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return err
	}
	if err := sess.PutGroupCommand(ctx, []byte(commandID), []byte(groupID)); err != nil {
		return fmt.Errorf("kvctl: create group-command: %w", err)
	}
	return nil
}

// DeleteGroupCommand implements `mage removecommandfromgroup <commandID>
// <groupID>`: unlinks commandID from groupID.
func DeleteGroupCommand(commandID, groupID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return err
	}
	if err := sess.DeleteGroupCommand(ctx, []byte(commandID), []byte(groupID)); err != nil {
		return fmt.Errorf("kvctl: delete group-command: %w", err)
	}
	return nil
}

// ListGroupsForCommand implements `mage listgroupsforcommand <commandID>`:
// returns every group id commandID is linked to.
func ListGroupsForCommand(commandID string) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return nil, err
	}
	lo, hi, err := shmevent.GroupCommandBounds([]byte(commandID))
	if err != nil {
		return nil, err
	}
	var groupIDs []string
	pairs, err := sess.ScanRange(ctx, lo, hi, 0, 0, shmclient.RangeOrderAsc)
	if err != nil {
		return nil, fmt.Errorf("kvctl: list groups for command: %w", err)
	}
	for _, p := range pairs {
		_, groupID, err := shmevent.ParseGroupCommandKey(p.Key)
		if err != nil {
			return nil, err
		}
		groupIDs = append(groupIDs, string(groupID))
	}
	return groupIDs, nil
}

// AddPeerToGroup implements `mage addpeertogroup <peerID> <groupID>`:
// grants peerID membership in groupID. Only a current raft voter may do
// this.
func AddPeerToGroup(peerID, groupID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return err
	}
	if err := sess.PutPeerGroup(ctx, []byte(peerID), []byte(groupID)); err != nil {
		return fmt.Errorf("kvctl: add peer to group: %w", err)
	}
	return nil
}

// RemovePeerFromGroup implements `mage removepeerfromgroup <peerID>
// <groupID>`: revokes peerID's membership in groupID.
func RemovePeerFromGroup(peerID, groupID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return err
	}
	if err := sess.DeletePeerGroup(ctx, []byte(peerID), []byte(groupID)); err != nil {
		return fmt.Errorf("kvctl: remove peer from group: %w", err)
	}
	return nil
}

// ListGroupsForPeer implements `mage listgroupsforpeer <peerID>`: returns
// every group id peerID belongs to.
func ListGroupsForPeer(peerID string) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ipcTimeout)
	defer cancel()
	sess, _, err := openCurrentSession(ctx)
	if err != nil {
		return nil, err
	}
	lo, hi, err := shmevent.PeerGroupBounds([]byte(peerID))
	if err != nil {
		return nil, err
	}
	var groupIDs []string
	pairs, err := sess.ScanRange(ctx, lo, hi, 0, 0, shmclient.RangeOrderAsc)
	if err != nil {
		return nil, fmt.Errorf("kvctl: list groups for peer: %w", err)
	}
	for _, p := range pairs {
		_, groupID, err := shmevent.ParsePeerGroupKey(p.Key)
		if err != nil {
			return nil, err
		}
		groupIDs = append(groupIDs, string(groupID))
	}
	return groupIDs, nil
}

// isPermittedForCommand reports whether peerID may submit/execute
// commandID: true if some group G linked to commandID (GroupCommand(
// commandID, G)) either has its own Public flag set, or satisfies
// PeerGroup(peerID, G) -- a public group admits any peer with no
// PeerGroup membership record needed at all. Scans GroupCommandBounds(
// commandID) first (a command is expected to be linked to few groups,
// unlike a peer, which may belong to many), checking each hit's Group
// record before falling back to a PeerGroupKey(peerID, group) point-check
// -- scan the smaller side, point-check the other -- the first match
// short-circuits.
func isPermittedForCommand(ctx context.Context, sess *shmclient.Session, peerID, commandID string) (bool, error) {
	lo, hi, err := shmevent.GroupCommandBounds([]byte(commandID))
	if err != nil {
		return false, err
	}
	pairs, err := sess.ScanRange(ctx, lo, hi, 0, 0, shmclient.RangeOrderAsc)
	if err != nil {
		return false, err
	}
	for _, p := range pairs {
		_, groupID, err := shmevent.ParseGroupCommandKey(p.Key)
		if err != nil {
			return false, err
		}
		if groupValue, err := sess.Get(ctx, string(shmevent.GroupKey(groupID))); err == nil {
			if _, public, err := shmevent.DecodeGroupPayload([]byte(groupValue)); err == nil && public {
				return true, nil
			}
		}
		peerGroupKey, err := shmevent.PeerGroupKey([]byte(peerID), groupID)
		if err != nil {
			return false, err
		}
		if _, err := sess.Get(ctx, string(peerGroupKey)); err == nil {
			return true, nil
		}
	}
	return false, nil
}
