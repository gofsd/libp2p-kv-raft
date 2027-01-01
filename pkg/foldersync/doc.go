// Package foldersync is the engine behind shared folders: a set of folders,
// one per node, that hold the same files. A set is named by an alias.
//
// The design, its reasons and its open measurements are written down in
// ../object-history-app/docs/shared-folders-plan.md.
//
// The pure core opens no file, channel or node, and is tested exhaustively:
//
//   - records.go: what is written to the replicated store (which node shares
//     which folder, which version of each file the set agrees on, each node's
//     answer to "have you room for this"), with its keys.
//   - frames.go: what crosses a channel between two nodes of a set.
//   - paths.go: the one spelling of a relative path, and which names a given
//     kind of store cannot hold.
//   - ignore.go: the .syncignore file.
//   - space.go: the arithmetic of "a file is on every node or on none".
//   - reconcile.go: given what this node has, what it last synced and what
//     the set says, the one thing to do about a file.
//   - watch.go: noticing that a set changed, by reading one key.
//
// The engine stands on that core and reaches the world only through the
// interfaces in iface.go -- a replicated store, a way to open a channel, a
// folder, and somewhere to keep its own notes:
//
//   - engine.go: Share, Invite, Unshare, and Pass -- one look at one set and
//     one round of whatever that look called for.
//   - transfer.go: fetching a file from another node, and serving one.
//   - osstore.go: a folder that is an ordinary directory.
//   - state.go: what a node remembers between passes.
//
// The engine decides nothing about *when* to look. A Watcher, a folder
// watch, a timer or a test calls Pass, which is what lets its tests replay
// any ordering of two or three nodes step by step.
//
// Three rules the rest of the engine may rely on, because the tests here pin
// them:
//
//  1. Nothing is deleted on a first meeting. A tombstone applies only to a
//     file this node had already synced.
//  2. Nothing is silently overwritten. Two versions of one path always end as
//     the winner under the name and the loser as a conflict copy.
//  3. Only a committed entry is fetched or applied. A proposal that was
//     refused for lack of space on one node reaches no node.
//
// Every record and frame carries a version. A reader that meets a version it
// does not know returns ErrUnknownVersion and leaves the thing alone; it does
// not guess.
package foldersync
