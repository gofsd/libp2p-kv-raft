// Package foldersync is the engine behind shared folders: a set of folders,
// one per node, that hold the same files. A set is named by an alias.
//
// The design, its reasons and its open measurements are written down in
// ../object-history-app/docs/shared-folders-plan.md; this package is that
// plan's step 1 -- the pure core. Nothing here opens a file, a channel or a
// node. It is the part every later step stands on, and the part that can be
// tested exhaustively with `go test` alone:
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
