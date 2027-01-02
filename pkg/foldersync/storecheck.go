package foldersync

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
)

// CheckStore holds a Store to what the engine relies on, and returns every
// way it falls short -- an empty result means it conforms.
//
// It exists because there is more than one Store, and the second is written
// in another language on the far side of a binding: a phone's picked folder.
// The engine's tests run against a directory; this is how the same
// expectations reach a store those tests cannot. The directory store passes
// it on the host, and the picked-folder store must pass the very same checks
// on a device.
//
// It needs an empty folder, writes a handful of small files under names of
// its own, and removes them again.
func CheckStore(ctx context.Context, s Store) []string {
	var problems []string
	bad := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	list := func() map[string]int64 {
		infos, err := s.List(ctx)
		if err != nil {
			bad("List: %v", err)
			return nil
		}
		out := map[string]int64{}
		for _, fi := range infos {
			out[fi.Path] = fi.Size
		}
		return out
	}
	names := func(m map[string]int64) string {
		var n []string
		for k := range m {
			n = append(n, k)
		}
		sort.Strings(n)
		return strings.Join(n, ", ")
	}
	read := func(p string, offset int64) (string, bool) {
		rc, err := s.Open(p, offset)
		if err != nil {
			bad("Open(%q, %d): %v", p, offset, err)
			return "", false
		}
		defer rc.Close()
		b, err := io.ReadAll(rc)
		if err != nil {
			bad("reading %q: %v", p, err)
			return "", false
		}
		return string(b), true
	}
	put := func(p, digest, content string) bool {
		t, err := s.OpenTemp(p, digest)
		if err != nil {
			bad("OpenTemp(%q): %v", p, err)
			return false
		}
		if _, err := t.Write([]byte(content)); err != nil {
			bad("writing the temp file of %q: %v", p, err)
			_ = t.Abort()
			return false
		}
		if err := t.Commit(); err != nil {
			bad("committing %q: %v", p, err)
			return false
		}
		return true
	}
	digest := func(c byte) string { return strings.Repeat(string(c), 64) }

	if start := list(); len(start) != 0 {
		bad("the folder must be empty to be checked; it holds: %s", names(start))
		return problems
	}

	// A file arrives in two parts, with the channel lost in between.
	const part1, part2 = "first part, ", "and the rest"
	t, err := s.OpenTemp("dir/sub/resumed.txt", digest('a'))
	if err != nil {
		bad("OpenTemp in a directory that does not exist yet: %v", err)
		return problems
	}
	if _, err := t.Write([]byte(part1)); err != nil {
		bad("writing a temp file: %v", err)
	}
	if err := t.Close(); err != nil {
		bad("closing a temp file to resume later: %v", err)
	}
	if got := list(); len(got) != 0 {
		bad("a half-received file must not be listed; List shows: %s", names(got))
	}
	t, err = s.OpenTemp("dir/sub/resumed.txt", digest('a'))
	if err != nil {
		bad("reopening a temp file: %v", err)
		return problems
	}
	already, err := io.ReadAll(t)
	if err != nil || string(already) != part1 {
		bad("a reopened temp file must read back what was written: got %q, %v", already, err)
	}
	if _, err := t.Write([]byte(part2)); err != nil {
		bad("appending to a reopened temp file: %v", err)
	}
	if err := t.Commit(); err != nil {
		bad("committing a resumed file: %v", err)
	}
	if got := list(); len(got) != 1 || got["dir/sub/resumed.txt"] != int64(len(part1+part2)) {
		bad("after a commit the file is listed once, under its name, at its size; List shows: %v", got)
	}
	if got, ok := read("dir/sub/resumed.txt", 0); ok && got != part1+part2 {
		bad("the committed file reads %q, want %q", got, part1+part2)
	}
	if got, ok := read("dir/sub/resumed.txt", int64(len(part1))); ok && got != part2 {
		bad("Open at an offset reads %q, want %q", got, part2)
	}
	if got, ok := read("dir/sub/resumed.txt", int64(len(part1+part2))); ok && got != "" {
		bad("Open at the end must read nothing, read %q", got)
	}

	// A different version of the same path has a temp file of its own.
	t, err = s.OpenTemp("dir/sub/resumed.txt", digest('b'))
	if err != nil {
		bad("OpenTemp for a second version: %v", err)
	} else {
		if leftover, _ := io.ReadAll(t); len(leftover) != 0 {
			bad("a new version's temp file started with %d bytes of another version's", len(leftover))
		}
		t.Write([]byte("abandoned"))
		if err := t.Abort(); err != nil {
			bad("Abort: %v", err)
		}
	}
	if got, ok := read("dir/sub/resumed.txt", 0); ok && got != part1+part2 {
		bad("an aborted temp file changed the real one to %q", got)
	}
	if t, err := s.OpenTemp("dir/sub/resumed.txt", digest('b')); err == nil {
		if leftover, _ := io.ReadAll(t); len(leftover) != 0 {
			bad("Abort left %d bytes behind for the next attempt", len(leftover))
		}
		_ = t.Abort()
	}

	// Two versions of one path, both half received: each has its own temp
	// file, so resuming one never splices in bytes of the other.
	if t1, err := s.OpenTemp("two-versions.txt", digest('1')); err != nil {
		bad("OpenTemp(two-versions.txt): %v", err)
	} else {
		t1.Write([]byte("bytes of version one"))
		t1.Close()
		if t2, err := s.OpenTemp("two-versions.txt", digest('2')); err != nil {
			bad("OpenTemp for another version while the first is half received: %v", err)
		} else {
			if leftover, _ := io.ReadAll(t2); len(leftover) != 0 {
				bad("a second version's temp file holds %d bytes of the first's", len(leftover))
			}
			_ = t2.Abort()
		}
		if t1, err := s.OpenTemp("two-versions.txt", digest('1')); err == nil {
			if kept, _ := io.ReadAll(t1); string(kept) != "bytes of version one" {
				bad("aborting one version's temp file disturbed the other's: %q", kept)
			}
			_ = t1.Abort()
		}
	}

	// Replacing a file swaps it whole.
	if put("dir/sub/resumed.txt", digest('c'), "replaced") {
		if got, ok := read("dir/sub/resumed.txt", 0); ok && got != "replaced" {
			bad("a commit over an existing file left %q", got)
		}
	}

	// Names a person would use.
	odd := "with space/звіт №1 (копія).txt"
	if norm, err := NormalizePath(odd); err == nil && put(norm, digest('d'), "unicode") {
		if got := list(); got[norm] != int64(len("unicode")) {
			bad("a name with spaces and non-ASCII letters is not listed as written: %s", names(got))
		}
		if err := s.Remove(norm); err != nil {
			bad("Remove(%q): %v", norm, err)
		}
	}

	// An empty file is a file.
	if put("empty.bin", digest('e'), "") {
		if got := list(); got["empty.bin"] != 0 {
			bad("an empty file is not listed at size 0: %v", got)
		} else if _, present := got["empty.bin"]; !present {
			bad("an empty file is not listed at all")
		}
	}

	// Rename: within a directory, into one that does not exist, never over a file.
	if err := s.Rename("dir/sub/resumed.txt", "dir/sub/renamed.txt"); err != nil {
		bad("Rename within a directory: %v", err)
	}
	if err := s.Rename("dir/sub/renamed.txt", "elsewhere/deep/moved.txt"); err != nil {
		bad("Rename into a directory that does not exist yet: %v", err)
	}
	if got, ok := read("elsewhere/deep/moved.txt", 0); ok && got != "replaced" {
		bad("a renamed file reads %q", got)
	}
	if err := s.Rename("empty.bin", "elsewhere/deep/moved.txt"); err == nil {
		bad("Rename over an existing file must be refused: the engine uses it to keep a conflict copy, and must never lose the file already there")
	}
	if got := list(); len(got) != 2 {
		bad("after the renames there are two files, List shows: %s", names(got))
	}

	// Remove, twice: a file that is already gone is not an error.
	for i := 0; i < 2; i++ {
		if err := s.Remove("elsewhere/deep/moved.txt"); err != nil {
			bad("Remove, time %d: %v", i+1, err)
		}
	}
	if err := s.Remove("empty.bin"); err != nil {
		bad("Remove: %v", err)
	}
	if got := list(); len(got) != 0 {
		bad("everything was removed, yet List shows: %s", names(got))
	}

	// Paths that leave the folder are refused by the store itself, whatever
	// the engine upstream already checked.
	for _, hostile := range []string{"../outside.txt", "/abs.txt", "a/../../b.txt"} {
		if t, err := s.OpenTemp(hostile, digest('f')); err == nil {
			_ = t.Abort()
			bad("OpenTemp(%q) was accepted", hostile)
		}
		if rc, err := s.Open(hostile, 0); err == nil {
			rc.Close()
			bad("Open(%q) was accepted", hostile)
		}
	}

	// Free space: a figure, or an honest "unknown" -- never garbage.
	if free, total := s.Free(); free < FreeUnknown || (free >= 0 && total > 0 && free > total) {
		bad("Free() = %d of %d, which is neither a figure nor FreeUnknown", free, total)
	}

	// A larger file, in chunks, to catch a store that mangles or reorders writes.
	big := bytes.Repeat([]byte("0123456789abcdef"), 40_000) // 640 KB
	t, err = s.OpenTemp("big.bin", digest('9'))
	if err != nil {
		bad("OpenTemp(big.bin): %v", err)
		return problems
	}
	for off := 0; off < len(big); off += ChunkBytes {
		end := off + ChunkBytes
		if end > len(big) {
			end = len(big)
		}
		if _, err := t.Write(big[off:end]); err != nil {
			bad("writing chunk at %d: %v", off, err)
			break
		}
	}
	if err := t.Commit(); err != nil {
		bad("committing big.bin: %v", err)
	}
	if rc, err := s.Open("big.bin", 0); err != nil {
		bad("Open(big.bin): %v", err)
	} else {
		got, err := io.ReadAll(rc)
		rc.Close()
		if err != nil || !bytes.Equal(got, big) {
			bad("a 640 KB file written in chunks read back as %d bytes (err %v), not the %d written", len(got), err, len(big))
		}
	}
	if tail, ok := read("big.bin", int64(len(big)-5)); ok && tail != "bcdef" {
		bad("the last five bytes of big.bin read %q", tail)
	}
	if err := s.Remove("big.bin"); err != nil {
		bad("Remove(big.bin): %v", err)
	}
	if got := list(); len(got) != 0 {
		bad("the check must leave the folder empty; it holds: %s", names(got))
	}
	return problems
}
