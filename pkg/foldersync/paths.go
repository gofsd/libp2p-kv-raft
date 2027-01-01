package foldersync

import (
	"fmt"
	"path"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

const (
	maxSegmentBytes = 255
	maxPathBytes    = 4096
)

// NormalizePath returns the one spelling of a relative path that is stored,
// hashed into a key and sent over a channel: "/" separators, Unicode NFC, no
// empty, "." or ".." segment, nothing absolute. It returns an error for a
// path that has no such spelling; it never repairs one, because a repaired
// path is a different file from the one the caller named.
func NormalizePath(p string) (string, error) {
	if p == "" {
		return "", fmt.Errorf("foldersync: empty path")
	}
	if !utf8.ValidString(p) {
		return "", fmt.Errorf("foldersync: path is not valid UTF-8")
	}
	p = norm.NFC.String(p)
	if len(p) > maxPathBytes {
		return "", fmt.Errorf("foldersync: path is %d bytes, over %d", len(p), maxPathBytes)
	}
	if strings.HasPrefix(p, "/") {
		return "", fmt.Errorf("foldersync: path %q is absolute", p)
	}
	for _, seg := range strings.Split(p, "/") {
		switch seg {
		case "":
			return "", fmt.Errorf("foldersync: path %q has an empty segment", p)
		case ".", "..":
			return "", fmt.Errorf("foldersync: path %q has a %q segment", p, seg)
		}
		if len(seg) > maxSegmentBytes {
			return "", fmt.Errorf("foldersync: a name in %q is %d bytes, over %d", p, len(seg), maxSegmentBytes)
		}
		for _, r := range seg {
			if r < 0x20 || r == 0x7f {
				return "", fmt.Errorf("foldersync: path %q has a control character", p)
			}
		}
	}
	return p, nil
}

// StoreTraits says what kind of names a store can hold. An ordinary Linux
// path has neither trait; Android's shared storage and anything Windows-like
// have both.
type StoreTraits struct {
	// CaseInsensitive: "A.txt" and "a.txt" are one file.
	CaseInsensitive bool
	// WindowsNames: the reserved characters, reserved device names and
	// trailing dots and spaces of that family of filesystems are refused.
	WindowsNames bool
}

// NameProblem reports why a store with these traits cannot hold this path,
// or "" if it can. The engine does not rename such a file and does not drop
// it silently: that node skips it and lists it with this reason, and the
// other nodes of the set are unaffected.
func NameProblem(normalisedPath string, traits StoreTraits) string {
	if !traits.WindowsNames {
		return ""
	}
	for _, seg := range strings.Split(normalisedPath, "/") {
		if i := strings.IndexAny(seg, `<>:"\|?*`); i >= 0 {
			return fmt.Sprintf("the name %q holds %q, which this folder cannot store", seg, seg[i:i+1])
		}
		if strings.HasSuffix(seg, ".") || strings.HasSuffix(seg, " ") {
			return fmt.Sprintf("the name %q ends in a dot or a space, which this folder cannot store", seg)
		}
		base := seg
		if i := strings.Index(base, "."); i >= 0 {
			base = base[:i]
		}
		switch strings.ToUpper(base) {
		case "CON", "PRN", "AUX", "NUL",
			"COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
			"LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9":
			return fmt.Sprintf("the name %q is reserved on this kind of folder", seg)
		}
	}
	return ""
}

// CaseCollisions returns, for a store that cannot tell names apart by case,
// every path that would land on another: each such path maps to the one that
// keeps the name (the first in byte order, so every node agrees which). A
// store that is case-sensitive has no collisions.
func CaseCollisions(normalisedPaths []string, traits StoreTraits) map[string]string {
	out := map[string]string{}
	if !traits.CaseInsensitive {
		return out
	}
	sorted := append([]string(nil), normalisedPaths...)
	sort.Strings(sorted)
	keeper := map[string]string{}
	for _, p := range sorted {
		key := strings.ToLower(p)
		if first, taken := keeper[key]; taken && first != p {
			out[p] = first
			continue
		}
		keeper[key] = p
	}
	return out
}

// ConflictName is the name the loser of a conflict is kept under, beside the
// winner: "notes.conflict-<peer key>-<UTC time>.txt". peerKey is a short,
// stable spelling of the losing node; the time only keeps two losses apart.
func ConflictName(normalisedPath, peerKey string, at time.Time) string {
	dir, file := path.Split(normalisedPath)
	ext := path.Ext(file)
	if ext == file { // a dotfile such as ".env" has no extension to keep
		ext = ""
	}
	stem := strings.TrimSuffix(file, ext)
	return dir + stem + ".conflict-" + peerKey + "-" + at.UTC().Format("20060102T150405Z") + ext
}
