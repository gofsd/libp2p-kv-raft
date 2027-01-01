package foldersync

import (
	"fmt"
	"regexp"
	"strings"
)

// IgnoreFileName is the file, in a shared folder's root, that lists what the
// set does not sync. It is itself synced, so a set agrees on what it skips.
const IgnoreFileName = ".syncignore"

// TempSuffix marks the engine's own half-written files. They are never
// synced and never reported as a local change.
const TempSuffix = ".synctmp"

// builtinIgnores cannot be overridden: the engine's temp files, and the
// placeholders Android's media store creates while it writes or trashes.
var builtinIgnores = []string{"*" + TempSuffix, ".trashed-*", ".pending-*"}

// Ignore decides which paths a set skips.
type Ignore struct {
	patterns []*regexp.Regexp
	// Problems lists the lines of the file that were not understood, so they
	// can be shown to a person. A line that is not understood ignores nothing.
	Problems []string
}

// ParseIgnore reads a .syncignore. One pattern per line; blank lines and
// lines starting with '#' are skipped.
//
//	*.log        any file or folder of that name, at any depth
//	build/       any folder named build, and everything under it
//	/cache       only at the folder's root
//	docs/*.tmp   a '/' inside a pattern anchors it to the root as well
//	**/old       '**' crosses folders; '*' and '?' do not
//
// Negation ('!pattern') is not supported and is reported as a problem: a
// rule that brings files back is the kind that surprises, and nothing here
// needs it yet.
func ParseIgnore(content string) *Ignore {
	ig := &Ignore{}
	for _, b := range builtinIgnores {
		re, _ := compileIgnore(b)
		ig.patterns = append(ig.patterns, re)
	}
	for n, line := range strings.Split(content, "\n") {
		line = strings.TrimRight(line, " \t\r")
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		re, err := compileIgnore(line)
		if err != nil {
			ig.Problems = append(ig.Problems, fmt.Sprintf("line %d: %v", n+1, err))
			continue
		}
		ig.patterns = append(ig.patterns, re)
	}
	return ig
}

// Match reports whether a normalised relative path is skipped. The ignore
// file itself never is.
func (ig *Ignore) Match(normalisedPath string) bool {
	if normalisedPath == IgnoreFileName {
		return false
	}
	for _, re := range ig.patterns {
		if re.MatchString(normalisedPath) {
			return true
		}
	}
	return false
}

func compileIgnore(pattern string) (*regexp.Regexp, error) {
	if strings.HasPrefix(pattern, "!") {
		return nil, fmt.Errorf("negation is not supported: %q", pattern)
	}
	dirOnly := strings.HasSuffix(pattern, "/")
	pattern = strings.TrimSuffix(pattern, "/")
	anchored := strings.HasPrefix(pattern, "/") || strings.Contains(strings.TrimPrefix(pattern, "/"), "/")
	pattern = strings.TrimPrefix(pattern, "/")
	if pattern == "" {
		return nil, fmt.Errorf("an empty pattern would ignore everything")
	}
	var b strings.Builder
	if anchored {
		b.WriteString("^")
	} else {
		b.WriteString("^(?:.*/)?")
	}
	for i := 0; i < len(pattern); {
		switch {
		case strings.HasPrefix(pattern[i:], "**/"):
			b.WriteString("(?:.*/)?")
			i += 3
		case strings.HasPrefix(pattern[i:], "**"):
			b.WriteString(".*")
			i += 2
		case pattern[i] == '*':
			b.WriteString("[^/]*")
			i++
		case pattern[i] == '?':
			b.WriteString("[^/]")
			i++
		default:
			b.WriteString(regexp.QuoteMeta(pattern[i : i+1]))
			i++
		}
	}
	if dirOnly {
		b.WriteString("/.*$")
	} else {
		b.WriteString("(?:/.*)?$")
	}
	return regexp.Compile(b.String())
}
