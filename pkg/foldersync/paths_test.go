package foldersync

import (
	"strings"
	"testing"
	"time"
)

func TestNormalizePath(t *testing.T) {
	good := map[string]string{
		"a.txt":           "a.txt",
		"dir/sub/a b.txt": "dir/sub/a b.txt",
		"e\u0301.txt":     "\u00e9.txt",     // decomposed -> NFC, so macOS and Linux agree
		`back\slash.txt`:  `back\slash.txt`, // legal on Linux and Android; a store that cannot hold it says so
		".syncignore":     ".syncignore",
		"...":             "...",
		"фото/звіт.pdf":   "фото/звіт.pdf",
	}
	for in, want := range good {
		got, err := NormalizePath(in)
		if err != nil || got != want {
			t.Errorf("NormalizePath(%q) = %q, %v; want %q", in, got, err, want)
		}
		again, err := NormalizePath(got)
		if err != nil || again != got {
			t.Errorf("not idempotent for %q: %q, %v", in, again, err)
		}
	}
	bad := []string{"", "/abs", "a//b", "a/", "/", ".", "..", "a/./b", "a/../b", "a\x00b", "a\nb", "a\x7fb",
		string([]byte{0xff, 0xfe}), strings.Repeat("x", 256), strings.Repeat("a/", 2100) + "a"}
	for _, in := range bad {
		if got, err := NormalizePath(in); err == nil {
			t.Errorf("NormalizePath(%q) accepted it as %q", in, got)
		}
	}
}

func TestPathHashIsOfTheNormalForm(t *testing.T) {
	a, _ := NormalizePath("e\u0301.txt")
	b, _ := NormalizePath("\u00e9.txt")
	if PathHash(a) != PathHash(b) {
		t.Error("two spellings of one name must be one key")
	}
	if len(PathHash(a)) != 64 || strings.Contains(PathHash("a/b"), "/") {
		t.Error("a path hash is one 64-character key segment")
	}
}

func TestNameProblem(t *testing.T) {
	plain := StoreTraits{}
	win := StoreTraits{CaseInsensitive: true, WindowsNames: true}
	for _, p := range []string{"a:b.txt", "what?.txt", `back\slash`, "trailing.", "trailing ", "CON", "con.txt", "dir/LPT1.log", "a/b*/c"} {
		if NameProblem(p, plain) != "" {
			t.Errorf("an ordinary path store can hold %q", p)
		}
		if NameProblem(p, win) == "" {
			t.Errorf("a Windows-like store cannot hold %q, and nothing said so", p)
		}
	}
	for _, p := range []string{"a.txt", "dir/console.txt", "com10.txt", ".hidden", "a b/c d.txt", "звіт.pdf"} {
		if why := NameProblem(p, win); why != "" {
			t.Errorf("%q is fine everywhere, but: %s", p, why)
		}
	}
}

func TestCaseCollisionsPickTheSameKeeperEverywhere(t *testing.T) {
	paths := []string{"b/Readme.md", "a.txt", "b/README.md", "b/readme.md", "A.txt"}
	if got := CaseCollisions(paths, StoreTraits{}); len(got) != 0 {
		t.Fatalf("a case-sensitive store has no collisions, got %v", got)
	}
	got := CaseCollisions(paths, StoreTraits{CaseInsensitive: true})
	want := map[string]string{"a.txt": "A.txt", "b/Readme.md": "b/README.md", "b/readme.md": "b/README.md"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for loser, keeper := range want {
		if got[loser] != keeper {
			t.Errorf("%q should yield to %q, got %q", loser, keeper, got[loser])
		}
	}
	// Order of arrival must not change who keeps the name.
	reversed := []string{"A.txt", "b/readme.md", "b/README.md", "a.txt", "b/Readme.md"}
	again := CaseCollisions(reversed, StoreTraits{CaseInsensitive: true})
	for loser, keeper := range want {
		if again[loser] != keeper {
			t.Errorf("order changed the keeper of %q: %q", loser, again[loser])
		}
	}
}

func TestConflictName(t *testing.T) {
	at := time.Date(2027, 1, 1, 12, 30, 5, 0, time.FixedZone("x", 3*3600))
	for in, want := range map[string]string{
		"notes.txt":    "notes.conflict-ab12cd34-20270101T093005Z.txt",
		"dir/a.tar.gz": "dir/a.tar.conflict-ab12cd34-20270101T093005Z.gz",
		"dir/Makefile": "dir/Makefile.conflict-ab12cd34-20270101T093005Z",
		".env":         ".env.conflict-ab12cd34-20270101T093005Z",
	} {
		got := ConflictName(in, "ab12cd34", at)
		if got != want {
			t.Errorf("ConflictName(%q) = %q, want %q", in, got, want)
		}
		if norm, err := NormalizePath(got); err != nil || norm != got {
			t.Errorf("a conflict name must itself be a normal path: %q, %v", got, err)
		}
		if NameProblem(got, StoreTraits{WindowsNames: true}) != "" {
			t.Errorf("a conflict name must be storable everywhere: %q", got)
		}
	}
}
