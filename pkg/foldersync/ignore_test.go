package foldersync

import "testing"

func TestIgnore(t *testing.T) {
	ig := ParseIgnore("# build output\n*.log\nbuild/\n/cache\ndocs/*.tmp\n**/old\nphoto?.jpg\n\n  \n!keep.log\n/\n")
	if len(ig.Problems) != 2 {
		t.Fatalf("the negation and the bare slash are the two problems, got %v", ig.Problems)
	}
	ignored := []string{
		"a.log", "deep/er/a.log", // a bare name matches at any depth
		"build/out.bin", "x/build/y/z", // a folder pattern takes everything under it
		"cache", "cache/a", // anchored to the root
		"docs/a.tmp",
		"old", "a/old", "a/b/old/c",
		"photo1.jpg", "x/photoA.jpg",
		"x.synctmp", "dir/.a.txt.synctmp", ".trashed-123-a.jpg", "dir/.pending-9-b.jpg", // built in
	}
	for _, p := range ignored {
		if !ig.Match(p) {
			t.Errorf("%q should be ignored", p)
		}
	}
	kept := []string{
		"a.logs", "log", "build", // a file called build is not the folder build/
		"x/cache",                 // /cache is the root's only
		"docs/sub/a.tmp", "a.tmp", // '*' does not cross a folder, and the pattern is anchored
		"older", "photo12.jpg",
		"keep.txt", IgnoreFileName,
		"trashed-1.jpg",
	}
	for _, p := range kept {
		if ig.Match(p) {
			t.Errorf("%q should be kept", p)
		}
	}
}

func TestAnEmptyIgnoreFileStillHidesTheEnginesOwnFiles(t *testing.T) {
	ig := ParseIgnore("")
	if !ig.Match("big.iso"+TempSuffix) || ig.Match("big.iso") {
		t.Error("the temp suffix is ignored and nothing else is")
	}
	if ig.Match(IgnoreFileName) {
		t.Error("the ignore file itself is synced, so a set agrees on what it skips")
	}
	// A pattern that would swallow the ignore file must not.
	if ParseIgnore(".*\n").Match(IgnoreFileName) {
		t.Error("no pattern may ignore the ignore file")
	}
}
