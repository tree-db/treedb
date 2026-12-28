package collections

import (
	"testing"
)

func TestColumnBlockCachedDict_EnsureNoNewline(t *testing.T) {
	var nilDict *columnBlockCachedDict
	if nilDict.ensureNoNewline() {
		t.Fatal("nil dict must return false")
	}

	clean := &columnBlockCachedDict{
		dictArena: []byte("http://example.com/a\x00https://www.example.org/b/c?x=1"),
	}
	if !clean.ensureNoNewline() {
		t.Fatal("clean dict expected ensureNoNewline() == true")
	}
	if got := clean.hasNewline.Load(); got != 1 {
		t.Fatalf("clean dict hasNewline=%d want 1", got)
	}
	// Second call must hit cached state (1).
	if !clean.ensureNoNewline() {
		t.Fatal("clean dict cached ensureNoNewline() == false")
	}

	withNL := &columnBlockCachedDict{
		dictArena: []byte("http://example.com/a\nhttps://example.org/b"),
	}
	if withNL.ensureNoNewline() {
		t.Fatal("newline-bearing dict expected ensureNoNewline() == false")
	}
	if got := withNL.hasNewline.Load(); got != 2 {
		t.Fatalf("newline-bearing dict hasNewline=%d want 2", got)
	}
	// Second call must hit cached state (2).
	if withNL.ensureNoNewline() {
		t.Fatal("newline-bearing dict cached ensureNoNewline() == true")
	}

	// Empty arena contains no newline.
	empty := &columnBlockCachedDict{}
	if !empty.ensureNoNewline() {
		t.Fatal("empty dict expected ensureNoNewline() == true")
	}
	if got := empty.hasNewline.Load(); got != 1 {
		t.Fatalf("empty dict hasNewline=%d want 1", got)
	}
}
