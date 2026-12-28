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

	// Verify ProjectedColumnSlice.DictHasNoNewline() lazily populates and reuses
	// the private cached dictionary state, and falls back to scanning uncached arenas.
	cachedClean := &columnBlockCachedDict{dictArena: []byte("https://example.com/a")}
	sClean := ProjectedColumnSlice{DictArena: cachedClean.dictArena, dictCachedDict: cachedClean}
	if cachedClean.hasNewline.Load() != 0 {
		t.Fatalf("expected unknown initial state, got %d", cachedClean.hasNewline.Load())
	}
	if !sClean.DictHasNoNewline() || cachedClean.hasNewline.Load() != 1 {
		t.Fatalf("first cached clean call failed: state=%d", cachedClean.hasNewline.Load())
	}
	// Mutating a second slice sharing the same cached dictionary must reuse cached state 1.
	sClean2 := ProjectedColumnSlice{DictArena: cachedClean.dictArena, dictCachedDict: cachedClean}
	if !sClean2.DictHasNoNewline() || cachedClean.hasNewline.Load() != 1 {
		t.Fatalf("second cached clean call failed: state=%d", cachedClean.hasNewline.Load())
	}

	cachedNL := &columnBlockCachedDict{dictArena: []byte("https://example.com/a\nb")}
	sNL := ProjectedColumnSlice{DictArena: cachedNL.dictArena, dictCachedDict: cachedNL}
	if sNL.DictHasNoNewline() || cachedNL.hasNewline.Load() != 2 {
		t.Fatalf("first cached newline call failed: state=%d", cachedNL.hasNewline.Load())
	}
	if sNL.DictHasNoNewline() || cachedNL.hasNewline.Load() != 2 {
		t.Fatalf("second cached newline call failed: state=%d", cachedNL.hasNewline.Load())
	}

	// Uncached fallback.
	uncachedClean := ProjectedColumnSlice{DictArena: []byte("https://example.com/x")}
	if !uncachedClean.DictHasNoNewline() {
		t.Fatal("uncached clean slice expected true")
	}
	uncachedNL := ProjectedColumnSlice{DictArena: []byte("https://example.com/x\ny")}
	if uncachedNL.DictHasNoNewline() {
		t.Fatal("uncached newline slice expected false")
	}
}
