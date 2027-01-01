package objstore

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type testTransparentWrapper struct {
	inner Backend
}

func (w *testTransparentWrapper) UnwrapTransparentBackend() Backend { return w.inner }
func (w *testTransparentWrapper) Put(ctx context.Context, k string, d []byte, ct string) error {
	return w.inner.Put(ctx, k, d, ct)
}
func (w *testTransparentWrapper) Get(ctx context.Context, k string) ([]byte, error) {
	return w.inner.Get(ctx, k)
}
func (w *testTransparentWrapper) GetRange(ctx context.Context, k string, off, n int64) ([]byte, error) {
	return w.inner.GetRange(ctx, k, off, n)
}
func (w *testTransparentWrapper) Stat(ctx context.Context, k string) (ObjectMeta, error) {
	return w.inner.Stat(ctx, k)
}

func TestUnwrapAuthoritativeBackend_DeepFailoverAndCycles(t *testing.T) {
	leaf := NewMemoryBackend()
	fallback := NewMemoryBackend()

	// Valid 17-link FailoverBackend chain must resolve to its conditional primary.
	var chain Backend = leaf
	for range 17 {
		fb, err := NewFailoverBackend(chain, fallback, FailoverOptions{FallbackOnNotFound: true})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		chain = fb
	}
	got, err := unwrapAuthoritativeBackend(chain)
	if err != nil {
		t.Fatalf("unwrapAuthoritativeBackend(17-link failover): %v", err)
	}
	if got != leaf {
		t.Fatalf("got %T, want leaf *MemoryBackend", got)
	}
	if !SupportsConditional(chain) {
		t.Fatal("SupportsConditional(17-link failover) = false, want true")
	}

	// Direct FailoverBackend cycle must fail cleanly.
	f1 := &FailoverBackend{fallback: fallback}
	f2 := &FailoverBackend{primary: f1, fallback: fallback}
	f1.primary = f2
	if _, err := unwrapAuthoritativeBackend(f1); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected failover cycle error, got %v", err)
	}

	// Mixed Failover -> Transparent -> Failover cycle must fail cleanly.
	m1 := &FailoverBackend{fallback: fallback}
	m1.primary = &testTransparentWrapper{inner: m1}
	if _, err := unwrapAuthoritativeBackend(m1); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected mixed failover cycle error, got %v", err)
	}

	// 16 consecutive transparent wrappers succeed; 17 fail depth guard.
	var w16 Backend = leaf
	for range maxBackendUnwrapDepth {
		w16 = &testTransparentWrapper{inner: w16}
	}
	if _, err := unwrapAuthoritativeBackend(w16); err != nil {
		t.Fatalf("16 transparent wrappers failed unexpectedly: %v", err)
	}
	w17 := &testTransparentWrapper{inner: w16}
	if _, err := unwrapAuthoritativeBackend(w17); err == nil || !strings.Contains(err.Error(), "depth") {
		t.Fatalf("expected transparent unwrap depth error for 17 wrappers, got %v", err)
	}
}

type testNoETagLeaf struct {
	inner *MemoryBackend
}

func (b *testNoETagLeaf) Put(ctx context.Context, k string, d []byte, ct string) error {
	return b.inner.Put(ctx, k, d, ct)
}
func (b *testNoETagLeaf) Get(ctx context.Context, k string) ([]byte, error) {
	return b.inner.Get(ctx, k)
}
func (b *testNoETagLeaf) GetRange(ctx context.Context, k string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, k, off, n)
}
func (b *testNoETagLeaf) Stat(ctx context.Context, k string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, k)
}

type testTransparentRoutedETagWrapper struct {
	inner    Backend
	etagLeaf *MemoryBackend
}

func (w *testTransparentRoutedETagWrapper) UnwrapTransparentBackend() Backend { return w.inner }
func (w *testTransparentRoutedETagWrapper) Put(ctx context.Context, k string, d []byte, ct string) error {
	return w.inner.Put(ctx, k, d, ct)
}
func (w *testTransparentRoutedETagWrapper) Get(ctx context.Context, k string) ([]byte, error) {
	return w.inner.Get(ctx, k)
}
func (w *testTransparentRoutedETagWrapper) GetRange(ctx context.Context, k string, off, n int64) ([]byte, error) {
	return w.inner.GetRange(ctx, k, off, n)
}
func (w *testTransparentRoutedETagWrapper) Stat(ctx context.Context, k string) (ObjectMeta, error) {
	return w.inner.Stat(ctx, k)
}
func (w *testTransparentRoutedETagWrapper) GetWithETagRouted(ctx context.Context, k string) ([]byte, string, error) {
	return w.etagLeaf.GetWithETag(ctx, k)
}

func TestSupportsConditionalAndETagCapability_ExactAuthoritativeBackend(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryBackend()
	if err := mem.Put(ctx, "k", []byte("val"), "text/plain"); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Transparent wrapper that hides ConditionalBackend and ETag reads over a
	// MemoryBackend leaf:
	// - SupportsConditional reflects the exact authoritative write target (false),
	// - SupportsConditionalThroughTransparent detects the hidden conditional leaf (true),
	// - SupportsAuthoritativeETagReads reflects the exact read backend (false).
	hidden := &testTransparentWrapper{inner: mem}
	if SupportsConditional(hidden) {
		t.Fatalf("SupportsConditional(hidden) = true, want false")
	}
	if !SupportsConditionalThroughTransparent(hidden) {
		t.Fatalf("SupportsConditionalThroughTransparent(hidden) = false, want true")
	}
	if SupportsAuthoritativeETagReads(hidden) {
		t.Fatalf("SupportsAuthoritativeETagReads(hidden) = true, want false")
	}
	if SupportsFencedGC(hidden) {
		t.Fatalf("SupportsFencedGC(hidden) = true, want false")
	}
	if _, _, err := ReadAuthoritativeWithETag(ctx, hidden, "k"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("ReadAuthoritativeWithETag(hidden) err = %v, want errors.ErrUnsupported", err)
	}

	// Transparent wrapper that supplies RoutedGetWithETagBackend over a
	// non-ETag leaf must be recognized as ETag-capable.
	noETag := &testNoETagLeaf{inner: mem}
	if SupportsAuthoritativeETagReads(noETag) {
		t.Fatalf("SupportsAuthoritativeETagReads(noETag) = true, want false")
	}
	routed := &testTransparentRoutedETagWrapper{inner: noETag, etagLeaf: mem}
	if !SupportsAuthoritativeETagReads(routed) {
		t.Fatalf("SupportsAuthoritativeETagReads(routed) = false, want true")
	}
	raw, etag, err := ReadAuthoritativeWithETag(ctx, routed, "k")
	if err != nil {
		t.Fatalf("ReadAuthoritativeWithETag(routed): %v", err)
	}
	if string(raw) != "val" || etag == "" {
		t.Fatalf("ReadAuthoritativeWithETag(routed) = (%q, %q), want (\"val\", non-empty)", raw, etag)
	}

	// Intermediate transparent conditional wrapper over a plain non-conditional
	// leaf, wrapped by an outer transparent wrapper hiding ConditionalBackend:
	// SupportsConditional must be false, while SupportsConditionalThroughTransparent
	// must inspect every intermediate layer and return true.
	midCond := &testTransparentConditionalOverLeaf{inner: noETag, condLeaf: mem}
	outerHidden := &testTransparentWrapper{inner: midCond}
	if SupportsConditional(outerHidden) {
		t.Fatalf("SupportsConditional(outerHidden -> midCond -> noETag) = true, want false")
	}
	if !SupportsConditionalThroughTransparent(outerHidden) {
		t.Fatalf("SupportsConditionalThroughTransparent(outerHidden -> midCond -> noETag) = false, want true")
	}
}

type testTransparentConditionalOverLeaf struct {
	inner    Backend
	condLeaf *MemoryBackend
}

func (w *testTransparentConditionalOverLeaf) UnwrapTransparentBackend() Backend { return w.inner }
func (w *testTransparentConditionalOverLeaf) Put(ctx context.Context, k string, d []byte, ct string) error {
	return w.inner.Put(ctx, k, d, ct)
}
func (w *testTransparentConditionalOverLeaf) Get(ctx context.Context, k string) ([]byte, error) {
	return w.inner.Get(ctx, k)
}
func (w *testTransparentConditionalOverLeaf) GetRange(ctx context.Context, k string, off, n int64) ([]byte, error) {
	return w.inner.GetRange(ctx, k, off, n)
}
func (w *testTransparentConditionalOverLeaf) Stat(ctx context.Context, k string) (ObjectMeta, error) {
	return w.inner.Stat(ctx, k)
}
func (w *testTransparentConditionalOverLeaf) PutIfAbsent(ctx context.Context, k string, d []byte, ct string) (string, error) {
	return w.condLeaf.PutIfAbsent(ctx, k, d, ct)
}
func (w *testTransparentConditionalOverLeaf) PutIfMatch(ctx context.Context, k string, d []byte, ct, expectedETag string) (string, error) {
	return w.condLeaf.PutIfMatch(ctx, k, d, ct, expectedETag)
}

func TestGarbageCollectRemote_ParentSnapshotIDCommittedChainRetention(t *testing.T) {
	ctx := context.Background()

	putSnap := func(t *testing.T, mem *MemoryBackend, prefix, id, parent, createdUTC string, makeLive bool) {
		t.Helper()
		meta := []byte("meta-" + id)
		metaSHA := sha256HexBytes(meta)
		m := &SnapshotManifest{
			SchemaVersion:    SnapshotManifestSchemaVersion,
			SnapshotID:       id,
			ParentSnapshotID: parent,
			CreatedAtUTC:     createdUTC,
			MetaFile:         "snapshots/" + id + "/meta.tar.zst",
			MetaSHA256:       metaSHA,
			MetaBytes:        int64(len(meta)),
			BlockSize:        64 << 10,
		}
		raw, err := marshalManifestJSON(m)
		if err != nil {
			t.Fatalf("marshalManifestJSON(%s): %v", id, err)
		}
		if err := mem.Put(ctx, prefix+"/snapshots/"+id+"/meta.tar.zst", meta, "application/zstd"); err != nil {
			t.Fatalf("Put meta(%s): %v", id, err)
		}
		if err := mem.Put(ctx, prefix+"/snapshots/"+id+"/"+DefaultManifestFileName, raw, "application/json"); err != nil {
			t.Fatalf("Put manifest(%s): %v", id, err)
		}
		if makeLive {
			if err := mem.Put(ctx, prefix+"/"+DefaultManifestFileName, raw, "application/json"); err != nil {
				t.Fatalf("Put live(%s): %v", id, err)
			}
		}
	}

	t.Run("chained_committed_snapshots_prioritized_over_abandoned_fork", func(t *testing.T) {
		mem := NewMemoryBackend()
		prefix := "chain-upgrade"
		// Committed chain S0 -> S1 -> S2(live), plus a newer abandoned CAS
		// attempt S_abandoned(parent=S1) that never became live.
		putSnap(t, mem, prefix, "snap-0", "", "2026-01-01T00:00:01Z", false)
		putSnap(t, mem, prefix, "snap-1", "snap-0", "2026-01-01T00:00:02Z", false)
		putSnap(t, mem, prefix, "snap-2", "snap-1", "2026-01-01T00:00:03Z", true)
		putSnap(t, mem, prefix, "snap-abandoned", "snap-1", "2026-01-01T00:00:04Z", false)

		if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
			KeepRecentSnapshots: 3,
			MinObjectAge:        0,
		}); err != nil {
			t.Fatalf("GarbageCollectRemote: %v", err)
		}
		for _, keep := range []string{"snap-0", "snap-1", "snap-2"} {
			if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
				t.Fatalf("expected committed snapshot %q retained, Stat err=%v", keep, err)
			}
		}
		if _, err := mem.Stat(ctx, prefix+"/snapshots/snap-abandoned/"+DefaultManifestFileName); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected abandoned snapshot swept, Stat err=%v", err)
		}
	})

	t.Run("rollback_live_pointer_preserves_forward_snapshot_in_open_slot", func(t *testing.T) {
		mem := NewMemoryBackend()
		prefix := "rollback-forward"
		// Committed chain A -> B -> C, then live pointer rolled back from C to B
		// with KeepRecentSnapshots=3: live chain [B, A] fills 2 slots and C fills
		// the remaining open 3rd slot so roll-forward to C stays possible.
		putSnap(t, mem, prefix, "snap-a", "", "2026-01-01T00:00:01Z", false)
		putSnap(t, mem, prefix, "snap-b", "snap-a", "2026-01-01T00:00:02Z", true)
		putSnap(t, mem, prefix, "snap-c", "snap-b", "2026-01-01T00:00:03Z", false)

		if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
			KeepRecentSnapshots: 3,
			MinObjectAge:        0,
		}); err != nil {
			t.Fatalf("GarbageCollectRemote: %v", err)
		}
		for _, keep := range []string{"snap-a", "snap-b", "snap-c"} {
			if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
				t.Fatalf("expected snapshot %q retained for roll-forward, Stat err=%v", keep, err)
			}
		}
	})

	t.Run("legacy_parentless_rollback_stays_additive_to_keep_recent", func(t *testing.T) {
		mem := NewMemoryBackend()
		prefix := "legacy-rollback"
		putSnap(t, mem, prefix, "snap-a", "", "2026-01-01T00:00:01Z", false)
		putSnap(t, mem, prefix, "snap-b", "", "2026-01-01T00:00:02Z", false)
		putSnap(t, mem, prefix, "snap-c", "", "2026-01-01T00:00:03Z", true)
		rollbackKey := prefix + "/rollback.json"
		if err := mem.Put(ctx, rollbackKey, []byte(`{"snapshot_id":"snap-a"}`), "application/json"); err != nil {
			t.Fatalf("Put rollback: %v", err)
		}

		if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
			KeepRecentSnapshots: 2,
			MinObjectAge:        0,
			RollbackPointerKey:  "rollback.json",
		}); err != nil {
			t.Fatalf("GarbageCollectRemote: %v", err)
		}
		for _, keep := range []string{"snap-a", "snap-b", "snap-c"} {
			if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
				t.Fatalf("expected snapshot %q retained (C, B by KeepRecent=2 plus A by rollback), Stat err=%v", keep, err)
			}
		}
	})

	t.Run("parentless_live_with_linked_rollback_ancestry_preserved_over_abandoned", func(t *testing.T) {
		mem := NewMemoryBackend()
		prefix := "parentless-live-linked-rollback"
		putSnap(t, mem, prefix, "snap-p", "", "2026-01-01T00:00:01Z", false)
		putSnap(t, mem, prefix, "snap-r", "snap-p", "2026-01-01T00:00:02Z", false)
		putSnap(t, mem, prefix, "snap-live", "", "2026-01-01T00:00:03Z", true)
		putSnap(t, mem, prefix, "snap-abandoned", "snap-p", "2026-01-01T00:00:04Z", false)
		rollbackKey := prefix + "/rollback.json"
		if err := mem.Put(ctx, rollbackKey, []byte(`{"snapshot_id":"snap-r"}`), "application/json"); err != nil {
			t.Fatalf("Put rollback: %v", err)
		}

		if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
			KeepRecentSnapshots: 3,
			MinObjectAge:        0,
			RollbackPointerKey:  "rollback.json",
		}); err != nil {
			t.Fatalf("GarbageCollectRemote: %v", err)
		}
		for _, keep := range []string{"snap-live", "snap-r", "snap-p"} {
			if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
				t.Fatalf("expected %q retained from live+rollback ancestry, Stat err=%v", keep, err)
			}
		}
		if _, err := mem.Stat(ctx, prefix+"/snapshots/snap-abandoned/"+DefaultManifestFileName); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected newer abandoned snapshot swept, Stat err=%v", err)
		}
	})

	t.Run("parentless_rollback_does_not_consume_live_chain_slot", func(t *testing.T) {
		mem := NewMemoryBackend()
		prefix := "parentless-rollback-slot"
		// 2-snapshot live chain A <- B(live), unrelated old parentless rollback
		// target R, and newer off-chain snapshot C with KeepRecentSnapshots=3:
		// R must stay unconditionally protected without consuming the 3rd slot
		// needed for C.
		putSnap(t, mem, prefix, "snap-r", "", "2026-01-01T00:00:01Z", false)
		putSnap(t, mem, prefix, "snap-a", "", "2026-01-01T00:00:02Z", false)
		putSnap(t, mem, prefix, "snap-b", "snap-a", "2026-01-01T00:00:03Z", true)
		putSnap(t, mem, prefix, "snap-c", "", "2026-01-01T00:00:04Z", false)
		rollbackKey := prefix + "/rollback.json"
		if err := mem.Put(ctx, rollbackKey, []byte(`{"snapshot_id":"snap-r"}`), "application/json"); err != nil {
			t.Fatalf("Put rollback: %v", err)
		}

		if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
			KeepRecentSnapshots: 3,
			MinObjectAge:        0,
			RollbackPointerKey:  "rollback.json",
		}); err != nil {
			t.Fatalf("GarbageCollectRemote: %v", err)
		}
		for _, keep := range []string{"snap-a", "snap-b", "snap-c", "snap-r"} {
			if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
				t.Fatalf("expected %q retained (A, B, C in KeepRecent=3 plus unconditional R), Stat err=%v", keep, err)
			}
		}
	})

	t.Run("dangling_rollback_parent_does_not_consume_keep_recent_slot", func(t *testing.T) {
		mem := NewMemoryBackend()
		prefix := "dangling-rollback-slot"
		// Live chain A <- B(live), unrelated off-chain snapshot C, and a newer
		// rollback target R whose ParentSnapshotID points to a missing snapshot.
		// Because R adds no resolvable ancestor beyond itself, R must stay
		// unconditionally protected without consuming one of KeepRecent=3 slots
		// (leaving slots for A, B, and C).
		putSnap(t, mem, prefix, "snap-a", "", "2026-01-01T00:00:01Z", false)
		putSnap(t, mem, prefix, "snap-b", "snap-a", "2026-01-01T00:00:02Z", true)
		putSnap(t, mem, prefix, "snap-c", "", "2026-01-01T00:00:03Z", false)
		putSnap(t, mem, prefix, "snap-r", "snap-missing", "2026-01-01T00:00:04Z", false)
		rollbackKey := prefix + "/rollback.json"
		if err := mem.Put(ctx, rollbackKey, []byte(`{"snapshot_id":"snap-r"}`), "application/json"); err != nil {
			t.Fatalf("Put rollback: %v", err)
		}

		if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
			KeepRecentSnapshots: 3,
			MinObjectAge:        0,
			RollbackPointerKey:  "rollback.json",
		}); err != nil {
			t.Fatalf("GarbageCollectRemote: %v", err)
		}
		for _, keep := range []string{"snap-a", "snap-b", "snap-c", "snap-r"} {
			if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
				t.Fatalf("expected %q retained (A, B, C in KeepRecent=3 plus unconditional dangling-parent R), Stat err=%v", keep, err)
			}
		}
	})

	t.Run("parentless_live_with_dangling_or_empty_rollback_parent_keeps_all_recent_slots", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			rbParent string
		}{
			{name: "dangling_parent", rbParent: "snap-missing"},
			{name: "empty_parent", rbParent: ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mem := NewMemoryBackend()
				prefix := "parentless-live-" + tc.name
				putSnap(t, mem, prefix, "snap-a", "", "2026-01-01T00:00:01Z", false)
				putSnap(t, mem, prefix, "snap-b", "", "2026-01-01T00:00:02Z", false)
				putSnap(t, mem, prefix, "snap-c", "", "2026-01-01T00:00:03Z", true)
				putSnap(t, mem, prefix, "snap-r", tc.rbParent, "2026-01-01T00:00:04Z", false)
				rollbackKey := prefix + "/rollback.json"
				if err := mem.Put(ctx, rollbackKey, []byte(`{"snapshot_id":"snap-r"}`), "application/json"); err != nil {
					t.Fatalf("Put rollback: %v", err)
				}

				if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
					KeepRecentSnapshots: 3,
					MinObjectAge:        0,
					RollbackPointerKey:  "rollback.json",
				}); err != nil {
					t.Fatalf("GarbageCollectRemote: %v", err)
				}
				for _, keep := range []string{"snap-a", "snap-b", "snap-c", "snap-r"} {
					if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
						t.Fatalf("expected %q retained (A, B, C in KeepRecent=3 plus unconditional R), Stat err=%v", keep, err)
					}
				}
			})
		}

		t.Run("self_parent_rejected_by_manifest_validation", func(t *testing.T) {
			mem := NewMemoryBackend()
			prefix := "parentless-live-self_parent"
			putSnap(t, mem, prefix, "snap-c", "", "2026-01-01T00:00:03Z", true)
			putSnap(t, mem, prefix, "snap-r", "snap-r", "2026-01-01T00:00:04Z", false)
			rollbackKey := prefix + "/rollback.json"
			if err := mem.Put(ctx, rollbackKey, []byte(`{"snapshot_id":"snap-r"}`), "application/json"); err != nil {
				t.Fatalf("Put rollback: %v", err)
			}
			_, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
				KeepRecentSnapshots: 3,
				MinObjectAge:        0,
				RollbackPointerKey:  "rollback.json",
			})
			if err == nil || !strings.Contains(err.Error(), "cannot equal snapshot_id") {
				t.Fatalf("expected self-parent validation error, got %v", err)
			}
		})
	})

	t.Run("legacy_writer_publishing_parentless_on_linked_chain_preserves_prior", func(t *testing.T) {
		mem := NewMemoryBackend()
		prefix := "legacy-chain-break"
		putSnap(t, mem, prefix, "snap-a", "", "2026-01-01T00:00:01Z", false)
		putSnap(t, mem, prefix, "snap-b", "snap-a", "2026-01-01T00:00:02Z", false)
		// Legacy writer commits parentless snap-c on top of linked snap-b.
		putSnap(t, mem, prefix, "snap-c", "", "2026-01-01T00:00:03Z", true)

		if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
			KeepRecentSnapshots: 2,
			MinObjectAge:        0,
		}); err != nil {
			t.Fatalf("GarbageCollectRemote: %v", err)
		}
		for _, keep := range []string{"snap-b", "snap-c"} {
			if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
				t.Fatalf("expected snapshot %q retained conservatively, Stat err=%v", keep, err)
			}
		}
		if _, err := mem.Stat(ctx, prefix+"/snapshots/snap-a/"+DefaultManifestFileName); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected oldest snapshot snap-a swept, Stat err=%v", err)
		}
	})

	t.Run("abandoned_cas_fork_excluded_for_keep_recent_2_and_3", func(t *testing.T) {
		for _, keepRecent := range []int{2, 3} {
			mem := NewMemoryBackend()
			prefix := "fork-keep"
			putSnap(t, mem, prefix, "snap-1", "", "2026-01-01T00:00:01Z", false)
			putSnap(t, mem, prefix, "snap-2", "snap-1", "2026-01-01T00:00:02Z", false)
			putSnap(t, mem, prefix, "snap-3", "snap-2", "2026-01-01T00:00:03Z", true)
			putSnap(t, mem, prefix, "snap-abandoned", "snap-1", "2026-01-01T00:00:04Z", false)

			if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
				KeepRecentSnapshots: keepRecent,
				MinObjectAge:        0,
			}); err != nil {
				t.Fatalf("GarbageCollectRemote(keepRecent=%d): %v", keepRecent, err)
			}
			wantKeep := []string{"snap-2", "snap-3"}
			if keepRecent == 3 {
				wantKeep = []string{"snap-1", "snap-2", "snap-3"}
			}
			for _, keep := range wantKeep {
				if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
					t.Fatalf("keepRecent=%d: expected committed snapshot %q retained, Stat err=%v", keepRecent, keep, err)
				}
			}
			if _, err := mem.Stat(ctx, prefix+"/snapshots/snap-abandoned/"+DefaultManifestFileName); !errors.Is(err, ErrNotFound) {
				t.Fatalf("keepRecent=%d: expected abandoned CAS fork swept, Stat err=%v", keepRecent, err)
			}
		}
	})

	t.Run("parent_cycle_terminates_cleanly", func(t *testing.T) {
		mem := NewMemoryBackend()
		prefix := "chain-cycle"
		putSnap(t, mem, prefix, "snap-a", "snap-b", "2026-01-01T00:00:01Z", false)
		putSnap(t, mem, prefix, "snap-b", "snap-a", "2026-01-01T00:00:02Z", true)
		putSnap(t, mem, prefix, "snap-orphan", "snap-b", "2026-01-01T00:00:03Z", false)

		if _, err := GarbageCollectRemote(ctx, mem, prefix, GCOptions{
			KeepRecentSnapshots: 2,
			MinObjectAge:        0,
		}); err != nil {
			t.Fatalf("GarbageCollectRemote(cycle): %v", err)
		}
		for _, keep := range []string{"snap-a", "snap-b"} {
			if _, err := mem.Stat(ctx, prefix+"/snapshots/"+keep+"/"+DefaultManifestFileName); err != nil {
				t.Fatalf("expected cyclic chain snapshot %q retained, Stat err=%v", keep, err)
			}
		}
		if _, err := mem.Stat(ctx, prefix+"/snapshots/snap-orphan/"+DefaultManifestFileName); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected orphan snapshot swept, Stat err=%v", err)
		}
	})
}
