package dictdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

type dictLifetimeAccounting struct {
	mu             sync.Mutex
	activeBytes    uint64
	peakBytes      uint64
	activeReleases int
	budgetBytes    uint64
}

func (a *dictLifetimeAccounting) admit(sizes DictionaryReadAllocationSizes) (func(), error) {
	total := sizes.Owner + sizes.Callback + sizes.Definition + sizes.Payload + sizes.Pin +
		sizes.Snapshot.Wrapper + sizes.Snapshot.PrimaryRoot + sizes.Snapshot.PinSet +
		sizes.Snapshot.Refs + sizes.Snapshot.IDs + sizes.Snapshot.PinRef +
		sizes.Snapshot.ValueLog.Wrapper + sizes.Snapshot.ValueLog.MapEnvelope +
		sizes.Snapshot.ValueLog.FileWrapper + sizes.Snapshot.ValueLog.PathEnvelope
	a.mu.Lock()
	if a.budgetBytes > 0 && a.activeBytes+total > a.budgetBytes {
		a.mu.Unlock()
		return nil, ErrReadDefinitionCapacity
	}
	a.activeBytes += total
	if a.activeBytes > a.peakBytes {
		a.peakBytes = a.activeBytes
	}
	a.activeReleases++
	a.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			a.mu.Lock()
			a.activeBytes -= total
			a.activeReleases--
			a.mu.Unlock()
		})
	}, nil
}

func TestAutoDictionaryLifetime(t *testing.T) {
	cases := []struct {
		name             string
		pointerThreshold int
		payloadA         []byte
		payloadB         []byte
	}{
		{
			name:             "inline",
			pointerThreshold: 0,
			payloadA:         []byte("dict-lifetime-inline-A-v1"),
			payloadB:         []byte("dict-lifetime-inline-B-v2"),
		},
		{
			name:             "chunked",
			pointerThreshold: 0,
			payloadA:         bytes.Repeat([]byte("dict-lifetime-chunked-A-"), 200),
			payloadB:         bytes.Repeat([]byte("dict-lifetime-chunked-B-"), 220),
		},
		{
			name:             "pointer_backed",
			pointerThreshold: 1,
			payloadA:         bytes.Repeat([]byte("dict-lifetime-pointer-A-"), 180),
			payloadB:         bytes.Repeat([]byte("dict-lifetime-pointer-B-"), 200),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			backend, err := db.Open(db.Options{Dir: dir, ChunkSize: 64 * 1024})
			if err != nil {
				t.Fatalf("db.Open: %v", err)
			}
			store := New(backend)
			store.SetPointerThreshold(tc.pointerThreshold)

			var failBegin atomic.Bool
			var failFinish atomic.Bool
			errInjected := errors.New("injected durable flush failure")
			backend.SetSystemRootMutationFence(func() (func() error, error) {
				if failBegin.Load() {
					return nil, errInjected
				}
				return func() error {
					if failFinish.Load() {
						return errInjected
					}
					return nil
				}, nil
			})

			// 1. Stage A; onDurable must NOT fire until a durable flush commits.
			var durableA atomic.Int64
			sumA := sha256.Sum256(tc.payloadA)
			idA, err := store.StagePublishDict(ctx, tc.payloadA, 4, "single_value", true, func(got uint64) {
				if got != binary.BigEndian.Uint64(sumA[:8]) {
					t.Errorf("onDurable(A) got id=%d mismatch", got)
				}
				durableA.Add(1)
			})
			if err != nil {
				_ = backend.Close()
				t.Fatalf("StagePublishDict(A): %v", err)
			}
			if !store.HasStagedOps() || durableA.Load() != 0 {
				_ = backend.Close()
				t.Fatalf("expected staged A pending with 0 callbacks, hasStaged=%v durableA=%d", store.HasStagedOps(), durableA.Load())
			}

			// 2. Inject failed durable flush BEFORE root publication.
			failStart := time.Now()
			failBegin.Store(true)
			if err := store.FlushStagedOps(true); !errors.Is(err, errInjected) {
				_ = backend.Close()
				t.Fatalf("FlushStagedOps(failBegin) err=%v, want %v", err, errInjected)
			}
			failDur := time.Since(failStart)
			if !store.HasStagedOps() || durableA.Load() != 0 {
				_ = backend.Close()
				t.Fatalf("after failed flush: hasStaged=%v durableA=%d, want true/0", store.HasStagedOps(), durableA.Load())
			}
			if cur, err := store.GetCurrent(ctx); err != nil || cur != 0 {
				_ = backend.Close()
				t.Fatalf("current after failed flush = (%d,%v), want (0,nil)", cur, err)
			}

			// 3. Retry cleanly: A becomes durable and onDurable(A) fires once.
			failBegin.Store(false)
			if err := store.FlushStagedOps(true); err != nil {
				_ = backend.Close()
				t.Fatalf("FlushStagedOps(retry A): %v", err)
			}
			if store.HasStagedOps() || durableA.Load() != 1 {
				_ = backend.Close()
				t.Fatalf("after retry flush: hasStaged=%v durableA=%d, want false/1", store.HasStagedOps(), durableA.Load())
			}
			if cur, err := store.GetCurrent(ctx); err != nil || cur != idA {
				_ = backend.Close()
				t.Fatalf("current after A commit = (%d,%v), want (%d,nil)", cur, err, idA)
			}

			// 4. Pin a snapshot + bounded read definition reading A.
			snapA := backend.AcquireSnapshot()
			if snapA == nil {
				_ = backend.Close()
				t.Fatal("AcquireSnapshot(A): nil")
			}
			acct := &dictLifetimeAccounting{}
			limits := valuelog.COWReadLimits{MaxRecordBytes: 1 << 20, MaxRawBytes: 1 << 20, MaxValueBytes: 1 << 20}
			defA, err := store.AcquireDictionaryReadDefinition(idA, limits, 64, acct.admit)
			if err != nil {
				_ = snapA.Close()
				_ = backend.Close()
				t.Fatalf("AcquireDictionaryReadDefinition(A): %v", err)
			}
			if !bytes.Equal(defA.Bytes, tc.payloadA) {
				defA.Close()
				_ = snapA.Close()
				_ = backend.Close()
				t.Fatalf("defA bytes mismatch")
			}
			acct.mu.Lock()
			retainedBytesA := acct.activeBytes
			acct.mu.Unlock()

			// 5. Rotate to B (test post-commit fence failure reports error yet does not lose B or double-fire).
			rotStart := time.Now()
			var durableB atomic.Int64
			idB, err := store.StagePublishDict(ctx, tc.payloadB, 8, "single_value", true, func(got uint64) {
				if got != idA {
					durableB.Add(1)
				}
			})
			if err != nil {
				defA.Close()
				_ = snapA.Close()
				_ = backend.Close()
				t.Fatalf("StagePublishDict(B): %v", err)
			}
			failFinish.Store(true)
			if err := store.FlushStagedOps(true); !errors.Is(err, errInjected) {
				defA.Close()
				_ = snapA.Close()
				_ = backend.Close()
				t.Fatalf("FlushStagedOps(failFinish B) err=%v, want %v", err, errInjected)
			}
			failFinish.Store(false)
			if err := store.FlushStagedOps(true); err != nil {
				defA.Close()
				_ = snapA.Close()
				_ = backend.Close()
				t.Fatalf("FlushStagedOps(settle B): %v", err)
			}
			rotDur := time.Since(rotStart)
			if store.HasStagedOps() || durableB.Load() != 1 {
				defA.Close()
				_ = snapA.Close()
				_ = backend.Close()
				t.Fatalf("after B rotation: hasStaged=%v durableB=%d, want false/1", store.HasStagedOps(), durableB.Load())
			}

			// 6. While A is pinned via ProtectedDictIDs, SystemMetadataGC MUST NOT retire A or B.
			gcPinned, err := backend.SystemMetadataGC(ctx, db.SystemMetadataGCOptions{
				Audit: db.SystemMetadataAuditOptions{
					KeepRecentPublishedDicts: -1,
					ProtectedDictIDs:         []uint64{idA},
				},
			})
			if err != nil {
				defA.Close()
				_ = snapA.Close()
				_ = backend.Close()
				t.Fatalf("SystemMetadataGC(pinned A): %v", err)
			}
			if gcPinned.DictsDeleted != 0 {
				defA.Close()
				_ = snapA.Close()
				_ = backend.Close()
				t.Fatalf("premature retirement while A pinned: %+v", gcPinned)
			}
			if gotA, err := store.GetDictBytes(ctx, idA); err != nil || !bytes.Equal(gotA, tc.payloadA) {
				defA.Close()
				_ = snapA.Close()
				_ = backend.Close()
				t.Fatalf("pinned A missing or corrupted after GC: err=%v", err)
			}
			if !bytes.Equal(defA.Bytes, tc.payloadA) {
				defA.Close()
				_ = snapA.Close()
				_ = backend.Close()
				t.Fatalf("defA corrupted during rotation/GC")
			}

			// Release pinned A snapshot and definition; accounting must return to 0.
			defA.Close()
			if err := snapA.Close(); err != nil {
				_ = backend.Close()
				t.Fatalf("snapA.Close: %v", err)
			}
			acct.mu.Lock()
			leakedBytes := acct.activeBytes
			leakedReleases := acct.activeReleases
			peakBytes := acct.peakBytes
			acct.mu.Unlock()
			if leakedBytes != 0 || leakedReleases != 0 {
				_ = backend.Close()
				t.Fatalf("accounting leak after defA.Close: activeBytes=%d activeReleases=%d", leakedBytes, leakedReleases)
			}

			// 7. Compact after unpinning A: A is reclaimed, B remains intact.
			gcUnpinned, err := backend.SystemMetadataGC(ctx, db.SystemMetadataGCOptions{
				Audit: db.SystemMetadataAuditOptions{
					KeepRecentPublishedDicts: -1,
				},
			})
			if err != nil {
				_ = backend.Close()
				t.Fatalf("SystemMetadataGC(unpinned A): %v", err)
			}
			if gcUnpinned.DictsDeleted != 1 {
				_ = backend.Close()
				t.Fatalf("expected unpinned A to be reclaimed (DictsDeleted=1), got %+v", gcUnpinned)
			}
			if _, err := store.GetDictBytes(ctx, idA); !errors.Is(err, valuelog.ErrMissingDict) {
				_ = backend.Close()
				t.Fatalf("expected reclaimed A to return ErrMissingDict, got %v", err)
			}
			if gotB, err := store.GetDictBytes(ctx, idB); err != nil || !bytes.Equal(gotB, tc.payloadB) {
				_ = backend.Close()
				t.Fatalf("current B damaged after GC: err=%v", err)
			}

			// 8. Reopen and verify B survives and A stays reclaimed with zero missing references.
			if err := backend.Close(); err != nil {
				t.Fatalf("backend.Close: %v", err)
			}
			reopened, err := db.Open(db.Options{Dir: dir, ChunkSize: 64 * 1024})
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer func() { _ = reopened.Close() }()
			rstore := New(reopened)
			if cur, err := rstore.GetCurrent(ctx); err != nil || cur != idB {
				t.Fatalf("reopen current = (%d,%v), want (%d,nil)", cur, err, idB)
			}
			if gotB, err := rstore.GetDictBytes(ctx, idB); err != nil || !bytes.Equal(gotB, tc.payloadB) {
				t.Fatalf("reopen B mismatch: err=%v", err)
			}
			if _, err := rstore.GetDictBytes(ctx, idA); !errors.Is(err, valuelog.ErrMissingDict) {
				t.Fatalf("reopen reclaimed A err=%v, want ErrMissingDict", err)
			}
			t.Logf("dict_lifetime[%s]: fail_flush=%s rotate=%s retained_bytes_A=%d peak_bytes=%d payload_A=%d",
				tc.name, failDur, rotDur, retainedBytesA, peakBytes, len(tc.payloadA))
		})
	}
}

func TestAutoDictionaryLifetime_IdentityReuseFailsClosedOnMissingOrConflict(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	backend, err := db.Open(db.Options{Dir: dir, ChunkSize: 64 * 1024})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer func() { _ = backend.Close() }()
	store := New(backend)

	dictA := []byte("immutable-dict-A")
	dictB := []byte("conflicting-dict-B")
	idA, err := store.PutDictBytes(ctx, dictA)
	if err != nil {
		t.Fatalf("PutDictBytes(A): %v", err)
	}

	// 1. Corrupt hash mapping so hash(dictB) points to existing idA with different bytes.
	sumB := sha256.Sum256(dictB)
	idBuf := make([]byte, 8)
	binary.BigEndian.PutUint64(idBuf, idA)
	if err := backend.ApplySystemOps([]db.SystemKVOp{{Key: hashKey(sumB), Value: idBuf}}, true); err != nil {
		t.Fatalf("seed conflicting hash: %v", err)
	}
	if _, err := store.PutDictBytes(ctx, dictB); err == nil {
		t.Fatalf("PutDictBytes accepted conflicting hash mapping")
	}
	if _, err := store.PublishDict(ctx, dictB, 4, "single_value", true); err == nil {
		t.Fatalf("PublishDict accepted conflicting hash mapping")
	}
	if _, err := store.StagePublishDict(ctx, dictB, 4, "single_value", true, nil); err == nil {
		t.Fatalf("StagePublishDict accepted conflicting hash mapping")
	}

	// 2. Orphaned hash mapping pointing to a non-existent dict ID must fail closed.
	// 2. Direct ApplySystemOps must reject creating an orphaned hash entry referencing a missing dict.
	dictC := []byte("orphaned-hash-dict-C")
	sumC := sha256.Sum256(dictC)
	missingIDBuf := make([]byte, 8)
	binary.BigEndian.PutUint64(missingIDBuf, 0xdeadbeefcafebabe)
	if err := backend.ApplySystemOps([]db.SystemKVOp{{Key: hashKey(sumC), Value: missingIDBuf}}, true); !errors.Is(err, valuelog.ErrMissingDict) {
		t.Fatalf("ApplySystemOps orphaned hash err=%v, want ErrMissingDict", err)
	}
	if val, err := backend.GetSystem(hashKey(sumC)); err != nil || val != nil {
		t.Fatalf("expected no orphaned hash entry committed, got val=%x err=%v", val, err)
	}
	// StagePublishDict and PutDictBytes must also recover cleanly after the rejected orphaned hash.
	if _, err := store.PutDictBytes(ctx, dictC); err != nil {
		t.Fatalf("PutDictBytes after rejected orphaned hash: %v", err)
	}
	if _, err := store.StagePublishDict(ctx, dictC, 4, "single_value", true, nil); err != nil {
		t.Fatalf("StagePublishDict after rejected orphaned hash: %v", err)
	}

	// 3. Hash entry pointing to reserved ID 0 must fail closed.
	dictD := []byte("reserved-zero-dict-D")
	sumD := sha256.Sum256(dictD)
	zeroBuf := make([]byte, 8)
	if err := backend.ApplySystemOps([]db.SystemKVOp{{Key: hashKey(sumD), Value: zeroBuf}}, true); err != nil {
		t.Fatalf("seed zero hash: %v", err)
	}
	if _, err := store.PutDictBytes(ctx, dictD); err == nil {
		t.Fatalf("PutDictBytes accepted reserved dict id 0")
	}

	// 4. Existing empty dictionary definition must be distinguished from missing and reused cleanly.
	emptyID, err := store.PutDictBytes(ctx, []byte{})
	if err != nil {
		t.Fatalf("PutDictBytes(empty): %v", err)
	}
	reuseID, err := store.PutDictBytes(ctx, []byte{})
	if err != nil || reuseID != emptyID {
		t.Fatalf("PutDictBytes(empty reuse) = (%d, %v), want (%d, nil)", reuseID, err, emptyID)
	}
	pubID, err := store.PublishDict(ctx, []byte{}, 4, "single_value", true)
	if err != nil || pubID != emptyID {
		t.Fatalf("PublishDict(empty reuse) = (%d, %v), want (%d, nil)", pubID, err, emptyID)
	}
	stagedID, err := store.StagePublishDict(ctx, []byte{}, 4, "single_value", true, nil)
	if err != nil || stagedID != emptyID {
		t.Fatalf("StagePublishDict(empty reuse) = (%d, %v), want (%d, nil)", stagedID, err, emptyID)
	}
}

func TestAutoDictionaryLifetime_RotationBoundedRetention(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	backend, err := db.Open(db.Options{Dir: dir, ChunkSize: 64 * 1024})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer func() { _ = backend.Close() }()
	store := New(backend)

	const rotations = 24
	limits := valuelog.COWReadLimits{MaxRecordBytes: 1 << 20, MaxValueBytes: 1 << 20}
	acct := &dictLifetimeAccounting{budgetBytes: 16 << 10}
	var retained []*DictionaryReadDefinition
	defer func() {
		for _, d := range retained {
			d.Close()
		}
	}()

	var budgetHits int
	for i := 0; i < rotations; i++ {
		payload := []byte(fmt.Sprintf("rotation-dict-%03d-%s", i, bytes.Repeat([]byte("x"), 256)))
		id, err := store.PublishDict(ctx, payload, 4, "single_value", true)
		if err != nil {
			t.Fatalf("PublishDict(%d): %v", i, err)
		}
		def, err := store.AcquireDictionaryReadDefinition(id, limits, 64, acct.admit)
		if errors.Is(err, ErrReadDefinitionCapacity) {
			budgetHits++
			// Release oldest retained definition to verify plateau/reclamation.
			if len(retained) > 0 {
				retained[0].Close()
				retained = retained[1:]
			}
			continue
		}
		if err != nil {
			t.Fatalf("AcquireDictionaryReadDefinition(%d): %v", i, err)
		}
		retained = append(retained, def)
	}
	if budgetHits == 0 {
		t.Fatalf("expected bounded admission budget to cap retained definitions during %d rotations", rotations)
	}
	acct.mu.Lock()
	peak := acct.peakBytes
	acct.mu.Unlock()
	if peak > acct.budgetBytes {
		t.Fatalf("peak admitted bytes=%d exceeded frozen budget=%d", peak, acct.budgetBytes)
	}
	for _, d := range retained {
		d.Close()
	}
	retained = nil
	acct.mu.Lock()
	afterBytes, afterReleases := acct.activeBytes, acct.activeReleases
	acct.mu.Unlock()
	if afterBytes != 0 || afterReleases != 0 {
		t.Fatalf("retention leak after closing all definitions: activeBytes=%d activeReleases=%d", afterBytes, afterReleases)
	}
	t.Logf("dict_rotation_bounded: rotations=%d budget_bytes=%d peak_bytes=%d budget_hits=%d",
		rotations, acct.budgetBytes, peak, budgetHits)
}

func TestAutoDictionaryLifetime_UncachedPublicationValidation(t *testing.T) {
	t.Run("inline_corrupt_with_warm_cache", func(t *testing.T) {
		ctx := context.Background()
		backend, err := db.Open(db.Options{Dir: t.TempDir(), ChunkSize: 64 * 1024})
		if err != nil {
			t.Fatalf("db.Open: %v", err)
		}
		defer func() { _ = backend.Close() }()
		store := New(backend)

		dictBytes := bytes.Repeat([]byte("inline-dict-"), 32)
		dictID, err := store.PublishDict(ctx, dictBytes, 4, "single_value", true)
		if err != nil {
			t.Fatalf("PublishDict(initial): %v", err)
		}
		// Warm systemDictCache with the valid payload.
		if got, err := store.GetDictBytes(ctx, dictID); err != nil || !bytes.Equal(got, dictBytes) {
			t.Fatalf("GetDictBytes warm failed: len=%d err=%v", len(got), err)
		}
		// Move current pointer to another healthy dict so we can assert failed reuse does not activate dictID.
		otherBytes := bytes.Repeat([]byte("other-healthy-"), 32)
		otherID, err := store.PublishDict(ctx, otherBytes, 4, "single_value", true)
		if err != nil {
			t.Fatalf("PublishDict(other): %v", err)
		}

		// Corrupt persisted inline definition directly via ApplySystemOps without evicting systemDictCache.
		corrupt := make([]byte, 1+len(dictBytes))
		corrupt[0] = db.SystemDictEncodingInline
		copy(corrupt[1:], dictBytes)
		corrupt[1] ^= 0xff
		if err := backend.ApplySystemOps([]db.SystemKVOp{{Key: db.SystemDictBytesKey(dictID), Value: corrupt}}, true); err != nil {
			t.Fatalf("ApplySystemOps(corrupt inline): %v", err)
		}
		// Confirm cache still holds the old valid bytes.
		if cached, err := backend.LookupSystemDictBytes(dictID); err != nil || !bytes.Equal(cached, dictBytes) {
			t.Fatalf("expected warm cache before reuse check: len=%d err=%v", len(cached), err)
		}

		if _, err := store.PublishDict(ctx, dictBytes, 4, "single_value", true); err == nil {
			t.Fatal("PublishDict unexpectedly succeeded with corrupted persisted inline definition")
		}
		if _, err := store.StagePublishDict(ctx, dictBytes, 4, "single_value", true, nil); err == nil {
			t.Fatal("StagePublishDict unexpectedly succeeded with corrupted persisted inline definition")
		}
		cur, err := store.GetCurrentForClass(ctx, "single_value")
		if err != nil || cur != otherID {
			t.Fatalf("current changed after failed reuse: got=%d want=%d err=%v", cur, otherID, err)
		}
	})

	t.Run("chunked_missing_chunk_with_warm_cache", func(t *testing.T) {
		ctx := context.Background()
		backend, err := db.Open(db.Options{Dir: t.TempDir(), ChunkSize: 64 * 1024})
		if err != nil {
			t.Fatalf("db.Open: %v", err)
		}
		defer func() { _ = backend.Close() }()
		store := New(backend)

		dictBytes := bytes.Repeat([]byte("chunked-dict-payload-"), (db.SystemDictChunkSize/10)+16)
		if len(dictBytes) <= db.SystemDictChunkSize {
			t.Fatalf("expected chunked dict > %d bytes, got %d", db.SystemDictChunkSize, len(dictBytes))
		}
		dictID, err := store.PublishDict(ctx, dictBytes, 4, "single_value", true)
		if err != nil {
			t.Fatalf("PublishDict(chunked): %v", err)
		}
		// Warm systemDictCache with the valid payload.
		if got, err := store.GetDictBytes(ctx, dictID); err != nil || !bytes.Equal(got, dictBytes) {
			t.Fatalf("GetDictBytes warm failed: len=%d err=%v", len(got), err)
		}
		otherBytes := bytes.Repeat([]byte("other-chunked-ok-"), 24)
		otherID, err := store.PublishDict(ctx, otherBytes, 4, "single_value", true)
		if err != nil {
			t.Fatalf("PublishDict(other): %v", err)
		}

		// Delete chunk 0 directly via ApplySystemOps without evicting systemDictCache.
		if err := backend.ApplySystemOps([]db.SystemKVOp{{Key: db.SystemDictChunkKey(dictID, 0), Delete: true}}, true); err != nil {
			t.Fatalf("ApplySystemOps(delete chunk 0): %v", err)
		}
		if cached, err := backend.LookupSystemDictBytes(dictID); err != nil || !bytes.Equal(cached, dictBytes) {
			t.Fatalf("expected warm cache before reuse check: len=%d err=%v", len(cached), err)
		}

		if _, err := store.PublishDict(ctx, dictBytes, 4, "single_value", true); err == nil {
			t.Fatal("PublishDict unexpectedly succeeded with deleted persisted chunk")
		}
		if _, err := store.StagePublishDict(ctx, dictBytes, 4, "single_value", true, nil); err == nil {
			t.Fatal("StagePublishDict unexpectedly succeeded with deleted persisted chunk")
		}
		cur, err := store.GetCurrentForClass(ctx, "single_value")
		if err != nil || cur != otherID {
			t.Fatalf("current changed after failed reuse: got=%d want=%d err=%v", cur, otherID, err)
		}
	})
}

// Regression test for PRRT_kwDOWSOVKs7Gju9C: when a definition exists without
// its dict/hash/<sum> index entry and SystemMetadataGC reclaims the definition
// between resolvePublishIdentityLocked and PutDictBytes' hash-only commit,
// validateDirectSystemOpReferencesLocked must reject the dangling hash write
// with ErrMissingDict so subsequent republication recovers cleanly.
func TestAutoDictionaryLifetime_HashOnlyRepairFailsClosedOnConcurrentGC(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	backend, err := db.Open(db.Options{Dir: dir, ChunkSize: 64 * 1024})
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer func() { _ = backend.Close() }()
	store := New(backend)

	payload := []byte("hash-only-repair-concurrent-gc-dict-payload")
	sum := sha256.Sum256(payload)
	hKey := hashKey(sum)
	dictID := binary.BigEndian.Uint64(sum[:8])

	// Seed definition without its dict/hash/<sum> entry.
	payloadOps, err := store.buildDictPayloadOpsLocked(dictID, sum, payload)
	if err != nil {
		t.Fatalf("buildDictPayloadOpsLocked: %v", err)
	}
	if err := backend.ApplySystemOps(payloadOps, true); err != nil {
		t.Fatalf("seed definition: %v", err)
	}

	// Step 1: resolvePublishIdentityLocked sees existing definition and requests hash-only repair.
	resolvedID, needWriteBytes, needWriteHash, err := store.resolvePublishIdentityLocked(hKey, sum, payload)
	if err != nil {
		t.Fatalf("resolvePublishIdentityLocked: %v", err)
	}
	if resolvedID != dictID || needWriteBytes || !needWriteHash {
		t.Fatalf("resolvePublishIdentityLocked = (id=%d needBytes=%v needHash=%v), want (%d, false, true)",
			resolvedID, needWriteBytes, needWriteHash, dictID)
	}

	// Step 2: Concurrent SystemMetadataGC reclaims the unreferenced definition.
	if _, err := backend.SystemMetadataGC(ctx, db.SystemMetadataGCOptions{
		Audit: db.SystemMetadataAuditOptions{KeepRecentPublishedDicts: -1},
	}); err != nil {
		t.Fatalf("SystemMetadataGC: %v", err)
	}
	if _, found, err := store.getDictBytesIfPresent(dictID); err != nil || found {
		t.Fatalf("expected GC to reclaim unreferenced definition %d (found=%v err=%v)", dictID, found, err)
	}

	// Step 3: Stale hash-only repair commit MUST fail closed with ErrMissingDict.
	valBuf := make([]byte, 8)
	binary.BigEndian.PutUint64(valBuf, resolvedID)
	if err := backend.ApplySystemOps([]db.SystemKVOp{{Key: hKey, Value: valBuf}}, true); !errors.Is(err, valuelog.ErrMissingDict) {
		t.Fatalf("stale hash-only ApplySystemOps err=%v, want ErrMissingDict", err)
	}
	if val, err := backend.GetSystem(hKey); err != nil || val != nil {
		t.Fatalf("expected no dangling hash entry after rejected repair, got val=%x err=%v", val, err)
	}

	// Step 4: Republication recovers cleanly and stores both definition and hash atomically.
	repubID, err := store.PutDictBytes(ctx, payload)
	if err != nil {
		t.Fatalf("PutDictBytes recovery: %v", err)
	}
	if repubID != dictID {
		t.Fatalf("republished dictID=%d want %d", repubID, dictID)
	}
	got, err := store.GetDictBytes(ctx, repubID)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("GetDictBytes after recovery mismatch: err=%v", err)
	}
}
