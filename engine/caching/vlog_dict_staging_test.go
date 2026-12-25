package caching

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/tree-db/compress/zstd"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/compression"
	"treedb.dev/internal/dictdb"
)

func TestCachingCheckpointPiggybacksStagedDictOnEmptyAndDirtyMemtables(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		ChunkSize:  64 << 10,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	cached, err := Open(dir, backend, Options{
		FlushThreshold: 4 << 20,
		DisableWAL:     false,
		RelaxedSync:    false,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("open caching: %v", err)
	}
	defer func() { _ = cached.Close() }()

	store := dictdb.New(backend)
	cached.SetDictStore(store)

	// Case 1: Dirty memtable checkpoint piggybacks the staged dict in one commit.
	if err := cached.Set([]byte("dirty/k1"), []byte("value-1")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	dict1 := bytes.Repeat([]byte("cached-dirty-piggyback-dict|"), 32)
	var gotID1 atomic.Uint64
	id1, err := store.StagePublishDict(context.Background(), dict1, 8, "single_value", true, func(id uint64) {
		gotID1.Store(id)
	})
	if err != nil {
		t.Fatalf("StagePublishDict(1): %v", err)
	}
	if gotID1.Load() != 0 {
		t.Fatal("staged dict activated before Checkpoint")
	}
	if err := cached.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(dirty): %v", err)
	}
	if gotID1.Load() != id1 {
		t.Fatalf("expected dirty Checkpoint to activate dict %d, got %d", id1, gotID1.Load())
	}
	if store.HasStagedOps() {
		t.Fatal("expected HasStagedOps=false after dirty Checkpoint")
	}

	// Case 2: Empty-memtable checkpoint also flushes a staged dict cleanly
	// without deadlocking on flushMu or leaving staged ops behind.
	dict2 := bytes.Repeat([]byte("cached-empty-piggyback-dict|"), 32)
	var gotID2 atomic.Uint64
	id2, err := store.StagePublishDict(context.Background(), dict2, 16, "single_value", true, func(id uint64) {
		gotID2.Store(id)
	})
	if err != nil {
		t.Fatalf("StagePublishDict(2): %v", err)
	}
	if err := cached.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(empty): %v", err)
	}
	if gotID2.Load() != id2 {
		t.Fatalf("expected empty-memtable Checkpoint to activate dict %d, got %d", id2, gotID2.Load())
	}
	if store.HasStagedOps() {
		t.Fatal("expected HasStagedOps=false after empty-memtable Checkpoint")
	}
	cur, err := store.GetCurrentForClass(context.Background(), "single_value")
	if err != nil || cur != id2 {
		t.Fatalf("GetCurrentForClass: got=%d want=%d err=%v", cur, id2, err)
	}
}

func TestCachingIdleLoopFlushesStagedDict(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		ChunkSize:  64 << 10,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	cached, err := Open(dir, backend, Options{
		FlushThreshold: 4 << 20,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("open caching: %v", err)
	}
	defer func() { _ = cached.Close() }()

	store := dictdb.New(backend)
	cached.SetDictStore(store)
	// Start background dict loop for idle-flush test.
	cached.wg.Add(1)
	go cached.valueLogDictLoop()

	dictBytes := bytes.Repeat([]byte("cached-idle-flush-dict|"), 32)
	var gotID atomic.Uint64
	id, err := store.StagePublishDict(context.Background(), dictBytes, 4, "single_value", true, func(id uint64) {
		gotID.Store(id)
	})
	if err != nil {
		t.Fatalf("StagePublishDict: %v", err)
	}
	cached.valueLogDictKick()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if gotID.Load() == id {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if gotID.Load() != id {
		t.Fatalf("timed out waiting for idle valueLogDictLoop to flush staged dict %d", id)
	}
}

func TestCurrentDictIDRefreshDefersWhileUnsyncedPiggybackPending(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		ChunkSize:  64 << 10,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	cached, err := Open(dir, backend, Options{
		FlushThreshold: 4 << 20,
		DisableWAL:     false,
		RelaxedSync:    false,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("open caching: %v", err)
	}
	defer func() { _ = cached.Close() }()

	store := dictdb.New(backend)
	cached.SetDictStore(store)

	// Stage a dictionary and commit it via an unsynced backend write so its
	// dict/current marker is visible in SystemRootPageID while still unsynced.
	dictBytes := bytes.Repeat([]byte("unsynced-refresh-guard-dict|"), 32)
	var activated atomic.Uint64
	dictID, err := store.StagePublishDict(context.Background(), dictBytes, 8, "single_value", true, func(id uint64) {
		activated.Store(id)
		cached.dictCurrentCached.Store(id)
		cached.dictCurrentCachedByClass[vlogDictClassSingleValue].Store(id)
	})
	if err != nil {
		t.Fatalf("StagePublishDict: %v", err)
	}
	b := backend.NewBatch()
	if err := b.Set([]byte("k/unsynced"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()

	if !store.HasUnsyncedOps() {
		t.Fatal("expected HasUnsyncedOps=true after unsynced piggybacked write")
	}

	// Force currentDictIDForClass to hit its refresh boundary (65,536th op).
	cached.dictCurrentOps.Store((1 << 16) - 1)
	cached.dictCurrentOpsByClass[vlogDictClassSingleValue].Store((1 << 16) - 1)
	gotID, err := cached.currentDictIDForClass(context.Background(), vlogDictClassSingleValue)
	if err != nil {
		t.Fatalf("currentDictIDForClass(unsynced): %v", err)
	}
	if gotID != 0 {
		t.Fatalf("currentDictIDForClass activated unsynced dict %d before sync (activated=%d)", gotID, activated.Load())
	}

	// Sync via backend Checkpoint -> activation runs and refreshes work again.
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("backend.Checkpoint: %v", err)
	}
	if store.HasUnsyncedOps() {
		t.Fatal("expected HasUnsyncedOps=false after Checkpoint")
	}
	if activated.Load() != dictID {
		t.Fatalf("expected activation of dict %d after Checkpoint, got %d", dictID, activated.Load())
	}
	gotID, err = cached.currentDictIDForClass(context.Background(), vlogDictClassSingleValue)
	if err != nil {
		t.Fatalf("currentDictIDForClass(synced): %v", err)
	}
	if gotID != dictID {
		t.Fatalf("expected synced dictID=%d, got %d", dictID, gotID)
	}
}

type flakyDirectDictStore struct {
	failRemaining atomic.Int32
	publishedID   atomic.Uint64
}

func (s *flakyDirectDictStore) GetCurrent(context.Context) (uint64, error) {
	return s.publishedID.Load(), nil
}

func (s *flakyDirectDictStore) GetDictBytes(context.Context, uint64) ([]byte, error) {
	return []byte("flaky-dict-bytes"), nil
}

func (s *flakyDirectDictStore) PutDictBytes(context.Context, []byte) (uint64, error) {
	if s.failRemaining.Add(-1) >= 0 {
		return 0, errors.New("transient dict publish failure")
	}
	return 77, nil
}

func (s *flakyDirectDictStore) SetCurrent(_ context.Context, id uint64) error {
	s.publishedID.Store(id)
	return nil
}

func TestValueLogDictLoopRetriesUnpublishedActiveProfileAndParks(t *testing.T) {
	dir := t.TempDir()
	backend := NewMockBackend()
	cached, err := Open(dir, backend, Options{
		FlushThreshold: 4 << 20,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = cached.Close() }()

	store := &flakyDirectDictStore{}
	store.failRemaining.Store(2)
	cached.SetDictStore(store)

	dictBytes := bytes.Repeat([]byte("retry-active-profile|"), 32)
	tr := compression.NewTrainer(compression.TrainConfig{
		TrainBytes:     1 << 20,
		MinRecords:     100,
		MaxRecordBytes: 1024,
	}, compression.Config{Kind: compression.KindZSTD, Level: zstd.SpeedFastest}, false, false)
	if tr == nil {
		t.Fatal("NewTrainer returned nil")
	}
	tr.AcceptProfile(&compression.ActiveProfile{
		DictHash:     xxhash.Sum64(dictBytes),
		DictBytes:    len(dictBytes),
		Dict:         dictBytes,
		K:            4,
		PayloadRatio: 0.4,
		TotalRatio:   0.4,
		Timestamp:    time.Now(),
	})
	cached.valueLogDictTrainerMu.Lock()
	cached.valueLogDictTrainer = tr
	cached.valueLogDictTrainerByClass[vlogDictClassSingleValue] = tr
	cached.valueLogDictTrainerMu.Unlock()

	cached.wg.Add(1)
	go cached.valueLogDictLoop()

	// Simulate initial callback attempt + queued kick failing twice before backend recovers.
	cached.applyValueLogDictProfile()
	cached.valueLogDictKick()

	deadline := time.Now().Add(withRaceTimeout(4 * time.Second))
	for cached.valueLogDictLastAppliedDictID.Load() != 77 {
		if time.Now().After(deadline) {
			t.Fatalf("valueLogDictLoop did not retry unpublished active profile after transient failure (appliedID=%d retryNeed=%t)",
				cached.valueLogDictLastAppliedDictID.Load(), cached.valueLogDictPublishRetryNeed.Load())
		}
		time.Sleep(25 * time.Millisecond)
	}
	if cached.valueLogDictPublishRetryNeed.Load() {
		t.Fatal("expected valueLogDictPublishRetryNeed cleared once active profile published")
	}
}
