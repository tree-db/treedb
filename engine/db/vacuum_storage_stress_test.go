package db_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"testing"
	"time"

	"go.uber.org/goleak"
	treedb "treedb.dev"
	treedbdb "treedb.dev/engine/db"
	"treedb.dev/internal/storagefuzz"
)

// These run in the external engine tests because the recorder barrier exists
// only in the engine test build. The release inventory requires both profiles.
func TestVacuumOnlineCatchupSmoke(t *testing.T) {
	runVacuumOnlineCatchupWitness(t, treedb.ProfileNoWALFast, 20260460, 1024)
}

func TestVacuumOnlineCatchupStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1")
	}
	t.Run("vacuum_online_catchup_durable", func(t *testing.T) { runVacuumOnlineCatchupWitness(t, treedb.ProfileCommandWALDurable, 20260591, 320) })
	t.Run("vacuum_online_catchup_nowal", func(t *testing.T) { runVacuumOnlineCatchupWitness(t, treedb.ProfileNoWALFast, 20260592, 320) })
}

// Run one foreground burst after the base is frozen. A buffered completion
// lets the writer exit even if vacuum times out or refuses before the hook.
func vacuumWithWriter(ctx context.Context, durable bool, vacuum func(context.Context) error, write func() error) (error, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	start := make(chan struct{})
	joined := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		defer close(joined)
		select {
		case <-start:
			done <- write()
		case <-ctx.Done():
			done <- ctx.Err()
		}
	}()
	started := false
	var writerErr error
	install := treedbdb.SetVacuumBeforeLateDrainForTesting
	if durable {
		install = treedbdb.SetVacuumAfterBaseSnapshotHookForTesting
	}
	restore := install(func() {
		if started {
			return
		}
		started = true
		select {
		case start <- struct{}{}:
		case <-ctx.Done():
			writerErr = ctx.Err()
			return
		}
		// The durable publisher fence can block Set until vacuum returns.
		// Start the foreground writer here but only join after fence release.
		if durable {
			return
		}
		select {
		case writerErr = <-done:
			if writerErr != nil {
				cancel()
			}
		case <-ctx.Done():
			writerErr = ctx.Err()
		}
	})
	defer restore()
	err := vacuum(ctx)
	cancel()
	<-joined
	if !started || durable {
		return err, <-done
	}
	return err, writerErr
}

func runVacuumOnlineCatchupWitness(t *testing.T, profile treedb.Profile, seed int64, keyCount int) {
	t.Helper()
	defer goleak.VerifyNone(t,
		goleak.IgnoreCurrent(),
		goleak.IgnoreAnyFunction("treedb.dev/internal/memtable.(*HashSortedIndexer).sharedLoop"),
	)

	dir := t.TempDir()
	opts := treedb.OptionsFor(profile, dir)
	opts.FlushThreshold = 1024
	// Keep leaves inside index.db and values inline so VacuumIndexOnline rebuilds
	// a multi-page user B-tree while the coordinated no-WAL writer
	// flushes memtables to the backend during the late catch-up window.
	opts.IndexOuterLeavesInValueLog = false
	opts.IndexInternalBaseDelta = false
	opts.ValueLog.PointerThreshold = 512
	opts.ValueLog.AllowOuterLeafZSTD = true
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1

	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open(%s): %v", profile, err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	model := storagefuzz.NewModel()
	for i := 0; i < keyCount; i++ {
		k := []byte(fmt.Sprintf("vac/%05d", i))
		v := storagefuzz.ValueDesc{
			Class:   storagefuzz.ValVLogSmall,
			Pattern: storagefuzz.ValuePattern(i % 3),
			Seed:    uint16((int(seed) + i) & 0xffff),
			Length:  256,
		}.Materialize()
		if err := db.Set(k, v); err != nil {
			t.Fatalf("seed Set(%d): %v", i, err)
		}
		model.Set(k, v)
	}
	// Fragment the index slightly before vacuum.
	for i := 0; i < keyCount; i += 4 {
		k := []byte(fmt.Sprintf("vac/%05d", i))
		if err := db.Delete(k); err != nil {
			t.Fatalf("seed Delete(%d): %v", i, err)
		}
		model.Delete(k)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("seed Checkpoint: %v", err)
	}

	// Hold a Snapshot and a partially-advanced Iterator across VacuumIndexOnline.
	preVacModel := model.Clone()
	heldSnap := db.AcquireSnapshot()
	if heldSnap == nil {
		t.Fatalf("AcquireSnapshot before VacuumIndexOnline returned nil")
	}
	defer func() {
		if heldSnap != nil {
			_ = heldSnap.Close()
		}
	}()

	heldIter, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator before VacuumIndexOnline: %v", err)
	}
	defer func() {
		if heldIter != nil {
			_ = heldIter.Close()
		}
	}()
	var heldIterHead []storagefuzz.KV
	for step := 0; step < 3 && heldIter.Valid(); step++ {
		k := append([]byte(nil), heldIter.Key()...)
		v := make([]byte, len(heldIter.Value()))
		copy(v, heldIter.Value())
		heldIterHead = append(heldIterHead, storagefuzz.KV{Key: k, Value: v})
		heldIter.Next()
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	rng := rand.New(rand.NewSource(seed + 777))
	write := func(n int) error {
		idx := rng.Intn(keyCount + 40)
		k := []byte(fmt.Sprintf("vac/%05d", idx))
		if n%5 == 0 {
			if err := db.Delete(k); err != nil {
				return fmt.Errorf("concurrent Delete(%q): %w", k, err)
			}
			model.Delete(k)
		} else {
			v := storagefuzz.ValueDesc{
				Class:   storagefuzz.ValVLogSmall,
				Pattern: storagefuzz.ValuePattern(n % 3),
				Seed:    uint16((int(seed) + 5000 + n) & 0xffff),
				Length:  256,
			}.Materialize()
			if err := db.Set(k, v); err != nil {
				return fmt.Errorf("concurrent Set(%q): %w", k, err)
			}
			model.Set(k, v)
		}

		return nil
	}
	if err := write(0); err != nil {
		t.Fatal(err)
	}
	vacErr, writerErr := vacuumWithWriter(ctx, profile == treedb.ProfileCommandWALDurable, db.VacuumIndexOnline, func() error {
		for n := 1; n <= 12; n++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := write(n); err != nil {
				return err
			}
		}
		if profile == treedb.ProfileNoWALFast {
			return db.Checkpoint()
		}
		return nil
	})
	if runtime.GOOS == "windows" {
		if !errors.Is(vacErr, treedbdb.ErrVacuumUnsupported) || !errors.Is(writerErr, context.Canceled) {
			t.Fatalf("Windows vacuum=%v writer=%v", vacErr, writerErr)
		}
	} else {
		stats := db.VacuumOnlineStats()
		if writerErr != nil || vacErr != nil || !stats.WorkCompleted {
			t.Fatalf("seed=%d writer=%v vacuum=%v stats=%+v", seed, writerErr, vacErr, stats)
		}
		if profile == treedb.ProfileNoWALFast && stats.UserTailMutations == 0 && stats.LateCatchupMutations == 0 {
			t.Fatalf("seed=%d no backend tail: %+v", seed, stats)
		}
		t.Logf("seed=%d completed=%t user=%d late=%d", seed, stats.WorkCompleted, stats.UserTailMutations, stats.LateCatchupMutations)
	}
	// Held Snapshot and held Iterator must remain 100% consistent with preVacModel.
	vacuumVerifySnapshot(t, vacuumHeldSnapshot{snap: heldSnap, model: preVacModel}, nil, nil, "vacuum-held-snap")
	if err := heldSnap.Close(); err != nil {
		t.Fatalf("heldSnap.Close: %v", err)
	}
	heldSnap = nil

	gotIter := append([]storagefuzz.KV(nil), heldIterHead...)
	for heldIter.Valid() {
		k := append([]byte(nil), heldIter.Key()...)
		v := make([]byte, len(heldIter.Value()))
		copy(v, heldIter.Value())
		gotIter = append(gotIter, storagefuzz.KV{Key: k, Value: v})
		heldIter.Next()
	}
	if err := heldIter.Error(); err != nil {
		t.Fatalf("heldIter.Error after vacuum: %v", err)
	}
	if err := heldIter.Close(); err != nil {
		t.Fatalf("heldIter.Close after vacuum: %v", err)
	}
	heldIter = nil
	vacuumCompareKVSlices(t, "vacuum-held-iter", preVacModel.Range(nil, nil), gotIter)

	// Verify live state matches post-catchup model, then checkpoint, close, and reopen.
	if err := model.EqualMap(vacuumDumpDBMap(t, db)); err != nil {
		t.Fatalf("live parity mismatch after VacuumIndexOnline catch-up: %v", err)
	}
	postKey := []byte("vac/post-vacuum-write")
	postVal := bytes.Repeat([]byte("U"), 300)
	if err := db.Set(postKey, postVal); err != nil {
		t.Fatalf("Set after VacuumIndexOnline: %v", err)
	}
	model.Set(postKey, postVal)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after VacuumIndexOnline: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close after VacuumIndexOnline: %v", err)
	}
	closed = true

	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen after VacuumIndexOnline: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if err := model.EqualMap(vacuumDumpDBMap(t, reopened)); err != nil {
		t.Fatalf("reopen parity mismatch after VacuumIndexOnline: %v", err)
	}
}

type vacuumHeldSnapshot struct {
	snap  treedb.Snapshot
	model *storagefuzz.Model
}

func vacuumVerifySnapshot(t testing.TB, hs vacuumHeldSnapshot, start, end []byte, label string) {
	t.Helper()
	if hs.snap == nil || hs.model == nil {
		return
	}

	// Verify Snapshot.Get returns ErrKeyNotFound on a guaranteed absent key.
	missingKey := []byte("__storagefuzz_absent_sentinel_key__")
	if _, ok := hs.model.Get(missingKey); !ok {
		val, err := hs.snap.Get(missingKey)
		if !errors.Is(err, treedb.ErrKeyNotFound) {
			t.Fatalf("%s: Snapshot.Get(missing) err=%v val=%#v want ErrKeyNotFound", label, err, val)
		}
	}

	// Verify forward Iterator parity.
	wantFwd := hs.model.Range(start, end)
	it, err := hs.snap.Iterator(start, end)
	if err != nil {
		t.Fatalf("%s: Snapshot.Iterator(%q,%q): %v", label, start, end, err)
	}
	var gotFwd []storagefuzz.KV
	for it.Valid() {
		k := append([]byte(nil), it.Key()...)
		v := make([]byte, len(it.Value()))
		copy(v, it.Value())
		gotFwd = append(gotFwd, storagefuzz.KV{Key: k, Value: v})
		it.Next()
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		t.Fatalf("%s: Snapshot.Iterator error: %v", label, err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("%s: Snapshot.Iterator close: %v", label, err)
	}
	vacuumCompareKVSlices(t, label+" fwd", wantFwd, gotFwd)

	// Verify reverse Iterator parity.
	wantRev := hs.model.ReverseRange(start, end)
	rit, err := hs.snap.ReverseIterator(start, end)
	if err != nil {
		t.Fatalf("%s: Snapshot.ReverseIterator(%q,%q): %v", label, start, end, err)
	}
	var gotRev []storagefuzz.KV
	for rit.Valid() {
		k := append([]byte(nil), rit.Key()...)
		v := make([]byte, len(rit.Value()))
		copy(v, rit.Value())
		gotRev = append(gotRev, storagefuzz.KV{Key: k, Value: v})
		rit.Next()
	}
	if err := rit.Error(); err != nil {
		_ = rit.Close()
		t.Fatalf("%s: Snapshot.ReverseIterator error: %v", label, err)
	}
	if err := rit.Close(); err != nil {
		t.Fatalf("%s: Snapshot.ReverseIterator close: %v", label, err)
	}
	vacuumCompareKVSlices(t, label+" rev", wantRev, gotRev)

	// Spot-check Snapshot.Get on present keys (including any empty-value key).
	checkedEmpty := false
	for i, kv := range wantFwd {
		if i < 4 || len(kv.Value) == 0 {
			got, err := hs.snap.Get(kv.Key)
			if err != nil {
				t.Fatalf("%s: Snapshot.Get(%q) err=%v want len=%d", label, kv.Key, err, len(kv.Value))
			}
			if got == nil {
				t.Fatalf("%s: Snapshot.Get(%q) returned nil slice for present key (want len=%d)", label, kv.Key, len(kv.Value))
			}
			if !bytes.Equal(got, kv.Value) {
				t.Fatalf("%s: Snapshot.Get(%q) value mismatch: got len=%d want len=%d", label, kv.Key, len(got), len(kv.Value))
			}
			if len(kv.Value) == 0 {
				checkedEmpty = true
			}
		}
		if i >= 4 && checkedEmpty {
			break
		}
	}
}

func vacuumCompareKVSlices(t testing.TB, label string, want, got []storagefuzz.KV) {
	t.Helper()
	if len(want) != len(got) {
		var wantKeys, gotKeys []string
		for _, kv := range want {
			wantKeys = append(wantKeys, fmt.Sprintf("%q(len=%d)", kv.Key, len(kv.Value)))
		}
		for _, kv := range got {
			gotKeys = append(gotKeys, fmt.Sprintf("%q(len=%d)", kv.Key, len(kv.Value)))
		}
		t.Fatalf("%s: len mismatch got=%d %v want=%d %v", label, len(got), gotKeys, len(want), wantKeys)
	}
	for i := range want {
		if !bytes.Equal(want[i].Key, got[i].Key) {
			t.Fatalf("%s: idx %d key got=%q want=%q", label, i, got[i].Key, want[i].Key)
		}
		if !bytes.Equal(want[i].Value, got[i].Value) {
			t.Fatalf("%s: idx %d key=%q val len got=%d want=%d", label, i, want[i].Key, len(got[i].Value), len(want[i].Value))
		}
	}
}

func vacuumDumpDBMap(t testing.TB, db *treedb.DB) map[string][]byte {
	t.Helper()
	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("db.Iterator(nil,nil): %v", err)
	}
	defer func() {
		if cerr := it.Close(); cerr != nil {
			t.Errorf("db.Iterator close: %v", cerr)
		}
	}()
	out := make(map[string][]byte)
	var prevKey []byte
	hasPrev := false
	for it.Valid() {
		rawKey := it.Key()
		if hasPrev && bytes.Compare(prevKey, rawKey) >= 0 {
			t.Fatalf("db.Iterator duplicate or out-of-order key: prev=%q cur=%q", prevKey, rawKey)
		}
		prevKey = append(prevKey[:0], rawKey...)
		hasPrev = true
		k := string(rawKey)
		if _, dup := out[k]; dup {
			t.Fatalf("db.Iterator yielded duplicate key %q", k)
		}
		v := it.Value()
		if len(v) == 0 {
			// contracts.md §2.1 requires Get on a present zero-length key to
			// return a non-nil empty slice, while Iterator.Value() may return
			// a nil zero-length view. Cross-check Get/Has before normalizing
			// the present empty value to []byte{} for the reference map.
			gotVal, gerr := db.Get(rawKey)
			if gerr != nil {
				t.Fatalf("db.Get(%q) during vacuumDumpDBMap: %v", rawKey, gerr)
			}
			if gotVal == nil || len(gotVal) != 0 {
				t.Fatalf("db.Get(%q) for present empty key returned %#v, want non-nil []byte{}", rawKey, gotVal)
			}
			has, herr := db.Has(rawKey)
			if herr != nil || !has {
				t.Fatalf("db.Has(%q) for present empty key returned (%v, %v), want (true, nil)", rawKey, has, herr)
			}
			out[k] = []byte{}
		} else {
			cp := make([]byte, len(v))
			copy(cp, v)
			out[k] = cp
		}
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("db.Iterator error: %v", err)
	}
	return out
}

func TestVacuumWriterFailureAndRestoration(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	priorCalls := 0
	defer treedbdb.SetVacuumBeforeLateDrainForTesting(func() { priorCalls++ })()
	failed := errors.New("writer failed")
	vacuumErr, writerErr := vacuumWithWriter(ctx, false, func(ctx context.Context) error {
		treedbdb.InvokeVacuumBeforeLateDrainHookForTesting()
		return ctx.Err()
	}, func() error { return failed })
	if !errors.Is(vacuumErr, context.Canceled) || !errors.Is(writerErr, failed) {
		t.Fatalf("vacuum=%v writer=%v", vacuumErr, writerErr)
	}
	treedbdb.InvokeVacuumBeforeLateDrainHookForTesting()
	if priorCalls != 1 {
		t.Fatalf("restored hook calls=%d", priorCalls)
	}
	vacuumErr, writerErr = vacuumWithWriter(ctx, false, func(context.Context) error { return treedbdb.ErrVacuumUnsupported }, func() error { return failed })
	if !errors.Is(vacuumErr, treedbdb.ErrVacuumUnsupported) || !errors.Is(writerErr, context.Canceled) {
		t.Fatalf("preflight vacuum=%v writer=%v", vacuumErr, writerErr)
	}
	treedbdb.InvokeVacuumBeforeLateDrainHookForTesting()
	if priorCalls != 2 {
		t.Fatalf("restored hook calls=%d", priorCalls)
	}
}
