package compactioncert

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	treedbdb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
)

const (
	CaseKVCachedPlainContinuous              = "kv_cached_plain_continuous"
	CaseKVBackendPlainContinuous             = "kv_backend_plain_continuous"
	CaseKVBackendEncryptedContinuous         = "kv_backend_encrypted_continuous"
	CaseCollectionsMultiRootPlainContinuous  = "collections_multiroot_plain_continuous"
	CaseCollectionsMultiRootEncryptedContinu = "collections_multiroot_encrypted_continuous"
)

func defaultCaseBudgets() CaseBudgets {
	return CaseBudgets{
		MinWriteOps:                  20,
		MinBGCompactions:             1,
		MinBGCompactionsDuringWrites: 1,
		MaxFinalBloatRatio:           2.5,
		RequireMaterialDrop:          true,
		MaxFinalLeafVLogFiles:        16,
		MaxCloseDuration:             3 * time.Second,
		MaxVMADelta:                  64,
		MaxFDDelta:                   12,
	}
}

// AllScenarios returns the complete zero-skip scenario roster in deterministic order.
func AllScenarios() []ScenarioSpec {
	b := defaultCaseBudgets()
	return []ScenarioSpec{
		{
			ID:          CaseKVCachedPlainContinuous,
			Mode:        "kv_cached",
			Encrypted:   false,
			Smoke:       false,
			Description: "treedb.Open (cached mode, backlog > 0), plaintext, continuous 50-100ms overwrite/delete writer with small forced value/leaf-log segment rotation",
			Budgets:     b,
		},
		{
			ID:          CaseKVBackendPlainContinuous,
			Mode:        "kv_backend",
			Encrypted:   false,
			Smoke:       true,
			Description: "treedb.OpenBackendWithCachedLeafLog (backlog == 0), plaintext, continuous background writer committing faster than scan cadence (#318 regression guard)",
			Budgets:     b,
		},
		{
			ID:          CaseKVBackendEncryptedContinuous,
			Mode:        "kv_backend",
			Encrypted:   true,
			Smoke:       false,
			Description: "treedb.OpenBackendWithCachedLeafLog (backlog == 0), Tier-3 AEAD via Options.EncryptionKeyRing, continuous writer with multi-generation leaf_vlog churn",
			Budgets:     b,
		},
		{
			ID:          CaseCollectionsMultiRootPlainContinuous,
			Mode:        "collections_multiroot",
			Encrypted:   false,
			Smoke:       false,
			Description: "CollectionManager with text_v2 full-text index + secondary indexes + value_vlog, plaintext, continuous updates and deletes",
			Budgets:     b,
		},
		{
			ID:          CaseCollectionsMultiRootEncryptedContinu,
			Mode:        "collections_multiroot",
			Encrypted:   true,
			Smoke:       true,
			Description: "CollectionManager with text_v2 full-text index + secondary indexes + value_vlog, Tier-3 AEAD Options.EncryptionKeyRing, continuous updates and deletes",
			Budgets:     b,
		},
	}
}

// SelectCases returns the ordered ScenarioSpecs for "smoke", "all", or "soak".
func SelectCases(subset string) ([]ScenarioSpec, error) {
	return ScenariosForSubset(subset)
}

// ScenariosForSubset returns the ordered ScenarioSpecs for "smoke", "all", or "soak".
func ScenariosForSubset(subset string) ([]ScenarioSpec, error) {
	all := AllScenarios()
	switch strings.TrimSpace(strings.ToLower(subset)) {
	case "", SubsetAll:
		return all, nil
	case SubsetSmoke:
		var out []ScenarioSpec
		for _, spec := range all {
			if spec.Smoke {
				out = append(out, spec)
			}
		}
		return out, nil
	case SubsetSoak:
		return SoakScenarios(), nil
	default:
		return nil, fmt.Errorf("%w: %q (want %q, %q, or %q)", ErrInvalidSubset, subset, SubsetSmoke, SubsetAll, SubsetSoak)
	}
}

func makeDeterministicKeyRing(keyID uint32, seed byte) (treedb.EncryptionKeyRing, error) {
	key := make([]byte, 32)
	for i := range key {
		key[i] = seed ^ byte(i*17+31)
	}
	return treedb.NewSingleKeyRing(keyID, key)
}

func scenarioOptions(dir string, encrypted bool, keyID uint32, keySeed byte, cachedMode bool, forReopen bool) (treedb.Options, error) {
	opts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALRelaxed, dir)
	opts.IndexOuterLeavesInValueLog = true
	opts.JournalLanes = 1
	opts.ChunkSize = 256 << 10
	opts.FlushThreshold = 256 << 10
	opts.WALMaxSegmentBytes = 256 << 10
	opts.CommandWALSegmentTargetBytes = 256 << 10
	opts.BackgroundIndexVacuumInterval = -1
	opts.ValueLog.PointerThreshold = 256
	opts.ValueLog.ForcePointers = true
	opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
	opts.ValueLog.BlockCodec = treedb.ValueLogBlockLZ4
	opts.ValueLog.Generational.Policy = treedb.ValueLogGenerationHotWarmCold
	opts.ValueLog.Generational.LeafSegmentTargetBytes = 256 << 10
	opts.ValueLog.Generational.HotSegmentTargetBytes = 256 << 10
	opts.ValueLog.Generational.WarmSegmentTargetBytes = 256 << 10
	opts.ValueLog.Generational.ColdSegmentTargetBytes = 256 << 10

	if cachedMode {
		opts.BackgroundCheckpointInterval = 500 * time.Millisecond
		opts.BackgroundCheckpointIdleDuration = 200 * time.Millisecond
	} else {
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
	}

	if forReopen {
		opts.BackgroundStorageCompactionInterval = -1
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
	} else {
		opts.BackgroundStorageCompactionInterval = 250 * time.Millisecond
	}

	if encrypted {
		ring, err := makeDeterministicKeyRing(keyID, keySeed)
		if err != nil {
			return treedb.Options{}, fmt.Errorf("create encryption key ring: %w", err)
		}
		opts.EncryptionKeyRing = ring
	}
	return opts, nil
}

func runScenario(ctx context.Context, spec ScenarioSpec, dir string) CaseResult {
	start := time.Now()
	res := CaseResult{
		ID:                      spec.ID,
		Mode:                    spec.Mode,
		Encrypted:               spec.Encrypted,
		Status:                  StatusFailed,
		MaxBloatRatioCeiling:    spec.Budgets.MaxFinalBloatRatio,
		MaxLeafVLogFilesCeiling: spec.Budgets.MaxFinalLeafVLogFiles,
		MaxVMADeltaCeiling:      spec.Budgets.MaxVMADelta,
		MaxFDDeltaCeiling:       spec.Budgets.MaxFDDelta,
	}

	runtime.GC()
	procBefore, err := captureProcSnapshot()
	if err != nil {
		res.Error = fmt.Sprintf("capture pre-case proc snapshot: %v", err)
		res.DurationMS = time.Since(start).Milliseconds()
		return res
	}

	var runErr error
	switch spec.ID {
	case CaseKVCachedPlainContinuous:
		runErr = runKVCachedScenario(ctx, spec, dir, &res)
	case CaseKVBackendPlainContinuous:
		runErr = runKVBackendScenario(ctx, spec, dir, false, 1, 0x11, &res)
	case CaseKVBackendEncryptedContinuous:
		runErr = runKVBackendScenario(ctx, spec, dir, true, 1, 0x37, &res)
	case CaseCollectionsMultiRootPlainContinuous:
		runErr = runCollectionsScenario(ctx, spec, dir, false, 2, 0x53, &res)
	case CaseCollectionsMultiRootEncryptedContinu:
		runErr = runCollectionsScenario(ctx, spec, dir, true, 2, 0x71, &res)
	case CaseSoakAgedPlain200Gen:
		runErr = runSoakScenario(ctx, spec, dir, false, 3, 0x91, &res)
	case CaseSoakAgedEncrypted200Gen:
		runErr = runSoakScenario(ctx, spec, dir, true, 3, 0xb5, &res)
	default:
		runErr = fmt.Errorf("unknown scenario id %q", spec.ID)
	}
	if runErr != nil {
		res.Error = runErr.Error()
	}

	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	if int64(ms.HeapAlloc) > res.PeakHeapAllocBytes {
		res.PeakHeapAllocBytes = int64(ms.HeapAlloc)
	}
	procAfter, snapErr := captureProcSnapshot()
	if snapErr != nil {
		if res.Error == "" {
			res.Error = fmt.Sprintf("capture post-case proc snapshot: %v", snapErr)
		}
	} else if procBefore.Available && procAfter.Available {
		res.ProcMetricsAvailable = true
		res.VMADelta = procAfter.VMACount - procBefore.VMACount
		res.FDDelta = procAfter.FDCount - procBefore.FDCount
		if procBefore.VMACount > res.PeakVMACount {
			res.PeakVMACount = procBefore.VMACount
		}
		if procAfter.VMACount > res.PeakVMACount {
			res.PeakVMACount = procAfter.VMACount
		}
		if procBefore.FDCount > res.PeakFDCount {
			res.PeakFDCount = procBefore.FDCount
		}
		if procAfter.FDCount > res.PeakFDCount {
			res.PeakFDCount = procAfter.FDCount
		}
		if procBefore.RSSBytes > res.PeakRSSBytes {
			res.PeakRSSBytes = procBefore.RSSBytes
		}
		if procAfter.RSSBytes > res.PeakRSSBytes {
			res.PeakRSSBytes = procAfter.RSSBytes
		}
		if procBefore.IOAvailable && procAfter.IOAvailable {
			res.IOMetricsAvailable = true
			readDelta := procAfter.IOReadBytes - procBefore.IOReadBytes
			if readDelta < 0 {
				readDelta = 0
			}
			res.IOReadBytes = readDelta
			if res.TotalBytesWritten > 0 {
				res.ReadAmpRatio = exactRatio(readDelta, res.TotalBytesWritten)
			}
		}
	}

	res.DurationMS = time.Since(start).Milliseconds()
	return res
}

func makeDeterministicValue(size int, keyIdx, version uint64) []byte {
	buf := make([]byte, size)
	x := (keyIdx+1)*0x9e3779b97f4a7c15 ^ (version+1)*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb
	for off := 0; off < len(buf); off += 8 {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		v := x * 0x2545f4914f6cdd1d
		for b := 0; b < 8 && off+b < len(buf); b++ {
			buf[off+b] = byte(v >> (8 * b))
		}
	}
	return buf
}

func makeDeterministicASCIIPayload(size int, docIdx, version uint64) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
	buf := make([]byte, size)
	x := (docIdx+1)*0x9e3779b97f4a7c15 ^ (version+1)*0xbf58476d1ce4e5b9 ^ 0x517cc1b727220a95
	for i := range buf {
		if i%8 == 0 {
			x ^= x >> 12
			x ^= x << 25
			x ^= x >> 27
			x *= 0x2545f4914f6cdd1d
		}
		buf[i] = alphabet[(x>>(uint(i%8)*8))&63]
	}
	return string(buf)
}

type kvWriterAdapter interface {
	ApplyBatch(sets map[string][]byte, deletes []string) error
	Stats() map[string]string
	Close() error
}

type cachedKVAdapter struct {
	db *treedb.DB
}

func (a *cachedKVAdapter) ApplyBatch(sets map[string][]byte, deletes []string) error {
	b := a.db.NewBatch()
	if b == nil {
		return errors.New("NewBatch returned nil")
	}
	for k, v := range sets {
		if err := b.Set([]byte(k), v); err != nil {
			_ = b.Close()
			return err
		}
	}
	for _, k := range deletes {
		if err := b.Delete([]byte(k)); err != nil {
			_ = b.Close()
			return err
		}
	}
	writeErr := b.Write()
	closeErr := b.Close()
	return errors.Join(writeErr, closeErr)
}

func (a *cachedKVAdapter) Stats() map[string]string {
	return a.db.Stats()
}

func (a *cachedKVAdapter) Close() error {
	return a.db.Close()
}

func runKVCachedScenario(ctx context.Context, spec ScenarioSpec, dir string, res *CaseResult) error {
	opts, err := scenarioOptions(dir, false, 0, 0, true, false)
	if err != nil {
		return err
	}
	database, err := treedb.Open(opts)
	if err != nil {
		return fmt.Errorf("treedb.Open: %w", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = database.Close()
		}
	}()

	adapter := &cachedKVAdapter{db: database}
	expected, err := executeContinuousKVWorkload(ctx, dir, spec, adapter, 60*time.Millisecond, res)
	if err != nil {
		return err
	}

	closeStart := time.Now()
	closeErr := database.Close()
	res.CloseDurationMS = time.Since(closeStart).Milliseconds()
	closed = true
	if closeErr != nil {
		return fmt.Errorf("close cached db: %w", closeErr)
	}

	// Reopen and verify 100% live key count and SHA-256 checksum parity.
	reopenOpts, err := scenarioOptions(dir, false, 0, 0, true, true)
	if err != nil {
		return err
	}
	reopened, err := treedb.Open(reopenOpts)
	if err != nil {
		return fmt.Errorf("reopen cached db: %w", err)
	}
	defer func() { _ = reopened.Close() }()

	it, err := reopened.Iterator(nil, nil)
	if err != nil {
		return fmt.Errorf("reopen cached iterator: %w", err)
	}
	return verifyKVIteratorParity(it, expected, res)
}

func newBackendBatchAdapter(backend *treedbdb.DB, cleanup func() error, statsFn func() map[string]string) *backendBatchAdapter {
	return &backendBatchAdapter{
		apply: func(sets map[string][]byte, deletes []string) error {
			b := backend.NewBatch()
			if b == nil {
				return errors.New("backend.NewBatch returned nil")
			}
			pb, ok := b.(interface {
				SetPointer([]byte, page.ValuePtr) error
			})
			if len(sets) > 0 {
				keys := make([][]byte, 0, len(sets))
				vals := make([][]byte, 0, len(sets))
				for k, v := range sets {
					keys = append(keys, []byte(k))
					vals = append(vals, v)
				}
				if ok {
					ptrs, err := backend.AppendValueLogValues(vals)
					if err != nil {
						_ = b.Close()
						return fmt.Errorf("AppendValueLogValues: %w", err)
					}
					for i := range keys {
						if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
							_ = b.Close()
							return err
						}
					}
				} else {
					for i := range keys {
						if err := b.Set(keys[i], vals[i]); err != nil {
							_ = b.Close()
							return err
						}
					}
				}
			}
			for _, k := range deletes {
				if err := b.Delete([]byte(k)); err != nil {
					_ = b.Close()
					return err
				}
			}
			writeErr := b.Write()
			closeErr := b.Close()
			return errors.Join(writeErr, closeErr)
		},
		statsFn: statsFn,
		closeFn: cleanup,
	}
}

func runKVBackendScenario(ctx context.Context, spec ScenarioSpec, dir string, encrypted bool, keyID uint32, keySeed byte, res *CaseResult) error {
	opts, err := scenarioOptions(dir, encrypted, keyID, keySeed, false, false)
	if err != nil {
		return err
	}
	backend, cleanup, statsFn, err := treedb.OpenBackendWithCachedLeafLogStats(opts)
	if err != nil {
		return fmt.Errorf("OpenBackendWithCachedLeafLogStats: %w", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = cleanup()
		}
	}()

	adapter := newBackendBatchAdapter(backend, cleanup, statsFn)

	// Backend mode commits faster than background scan cadence (#318 regression guard).
	cadence := 75 * time.Millisecond
	if encrypted {
		cadence = 85 * time.Millisecond
	}
	expected, err := executeContinuousKVWorkload(ctx, dir, spec, adapter, cadence, res)
	if err != nil {
		return err
	}

	closeStart := time.Now()
	closeErr := cleanup()
	res.CloseDurationMS = time.Since(closeStart).Milliseconds()
	closed = true
	if closeErr != nil {
		return fmt.Errorf("close backend db: %w", closeErr)
	}

	reopenOpts, err := scenarioOptions(dir, encrypted, keyID, keySeed, false, true)
	if err != nil {
		return err
	}
	reopened, reopenCleanup, err := treedb.OpenBackendWithCachedLeafLog(reopenOpts)
	if err != nil {
		return fmt.Errorf("reopen backend db: %w", err)
	}
	defer func() { _ = reopenCleanup() }()

	it, err := reopened.Iterator(nil, nil)
	if err != nil {
		return fmt.Errorf("reopen backend iterator: %w", err)
	}
	return verifyKVIteratorParity(it, expected, res)
}

type backendBatchAdapter struct {
	apply   func(sets map[string][]byte, deletes []string) error
	statsFn func() map[string]string
	closeFn func() error
}

func (a *backendBatchAdapter) ApplyBatch(sets map[string][]byte, deletes []string) error {
	return a.apply(sets, deletes)
}

func (a *backendBatchAdapter) Stats() map[string]string {
	return a.statsFn()
}

func (a *backendBatchAdapter) Close() error {
	return a.closeFn()
}

func executeContinuousKVWorkload(
	ctx context.Context,
	dir string,
	spec ScenarioSpec,
	store kvWriterAdapter,
	cadence time.Duration,
	res *CaseResult,
) (map[string][]byte, error) {
	initStats := store.Stats()
	if initStats["treedb.bg_storage_compact.enabled"] != "true" {
		return nil, fmt.Errorf("background storage compaction is disabled (enabled=%q)", initStats["treedb.bg_storage_compact.enabled"])
	}

	const (
		initialKeyCount = 512
		valSize         = 4096
		overwritePerOp  = 48
		churnDelIns     = 4
	)

	expected := make(map[string][]byte, initialKeyCount+64)
	var liveBytes atomic.Int64
	var totalWritten atomic.Int64

	// Deterministic initial seed in small batches to populate leaf_vlog + value_vlog.
	var nextKeySeq uint64
	for base := 0; base < initialKeyCount; base += 64 {
		sets := make(map[string][]byte, 64)
		for i := 0; i < 64 && base+i < initialKeyCount; i++ {
			id := nextKeySeq
			nextKeySeq++
			k := fmt.Sprintf("k-%08d", id)
			v := makeDeterministicValue(valSize, id, 1)
			sets[k] = v
		}
		if err := store.ApplyBatch(sets, nil); err != nil {
			return nil, fmt.Errorf("seed batch at %d: %w", base, err)
		}
		for k, v := range sets {
			expected[k] = v
			n := int64(len(k) + len(v))
			liveBytes.Add(n)
			totalWritten.Add(n)
		}
	}

	// Build a fast churn burst before observation starts so multiple leaf/value
	// generations accumulate promptly, then keep writing continuously.
	liveKeys := make([]string, 0, initialKeyCount+64)
	for k := range expected {
		liveKeys = append(liveKeys, k)
	}
	rng := rand.New(rand.NewSource(42))
	rng.Shuffle(len(liveKeys), func(i, j int) { liveKeys[i], liveKeys[j] = liveKeys[j], liveKeys[i] })

	var (
		writeOps     atomic.Int64
		writerStopCh = make(chan struct{})
		writerDoneCh = make(chan struct{})
		writerErrMu  sync.Mutex
		writerErr    error
	)

	setWriterErr := func(err error) {
		writerErrMu.Lock()
		if writerErr == nil {
			writerErr = err
		}
		writerErrMu.Unlock()
	}
	getWriterErr := func() error {
		writerErrMu.Lock()
		defer writerErrMu.Unlock()
		return writerErr
	}

	compactionsBeforeWrites := parseStatUint64(store.Stats(), "treedb.bg_storage_compact.compactions")

	go func() {
		defer close(writerDoneCh)
		version := uint64(2)
		cursor := 0
		for {
			select {
			case <-writerStopCh:
				return
			case <-ctx.Done():
				return
			default:
			}

			sets := make(map[string][]byte, overwritePerOp+churnDelIns)
			deletes := make([]string, 0, churnDelIns)

			// Overwrite a rolling slice of live keys with fresh payloads.
			for i := 0; i < overwritePerOp && len(liveKeys) > 0; i++ {
				idx := (cursor + i) % len(liveKeys)
				k := liveKeys[idx]
				sets[k] = makeDeterministicValue(valSize, uint64(idx)+version, version)
			}
			cursor = (cursor + overwritePerOp) % len(liveKeys)

			// Delete a few keys and insert fresh replacement keys to keep live set steady.
			delIndices := make([]int, 0, churnDelIns)
			for i := 0; i < churnDelIns && len(liveKeys) > overwritePerOp; i++ {
				idx := (cursor + i) % len(liveKeys)
				k := liveKeys[idx]
				if _, alreadySet := sets[k]; alreadySet {
					continue
				}
				deletes = append(deletes, k)
				delIndices = append(delIndices, idx)
			}
			newKeys := make([]string, 0, len(deletes))
			for range deletes {
				id := nextKeySeq
				nextKeySeq++
				k := fmt.Sprintf("k-%08d", id)
				sets[k] = makeDeterministicValue(valSize, id, version)
				newKeys = append(newKeys, k)
			}

			if err := store.ApplyBatch(sets, deletes); err != nil {
				setWriterErr(fmt.Errorf("continuous kv batch round %d: %w", version, err))
				return
			}

			// Commit successful mutations into reference map.
			for k, v := range sets {
				if old, ok := expected[k]; ok {
					liveBytes.Add(int64(len(v)) - int64(len(old)))
				} else {
					liveBytes.Add(int64(len(k) + len(v)))
				}
				expected[k] = v
				totalWritten.Add(int64(len(k) + len(v)))
			}
			for i, k := range deletes {
				if old, ok := expected[k]; ok {
					liveBytes.Add(-int64(len(k) + len(old)))
					delete(expected, k)
				}
				if i < len(newKeys) {
					liveKeys[delIndices[i]] = newKeys[i]
				}
			}

			writeOps.Add(1)
			version++

			timer := time.NewTimer(cadence)
			select {
			case <-writerStopCh:
				timer.Stop()
				return
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()

	err := observeAndConverge(ctx, dir, spec.Budgets, store.Stats, compactionsBeforeWrites, &writeOps, &liveBytes, &totalWritten, getWriterErr, writerStopCh, writerDoneCh, res)
	if err != nil {
		return nil, err
	}

	checksum, exactLive := computeMapChecksum(expected)
	res.ExpectedLiveCount = len(expected)
	res.ExpectedChecksum = checksum
	res.LiveLogicalBytes = exactLive
	res.PeakBloatRatio = exactRatio(res.PeakTotalBytes, exactLive)
	res.FinalBloatRatio = exactRatio(res.FinalTotalBytes, exactLive)
	if res.PeakTotalBytes > res.FinalTotalBytes {
		res.ReclaimedBytes = res.PeakTotalBytes - res.FinalTotalBytes
	}
	return expected, nil
}

func runCollectionsScenario(ctx context.Context, spec ScenarioSpec, dir string, encrypted bool, keyID uint32, keySeed byte, res *CaseResult) error {
	opts, err := scenarioOptions(dir, encrypted, keyID, keySeed, false, false)
	if err != nil {
		return err
	}
	backend, cleanup, statsFn, err := treedb.OpenBackendWithCachedLeafLogStats(opts)
	if err != nil {
		return fmt.Errorf("OpenBackendWithCachedLeafLogStats: %w", err)
	}
	mgr := collections.NewCollectionManager(backend)
	closed := false
	closeBoth := func() error {
		if closed {
			return nil
		}
		closed = true
		return errors.Join(mgr.Close(), cleanup())
	}
	defer func() {
		if !closed {
			_ = closeBoth()
		}
	}()

	if st := statsFn(); st["treedb.bg_storage_compact.enabled"] != "true" {
		return fmt.Errorf("background storage compaction is disabled (enabled=%q)", st["treedb.bg_storage_compact.enabled"])
	}

	const colName = "cert_docs"
	meta := &collections.CollectionMeta{
		Name: colName,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
		Indexes: []collections.IndexDefinition{
			{Name: "category_idx", Field: "category", ValueType: collections.IndexValueString},
			{Name: "score_idx", Field: "score", ValueType: collections.IndexValueInt64},
		},
		TextIndexes: []collections.TextIndexDefinition{
			{
				Name:           "lexical_v2",
				Version:        collections.TextIndexVersionV2,
				StorePositions: true,
				Fields: []collections.TextIndexField{
					{Field: "title", Weight: 3},
					{Field: "body", Weight: 1},
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		return fmt.Errorf("CreateCollection(%s): %w", colName, err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		return fmt.Errorf("OpenCollection(%s): %w", colName, err)
	}

	const (
		initialDocCount = 200
		payloadSize     = 6000
		updatesPerRound = 1
		delInsPerRound  = 8
		writerCadence   = 90 * time.Millisecond
	)

	categories := []string{"alpha", "bravo", "charlie", "delta"}
	terms := []string{"amber", "beacon", "cobalt", "dynamo", "ember", "falcon", "granite", "harbor", "indigo", "jasper", "kestrel", "lantern"}
	buildDoc := func(id string, seq, ver uint64) []byte {
		cat := categories[(seq+ver)%uint64(len(categories))]
		score := int64((seq*7 + ver*13) % 10000)
		t1 := terms[(seq+ver)%uint64(len(terms))]
		t2 := terms[(seq*3+ver+1)%uint64(len(terms))]
		t3 := terms[(seq*5+ver+2)%uint64(len(terms))]
		payload := makeDeterministicASCIIPayload(payloadSize, seq, ver)
		return []byte(fmt.Sprintf(`{"_id":%q,"category":%q,"score":%d,"title":"%s %s","body":"%s %s %s certdoc","payload":%q}`,
			id, cat, score, t1, t2, t1, t2, t3, payload))
	}

	expected := make(map[string][]byte, initialDocCount+64)
	var liveBytes atomic.Int64
	var totalWritten atomic.Int64
	var nextDocSeq uint64

	// Seed initial documents in batches.
	for base := 0; base < initialDocCount; base += 32 {
		ids := make([][]byte, 0, 32)
		docs := make([][]byte, 0, 32)
		for i := 0; i < 32 && base+i < initialDocCount; i++ {
			seq := nextDocSeq
			nextDocSeq++
			id := fmt.Sprintf("doc-%08d", seq)
			doc := buildDoc(id, seq, 1)
			ids = append(ids, []byte(id))
			docs = append(docs, doc)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			return fmt.Errorf("seed InsertBatch at %d: %w", base, err)
		}
		for i := range ids {
			idStr := string(ids[i])
			expected[idStr] = docs[i]
			n := int64(len(idStr) + len(docs[i]))
			liveBytes.Add(n)
			totalWritten.Add(n)
		}
	}

	liveIDs := make([]string, 0, initialDocCount+64)
	for id := range expected {
		liveIDs = append(liveIDs, id)
	}
	rng := rand.New(rand.NewSource(99))
	rng.Shuffle(len(liveIDs), func(i, j int) { liveIDs[i], liveIDs[j] = liveIDs[j], liveIDs[i] })

	var (
		writeOps     atomic.Int64
		writerStopCh = make(chan struct{})
		writerDoneCh = make(chan struct{})
		writerErrMu  sync.Mutex
		writerErr    error
	)
	setWriterErr := func(err error) {
		writerErrMu.Lock()
		if writerErr == nil {
			writerErr = err
		}
		writerErrMu.Unlock()
	}
	getWriterErr := func() error {
		writerErrMu.Lock()
		defer writerErrMu.Unlock()
		return writerErr
	}

	compactionsBeforeWrites := parseStatUint64(statsFn(), "treedb.bg_storage_compact.compactions")

	go func() {
		defer close(writerDoneCh)
		version := uint64(2)
		cursor := 0
		for {
			select {
			case <-writerStopCh:
				return
			case <-ctx.Done():
				return
			default:
			}

			for i := 0; i < updatesPerRound && len(liveIDs) > 0; i++ {
				idx := (cursor + i) % len(liveIDs)
				id := liveIDs[idx]
				replacement := buildDoc(id, uint64(idx)+version, version)
				matched, modified, err := col.Update([]byte(id), func(current []byte) ([]byte, bool, error) {
					return replacement, true, nil
				})
				if err != nil {
					setWriterErr(fmt.Errorf("Update(%s) round %d: %w", id, version, err))
					return
				}
				if !matched || !modified {
					setWriterErr(fmt.Errorf("Update(%s) round %d: matched=%v modified=%v", id, version, matched, modified))
					return
				}
				if old, ok := expected[id]; ok {
					liveBytes.Add(int64(len(replacement)) - int64(len(old)))
				}
				expected[id] = replacement
				totalWritten.Add(int64(len(id) + len(replacement)))
			}
			cursor = (cursor + updatesPerRound) % len(liveIDs)

			delIDs := make([][]byte, 0, delInsPerRound)
			delIndices := make([]int, 0, delInsPerRound)
			for i := 0; i < delInsPerRound && len(liveIDs) > updatesPerRound; i++ {
				idx := (cursor + i) % len(liveIDs)
				oldID := liveIDs[idx]
				delIDs = append(delIDs, []byte(oldID))
				delIndices = append(delIndices, idx)
			}
			if len(delIDs) > 0 {
				if _, err := col.DeleteBatch(delIDs); err != nil {
					setWriterErr(fmt.Errorf("DeleteBatch round %d: %w", version, err))
					return
				}
				for _, rawID := range delIDs {
					oldID := string(rawID)
					if oldDoc, ok := expected[oldID]; ok {
						liveBytes.Add(-int64(len(oldID) + len(oldDoc)))
						delete(expected, oldID)
					}
				}

				insIDs := make([][]byte, 0, len(delIDs))
				insDocs := make([][]byte, 0, len(delIDs))
				for range delIDs {
					seq := nextDocSeq
					nextDocSeq++
					newID := fmt.Sprintf("doc-%08d", seq)
					newDoc := buildDoc(newID, seq, version)
					insIDs = append(insIDs, []byte(newID))
					insDocs = append(insDocs, newDoc)
				}
				if _, err := col.InsertBatch(insIDs, insDocs); err != nil {
					setWriterErr(fmt.Errorf("InsertBatch round %d: %w", version, err))
					return
				}
				for i := range insIDs {
					newID := string(insIDs[i])
					expected[newID] = insDocs[i]
					liveIDs[delIndices[i]] = newID
					n := int64(len(newID) + len(insDocs[i]))
					liveBytes.Add(n)
					totalWritten.Add(n)
				}
				cursor = (cursor + len(delIDs)) % len(liveIDs)
			}

			writeOps.Add(1)
			version++

			timer := time.NewTimer(writerCadence)
			select {
			case <-writerStopCh:
				timer.Stop()
				return
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()

	if err := observeAndConverge(ctx, dir, spec.Budgets, statsFn, compactionsBeforeWrites, &writeOps, &liveBytes, &totalWritten, getWriterErr, writerStopCh, writerDoneCh, res); err != nil {
		return err
	}

	checksum, exactLive := computeMapChecksum(expected)
	res.ExpectedLiveCount = len(expected)
	res.ExpectedChecksum = checksum
	res.LiveLogicalBytes = exactLive
	res.PeakBloatRatio = exactRatio(res.PeakTotalBytes, exactLive)
	res.FinalBloatRatio = exactRatio(res.FinalTotalBytes, exactLive)
	if res.PeakTotalBytes > res.FinalTotalBytes {
		res.ReclaimedBytes = res.PeakTotalBytes - res.FinalTotalBytes
	}

	closeStart := time.Now()
	closeErr := closeBoth()
	res.CloseDurationMS = time.Since(closeStart).Milliseconds()
	if closeErr != nil {
		return fmt.Errorf("close collections db: %w", closeErr)
	}

	// Reopen and verify 100% live document count, checksum parity, text_v2 search, and secondary index count.
	reopenOpts, err := scenarioOptions(dir, encrypted, keyID, keySeed, false, true)
	if err != nil {
		return err
	}
	reopenedDB, reopenCleanup, err := treedb.OpenBackendWithCachedLeafLog(reopenOpts)
	if err != nil {
		return fmt.Errorf("reopen collections backend: %w", err)
	}
	reopenedMgr := collections.NewCollectionManager(reopenedDB)
	defer func() {
		_ = reopenedMgr.Close()
		_ = reopenCleanup()
	}()

	reopenedCol, err := reopenedMgr.OpenCollection(colName)
	if err != nil {
		return fmt.Errorf("reopen OpenCollection(%s): %w", colName, err)
	}

	actual := make(map[string][]byte, len(expected))
	_, err = reopenedCol.ScanBorrowedDocumentsFunc(len(expected)+1024, func(rec collections.BorrowedDocumentRecord) (bool, error) {
		id := string(rec.ID)
		docCopy := append([]byte(nil), rec.Document...)
		actual[id] = docCopy
		return true, nil
	})
	if err != nil {
		return fmt.Errorf("reopen scan documents: %w", err)
	}
	if err := verifyExactMapParity(actual, expected, res); err != nil {
		return err
	}

	// Verify text_v2 full-text index works cleanly after compaction & reopen.
	searchResp, err := reopenedCol.SearchText(collections.TextSearchOptions{
		IndexName: "lexical_v2",
		Query:     "certdoc",
		TopK:      10,
	})
	if err != nil {
		return fmt.Errorf("reopen text_v2 SearchText: %w", err)
	}
	if len(searchResp.Results) == 0 {
		return fmt.Errorf("reopen text_v2 SearchText returned 0 results for universal token 'certdoc'")
	}

	// Verify secondary index query count matches expected category distribution.
	wantAlpha := int64(0)
	for _, doc := range expected {
		if bytes.Contains(doc, []byte(`"category":"alpha"`)) {
			wantAlpha++
		}
	}
	countRes, err := reopenedCol.CountDocuments(ctx, collections.DocumentFilter{
		Predicates: []collections.FieldPredicate{
			{Field: "category", Op: collections.FilterOpEq, Value: collections.FieldString("alpha")},
		},
	}, collections.CountOptions{})
	if err != nil {
		return fmt.Errorf("reopen secondary index CountDocuments: %w", err)
	}
	if countRes.Count != wantAlpha {
		return fmt.Errorf("reopen secondary index count(category=alpha)=%d want %d", countRes.Count, wantAlpha)
	}
	return nil
}

var (
	observeMinActiveDuration = 2 * time.Second
	observeActiveWindow      = 35 * time.Second
	observeSettleWindow      = 15 * time.Second
	observePollInterval      = 100 * time.Millisecond
)

func compactionsDelta(cur, baseline uint64) uint64 {
	if cur <= baseline {
		return 0
	}
	return cur - baseline
}

func observeAndConverge(
	ctx context.Context,
	dir string,
	budgets CaseBudgets,
	statsFn func() map[string]string,
	compactionsBeforeWrites uint64,
	writeOps *atomic.Int64,
	liveBytes *atomic.Int64,
	totalWritten *atomic.Int64,
	getWriterErr func() error,
	writerStopCh chan struct{},
	writerDoneCh chan struct{},
	res *CaseResult,
) error {
	var (
		peakStorage       int64
		peakLeafVLogFiles int
		writerStopped     bool
	)
	stopWriter := func() error {
		if writerStopped {
			return nil
		}
		writerStopped = true
		close(writerStopCh)
		select {
		case <-writerDoneCh:
			return nil
		case <-ctx.Done():
			return fmt.Errorf("stop writer timed out waiting for active write: %w", ctx.Err())
		}
	}
	defer func() { _ = stopWriter() }()

	sampleDisk := func() (diskMetrics, error) {
		sampleProcessPeaks(res)
		m, err := measureStorageDir(dir)
		if err != nil {
			return m, err
		}
		if m.StorageBytes > peakStorage {
			peakStorage = m.StorageBytes
		}
		if m.LeafVLogFiles > peakLeafVLogFiles {
			peakLeafVLogFiles = m.LeafVLogFiles
		}
		return m, nil
	}

	// Phase 1: Active continuous-writer phase.
	// Wait until minimum writes have elapsed AND autonomous bgStorageMaintainWorker
	// has completed >= MinBGCompactionsDuringWrites after seeding while writes are still running.
	activeStart := time.Now()
	minActiveDuration := observeMinActiveDuration
	activeDeadline := time.Now().Add(observeActiveWindow)
	pollTicker := time.NewTicker(observePollInterval)
	defer pollTicker.Stop()

	for {
		if wErr := getWriterErr(); wErr != nil {
			return wErr
		}
		if _, err := sampleDisk(); err != nil {
			return fmt.Errorf("sample disk during writes: %w", err)
		}
		st := statsFn()
		runs := parseStatUint64(st, "treedb.bg_storage_compact.runs")
		compactions := parseStatUint64(st, "treedb.bg_storage_compact.compactions")
		duringWrites := compactionsDelta(compactions, compactionsBeforeWrites)
		res.BGCompactionRuns = runs
		res.BGCompactions = compactions
		res.BGCompactionsDuringWrite = duringWrites
		res.LastBGBand = parseStatInt(st, "treedb.bg_storage_compact.band")
		res.NoProgressStreak = parseStatUint64(st, "treedb.bg_storage_compact.no_progress_streak")
		res.StaleAuditStreak = parseStatUint64(st, "treedb.bg_storage_compact.stale_audit_streak")
		res.BackoffUntilUnix = int64(parseStatUint64(st, "treedb.bg_storage_compact.backoff_until_unix"))
		res.LastBGErr = strings.TrimSpace(st["treedb.bg_storage_compact.last_err"])

		ops := writeOps.Load()
		enoughWrites := ops >= budgets.MinWriteOps && totalWritten.Load() >= 4*maxInt64(liveBytes.Load(), 1)
		enoughCompactions := duringWrites >= budgets.MinBGCompactionsDuringWrites
		if enoughWrites && enoughCompactions && time.Since(activeStart) >= minActiveDuration {
			break
		}
		if time.Now().After(activeDeadline) {
			break
		}
		select {
		case <-ctx.Done():
			res.WriteOpsCompleted = writeOps.Load()
			res.TotalBytesWritten = totalWritten.Load()
			res.PeakTotalBytes = peakStorage
			res.PeakLeafVLogFiles = peakLeafVLogFiles
			if cur, sErr := measureStorageDir(dir); sErr == nil {
				res.FinalTotalBytes = cur.StorageBytes
				res.WALBytes = cur.WALBytes
				res.FinalLeafVLogFiles = cur.LeafVLogFiles
				res.FinalValueVLogFiles = cur.ValueVLogFiles
			}
			return fmt.Errorf("case context expired during active continuous writes (ops=%d runs=%d compactions=%d during_writes=%d): %w",
				ops, runs, compactions, duringWrites, ctx.Err())
		case <-pollTicker.C:
		}
	}

	// Stop the continuous writer cleanly and check for any late write error.
	if err := stopWriter(); err != nil {
		return err
	}
	if wErr := getWriterErr(); wErr != nil {
		return wErr
	}

	// Phase 2: Bounded autonomous convergence settle window (no manual compaction calls).
	settleDeadline := time.Now().Add(observeSettleWindow)
	var finalDisk diskMetrics
	for {
		var err error
		finalDisk, err = sampleDisk()
		if err != nil {
			return fmt.Errorf("sample disk during settle: %w", err)
		}
		st := statsFn()
		res.BGCompactionRuns = parseStatUint64(st, "treedb.bg_storage_compact.runs")
		res.BGCompactions = parseStatUint64(st, "treedb.bg_storage_compact.compactions")
		res.LastBGBand = parseStatInt(st, "treedb.bg_storage_compact.band")
		res.NoProgressStreak = parseStatUint64(st, "treedb.bg_storage_compact.no_progress_streak")
		res.StaleAuditStreak = parseStatUint64(st, "treedb.bg_storage_compact.stale_audit_streak")
		res.BackoffUntilUnix = int64(parseStatUint64(st, "treedb.bg_storage_compact.backoff_until_unix"))
		res.LastBGErr = strings.TrimSpace(st["treedb.bg_storage_compact.last_err"])

		curLive := maxInt64(liveBytes.Load(), 1)
		curRatio := float64(finalDisk.StorageBytes) / float64(curLive)
		materialDrop := peakStorage > finalDisk.StorageBytes || curRatio <= 1.35
		converged := res.BGCompactions >= budgets.MinBGCompactions &&
			curRatio <= budgets.MaxFinalBloatRatio &&
			finalDisk.LeafVLogFiles <= budgets.MaxFinalLeafVLogFiles &&
			materialDrop
		if converged || time.Now().After(settleDeadline) {
			break
		}
		select {
		case <-ctx.Done():
			break
		case <-pollTicker.C:
		}
		if ctx.Err() != nil {
			break
		}
	}

	res.WriteOpsCompleted = writeOps.Load()
	res.TotalBytesWritten = totalWritten.Load()
	res.PeakTotalBytes = peakStorage
	res.FinalTotalBytes = finalDisk.StorageBytes
	res.WALBytes = finalDisk.WALBytes
	res.PeakLeafVLogFiles = peakLeafVLogFiles
	res.FinalLeafVLogFiles = finalDisk.LeafVLogFiles
	res.FinalValueVLogFiles = finalDisk.ValueVLogFiles
	return nil
}

func verifyKVIteratorParity(it treedb.Iterator, expected map[string][]byte, res *CaseResult) error {
	defer func() { _ = it.Close() }()
	deletedCheck, hasDeletedCheck := it.(interface{ IsDeleted() bool })
	actual := make(map[string][]byte, len(expected))
	for ; it.Valid(); it.Next() {
		if hasDeletedCheck && deletedCheck.IsDeleted() {
			continue
		}
		k := string(it.KeyCopy(nil))
		v := it.ValueCopy(nil)
		actual[k] = v
	}
	if err := it.Error(); err != nil {
		return fmt.Errorf("reopen iterator error: %w", err)
	}
	return verifyExactMapParity(actual, expected, res)
}

func verifyExactMapParity(actual, expected map[string][]byte, res *CaseResult) error {
	actualChecksum, _ := computeMapChecksum(actual)
	res.ReopenLiveCount = len(actual)
	res.ReopenChecksum = actualChecksum

	if len(actual) != len(expected) {
		return fmt.Errorf("reopen live count mismatch: got=%d want=%d", len(actual), len(expected))
	}
	for k, want := range expected {
		got, ok := actual[k]
		if !ok {
			return fmt.Errorf("reopen missing live key %q", k)
		}
		if !bytes.Equal(got, want) {
			return fmt.Errorf("reopen value mismatch for key %q (got %dB want %dB)", k, len(got), len(want))
		}
	}
	return nil
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
