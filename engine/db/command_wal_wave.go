package db

import (
	"fmt"
	"time"

	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/durabilitycut"
)

// addEmptyLSNRange records a contiguous range of dependency-free LSNs under a
// single mutex acquisition, coalescing into the tail entry when adjacent.
func (debt *CommandWALDependencyDebt) addEmptyLSNRange(first, last uint64) error {
	if debt == nil || first == 0 || last < first {
		return fmt.Errorf("treedb: command WAL dependency debt requires a valid non-zero LSN range")
	}
	debt.mu.Lock()
	if n := len(debt.entries); n != 0 {
		previous := &debt.entries[n-1]
		if first <= previous.lastLSN {
			prevLast := previous.lastLSN
			debt.mu.Unlock()
			return fmt.Errorf("treedb: command WAL dependency debt LSN %d is not after %d", first, prevLast)
		}
		if len(previous.resources) == 0 && len(previous.rotationFiles) == 0 && previous.retriesPerLSN == 0 && previous.lastLSN+1 == first {
			previous.lastLSN = last
			debt.mu.Unlock()
			return nil
		}
	}
	debt.entries = append(debt.entries, commandWALDependencyDebtEntry{
		firstLSN: first, lastLSN: last, createdAt: time.Now(),
	})
	debt.mu.Unlock()
	return nil
}

// AppendNativeWaveParticipants validates and appends a wave of native
// flat-combiner CommandWAL intents under ONE held.mu acquisition, ONE
// beginSemanticBackendOperation admission, and ONE commitlog wave append.
//
// Pre-LSN validation errors and commitlog.ErrCommandWaveFallback always return
// assignedCount == 0 with zero LSNs consumed and zero intents mutated so
// callers can keep pre-reserved barrier spares intact or fall back cleanly to
// sequential AppendNativeWaveParticipant calls.
func (guard *CommandWALStagingGuardV1) AppendNativeWaveParticipants(
	intents []*CommandWALIntent,
	hasBridge, syncOrCapturedDurable bool,
) (CommandWALLSNRange, int, error) {
	if guard == nil || guard.ownership == nil {
		return CommandWALLSNRange{}, 0, ErrClosed
	}
	if len(intents) == 0 {
		return CommandWALLSNRange{}, 0, nil
	}
	held := guard.ownership
	held.mu.Lock()
	defer held.mu.Unlock()
	if !held.active || held.db == nil || held.privateOwner == nil || held.privateOwner != held.db.privateCOWOwner {
		return CommandWALLSNRange{}, 0, ErrCommandWALRejected
	}
	db := held.db
	owner := held.privateOwner

	tracked, admissionErr := db.beginSemanticBackendOperation(owner, false)
	if admissionErr != nil {
		return CommandWALLSNRange{}, 0, admissionErr
	}
	defer db.endSemanticBackendOperation(tracked)

	if db.closing.Load() || db.commandJournal == nil {
		return CommandWALLSNRange{}, 0, db.commandWALJournalUnavailableError()
	}
	if err := db.commandWALPoisonedError(); err != nil {
		return CommandWALLSNRange{}, 0, err
	}
	if !hasBridge && db.readOnly {
		return CommandWALLSNRange{}, 0, ErrReadOnly
	}
	if db.commandJournalPool != nil {
		return CommandWALLSNRange{}, 0, commitlog.ErrCommandWaveFallback
	}
	if !hasBridge && (syncOrCapturedDurable || db.acceptedPrefix.Load() != nil) {
		return CommandWALLSNRange{}, 0, commitlog.ErrCommandWaveFallback
	}

	walIntent := db.CommandWALCompressionIntent()
	compEnabled := walIntent.Goal != compresspolicy.GoalOff && walIntent.BalanceProfile != compresspolicy.BalanceOff

	// Strictly validate ALL intents before any LSN reservation or mutation.
	var seen map[*CommandWALIntent]struct{}
	if len(intents) > 64 {
		seen = make(map[*CommandWALIntent]struct{}, len(intents))
	}
	for i, intent := range intents {
		if intent == nil || intent.AssignedLSN() != 0 || intent.staged() || intent.inner.fromReplay || len(intent.inner.durablePrefixGroup) != 0 {
			return CommandWALLSNRange{}, 0, ErrCommandWALRejected
		}
		if seen != nil {
			if _, dup := seen[intent]; dup {
				return CommandWALLSNRange{}, 0, ErrCommandWALRejected
			}
			seen[intent] = struct{}{}
		} else {
			for j := 0; j < i; j++ {
				if intents[j] == intent {
					return CommandWALLSNRange{}, 0, ErrCommandWALRejected
				}
			}
		}
		if err := db.ValidateNativeCommandIntent(owner, intent); err != nil {
			return CommandWALLSNRange{}, 0, err
		}
		if intent.inner.rawKVDirect ||
			intent.inner.rawKVRIDCache != nil ||
			intent.inner.rawKVFinalize != nil ||
			intent.inner.externalRefs ||
			len(intent.inner.externalRefFileIDs) != 0 ||
			intent.inner.dependencyResources != nil ||
			(!hasBridge && intent.inner.syncOnPublish) {
			return CommandWALLSNRange{}, 0, commitlog.ErrCommandWaveFallback
		}
		if intent.inner.kind == commitlog.CommandKindRawKVBatch &&
			(intent.inner.payloadFormat == commitlog.PayloadFormatRawKVBatchV1 ||
				intent.inner.payloadFormat == commitlog.PayloadFormatRawKVBatchV2) {
			if len(intent.inner.precompressedPayload) > 0 || (!intent.inner.rawKVCompressedChecked && compEnabled) {
				return CommandWALLSNRange{}, 0, commitlog.ErrCommandWaveFallback
			}
		}
	}

	if hasBridge && syncOrCapturedDurable {
		deferRotNS := db.commandJournal.CanShareFixedWriter() && !durabilitycut.Enabled()
		if err := db.syncCommandWALDependenciesWithOptions(^uint64(0), nil, commitlog.SealedRotationDebt{}, deferRotNS); err != nil {
			return CommandWALLSNRange{}, 0, err
		}
	}

	var baseAppliedLSN uint64
	if st := db.state.Load(); st != nil {
		baseAppliedLSN = st.AppliedCommandLSN
	} else {
		db.mu.RLock()
		baseAppliedLSN = db.meta.AppliedCommandLSN
		db.mu.RUnlock()
	}

	class := commitlog.CommandDurabilityRelaxed
	if hasBridge && syncOrCapturedDurable {
		class = commitlog.CommandDurabilityDurable
	}
	deferFixedFlush := hasBridge && !durabilitycut.Enabled()

	var stackItems [32]commitlog.CommandWaveItem
	var items []commitlog.CommandWaveItem
	if len(intents) <= len(stackItems) {
		items = stackItems[:len(intents)]
	} else {
		items = make([]commitlog.CommandWaveItem, len(intents))
	}
	for i, intent := range intents {
		items[i] = commitlog.CommandWaveItem{
			Env: commitlog.CommandEnvelope{
				Version:         commitlog.CommandFrameVersionV2,
				DurabilityClass: class,
				Kind:            intent.inner.kind,
				Scope:           intent.inner.scope,
				BaseAppliedLSN:  baseAppliedLSN,
				PayloadFormat:   intent.inner.payloadFormat,
				Payload:         intent.inner.payload,
			},
			TrustedPayload:        intent.inner.trustedPayload,
			TrustedNoExternalRIDs: intent.inner.trustedNoExternalRIDs,
			PayloadCRC:            intent.inner.payloadCRC,
			HasPayloadCRC:         intent.inner.hasPayloadCRC,
		}
	}

	afterAppend := func(firstLSN, lastLSN uint64, rotations []*commitlog.CommandJournalStableRotation) error {
		if len(rotations) != 0 {
			for _, rot := range rotations {
				rot.Release()
			}
			return ErrCommandWALRejected
		}
		return db.commandWALDebt.addEmptyLSNRange(firstLSN, lastLSN)
	}

	res, err := db.commandJournal.AppendCommandWaveV2(items, deferFixedFlush, afterAppend)
	if res.AssignedCount > 0 && res.FirstLSN != 0 {
		for i := 0; i < res.AssignedCount && i < len(intents); i++ {
			lsn := res.FirstLSN + uint64(i)
			intents[i].inner.lsn = lsn
			intents[i].inner.coveredRange[0] = CommandWALLSNRange{First: lsn, Last: lsn}
			if err == nil {
				intents[i].inner.staged = true
			}
		}
		db.observeCommandWALAppendWave(intents, res.AssignedCount)
	}
	if err != nil {
		if res.AssignedCount > 0 {
			db.poisonCommandWALAfterPostAppendFailure(&intents[0].inner)
		}
		return CommandWALLSNRange{First: res.FirstLSN, Last: res.LastLSN}, res.AssignedCount, err
	}
	if hasBridge && syncOrCapturedDurable {
		commandWALStoreMax(&db.commandWALDurableMarkerLSN, res.LastLSN)
	}
	if res.AssignedCount > 0 && res.LastLSN != 0 {
		db.commandWALLiveAccepted.Add(uint64(res.AssignedCount))
		commandWALStoreMax(&db.commandWALLiveAcceptedMax, res.LastLSN)
	}
	return CommandWALLSNRange{First: res.FirstLSN, Last: res.LastLSN}, res.AssignedCount, nil
}

// observeCommandWALAppendWave accounts per-frame append counts once per bucket,
// matching single-frame appendCommandWALIntentWithTiming path classification.
func (db *DB) observeCommandWALAppendWave(intents []*CommandWALIntent, count int) {
	if db == nil || count <= 0 {
		return
	}
	var pointCnt, payloadCnt, entryScanCnt, intentCnt uint64
	for i := 0; i < count && i < len(intents); i++ {
		in := &intents[i].inner
		path := commandWALAppendStatsIntent
		if in.statsPathSet {
			path = in.statsPath
		} else if in.trustedPayload {
			path = commandWALAppendStatsPayload
		}
		switch path {
		case commandWALAppendStatsPoint:
			pointCnt++
		case commandWALAppendStatsPayload:
			payloadCnt++
		case commandWALAppendStatsEntryScan:
			entryScanCnt++
		case commandWALAppendStatsIntent:
			intentCnt++
		}
	}
	db.commandWALAppendCount.Add(uint64(count))
	if pointCnt > 0 {
		db.commandWALAppendPointCount.Add(pointCnt)
	}
	if payloadCnt > 0 {
		db.commandWALAppendPayloadCount.Add(payloadCnt)
	}
	if entryScanCnt > 0 {
		db.commandWALAppendEntryScanCount.Add(entryScanCnt)
	}
	if intentCnt > 0 {
		db.commandWALAppendIntentCount.Add(intentCnt)
	}
}
