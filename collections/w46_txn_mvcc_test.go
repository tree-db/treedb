package collections

import "testing"

func TestW46_PruneGrowSkipCap_CumulativeRearmAndRefill(t *testing.T) {
	t.Run("CumulativeAcrossPruneBeforeGrowFullAndIncremental", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(50)
		defer mgr.resetTxnVersionTrackingLocked()

		activeTx := &Transaction{manager: mgr, startSeq: 20, collections: map[string]*txnCollectionState{}}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(activeTx, activeTx.startSeq)
		defer func() {
			mgr.unregisterActiveTxn(activeTx)
			mgr.activeTxnCount.Add(-1)
		}()

		const shardIdx = 5
		baseCap := txnKeyVerShardMaxEntries * 2 // 2048
		threshold := baseCap / 8                // 256
		targetCount := (baseCap * 6) / 10       // 1228
		keys := findKeysInShardW33("w46c", shardIdx, targetCount+threshold+16)
		cs := getTxnCommitState(mgr)
		s := &cs.shards[shardIdx]

		s.mu.Lock()
		// 1 stale entry (seq=10) + 1227 live entries (seq=50).
		if !s.keyVersTbl.insertOwnedHash(txnRebaseInFlightHash("w46c", keys[0]), "w46c", keys[0], 10) {
			s.mu.Unlock()
			t.Fatal("seed stale insert failed")
		}
		for i := 1; i < targetCount; i++ {
			if !s.keyVersTbl.insertOwnedHash(txnRebaseInFlightHash("w46c", keys[i]), "w46c", keys[i], 50) {
				s.mu.Unlock()
				t.Fatalf("seed insert %d failed", i)
			}
		}
		s.entryCount = s.keyVersTbl.count
		s.setMinVerLocked(10)
		s.pruneAt = baseCap
		cs.totalKeyVer.Store(int64(s.entryCount))
		cs.markShardDirty(shardIdx)

		writer := &Transaction{manager: mgr, startSeq: 20, collections: map[string]*txnCollectionState{}}
		var minSeq, crossScanned uint64
		// 1. Prune-before-grow frees 1 (< 256), sets cooldown with pruneGrowFreed=1.
		writer.recordCommittedKeyInLockedShardHashHint(cs, s, shardIdx, uint64(1)<<shardIdx, txnRebaseInFlightHash("w46c", keys[targetCount]), "w46c", keys[targetCount], 60, &minSeq, &crossScanned, nil, 0, 0)
		if s.pruneGrowSkipCap != baseCap || s.pruneGrowFreed != 1 {
			skip, freed := s.pruneGrowSkipCap, s.pruneGrowFreed
			s.mu.Unlock()
			t.Fatalf("after commit #1: skip=%d freed=%d, want (%d, 1)", skip, freed, baseCap)
		}

		// 2. Full-shard prune frees 127 more (cumulative 128 < 256): cooldown stays armed.
		const fullPruneCount = 127
		for i := 1; i <= fullPruneCount; i++ {
			for p := range s.keyVersTbl.slots {
				if s.keyVersTbl.slots[p].tag != 0 && s.keyVersTbl.slots[p].docKey == keys[i] {
					s.keyVersTbl.slots[p].seq = 10
					break
				}
			}
		}
		s.setMinVerLocked(10)
		if del := cs.pruneStaleShardLocked(s, 20); del != fullPruneCount {
			s.mu.Unlock()
			t.Fatalf("full prune deleted=%d, want %d", del, fullPruneCount)
		}
		if s.pruneGrowSkipCap != baseCap || s.pruneGrowFreed != 1+fullPruneCount {
			skip, freed := s.pruneGrowSkipCap, s.pruneGrowFreed
			s.mu.Unlock()
			t.Fatalf("after full prune: skip=%d freed=%d, want (%d, %d)", skip, freed, baseCap, 1+fullPruneCount)
		}

		// 3. Incremental prune frees 127 more (cumulative 255 < 256): cooldown STILL armed.
		const incPrune1 = 127
		marked := 0
		for p := range s.keyVersTbl.slots {
			if marked == incPrune1 {
				break
			}
			if s.keyVersTbl.slots[p].tag != 0 && s.keyVersTbl.slots[p].seq > 20 {
				s.keyVersTbl.slots[p].seq = 10
				marked++
			}
		}
		if marked != incPrune1 {
			s.mu.Unlock()
			t.Fatalf("marked=%d stale entries, want %d", marked, incPrune1)
		}
		s.setMinVerLocked(10)
		s.setPruneScannedSeqLocked(0)
		s.resetPruneSweepLocked()
		cs.totalKeyVer.Store(int64(txnKeyVerIncrementalPruneThreshold + threshold))
		cs.markShardDirty(shardIdx)
		s.mu.Unlock()

		incDeleted1 := 0
		for i := 0; i < txnKeyVerShards*8 && incDeleted1 < incPrune1; i++ {
			incDeleted1 += cs.pruneStaleIncremental(0, 20)
		}
		if incDeleted1 != incPrune1 {
			t.Fatalf("incremental prune #1 deleted=%d, want %d", incDeleted1, incPrune1)
		}
		s.mu.Lock()
		if s.pruneGrowSkipCap != baseCap || s.pruneGrowFreed != threshold-1 {
			skip, freed := s.pruneGrowSkipCap, s.pruneGrowFreed
			s.mu.Unlock()
			t.Fatalf("after incremental prune #1: skip=%d freed=%d, want (%d, %d)", skip, freed, baseCap, threshold-1)
		}

		// 4. Incremental prune frees 1 more (cumulative 256 == nSlots/8): cooldown REARMS!
		marked = 0
		for p := range s.keyVersTbl.slots {
			if s.keyVersTbl.slots[p].tag != 0 && s.keyVersTbl.slots[p].seq > 20 {
				s.keyVersTbl.slots[p].seq = 10
				marked = 1
				break
			}
		}
		if marked != 1 {
			s.mu.Unlock()
			t.Fatal("failed to mark final stale entry for incremental prune")
		}
		s.setMinVerLocked(10)
		s.setPruneScannedSeqLocked(0)
		s.resetPruneSweepLocked()
		cs.totalKeyVer.Store(int64(txnKeyVerIncrementalPruneThreshold + threshold))
		cs.markShardDirty(shardIdx)
		s.mu.Unlock()

		incDeleted2 := 0
		for i := 0; i < txnKeyVerShards*8 && incDeleted2 < 1; i++ {
			incDeleted2 += cs.pruneStaleIncremental(0, 20)
		}
		if incDeleted2 != 1 {
			t.Fatalf("incremental prune #2 deleted=%d, want 1", incDeleted2)
		}
		s.mu.Lock()
		if s.pruneGrowSkipCap != 0 || s.pruneGrowFreed != 0 {
			skip, freed := s.pruneGrowSkipCap, s.pruneGrowFreed
			s.mu.Unlock()
			t.Fatalf("after incremental prune #2: skip=%d freed=%d, want (0, 0)", skip, freed)
		}

		// 5. Refill the partially pruned shard back to 60% with >= threshold stale entries:
		// prune-before-grow must run again and keep capacity at baseCap.
		nextKey := targetCount + 1
		staleToRefill := threshold
		for s.keyVersTbl.count < targetCount {
			k := keys[nextKey]
			nextKey++
			seq := uint64(50)
			if staleToRefill > 0 {
				seq = 10
				staleToRefill--
			}
			if !s.keyVersTbl.insertOwnedHash(txnRebaseInFlightHash("w46c", k), "w46c", k, seq) {
				s.mu.Unlock()
				t.Fatalf("refill insert failed at count=%d", s.keyVersTbl.count)
			}
		}
		for p := range s.keyVersTbl.slots {
			if staleToRefill == 0 {
				break
			}
			if s.keyVersTbl.slots[p].tag != 0 && s.keyVersTbl.slots[p].seq > 20 {
				s.keyVersTbl.slots[p].seq = 10
				staleToRefill--
			}
		}
		s.entryCount = s.keyVersTbl.count
		s.setMinVerLocked(10)
		s.pruneAt = baseCap
		cs.totalKeyVer.Store(int64(s.entryCount))
		if len(s.keyVersTbl.slots) != baseCap {
			got := len(s.keyVersTbl.slots)
			s.mu.Unlock()
			t.Fatalf("refill grew table unexpectedly: cap=%d want %d", got, baseCap)
		}

		var minSeq2, crossScanned2 uint64
		writer.recordCommittedKeyInLockedShardHashHint(cs, s, shardIdx, uint64(1)<<shardIdx, txnRebaseInFlightHash("w46c", keys[nextKey]), "w46c", keys[nextKey], 61, &minSeq2, &crossScanned2, nil, 0, 0)
		gotCap := len(s.keyVersTbl.slots)
		gotSkip := s.pruneGrowSkipCap
		gotFreed := s.pruneGrowFreed
		s.mu.Unlock()

		if gotCap != baseCap {
			t.Fatalf("refilled shard grew to cap=%d, want %d after cumulative rearm", gotCap, baseCap)
		}
		if gotSkip != 0 || gotFreed != 0 {
			t.Fatalf("after refill prune-before-grow: skip=%d freed=%d, want (0, 0)", gotSkip, gotFreed)
		}
	})

	t.Run("PruneBeforeGrowFreedCountedTowardThreshold", func(t *testing.T) {
		mgr := &CollectionManager{}
		mgr.txnSeq.Store(50)
		defer mgr.resetTxnVersionTrackingLocked()

		activeTx := &Transaction{manager: mgr, startSeq: 20, collections: map[string]*txnCollectionState{}}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(activeTx, activeTx.startSeq)
		defer func() {
			mgr.unregisterActiveTxn(activeTx)
			mgr.activeTxnCount.Add(-1)
		}()

		const shardIdx = 6
		baseCap := txnKeyVerShardMaxEntries * 2 // 2048
		threshold := baseCap / 8                // 256
		targetCount := (baseCap * 6) / 10       // 1228
		keys := findKeysInShardW33("w46b", shardIdx, targetCount+1)
		cs := getTxnCommitState(mgr)
		s := &cs.shards[shardIdx]

		s.mu.Lock()
		const initialStale = 200
		for i := 0; i < targetCount; i++ {
			seq := uint64(50)
			if i < initialStale {
				seq = 10
			}
			if !s.keyVersTbl.insertOwnedHash(txnRebaseInFlightHash("w46b", keys[i]), "w46b", keys[i], seq) {
				s.mu.Unlock()
				t.Fatalf("seed insert %d failed", i)
			}
		}
		s.entryCount = s.keyVersTbl.count
		s.setMinVerLocked(10)
		s.pruneAt = baseCap
		cs.totalKeyVer.Store(int64(s.entryCount))
		cs.markShardDirty(shardIdx)

		writer := &Transaction{manager: mgr, startSeq: 20, collections: map[string]*txnCollectionState{}}
		var minSeq, crossScanned uint64
		writer.recordCommittedKeyInLockedShardHashHint(cs, s, shardIdx, uint64(1)<<shardIdx, txnRebaseInFlightHash("w46b", keys[targetCount]), "w46b", keys[targetCount], 60, &minSeq, &crossScanned, nil, 0, 0)
		if s.pruneGrowSkipCap != baseCap || s.pruneGrowFreed != initialStale {
			skip, freed := s.pruneGrowSkipCap, s.pruneGrowFreed
			s.mu.Unlock()
			t.Fatalf("after commit: skip=%d freed=%d, want (%d, %d)", skip, freed, baseCap, initialStale)
		}

		// Free 55 more -> 255 < 256, stays armed.
		need := threshold - initialStale - 1
		marked := 0
		for p := range s.keyVersTbl.slots {
			if marked == need {
				break
			}
			if s.keyVersTbl.slots[p].tag != 0 && s.keyVersTbl.slots[p].seq > 20 {
				s.keyVersTbl.slots[p].seq = 10
				marked++
			}
		}
		s.setMinVerLocked(10)
		if del := cs.pruneStaleShardLocked(s, 20); del != need {
			s.mu.Unlock()
			t.Fatalf("prune deleted=%d, want %d", del, need)
		}
		if s.pruneGrowSkipCap != baseCap || s.pruneGrowFreed != threshold-1 {
			skip, freed := s.pruneGrowSkipCap, s.pruneGrowFreed
			s.mu.Unlock()
			t.Fatalf("at threshold-1: skip=%d freed=%d, want (%d, %d)", skip, freed, baseCap, threshold-1)
		}

		// Free 1 more -> 256 == threshold, rearms.
		for p := range s.keyVersTbl.slots {
			if s.keyVersTbl.slots[p].tag != 0 && s.keyVersTbl.slots[p].seq > 20 {
				s.keyVersTbl.slots[p].seq = 10
				break
			}
		}
		s.setMinVerLocked(10)
		if del := cs.pruneStaleShardLocked(s, 20); del != 1 {
			s.mu.Unlock()
			t.Fatalf("final prune deleted=%d, want 1", del)
		}
		skip, freed := s.pruneGrowSkipCap, s.pruneGrowFreed
		s.mu.Unlock()
		if skip != 0 || freed != 0 {
			t.Fatalf("at threshold: skip=%d freed=%d, want (0, 0)", skip, freed)
		}
	})
}

func TestW46_PruneGrowSkipCap_ClearedOnResetHardEvictAndGrow(t *testing.T) {
	seedShardNear60 := func(t *testing.T, mgr *CollectionManager, prefix string, shardIdx int, keys []string, staleCount int) (*txnCommitShardTable, *txnKeyVerShard) {
		t.Helper()
		baseCap := txnKeyVerShardMaxEntries * 2
		targetCount := (baseCap * 6) / 10
		cs := getTxnCommitState(mgr)
		s := &cs.shards[shardIdx]
		s.mu.Lock()
		for i := 0; i < targetCount; i++ {
			seq := uint64(50)
			if i < staleCount {
				seq = 10
			}
			if !s.keyVersTbl.insertOwnedHash(txnRebaseInFlightHash(prefix, keys[i]), prefix, keys[i], seq) {
				s.mu.Unlock()
				t.Fatalf("seed insert %d failed", i)
			}
		}
		s.entryCount = s.keyVersTbl.count
		s.setMinVerLocked(10)
		s.pruneAt = baseCap
		cs.totalKeyVer.Store(int64(s.entryCount))
		cs.markShardDirty(shardIdx)
		if len(s.keyVersTbl.slots) != baseCap {
			got := len(s.keyVersTbl.slots)
			s.mu.Unlock()
			t.Fatalf("seed cap=%d, want %d", got, baseCap)
		}
		s.mu.Unlock()
		return cs, s
	}

	for _, tc := range []struct {
		name     string
		prefix   string
		shardIdx int
		mode     string
	}{
		{name: "CSResetAndRegrow", prefix: "w46r", shardIdx: 9, mode: "reset"},
		{name: "HardEvictAndRegrow", prefix: "w46e", shardIdx: 10, mode: "hardevict"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := &CollectionManager{}
			mgr.txnSeq.Store(50)
			defer mgr.resetTxnVersionTrackingLocked()

			activeTx := &Transaction{manager: mgr, startSeq: 20, collections: map[string]*txnCollectionState{}}
			mgr.activeTxnCount.Add(1)
			mgr.registerActiveTxn(activeTx, activeTx.startSeq)
			defer func() {
				mgr.unregisterActiveTxn(activeTx)
				mgr.activeTxnCount.Add(-1)
			}()

			baseCap := txnKeyVerShardMaxEntries * 2
			threshold := baseCap / 8
			targetCount := (baseCap * 6) / 10
			keys := findKeysInShardW33(tc.prefix, tc.shardIdx, targetCount+4)

			cs, s := seedShardNear60(t, mgr, tc.prefix, tc.shardIdx, keys, 1)
			writer := &Transaction{manager: mgr, startSeq: 20, collections: map[string]*txnCollectionState{}}

			// Arm cooldown at baseCap.
			s.mu.Lock()
			var minSeq, crossScanned uint64
			writer.recordCommittedKeyInLockedShardHashHint(cs, s, tc.shardIdx, uint64(1)<<tc.shardIdx, txnRebaseInFlightHash(tc.prefix, keys[targetCount]), tc.prefix, keys[targetCount], 60, &minSeq, &crossScanned, nil, 0, 0)
			if s.pruneGrowSkipCap != baseCap {
				got := s.pruneGrowSkipCap
				s.mu.Unlock()
				t.Fatalf("expected cooldown armed at %d, got %d", baseCap, got)
			}
			if tc.mode == "hardevict" {
				cs.hardEvictShardLocked(s, tc.shardIdx, 70, false)
				if s.pruneGrowSkipCap != 0 || s.pruneGrowFreed != 0 {
					skip, freed := s.pruneGrowSkipCap, s.pruneGrowFreed
					s.mu.Unlock()
					t.Fatalf("after hardEvict: skip=%d freed=%d, want (0, 0)", skip, freed)
				}
				s.mu.Unlock()
			} else {
				s.mu.Unlock()
				cs.reset()
				s.mu.Lock()
				if s.pruneGrowSkipCap != 0 || s.pruneGrowFreed != 0 {
					skip, freed := s.pruneGrowSkipCap, s.pruneGrowFreed
					s.mu.Unlock()
					t.Fatalf("after cs.reset: skip=%d freed=%d, want (0, 0)", skip, freed)
				}
				s.mu.Unlock()
			}

			// Regrow the reset shard back to its former capacity baseCap with >= nSlots/8 stale entries.
			cs, s = seedShardNear60(t, mgr, tc.prefix, tc.shardIdx, keys, threshold)
			s.mu.Lock()
			var minSeq2, crossScanned2 uint64
			writer.recordCommittedKeyInLockedShardHashHint(cs, s, tc.shardIdx, uint64(1)<<tc.shardIdx, txnRebaseInFlightHash(tc.prefix, keys[targetCount+1]), tc.prefix, keys[targetCount+1], 80, &minSeq2, &crossScanned2, nil, 0, 0)
			gotCap := len(s.keyVersTbl.slots)
			gotSkip := s.pruneGrowSkipCap
			gotFreed := s.pruneGrowFreed
			s.mu.Unlock()

			if gotCap != baseCap {
				t.Fatalf("regrown shard grew to cap=%d, want %d (cooldown was not cleared)", gotCap, baseCap)
			}
			if gotSkip != 0 || gotFreed != 0 {
				t.Fatalf("after regrow prune-before-grow: skip=%d freed=%d, want (0, 0)", gotSkip, gotFreed)
			}
		})
	}

	t.Run("ClearedOnGrow", func(t *testing.T) {
		for _, path := range []struct {
			name     string
			prefix   string
			shardIdx int
			viaSetKV bool
		}{
			{name: "RecordCommitGrow", prefix: "w46g1", shardIdx: 11, viaSetKV: false},
			{name: "SetKeyVerGrow", prefix: "w46g2", shardIdx: 12, viaSetKV: true},
		} {
			t.Run(path.name, func(t *testing.T) {
				mgr := &CollectionManager{}
				mgr.txnSeq.Store(50)
				defer mgr.resetTxnVersionTrackingLocked()

				baseCap := txnKeyVerShardMaxEntries * 2
				targetCount := (baseCap * 6) / 10
				keys := findKeysInShardW33(path.prefix, path.shardIdx, targetCount+4)
				cs, s := seedShardNear60(t, mgr, path.prefix, path.shardIdx, keys, 0)

				s.mu.Lock()
				s.pruneGrowSkipCap = baseCap
				s.pruneGrowFreed = 17
				if path.viaSetKV {
					s.setKeyVerLocked(txnKeyID{collection: path.prefix, docID: keys[targetCount]}, 60)
				} else {
					writer := &Transaction{manager: mgr, startSeq: 20, collections: map[string]*txnCollectionState{}}
					var minSeq, crossScanned uint64
					writer.recordCommittedKeyInLockedShardHashHint(cs, s, path.shardIdx, uint64(1)<<path.shardIdx, txnRebaseInFlightHash(path.prefix, keys[targetCount]), path.prefix, keys[targetCount], 60, &minSeq, &crossScanned, nil, 0, 0)
				}
				gotCap := len(s.keyVersTbl.slots)
				gotSkip := s.pruneGrowSkipCap
				gotFreed := s.pruneGrowFreed
				s.mu.Unlock()

				if gotCap != baseCap*2 {
					t.Fatalf("cap=%d, want %d after grow", gotCap, baseCap*2)
				}
				if gotSkip != 0 || gotFreed != 0 {
					t.Fatalf("after grow: skip=%d freed=%d, want (0, 0)", gotSkip, gotFreed)
				}
			})
		}
	})
}
