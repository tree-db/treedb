package db

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/transactionowner"
)

type packHandoffCachedLog struct{ LeafPageLog }

func (*packHandoffCachedLog) CompactStorageCachedWrapperOwner() bool { return true }

func (l *packHandoffCachedLog) LeafPageLogLane(workerIndex int) (LeafPageLog, bool) {
	if workerIndex != 0 {
		return nil, false
	}
	return l, true
}

type packHandoffObservedLog struct {
	packHandoffCachedLog
	handoff func(context.Context, *transactionowner.Owner, []LeafPageLogPackSource) error
}

func TestPrivateCOWLeafPackSuccessorReconciliationFailureKeepsInstalledWriter(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(map[bool]string{false: "manifest-refusal", true: "canceled-after-rotation"}[canceled], func(t *testing.T) {
			d, leafLog, _ := openLeafGenerationPackTestDB(t)
			prepareLeafGenerationPackTestCandidate(t, d, leafLog, 1024)
			owner := transactionowner.New()
			if err := d.BindPrivateCOWOwner(owner); err != nil {
				t.Fatal(err)
			}
			d.nativeSemanticActive.Store(true)
			before, _ := d.StateToken()
			manifest := d.leafGenerationManifest
			path := leafLog.leafCurrentPath
			identity, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			failure := errors.New("successor manifest registration refused")
			if canceled {
				failure = context.Canceled
			}
			originalLog := d.leafPageLog
			observed := &packHandoffObservedLog{packHandoffCachedLog: packHandoffCachedLog{LeafPageLog: originalLog}}
			calls := 0
			observed.handoff = func(context.Context, *transactionowner.Owner, []LeafPageLogPackSource) error {
				calls++
				if err := leafLog.rotateLeaf(); err != nil {
					return err
				}
				if canceled {
					cancel()
				} else {
					d.leafGenerationManifestStore.hooks.BeforeTempCreate = func() error { return failure }
				}
				return nil
			}
			d.SetLeafPageLog(observed)
			t.Cleanup(func() {
				d.SetLeafPageLog(originalLog)
				d.leafGenerationManifestStore.hooks.BeforeTempCreate = nil
			})
			stats, err := d.LeafGenerationPackRunOnceForPrivateCOW(owner, ctx, LeafGenerationPackFromPlanOptions{MaxGenerations: 1, Force: true, Sync: true})
			if !errors.Is(err, failure) || calls != 1 || stats.Ran || stats.Pack.CopyAttempts != 0 {
				t.Fatalf("post-handoff registration failure: calls=%d stats=%+v err=%v", calls, stats, err)
			}
			after, _ := d.StateToken()
			if after != before || d.leafGenerationManifest != manifest || leafLog.leafCurrentPath == path {
				t.Fatalf("registration refusal changed publication or lost installed writer: before=%+v after=%+v old=%s current=%s", before, after, path, leafLog.leafCurrentPath)
			}
			if info, err := os.Stat(path); err != nil || !os.SameFile(identity, info) {
				t.Fatalf("closed source lost exact inode after refusal: %v", err)
			}
			expectLeafGenerationValue(t, d, leafGenerationKey("pack-concurrent", 768), 'a')
		})
	}
}

func (l *packHandoffObservedLog) HandoffPrivateCOWLeafPackSources(ctx context.Context, owner *transactionowner.Owner, sources []LeafPageLogPackSource) error {
	return l.handoff(ctx, owner, sources)
}

func (l *packHandoffObservedLog) LeafPageLogLane(workerIndex int) (LeafPageLog, bool) {
	if workerIndex != 0 {
		return nil, false
	}
	return l, true
}

func TestPrivateCOWLeafPackSourceHandoffAdmissionAndExactWitness(t *testing.T) {
	d, leafLog, _ := openLeafGenerationPackTestDB(t)
	prepareLeafGenerationPackTestCandidate(t, d, leafLog, 1024)
	owner := transactionowner.New()
	if err := d.BindPrivateCOWOwner(owner); err != nil {
		t.Fatal(err)
	}
	d.nativeSemanticActive.Store(true)
	originalLog := d.leafPageLog
	originalStaging := makeLeafGenerationPackStagingDirFn
	stagingCalls := 0
	makeLeafGenerationPackStagingDirFn = func(string, string) (string, error) {
		stagingCalls++
		return "", errors.New("copy must not start")
	}
	t.Cleanup(func() { makeLeafGenerationPackStagingDirFn = originalStaging })
	calls := 0
	failure := errors.New("stop at exact original append owner")
	observed := &packHandoffObservedLog{packHandoffCachedLog: packHandoffCachedLog{LeafPageLog: originalLog}}
	observed.handoff = func(ctx context.Context, gotOwner *transactionowner.Owner, sources []LeafPageLogPackSource) error {
		calls++
		if gotOwner != owner || len(sources) == 0 {
			t.Fatalf("owner=%p sources=%v", gotOwner, sources)
		}
		set := d.valueLogManager.CurrentSetNoRefresh()
		defer d.valueLogManager.Release(set)
		for _, source := range sources {
			file := set.Files[source.FileID]
			if file == nil {
				t.Fatalf("source %d is not a retained file ID", source.FileID)
			}
			identity, err := rootpublication.StableIdentityFromFile(file.File)
			if err != nil || identity != source.Identity {
				t.Fatalf("wrong exact handle witness: %+v err=%v", source, err)
			}
		}
		return failure
	}
	// Exercise the actual record-length AND lane-selection installation path.
	// The bounded lane provider must preserve this exact cached handoff owner.
	d.SetLeafPageLog(observed)
	t.Cleanup(func() { d.SetLeafPageLog(originalLog) })
	before, _ := d.StateToken()
	opts := LeafGenerationPackFromPlanOptions{MaxGenerations: 1, Force: true, Sync: true}

	if _, err := d.leafGenerationPackLocked(context.Background(), LeafGenerationPackOptions{privateCOWOwner: owner}, LeafGenerationPlan{}, LeafGenerationPackStats{}, nil); err != nil || calls != 0 {
		t.Fatalf("zero-source handoff calls=%d err=%v", calls, err)
	}
	declined := opts
	declined.Force = false
	declined.MinCandidateGenerations = 1000
	if stats, err := d.LeafGenerationPackRunOnceForPrivateCOW(owner, context.Background(), declined); err != nil || stats.Ran || calls != 0 {
		t.Fatalf("declined plan invoked handoff: calls=%d stats=%+v err=%v", calls, stats, err)
	}
	originalProbe := leafGenerationPackPromotionTargetProbe
	probeFailure := errors.New("target preflight rejected")
	leafGenerationPackPromotionTargetProbe = func(*leafGenerationPackPromotionAuthority) error { return probeFailure }
	_, err := d.LeafGenerationPackRunOnceForPrivateCOW(owner, context.Background(), opts)
	leafGenerationPackPromotionTargetProbe = originalProbe
	if !errors.Is(err, probeFailure) || calls != 0 {
		t.Fatalf("preflight handoff calls=%d err=%v", calls, err)
	}
	if _, err := d.LeafGenerationPackRunOnceForPrivateCOW(transactionowner.New(), context.Background(), opts); !errors.Is(err, ErrNativeSemanticUnsupported) || calls != 0 {
		t.Fatalf("wrong owner handoff calls=%d err=%v", calls, err)
	}
	stats, err := d.LeafGenerationPackRunOnceForPrivateCOW(owner, context.Background(), opts)
	if !errors.Is(err, failure) || calls != 1 || stats.Ran || stats.Pack.CopyAttempts != 0 {
		t.Fatalf("handoff refusal outcome: calls=%d stats=%+v err=%v", calls, stats, err)
	}
	after, _ := d.StateToken()
	if after != before {
		t.Fatalf("refused handoff published state: before=%+v after=%+v", before, after)
	}
	expectLeafGenerationValue(t, d, leafGenerationKey("pack-concurrent", 768), 'a')

	// A cached owner must explicitly support the handoff; it cannot be bypassed
	// merely because its ordinary append methods remain available.
	d.SetLeafPageLog(&packHandoffCachedLog{LeafPageLog: originalLog})
	stats, err = d.LeafGenerationPackRunOnceForPrivateCOW(owner, context.Background(), opts)
	if err == nil || stats.Ran || stats.Pack.CopyAttempts != 0 {
		t.Fatalf("missing owner capability admitted copy: %+v err=%v", stats, err)
	}
	after, _ = d.StateToken()
	if after != before {
		t.Fatal("missing owner capability published state")
	}
	if stagingCalls != 0 {
		t.Fatalf("pre-handoff failure started %d private copies", stagingCalls)
	}
}

func TestPrivateCOWLeafPackSourceHandoffPreservesSameEpochGrouping(t *testing.T) {
	for _, tc := range []struct {
		name              string
		priorCommitOffset uint64
		wantNewGen        bool
	}{
		{name: "same-commit-existing-writable", priorCommitOffset: 0, wantNewGen: false},
		{name: "new-epoch-groups-multiple-successors", priorCommitOffset: 1, wantNewGen: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, leafLog, _ := openLeafGenerationPackTestDB(t)
			prepareLeafGenerationPackTestCandidate(t, d, leafLog, 1024)
			owner := transactionowner.New()
			if err := d.BindPrivateCOWOwner(owner); err != nil {
				t.Fatal(err)
			}
			d.nativeSemanticActive.Store(true)

			// Ensure the current writable generation is nonempty at the exact
			// commit epoch under test before handoff rotates two successors.
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatal(err)
			}
			_, currentFID := currentLeafSegmentOrFatal(t, leafLog)
			beforeToken, ok := d.StateToken()
			if !ok {
				t.Fatal("missing state token")
			}
			if beforeToken.CommitSeq <= tc.priorCommitOffset {
				t.Fatalf("unexpected commit seq %d for offset %d", beforeToken.CommitSeq, tc.priorCommitOffset)
			}
			regCommit := beforeToken.CommitSeq - tc.priorCommitOffset
			d.writeMu.Lock()
			err := d.noteCreatedLeafGenerationFileIDs(regCommit, []uint32{currentFID})
			d.writeMu.Unlock()
			if err != nil {
				t.Fatalf("noteCreatedLeafGenerationFileIDs: %v", err)
			}
			if err := d.publishLeafGenerationState(false); err != nil {
				t.Fatalf("publishLeafGenerationState: %v", err)
			}
			beforeManifest := d.leafGenerationManifest.clone()
			beforeCurrent := beforeManifest.Generations[beforeManifest.currentGenerationIndex()]
			if beforeCurrent.PublishedCommitSeq != regCommit {
				t.Fatalf("beforeCurrent.PublishedCommitSeq=%d, want %d", beforeCurrent.PublishedCommitSeq, regCommit)
			}
			var sourceID uint32
			for _, g := range beforeManifest.Generations {
				if g.State == leafGenerationStateSealed && len(g.FileIDs) > 0 {
					sourceID = g.FileIDs[0]
					break
				}
			}
			if sourceID == 0 {
				t.Fatal("missing sealed source file ID")
			}

			var succIDs []uint32
			originalLog := d.leafPageLog
			observed := &packHandoffObservedLog{
				packHandoffCachedLog: packHandoffCachedLog{LeafPageLog: originalLog},
				handoff: func(context.Context, *transactionowner.Owner, []LeafPageLogPackSource) error {
					for range 2 {
						if err := leafLog.rotateLeaf(); err != nil {
							return err
						}
						_, fid := currentLeafSegmentOrFatal(t, leafLog)
						succIDs = append(succIDs, page.ValueLogSegmentID(fid))
					}
					return nil
				},
			}
			d.SetLeafPageLog(observed)
			t.Cleanup(func() { d.SetLeafPageLog(originalLog) })

			set := d.valueLogManager.CurrentSetNoRefresh()
			if set == nil {
				t.Fatal("missing value log set")
			}
			defer d.valueLogManager.Release(set)
			transition, err := d.handoffPrivateCOWLeafPackSources(context.Background(), owner, set, []uint32{sourceID})
			if err != nil {
				t.Fatalf("handoffPrivateCOWLeafPackSources: %v", err)
			}
			if !transition.changed {
				t.Fatal("expected handoff reconciliation to publish successor files")
			}
			afterManifest := d.leafGenerationManifest
			afterCurrent := afterManifest.Generations[afterManifest.currentGenerationIndex()]
			if tc.wantNewGen {
				if got, want := len(afterManifest.Generations), len(beforeManifest.Generations)+1; got != want {
					t.Fatalf("len(Generations)=%d, want %d (%+v)", got, want, afterManifest.Generations)
				}
				if got, want := afterCurrent.FileIDs, succIDs; !reflect.DeepEqual(got, want) {
					t.Fatalf("new-epoch current FileIDs=%v, want %v", got, want)
				}
			} else {
				if got, want := len(afterManifest.Generations), len(beforeManifest.Generations); got != want {
					t.Fatalf("len(Generations)=%d, want %d (%+v)", got, want, afterManifest.Generations)
				}
				if got, want := afterManifest.CurrentGenerationID, beforeManifest.CurrentGenerationID; got != want {
					t.Fatalf("CurrentGenerationID=%d, want %d", got, want)
				}
				wantFiles := append(append([]uint32(nil), beforeCurrent.FileIDs...), succIDs...)
				if got := afterCurrent.FileIDs; !reflect.DeepEqual(got, wantFiles) {
					t.Fatalf("same-epoch current FileIDs=%v, want %v", got, wantFiles)
				}
			}
		})
	}
}
