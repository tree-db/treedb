package db

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/valuelog"
)

type ordinaryRelocationTestLog struct{ *rewriteWriter }

func (*ordinaryRelocationTestLog) CompactStorageCachedWrapperOwner() bool { return true }

var ordinaryRelocationTestDescriptors = []string{
	"collections/root/relocation/docs/alias",
	"collections/root/relocation/docs/primary",
}

func ordinaryRelocationTestOptions(dir string) Options {
	return Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
	}
}

func prepareOrdinaryRelocationTest(t *testing.T, dir string) (*DB, LeafGenerationPlan, string) {
	t.Helper()
	db, err := Open(ordinaryRelocationTestOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	log := &ordinaryRelocationTestLog{newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20, db.valueLogIdentityPins)}
	log.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	t.Cleanup(func() { closeNoErr(t, db) })
	t.Cleanup(func() { closeNoErr(t, log) })
	db.SetLeafPageLog(log)
	// Match the cached owner's exact append creation and regular rotation.
	log.leafSeq = 1
	log.leafCurrentFileID, err = valuelog.EncodeFileID(log.leafLane, log.leafSeq)
	if err != nil {
		t.Fatal(err)
	}
	log.leafCurrentPath = filepath.Join(log.leafDir, fmt.Sprintf("value-l%d-%06d.log", log.leafLane, log.leafSeq))
	log.leafW, err = valuelog.NewWriterWithExactAppendCreation(log.leafCurrentPath, log.leafCurrentFileID, db.valueLogIdentityPins)
	if err != nil {
		t.Fatal(err)
	}
	if err := log.noteCreatedSegment(log.leafCurrentPath, log.leafCurrentFileID, log.leafW); err != nil {
		t.Fatal(err)
	}
	writeLeafGenerationKeys(t, db, "k", 2048, 'a')
	_, _, err = db.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          collectionPackTable(t, "doc", 0, 2048, 'd').NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(roots []uint64) (iterator.UnsafeIterator, error) {
		return collectionPackDescriptorIterator(t, ordinaryRelocationTestDescriptors, []uint64{roots[0], roots[0]}), nil
	})
	if err != nil {
		t.Fatalf("publish collection aliases: %v", err)
	}
	source, fileID := currentLeafSegmentOrFatal(t, log.rewriteWriter)
	if err := log.rotateLeaf(); err != nil {
		t.Fatal(err)
	}
	writeLeafGenerationKeyRange(t, db, "k", 0, 1024, 'b')
	writeLeafGenerationKeys(t, db, "z", 32, 'z')
	plan, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatal(err)
	}
	gen := findLeafGenerationByFileID(t, loadLeafGenerationManifestOrFatal(t, dir), page.ValueLogSegmentID(fileID))
	plan = shrinkLeafGenerationPackSelectedPlan(plan, []uint64{gen.GenerationID})
	if len(plan.Candidates) != 1 || plan.ExpectedReclaimBytes <= 0 || plan.Candidates[0].LivePages <= 0 {
		t.Fatalf("expected one mixed source: %+v", plan)
	}
	return db, plan, source
}

func verifyOrdinaryRelocationTestValues(t *testing.T, db *DB) {
	t.Helper()
	for i := 0; i < 2048; i++ {
		fill := byte('a')
		if i < 1024 {
			fill = 'b'
		}
		expectLeafGenerationValue(t, db, leafGenerationKey("k", i), fill)
	}
	expectLeafGenerationValue(t, db, leafGenerationKey("z", 31), 'z')
	for _, descriptor := range ordinaryRelocationTestDescriptors {
		expectCollectionPackValue(t, db, descriptor, "doc-1024", 'd')
	}
}

func TestOrdinaryLeafRelocationReservesSystemLeavesBeforeSelection(t *testing.T) {
	limit := ordinaryLeafRelocationCopyLimit(true, 2)
	if want := ordinaryLeafRelocationMaxLeaves - 4; limit != want {
		t.Fatalf("copy limit %d, want %d", limit, want)
	}
	plan := LeafGenerationPlan{Admission: leafGenerationPlanAdmissionEligible}
	for _, candidate := range []LeafGenerationPlanGeneration{
		{GenerationID: 1, LivePages: limit + 1, BytesTotal: 80, BytesLive: 40, BytesDead: 40, BytesToCopy: 40},
		{GenerationID: 2, LivePages: limit, BytesTotal: 80, BytesLive: 40, BytesDead: 40, BytesToCopy: 40},
	} {
		plan.Candidates = append(plan.Candidates, candidate)
	}
	bounded := ordinaryLeafRelocationPlan(plan, limit)
	selected, err := SelectLeafGenerationPackCandidates(bounded, LeafGenerationPackSelectOptions{Force: true})
	if err != nil || len(selected.GenerationIDs) != 1 || selected.GenerationIDs[0] != 2 || selected.LivePages != limit {
		t.Fatalf("selected %+v, error %v", selected, err)
	}
}

func TestOrdinaryLeafRelocationKeepsPinnedSource(t *testing.T) {
	ctx := context.Background()
	db, plan, source := prepareOrdinaryRelocationTest(t, t.TempDir())
	advanceLeafGenerationPackDurableRootHorizon(t, db, "allow eligible COW pages to be reused")
	old := db.AcquireSnapshot()
	t.Cleanup(func() {
		if old != nil {
			closeNoErr(t, old)
		}
	})
	before := old.idx.allocator.Counters()
	stats, err := db.relocateOrdinaryLeafGenerations(ctx, plan, LeafGenerationPackSelectOptions{Force: true}, LeafGenerationMaintenanceLimits{}, true)
	if err != nil || !stats.Ran || stats.Pack.LeafPagesCopied != plan.Candidates[0].LivePages {
		t.Fatalf("relocation copied %d of %d leaves: %v", stats.Pack.LeafPagesCopied, plan.Candidates[0].LivePages, err)
	}
	after := old.idx.allocator.Counters()
	if after.ReuseAllocPages <= before.ReuseAllocPages {
		t.Fatalf("relocation did not reuse eligible index pages: before=%+v after=%+v", before, after)
	}
	verifyOrdinaryRelocationTestValues(t, db)

	advanceLeafGenerationPackDurableRootHorizon(t, db, "ordinary relocation with a live snapshot")
	if _, err := db.LeafGenerationGC(ctx, LeafGenerationGCOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(source); err != nil {
		t.Fatalf("pinned source disappeared: %v", err)
	}
	got, err := old.Get(leafGenerationKey("k", 2047))
	if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{'a'}, 32)) {
		t.Fatalf("pinned snapshot read: got %q, error %v", got, err)
	}
	closeNoErr(t, old)
	old = nil
	if _, err := db.LeafGenerationGC(ctx, LeafGenerationGCOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := waitForPathRemoval(source, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	verifyOrdinaryRelocationTestValues(t, db)
}

func TestOrdinaryLeafRelocationCrashCuts(t *testing.T) {
	const (
		dirEnv   = "TREEDB_ORDINARY_RELOCATION_TEST_DIR"
		cutEnv   = "TREEDB_ORDINARY_RELOCATION_TEST_CUT"
		exitCode = 73
	)
	type fixture struct {
		Source    string
		CommitSeq uint64
	}
	if dir := os.Getenv(dirEnv); dir != "" {
		db, plan, source := prepareOrdinaryRelocationTest(t, dir)
		record, err := json.Marshal(fixture{Source: source, CommitSeq: db.State().CommitSeq})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "test-relocation-fixture"), record, 0o600); err != nil {
			t.Fatal(err)
		}
		cut := durabilitycut.Point(os.Getenv(cutEnv))
		restore := durabilitycut.Install(func(event durabilitycut.Event) error {
			if event.Resource == durabilitycut.ResourceMeta && event.Point == cut {
				os.Exit(exitCode)
			}
			return nil
		})
		defer restore()
		_, err = db.relocateOrdinaryLeafGenerations(context.Background(), plan, LeafGenerationPackSelectOptions{Force: true}, LeafGenerationMaintenanceLimits{}, true)
		t.Fatalf("relocation returned without reaching %s: %v", cut, err)
	}

	for _, cut := range []durabilitycut.Point{durabilitycut.BeforeMetaWrite, durabilitycut.AfterMetaSync} {
		t.Run(string(cut), func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestOrdinaryLeafRelocationCrashCuts$")
			cmd.Env = append(os.Environ(), dirEnv+"="+dir, cutEnv+"="+string(cut))
			output, err := cmd.CombinedOutput()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != exitCode {
				t.Fatalf("unexpected crash result: %v\n%s", err, output)
			}
			record, err := os.ReadFile(filepath.Join(dir, "test-relocation-fixture"))
			if err != nil {
				t.Fatal(err)
			}
			var base fixture
			if err := json.Unmarshal(record, &base); err != nil {
				t.Fatal(err)
			}
			db, err := Open(ordinaryRelocationTestOptions(dir))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { closeNoErr(t, db) })
			wantSeq := base.CommitSeq
			if cut == durabilitycut.AfterMetaSync {
				wantSeq++
			}
			if got := db.State().CommitSeq; got != wantSeq {
				t.Fatalf("recovered commit %d, want %d", got, wantSeq)
			}
			verifyOrdinaryRelocationTestValues(t, db)
			ctx := context.Background()
			if _, err := db.LeafGenerationGC(ctx, LeafGenerationGCOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(base.Source); err != nil {
				t.Fatalf("source for recoverable old root disappeared: %v", err)
			}
			if cut == durabilitycut.AfterMetaSync {
				advanceLeafGenerationPackDurableRootHorizon(t, db, "ordinary relocation recovered after meta sync")
				if _, err := db.LeafGenerationGC(ctx, LeafGenerationGCOptions{}); err != nil {
					t.Fatal(err)
				}
				if err := waitForPathRemoval(base.Source, 5*time.Second); err != nil {
					t.Fatal(err)
				}
				verifyOrdinaryRelocationTestValues(t, db)
			}
		})
	}
}
