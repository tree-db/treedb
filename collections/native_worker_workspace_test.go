package collections

import (
	"fmt"
	"runtime"
	"testing"
	"unsafe"

	"treedb.dev/internal/memtable"
)

// A warm ordinary root and a typed prefix can share a cut. Hold enough of
// its actual maintenance partition to leave only the advertised construction
// inventory plus two worker batches. Counting those batches again leaves no
// space for the first metadata growth of a lazy leaf writer.
func TestNativeTypedBuildSharesWorkerPeak(t *testing.T) {
	const workers = 2
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(workers))
	db, backend, mgr, typed := openNativeTypedGroup(t, t.TempDir(), true)
	defer db.Close()
	defer mgr.Close()
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "warm"}); err != nil {
		t.Fatal(err)
	}
	col, err := mgr.OpenCollection("warm")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = col.Insert([]byte("seed"), []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if err = db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	const rows = 640
	const wantEntries = 512
	ids, docs := make([][]byte, rows), make([][]byte, rows)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("key-%04d", i))
		docs[i] = []byte("{}")
	}
	if _, err = col.InsertBatch(ids, docs); err != nil {
		t.Fatal(err)
	}
	if _, _, err = typed.InsertTypedBatchWithStats(nativeTypedGroupBatch("pending")); err != nil {
		t.Fatal(err)
	}
	capture, err := backend.CaptureNativeSemanticState()
	if err != nil {
		t.Fatal(err)
	}
	defer capture.Close()
	e := capture.State().(*nativeEngineVersion)
	basis := capture.Snapshot()
	inventory, err := nativeTypedConstructionCapacity(e, basis)
	if err != nil {
		t.Fatal(err)
	}
	charge, ok := nativeWorkerDeltasCharge(workers, wantEntries)
	if !ok || inventory.workspace < charge {
		t.Fatalf("workspace=%d scratch=%d", inventory.workspace, charge)
	}
	lease, err := backend.AcquireStableResourceCaptureLease()
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	group, err := backend.BeginRootPublicationBuildGroupFromSnapshot(basis)
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	if err = backend.JoinNativeSemanticCleanupForTest(); err != nil {
		t.Fatal(err)
	}
	budget := parallel7067MaintenanceBudget(t, e.maintenance)
	header := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	writer, err := budget.AcquireExternal(0)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	free := parallel7067MaintenanceFreeBytes(budget)

	need := memtable.COWAllocationCharge(inventory.total+charge) + 2*header
	if free <= need {
		t.Fatalf("free=%d need=%d", free, need)
	}
	filler, err := budget.AcquireExternal(free - need)
	if err != nil {
		t.Fatal(err)
	}
	defer filler.Close()
	build, err := prepareNativeEngineBuildAt(e, basis, lease, group)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		e.build = nil
		done, err := build.finish()
		if err != nil {
			t.Error(err)
		}
		done.Complete()
	}()
	if build.workerDeltaEntries != wantEntries || len(build.workerDeltas) != workers {
		t.Fatalf("entries=%d workers=%d extra charge=%d", build.workerDeltaEntries, len(build.workerDeltas), build.workerDeltasCharge)
	}
	if err := writer.Resize(8 << 10); err != nil {
		t.Fatalf("reserved writer space unavailable: %v", err)
	}
	if build.workerDeltasCharge != 0 {
		t.Fatalf("worker scratch charged twice: %d", build.workerDeltasCharge)
	}
}
