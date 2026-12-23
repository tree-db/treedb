package collections_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/internal/memtable"
)

func TestTransactionCommitProjectedGenerationRollover(t *testing.T) {
	opts := treedb.OptionsForBenchmark(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.COWMemtableLimits.MaxGenerationBytes = 8 << 20
	opts.IndexOuterLeavesInValueLog = true
	opts.IndexInternalBaseDelta = false
	opts.BackgroundIndexVacuumInterval = -1

	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = owner.Close() }()

	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatal(err)
	}
	manager := collections.NewCollectionManager(backend)
	if !manager.UsesNativeCommandWALApply() {
		t.Fatal("fixture did not select native command WAL owner")
	}

	if _, err := manager.CreateCollection(&collections.CollectionMeta{Name: "accounts"}); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.CreateCollection(&collections.CollectionMeta{Name: "transfers"}); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// Seed accounts.
	const numAccounts = 32
	seedTx, err := manager.BeginTransaction()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < numAccounts; i++ {
		id := []byte(fmt.Sprintf("%d", i))
		doc := []byte(fmt.Sprintf(`{"id":%d,"balance":1000000}`, i))
		if _, err := seedTx.Insert("accounts", id, doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := seedTx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// Execute enough multi-collection explicit transactions with large-ish
	// transfer payloads to exceed the 8 MiB active generation cap and trigger
	// projected generation refusal -> rollover -> retry cleanly.
	payload := strings.Repeat("x", 2048)
	const (
		numBatches = 48
		batchRows  = 64
	)
	for b := 0; b < numBatches; b++ {
		tx, err := manager.BeginTransaction()
		if err != nil {
			t.Fatalf("batch %d begin: %v", b, err)
		}
		acctID := []byte(fmt.Sprintf("%d", b%numAccounts))
		acctDoc := []byte(fmt.Sprintf(`{"id":%d,"balance":%d}`, b%numAccounts, 1000000+b))
		if _, err := tx.Replace("accounts", acctID, acctDoc); err != nil {
			t.Fatalf("batch %d replace account: %v", b, err)
		}
		for r := 0; r < batchRows; r++ {
			id := b*batchRows + r
			tid := []byte(fmt.Sprintf("%d", id))
			tdoc := []byte(fmt.Sprintf(`{"id":%d,"pad":"%s"}`, id, payload))
			if _, err := tx.Insert("transfers", tid, tdoc); err != nil {
				t.Fatalf("batch %d row %d insert transfer: %v", b, r, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("batch %d commit failed (want projected rollover+retry, got error; isCOWCap=%v): %v", b, isErrCOWCapacity(err), err)
		}
	}

	stats := owner.Stats()
	if stats["treedb.cache.cow.rollovers_total"] == "" || stats["treedb.cache.cow.rollovers_total"] == "0" {
		t.Fatalf("expected at least one COW generation rollover during multi-collection commits, got rollovers_total=%q", stats["treedb.cache.cow.rollovers_total"])
	}

	// Verify last committed transfer is readable.
	readTx, err := manager.BeginTransaction()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = readTx.Abort() }()
	lastID := []byte(fmt.Sprintf("%d", numBatches*batchRows-1))
	got, err := readTx.Get("transfers", lastID)
	if err != nil {
		t.Fatalf("get last transfer: %v", err)
	}
	if len(got) == 0 {
		t.Fatal("last transfer document is empty")
	}
}

func isErrCOWCapacity(err error) bool {
	return err != nil && strings.Contains(err.Error(), memtable.ErrCOWCapacity.Error())
}
