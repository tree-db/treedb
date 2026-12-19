package db_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"treedb.dev/collections"
	"treedb.dev/engine/db"
)

func TestCollectionDeleteDrainsNoWALPredecessor(t *testing.T) {
	for _, route := range []string{"batch", "single"} {
		t.Run(route, func(t *testing.T) {
			d, err := db.Open(db.Options{Dir: t.TempDir(), ChunkSize: 1 << 20})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := d.Close(); err != nil {
					t.Error(err)
				}
			}()
			manager := collections.NewCollectionManager(d)
			defer func() {
				if err := manager.Close(); err != nil {
					t.Error(err)
				}
			}()
			meta := &collections.CollectionMeta{
				Name: "chunks",
				TextIndexes: []collections.TextIndexDefinition{{
					Name:           "lexical",
					Version:        collections.TextIndexVersionV2,
					StorePositions: true,
					StoragePolicy:  collections.RootStoragePager,
					Fields:         []collections.TextIndexField{{Field: "body"}},
				}},
			}
			if _, err := manager.CreateCollection(meta); err != nil {
				t.Fatal(err)
			}
			col, err := manager.OpenCollection(meta.Name)
			if err != nil {
				t.Fatal(err)
			}
			id := []byte("target")
			if _, err = col.Insert(id, []byte(`{"body":"old term"}`)); err != nil {
				t.Fatal(err)
			}
			if err = manager.FlushAll(); err != nil {
				t.Fatal(err)
			}

			// Park a system publication after it releases root serialization but
			// before it installs the visible commit. A delete must drain it first.
			parked, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			restore := d.SetOrderedRootStaleBuildHooksForTest(db.OrderedRootStaleBuildHooksForTest{
				AfterFinalizeRootSerializationRelease: sync.OnceFunc(func() { close(parked); <-resume }),
			})
			defer restore()
			defer release()
			predecessor := make(chan error, 1)
			key := []byte("sys/independent")
			go func() { predecessor <- d.ApplySystemOps([]db.SystemKVOp{{Key: key, Value: []byte("retained")}}, false) }()
			select {
			case <-parked:
			case err := <-predecessor:
				t.Fatalf("unexpected early publish: %v", err)
			case <-time.After(5 * time.Second):
				release()
				<-predecessor
				t.Fatal("predecessor never parked")
			}
			deleted := make(chan error, 1)
			go func() {
				n := 0
				var err error
				if route == "single" {
					var ok bool
					ok, err = col.DeleteDocument(id)
					if ok {
						n = 1
					}
				} else {
					n, err = col.DeleteBatch([][]byte{id})
				}
				if err == nil && n != 1 {
					err = fmt.Errorf("deleted %d, want 1", n)
				}
				deleted <- err
			}()
			// Require actual overlap, even when the scheduler is slow.
			deadline := time.Now().Add(5 * time.Second)
			for !d.OrderedRootCommitBusyForTest() {
				select {
				case err := <-deleted:
					release()
					<-predecessor
					t.Fatalf("delete returned before predecessor installed: %v", err)
				default:
				}
				if time.Now().After(deadline) {
					release()
					<-predecessor
					<-deleted
					t.Fatal("delete did not reach the commit gate")
				}
				time.Sleep(time.Millisecond)
			}
			release()
			pubErr, deleteErr := <-predecessor, <-deleted
			if pubErr != nil || deleteErr != nil {
				t.Fatalf("predecessor=%v delete=%v", pubErr, deleteErr)
			}
			if got, err := d.GetSystem(key); err != nil || string(got) != "retained" {
				t.Fatalf("system value=%q err=%v", got, err)
			}
			if got, err := col.Get(id); err != nil || got != nil {
				t.Fatalf("deleted value=%q err=%v", got, err)
			}
		})
	}
}
