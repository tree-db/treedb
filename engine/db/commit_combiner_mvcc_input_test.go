package db

import (
	"errors"
	"testing"
	"time"

	"treedb.dev/internal/mvccadmission"
	"treedb.dev/internal/mvcckey"
)

// Under flat combining, an admitted waiter blocks synchronously until the
// active leader finishes or drains its request. Even when stopCommitCombiner()
// runs concurrently, the caller cannot return (or mutate its key/value slices)
// before the leader finishes observing the request and delivering its result.
func TestCommitCombinerQueuedStopOwnsQualifiedInput(t *testing.T) {
	for _, mismatch := range []bool{false, true} {
		t.Run(map[bool]string{false: "qualified", true: "mismatched"}[mismatch], func(t *testing.T) {
			var a mvccadmission.Authority
			c := a.Issue()
			original, _ := mvcckey.Encode([]byte("key"), 10)
			inputKey := original
			if mismatch {
				inputKey, _ = mvcckey.Encode([]byte("other"), 10)
			}
			db := &DB{}
			db.combineMu.Lock()
			db.combineActive = true
			db.combineLeaderActive = true
			db.combineQueueCap = 4
			db.combineMu.Unlock()

			done := make(chan error, 1)
			go func() {
				_, err := db.writeViaCommitCombinerWithMVCCInput(original, []byte("value"), false, false, c.Input(inputKey, 10, 0))
				// Immediately poison caller's key slice upon return to verify
				// zero use-after-return under -race.
				for i := range original {
					original[i] = 0
				}
				done <- err
			}()

			// Wait until caller has enqueued behind the active leader.
			var scratch [commitCombineMaxBatch]*commitCombineReq
			var batch []*commitCombineReq
			deadline := time.Now().Add(2 * time.Second)
			for {
				db.combineMu.Lock()
				if db.combineQueueLenLocked() == 1 {
					batch = db.collectCombinedBatchLocked(scratch[:0])
					db.combineMu.Unlock()
					break
				}
				db.combineMu.Unlock()
				if time.Now().After(deadline) {
					t.Fatal("request not queued")
				}
				time.Sleep(time.Millisecond)
			}

			// Start stopCommitCombiner while the leader still owns the collected
			// batch. Neither the caller nor stopCommitCombiner may return early.
			stopDone := make(chan struct{})
			go func() {
				db.stopCommitCombiner()
				close(stopDone)
			}()
			deadline = time.Now().Add(2 * time.Second)
			for {
				db.combineMu.Lock()
				closing := db.combineClosing
				db.combineMu.Unlock()
				if closing {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("stopCommitCombiner did not mark closing")
				}
				time.Sleep(time.Millisecond)
			}

			select {
			case err := <-done:
				t.Fatalf("caller returned prematurely before leader completed batch: %v", err)
			default:
			}

			// Leader observes the borrowed key & MVCC input before delivering result.
			req := batch[0]
			cut := a.Begin()
			cut.Observe(req.key, req.input)
			cut.Commit()
			qualified := req.input.BindOwnedKey(req.key, req.key).Present()
			if qualified == mismatch {
				t.Fatalf("queued qualification=%v mismatch=%v", qualified, mismatch)
			}

			// Leader finishes the batch, then releases leadership on closing.
			db.finishCombined(batch, errCommitCombinerClosed)
			db.runCommitCombinerLeaderDrain()

			select {
			case err := <-done:
				if !errors.Is(err, errCommitCombinerClosed) {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("caller did not finish after leader delivery")
			}
			select {
			case <-stopDone:
			case <-time.After(2 * time.Second):
				t.Fatal("stopCommitCombiner did not return after leader drained")
			}
		})
	}
}
