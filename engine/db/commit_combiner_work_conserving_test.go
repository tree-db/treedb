package db

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func combinedTestReq(key, value string, del, sync bool) *commitCombineReq {
	return &commitCombineReq{key: []byte(key), value: []byte(value), del: del, sync: sync, result: make(chan error, 1)}
}

func combinedTestResult(t *testing.T, req *commitCombineReq) error {
	t.Helper()
	select {
	case err := <-req.result:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("combiner result did not arrive")
		return nil
	}
}

// No clock threshold: collection returns synchronously at empty or at the exact
// cap. The queue contains the actual request pointers, including their inputs.
func TestCommitCombinerCollectAlreadyQueued(t *testing.T) {
	for _, queued := range []int{0, 1, 63, 64, 129} {
		t.Run(fmt.Sprint(queued), func(t *testing.T) {
			d := &DB{}
			first := combinedTestReq("first", "first", false, false)
			want := []*commitCombineReq{first}
			d.combineMu.Lock()
			for i := 0; i < queued; i++ {
				req := combinedTestReq(fmt.Sprint(i), "value", i%2 == 0, i%3 == 0)
				d.enqueueCombinedLocked(req)
				want = append(want, req)
			}
			var scratch [commitCombineMaxBatch]*commitCombineReq
			scratch[0] = first
			batch := d.collectCombinedBatchLocked(scratch[:1])
			leftovers := d.combineQueueLenLocked()
			n := min(len(want), commitCombineMaxBatch)
			if len(batch) != n || leftovers != len(want)-n {
				d.combineMu.Unlock()
				t.Fatalf("batch=%d leftovers=%d; want %d/%d", len(batch), leftovers, n, len(want)-n)
			}
			for i, req := range batch {
				if req != want[i] {
					d.combineMu.Unlock()
					t.Fatalf("FIFO[%d]=%p want %p", i, req, want[i])
				}
			}
			for i := n; i < len(want); i++ {
				idx := d.combineQueueHead + (i - n)
				if req := d.combineQueue[idx]; req != want[i] {
					d.combineMu.Unlock()
					t.Fatalf("leftover[%d]=%p want %p", i, req, want[i])
				}
			}
			d.combineMu.Unlock()
		})
	}
}

// Invoke the same stop-observed collection/apply/finish/drain sequence as the
// active leader, verifying collected requests apply durably while uncollected
// queued requests receive errCommitCombinerClosed without being installed.
func TestCommitCombinerCollectedStopAppliesAndReleases(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	d.stopCommitCombiner()
	if err := d.SetSync([]byte("delete"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	var scratch [commitCombineMaxBatch]*commitCombineReq
	collected := []*commitCombineReq{
		combinedTestReq("put", "retained", false, false),
		combinedTestReq("delete", "", true, false),
		combinedTestReq("sync", "durable", false, true),
	}
	copy(scratch[:], collected)
	batch := scratch[:len(collected)]

	// Stage pending uncollected requests and closing flag before leader completes.
	pending := []*commitCombineReq{combinedTestReq("queued1", "no", false, false), combinedTestReq("queued2", "no", false, true)}
	d.combineMu.Lock()
	d.combineLeaderActive = true
	d.combineClosing = true
	for _, req := range pending {
		d.enqueueCombinedLocked(req)
	}
	d.combineMu.Unlock()

	err = d.applyCombinedBatch(batch)
	d.finishCombined(batch, err)
	d.runCommitCombinerLeaderDrain()

	for _, req := range collected {
		if err := combinedTestResult(t, req); err != nil {
			t.Fatal(err)
		}
	}
	for _, req := range pending {
		if err := combinedTestResult(t, req); !errors.Is(err, errCommitCombinerClosed) {
			t.Fatalf("queued result=%v", err)
		}
		if got, err := d.Get(req.key); err != nil || got != nil {
			t.Fatalf("queued request installed: value=%q error=%v", got, err)
		}
	}
	for i, req := range scratch {
		if req != nil {
			t.Fatalf("completed scratch[%d] retains request", i)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for key, want := range map[string][]byte{"put": []byte("retained"), "delete": nil, "sync": []byte("durable")} {
		if got, err := reopened.Get([]byte(key)); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("reopen %q=%q error=%v want %q", key, got, err, want)
		}
	}
}

// Buffered backlog is deterministic. Blocking only the final result delivery of
// each full batch exposes the applied cut without a production observer. No new
// request is needed to fill either batch, and no third-batch mutation may leak.
func TestCommitCombinerBacklogFIFOAndBound(t *testing.T) {
	d, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	d.stopCommitCombiner()

	requests := make([]*commitCombineReq, 130)
	d.combineMu.Lock()
	d.combineActive = true
	d.combineLeaderActive = true
	d.combineQueueCap = 256
	for i := range requests {
		requests[i] = combinedTestReq("ordered", fmt.Sprint(i), i == 63 || i == 128, i == 17)
		if i == 0 {
			requests[i].key = []byte("anchor")
		}
		d.enqueueCombinedLocked(requests[i])
	}
	d.combineMu.Unlock()

	gate1, gate2 := make(chan error), make(chan error)
	requests[63].result, requests[127].result = gate1, gate2
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.runCommitCombinerLeaderDrain()
	}()
	defer func() {
		go func() {
			for {
				select {
				case <-gate1:
				case <-gate2:
				case <-done:
					return
				}
			}
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("combiner leader did not join")
		}
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := combinedTestResult(t, requests[0]); err != nil {
		t.Fatal(err)
	}
	d.combineMu.Lock()
	rem1 := d.combineQueueLenLocked()
	d.combineMu.Unlock()
	if got, err := d.Get([]byte("ordered")); err != nil || got != nil || rem1 != 66 {
		t.Fatalf("first cut value=%q err=%v queued=%d; want deleted and 66 leftovers", got, err, rem1)
	}
	state := d.rootPublication.coordinator.Stats()
	if state.DurableCommitSeq == 0 || state.DurableCommitSeq != state.VisibleCommitSeq {
		t.Fatalf("mixed sync did not finish durable cut: %+v", state)
	}
	if err := combinedTestResult(t, requests[63]); err != nil {
		t.Fatal(err)
	}
	if err := combinedTestResult(t, requests[64]); err != nil {
		t.Fatal(err)
	}
	d.combineMu.Lock()
	rem2 := d.combineQueueLenLocked()
	d.combineMu.Unlock()
	if got, err := d.Get([]byte("ordered")); err != nil || string(got) != "127" || rem2 != 2 {
		t.Fatalf("second cut value=%q err=%v queued=%d; want 127 and 2 leftovers", got, err, rem2)
	}
	if err := combinedTestResult(t, requests[127]); err != nil {
		t.Fatal(err)
	}
	if err := combinedTestResult(t, requests[129]); err != nil {
		t.Fatal(err)
	}
	if got, err := d.Get([]byte("ordered")); err != nil || string(got) != "129" {
		t.Fatalf("final FIFO put-after-delete=%q error=%v", got, err)
	}
	for i, req := range requests {
		if i == 0 || i == 63 || i == 64 || i == 127 || i == 129 {
			continue
		}
		if err := combinedTestResult(t, req); err != nil {
			t.Fatalf("result[%d]=%v", i, err)
		}
	}
}

func TestCommitCombinerSyncFailureFansOutAndPoisons(t *testing.T) {
	d, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	d.stopCommitCombiner()
	requests := []*commitCombineReq{
		combinedTestReq("one", "1", false, false),
		combinedTestReq("two", "2", false, true),
		combinedTestReq("three", "3", false, false),
	}
	d.combineMu.Lock()
	d.combineActive = true
	d.combineLeaderActive = true
	d.combineQueueCap = 16
	for _, req := range requests {
		d.enqueueCombinedLocked(req)
	}
	d.combineMu.Unlock()

	// Existing physical meta-sync failpoint, after candidate installation.
	d.testFailSyncMeta.Store(true)
	defer d.testFailSyncMeta.Store(false)
	d.runCommitCombinerLeaderDrain()

	var firstErr error
	for i, req := range requests {
		err := combinedTestResult(t, req)
		if !errors.Is(err, errTestSyncMetaFailpoint) {
			t.Fatalf("result[%d]=%v lost physical failure", i, err)
		}
		if i == 0 {
			firstErr = err
		} else if err != firstErr {
			t.Fatalf("result[%d]=%v was not common error %v", i, err, firstErr)
		}
	}
	if !d.publicationPoisoned.Load() {
		t.Fatal("post-install sync failure did not poison publication")
	}
	if handled, err := d.writeViaCommitCombiner([]byte("later"), []byte("no"), false, false); !handled || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("later write handled=%v error=%v", handled, err)
	}
}

// Hold leader election active while all public callers enqueue, then run one
// leader drain pass so all 16 concurrent callers apply in a single commit cut.
// Each caller clears its buffers immediately after return to verify zero
// use-after-return under -race.
func TestCommitCombinerConcurrentQueuedCopies(t *testing.T) {
	d, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	d.stopCommitCombiner()
	d.combineMu.Lock()
	d.combineActive = true
	d.combineLeaderActive = true
	d.combineQueueCap = 32
	d.combineMu.Unlock()

	var drainOnce sync.Once
	drainLeader := func() {
		drainOnce.Do(func() {
			d.runCommitCombinerLeaderDrain()
		})
	}
	const count = 16
	keys, values := make([][]byte, count), make([][]byte, count)
	errorsCh := make(chan error, count)
	var callers sync.WaitGroup
	callers.Add(count)
	for i := 0; i < count; i++ {
		keys[i], values[i] = []byte(fmt.Sprintf("key-%02d", i)), []byte(fmt.Sprintf("value-%02d", i))
		go func(i int) {
			defer callers.Done()
			handled, err := d.writeViaCommitCombiner(keys[i], values[i], false, i == count/2)
			// Clobber caller buffers immediately upon return.
			clear(keys[i])
			clear(values[i])
			if !handled && err == nil {
				err = errors.New("queued public request unexpectedly fell back")
			}
			errorsCh <- err
		}(i)
	}
	callersDone := make(chan struct{})
	go func() { callers.Wait(); close(callersDone) }()
	defer func() {
		drainLeader()
		d.stopCommitCombiner()
		select {
		case <-callersDone:
		case <-time.After(5 * time.Second):
			t.Error("queued callers did not join")
		}
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}()

	// Wait until all 16 callers are queued behind the held leader.
	deadline := time.Now().Add(5 * time.Second)
	for {
		d.combineMu.Lock()
		queued := d.combineQueueLenLocked()
		d.combineMu.Unlock()
		if queued == count {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("public backlog captured=%d want %d", queued, count)
		}
		time.Sleep(time.Millisecond)
	}

	before := d.State().CommitSeq
	drainLeader()
	for i := 0; i < count; i++ {
		select {
		case err := <-errorsCh:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("public queued write did not finish")
		}
	}
	if after := d.State().CommitSeq; after != before+1 {
		t.Fatalf("one prequeued cohort published %d cuts, want 1", after-before)
	}
	for i := 0; i < count; i++ {
		key, want := []byte(fmt.Sprintf("key-%02d", i)), fmt.Sprintf("value-%02d", i)
		if got, err := d.Get(key); err != nil || string(got) != want {
			t.Fatalf("owned %q=%q error=%v want %q", key, got, err, want)
		}
	}
}
