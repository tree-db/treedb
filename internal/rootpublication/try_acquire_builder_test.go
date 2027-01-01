package rootpublication

import (
	"context"
	"testing"
	"time"
)

func TestTryAcquireBuilder_WaitsDuringPrepareWithoutBlocking(t *testing.T) {
	preparing := make(chan struct{})
	releasePrepare := make(chan struct{})
	pub := &testPreparingPublisher{
		prepare: func(context.Context, *PreparedRootCandidate) error {
			close(preparing)
			<-releasePrepare
			return nil
		},
		publish: func(_ context.Context, c *PreparedRootCandidate) PublishResult {
			return PublishResult{Outcome: PublishSucceeded, DurableCommitSeq: c.Frontier().CommitSeq()}
		},
	}
	c, err := New(Options{Publisher: pub, FixedPublishDelay: 100 * time.Millisecond})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() {
		select {
		case <-releasePrepare:
		default:
			close(releasePrepare)
		}
		_ = c.Stop(context.Background())
	}()

	cand, err := NewPreparedRootCandidate(CandidateSpec{
		Frontier: NewFrontier(1, 10, 1, 1, 1),
	})
	if err != nil {
		t.Fatalf("NewPreparedRootCandidate: %v", err)
	}
	if err := c.Enqueue(context.Background(), cand); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- c.WaitThrough(context.Background(), 1)
	}()

	select {
	case <-preparing:
	case <-time.After(2 * time.Second):
		t.Fatal("publisher Prepare did not start")
	}

	tok, waitCh, err := c.TryAcquireBuilder()
	if err != nil {
		t.Fatalf("TryAcquireBuilder during Prepare: %v", err)
	}
	if tok != nil || waitCh == nil {
		if tok != nil {
			tok.Release()
		}
		t.Fatalf("expected (nil, waitCh, nil) during Prepare, got tok=%v waitCh=%v", tok, waitCh)
	}

	close(releasePrepare)
	select {
	case <-waitCh:
	case <-time.After(2 * time.Second):
		t.Fatal("waitCh did not close after Prepare returned")
	}
	if err := <-waitDone; err != nil {
		t.Fatalf("WaitThrough: %v", err)
	}

	tok, waitCh, err = c.TryAcquireBuilder()
	if err != nil || tok == nil || waitCh != nil {
		t.Fatalf("expected acquired token after Prepare, got tok=%v waitCh=%v err=%v", tok, waitCh, err)
	}
	tok.Release()
}
