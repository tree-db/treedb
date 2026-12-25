package compression

import (
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tree-db/compress/zstd"
)

func TestTrainerWaitDrainsClosedWorker(t *testing.T) {
	trainer := NewTrainer(TrainConfig{
		TrainBytes:     1 << 20,
		MinRecords:     100,
		MaxRecordBytes: 1024,
	}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
	if trainer == nil {
		t.Fatal("NewTrainer returned nil")
	}
	for i := 0; i < 32; i++ {
		trainer.Collect([]byte("authoritative-resource-trainer-drain"))
	}
	trainer.Close()
	done := make(chan struct{})
	go func() {
		trainer.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Trainer.Wait did not observe worker shutdown")
	}
	if trainer.ShouldCollect() {
		t.Fatal("closed trainer still collects samples")
	}
}

func TestTrainerWaitIncludesSpawnedTrainingJobs(t *testing.T) {
	trainer := NewTrainer(TrainConfig{
		TrainBytes:     1 << 20,
		MinRecords:     100,
		MaxRecordBytes: 1024,
	}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
	if trainer == nil {
		t.Fatal("NewTrainer returned nil")
	}

	// Model a job already spawned by appendSample. The queue worker owns Add,
	// so closing and draining sampleCh guarantees there can be no later Add when
	// run reaches its Wait.
	jobRelease := make(chan struct{})
	trainer.trainWG.Add(1)
	go func() {
		defer trainer.trainWG.Done()
		<-jobRelease
	}()
	trainer.Close()

	waitDone := make(chan struct{})
	go func() {
		trainer.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
		t.Fatal("Trainer.Wait returned while a spawned training job was active")
	case <-time.After(20 * time.Millisecond):
	}
	close(jobRelease)
	select {
	case <-waitDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Trainer.Wait did not observe spawned training job completion")
	}
}

func countTrainerRunGoroutines() int {
	buf := make([]byte, 64<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Count(string(buf[:n]), "(*Trainer).run(")
		}
		buf = make([]byte, len(buf)*2)
	}
}

func TestTrainerLazyStartIdleCloseWithoutGoroutine(t *testing.T) {
	before := countTrainerRunGoroutines()
	trainers := make([]*Trainer, 32)
	for i := range trainers {
		tr := NewTrainer(TrainConfig{
			TrainBytes:     1 << 20,
			MinRecords:     100,
			MaxRecordBytes: 1024,
		}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
		if tr == nil {
			t.Fatal("NewTrainer returned nil")
		}
		if tr.workerStarted.Load() {
			t.Fatalf("trainer %d started worker eagerly on NewTrainer", i)
		}
		trainers[i] = tr
	}
	if after := countTrainerRunGoroutines(); after != before {
		t.Fatalf("idle NewTrainer spawned (*Trainer).run goroutines: before=%d after=%d", before, after)
	}
	for i, tr := range trainers {
		tr.Close()
		done := make(chan struct{})
		go func(tr *Trainer) {
			tr.Wait()
			close(done)
		}(tr)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatalf("idle trainer %d Wait did not return immediately after Close", i)
		}
		if tr.workerStarted.Load() {
			t.Fatalf("idle trainer %d marked workerStarted after Close", i)
		}
		// Late Collect after Close must remain a no-op and never start a worker.
		tr.Collect([]byte("late-sample-after-close"))
		if tr.workerStarted.Load() {
			t.Fatalf("closed trainer %d started worker on late Collect", i)
		}
	}
}

func TestTrainerLazyStartOnFirstSampleAndConcurrentClose(t *testing.T) {
	tr := NewTrainer(TrainConfig{
		TrainBytes:     1 << 20,
		MinRecords:     100,
		MaxRecordBytes: 1024,
	}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
	if tr == nil {
		t.Fatal("NewTrainer returned nil")
	}
	if tr.workerStarted.Load() {
		t.Fatal("worker started before first sample")
	}
	tr.Collect([]byte("first-sample-starts-worker"))
	if !tr.workerStarted.Load() {
		t.Fatal("worker did not start after first enqueued sample")
	}
	tr.Close()
	done := make(chan struct{})
	go func() {
		tr.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Trainer.Wait did not return after lazy start + Close")
	}

	// Stress concurrent first Collects racing with Close and Wait under -race.
	payload := []byte("concurrent-lazy-start-close-payload")
	for iter := 0; iter < 128; iter++ {
		tr := NewTrainer(TrainConfig{
			TrainBytes:     1 << 20,
			MinRecords:     100,
			MaxRecordBytes: 1024,
		}, Config{Kind: KindZSTD, Level: zstd.SpeedFastest}, false, false)
		if tr == nil {
			t.Fatal("NewTrainer returned nil")
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for j := 0; j < 4; j++ {
					tr.Collect(payload)
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if iter%3 == 0 {
				runtime.Gosched()
			}
			tr.Close()
		}()
		waitDone := make(chan struct{})
		go func() {
			<-start
			tr.Wait()
			close(waitDone)
		}()
		close(start)
		wg.Wait()
		select {
		case <-waitDone:
		case <-time.After(5 * time.Second):
			t.Fatalf("iter %d: Trainer.Wait timed out after concurrent Collect/Close", iter)
		}
	}
}
