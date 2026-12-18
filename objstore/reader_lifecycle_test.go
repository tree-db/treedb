package objstore_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/objstore"
)

type gatedRangeBackend struct {
	objstore.Backend
	payload []byte
	err     error
	started chan struct{}
	release chan struct{}
	calls   atomic.Int64
}

func (b *gatedRangeBackend) GetRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	if b.calls.Add(1) == 1 {
		close(b.started)
	}
	<-b.release
	if b.err != nil {
		return nil, b.err
	}
	return b.payload[offset : offset+length], nil
}

// signalWaitContext observes Done without making assumptions about scheduling.
type signalWaitContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *signalWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func newGatedReader(t *testing.T, ctx context.Context, prefetch int) (*objstore.CachedRangeReaderAt, *gatedRangeBackend, func()) {
	t.Helper()
	payload := append(bytes.Repeat([]byte{23, 31}, 2048), bytes.Repeat([]byte{17, 19}, 2048)...)
	backend := &gatedRangeBackend{payload: payload, started: make(chan struct{}), release: make(chan struct{})}
	unblock := sync.OnceFunc(func() { close(backend.release) })
	t.Cleanup(unblock)
	rd, err := objstore.NewCachedRangeReaderAt(backend, "segment", testSHA256(payload), int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize: 4096, RAMCache: objstore.NewSharedRangeBlockCache(8192), PrefetchBlocks: prefetch, Context: ctx,
	})
	if err != nil {
		t.Fatal(err)
	}
	return rd, backend, unblock
}

func waitReaderEvent(t *testing.T, event <-chan struct{}) {
	t.Helper()
	select {
	case <-event:
	case <-time.After(5 * time.Second):
		t.Fatal("reader event did not happen")
	}
}

func awaitReaderError(t *testing.T, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("reader operation did not finish")
		return nil
	}
}

func TestCachedRangeReaderAt_ReadAheadSharesOverlappingBlocks(t *testing.T) {
	ctx := &signalWaitContext{Context: context.Background(), waiting: make(chan struct{})}
	rd, backend, unblock := newGatedReader(t, ctx, 1)
	first, second := make(chan error, 1), make(chan error, 1)
	go func() {
		var dst [32]byte
		_, err := rd.ReadAt(dst[:], 0)
		if err == nil && !bytes.Equal(dst[:], backend.payload[:32]) {
			err = errors.New("incorrect first block")
		}
		first <- err
	}()
	waitReaderEvent(t, backend.started)
	go func() {
		var dst [32]byte
		_, err := rd.ReadAt(dst[:], 4097)
		if err == nil && !bytes.Equal(dst[:], backend.payload[4097:4129]) {
			err = errors.New("incorrect overlapping block")
		}
		second <- err
	}()
	waitReaderEvent(t, ctx.waiting)
	unblock()
	for _, result := range []<-chan error{first, second} {
		if err := awaitReaderError(t, result); err != nil {
			t.Fatal(err)
		}
	}
	if got := rd.Stats(); backend.calls.Load() != 1 || got.RangeCalls != 1 || got.OriginBytesRead != 8192 {
		t.Fatalf("expected one shared two-block fetch, got %+v", got)
	}
}

func TestCachedRangeReaderAt_CancelledWaiterReturnsBeforeLeader(t *testing.T) {
	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &signalWaitContext{Context: base, waiting: make(chan struct{})}
	rd, backend, unblock := newGatedReader(t, ctx, 0)
	leader, waiter := make(chan error, 1), make(chan error, 1)
	read := func(result chan<- error) {
		var p [64]byte
		_, err := rd.ReadAt(p[:], 0)
		result <- err
	}
	go read(leader)
	waitReaderEvent(t, backend.started)
	go read(waiter)
	waitReaderEvent(t, ctx.waiting)
	cancel()
	if err := awaitReaderError(t, waiter); !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter error = %v, want cancellation", err)
	}
	if calls := backend.calls.Load(); calls != 1 {
		t.Fatalf("origin reads = %d, want 1", calls)
	}
	unblock()
	if err := awaitReaderError(t, leader); err != nil {
		t.Fatal(err)
	}
}

func TestCachedRangeReaderAt_CloseRejectsAndDrains(t *testing.T) {
	rd, backend, unblock := newGatedReader(t, nil, 0)
	read, closing := make(chan error, 1), make(chan error, 1)
	go func() {
		var p [64]byte
		_, err := rd.ReadAt(p[:], 0)
		read <- err
	}()
	waitReaderEvent(t, backend.started)
	go func() { closing <- rd.Close() }()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := rd.ReadAt(nil, 0); errors.Is(err, os.ErrClosed) {
			break
		}
		select {
		case <-timeout.C:
			t.Fatal("Close did not reject new reads")
		case <-tick.C:
		}
	}
	if err := rd.ReadRanges(nil, nil, nil, nil); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("ReadRanges error = %v, want closed", err)
	}
	if err := rd.PrefetchRange(nil, 0, 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("PrefetchRange error = %v, want closed", err)
	}
	select {
	case err := <-closing:
		t.Fatalf("Close returned before the accepted read finished: %v", err)
	default:
	}
	unblock()
	for _, result := range []<-chan error{read, closing} {
		if err := awaitReaderError(t, result); err != nil {
			t.Fatal(err)
		}
	}
	if err := rd.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCachedRangeReaderAt_DiskHitDoesNotFetchReadAhead(t *testing.T) {
	const blockSize = 4096
	payload := bytes.Repeat([]byte{11}, 2*blockSize)
	sha := testSHA256(payload)
	disk, err := objstore.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	key := objstore.BlockKey{SegmentSHA256: sha, BlockSize: blockSize, BlockIdx: 0}
	if err := disk.Put(key, payload[:blockSize]); err != nil {
		t.Fatal(err)
	}
	backend := &gatedRangeBackend{payload: payload, started: make(chan struct{}), release: make(chan struct{})}
	close(backend.release)
	rd, err := objstore.NewCachedRangeReaderAt(backend, "segment", sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize: blockSize, DiskCache: disk, PrefetchBlocks: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	var dst [32]byte
	if n, err := rd.ReadAt(dst[:], 0); err != nil || n != len(dst) || !bytes.Equal(dst[:], payload[:len(dst)]) {
		t.Fatalf("disk read = (%d, %v), data %v", n, err, dst)
	}
	if got := rd.Stats(); got.DiskHits != 1 || got.RangeCalls != 0 {
		t.Fatalf("expected a disk hit without origin read-ahead, got %+v", got)
	}
}

func TestCachedRangeReaderAt_ReadAheadPreservesDiskHitDuringOriginFailure(t *testing.T) {
	const blockSize = 4096
	payload := append(bytes.Repeat([]byte{11}, blockSize), bytes.Repeat([]byte{13}, blockSize)...)
	sha := testSHA256(payload)
	disk, err := objstore.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	key := objstore.BlockKey{SegmentSHA256: sha, BlockSize: blockSize, BlockIdx: 1}
	if err := disk.Put(key, payload[blockSize:]); err != nil {
		t.Fatal(err)
	}
	originErr := errors.New("origin unavailable")
	backend := &gatedRangeBackend{err: originErr, started: make(chan struct{}), release: make(chan struct{})}
	rd, err := objstore.NewCachedRangeReaderAt(backend, "segment", sha, int64(len(payload)), objstore.RangeReaderOptions{
		BlockSize: blockSize, DiskCache: disk, PrefetchBlocks: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	unblock := sync.OnceFunc(func() { close(backend.release) })
	defer unblock()

	originRead, diskRead := make(chan error, 1), make(chan error, 1)
	go func() {
		var dst [32]byte
		_, err := rd.ReadAt(dst[:], 0)
		originRead <- err
	}()
	waitReaderEvent(t, backend.started)
	go func() {
		var dst [32]byte
		n, err := rd.ReadAt(dst[:], blockSize)
		if err == nil && (n != len(dst) || !bytes.Equal(dst[:], payload[blockSize:blockSize+len(dst)])) {
			err = errors.New("incorrect disk block")
		}
		diskRead <- err
	}()
	if err := awaitReaderError(t, diskRead); err != nil {
		t.Fatal(err)
	}
	unblock()
	if err := awaitReaderError(t, originRead); !errors.Is(err, originErr) {
		t.Fatalf("origin read error = %v, want %v", err, originErr)
	}
	if got := rd.Stats(); got.DiskHits == 0 || got.RangeCalls != 1 || got.OriginBytesRead != 0 {
		t.Fatalf("expected a disk hit and one failed origin call, got %+v", got)
	}
}
