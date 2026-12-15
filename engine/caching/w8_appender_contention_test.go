package caching

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

func TestW8AppendValuesSequentialDisjointLanes(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	const laneCount = 16
	db, err := Open(dir, backend, Options{
		AllowUnsafe:              true,
		DisableWAL:               true,
		RelaxedSync:              true,
		JournalLanes:             laneCount,
		ValueLogPointerThreshold: 1,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("cache Open: %v", err)
	}
	defer func() {
		_ = db.Close()
		_ = backend.Close()
	}()

	appender := &cachingValueLogAppender{db: db, lane: &db.lanes[0]}

	// 1. Single-caller behavior must still use all 16 lanes.
	t.Run("single_caller_full_width", func(t *testing.T) {
		values := make([][]byte, 64)
		for i := range values {
			values[i] = bytes.Repeat([]byte{byte(i + 1)}, 512+i)
		}
		ptrs, err := appender.AppendValues(values)
		if err != nil {
			t.Fatalf("AppendValues single caller: %v", err)
		}
		if len(ptrs) != len(values) {
			t.Fatalf("len(ptrs)=%d, want %d", len(ptrs), len(values))
		}
		lanes := make(map[uint32]struct{}, laneCount)
		for i, ptr := range ptrs {
			laneID, _ := valuelog.DecodeFileID(ptr.FileID)
			lanes[laneID] = struct{}{}
			got, err := db.ReadValueLogRecord(ptr)
			if err != nil {
				t.Fatalf("ReadValueLogRecord(%d): %v", i, err)
			}
			if !bytes.Equal(got, values[i]) {
				t.Fatalf("value %d mismatch", i)
			}
		}
		if len(lanes) != laneCount {
			t.Fatalf("single caller used %d lanes, want %d", len(lanes), laneCount)
		}
	})

	// 2. Four concurrent callers on 16 lanes must partition into disjoint 4-lane
	// blocks with zero lane overlap and preserve 100% exact ValuePtr ordering.
	t.Run("four_concurrent_callers_disjoint_blocks", func(t *testing.T) {
		const (
			callers          = 4
			valuesPerCaller  = 64
			wantLanesPerCall = laneCount / callers
		)

		// Deterministic two-wave orchestration with zero sleeps:
		// Wave 0 brings inflight up to 4 by launching callers 0..3 sequentially
		// and holding each caller's wave-0 lane calls on its own gate.
		// Then we switch activeGate to round1Gate and release wave-0 gates
		// one-by-one: each caller exits wave 0 (inflight 4->3) and immediately
		// enters wave 1 (inflight 3->4, observing active==4) and pauses on
		// round1Gate. Once all 4 callers are paused in wave 1 (16 lane calls),
		// we verify every lane has occupancy == 1 (zero overlap) and release.
		type gate struct {
			ch       chan struct{}
			closeOne sync.Once
			entered  atomic.Int32
			isRound1 bool
		}
		closeGate := func(g *gate) {
			g.closeOne.Do(func() { close(g.ch) })
		}
		var (
			wave0Gates [callers]*gate
			round1Gate = &gate{ch: make(chan struct{}), isRound1: true}
			activeGate atomic.Pointer[gate]
			laneInUse  [laneCount]atomic.Int32
			maxOnLane  [laneCount]atomic.Int32
		)
		for i := range wave0Gates {
			wave0Gates[i] = &gate{ch: make(chan struct{})}
		}
		unblockAllGates := func() {
			for i := range wave0Gates {
				closeGate(wave0Gates[i])
			}
			closeGate(round1Gate)
		}

		appender.testBeforeLaneAppend = func(l *lane, allowPrepWorkers bool) func() {
			g := activeGate.Load()
			if g == nil {
				return nil
			}
			if g.isRound1 {
				cur := laneInUse[l.id].Add(1)
				for {
					prev := maxOnLane[l.id].Load()
					if cur <= prev || maxOnLane[l.id].CompareAndSwap(prev, cur) {
						break
					}
				}
			}
			g.entered.Add(1)
			<-g.ch
			if g.isRound1 {
				return func() {
					laneInUse[l.id].Add(-1)
				}
			}
			return nil
		}
		defer func() { appender.testBeforeLaneAppend = nil }()

		type callerOut struct {
			round1Values [][]byte
			round1Ptrs   []page.ValuePtr
			round1Lanes  map[uint32]struct{}
			err          error
		}
		outs := make([]callerOut, callers)

		var wg sync.WaitGroup
		waitCount := func(g *gate, want int32, label string) {
			t.Helper()
			deadline := time.Now().Add(5 * time.Second)
			for g.entered.Load() < want {
				if time.Now().After(deadline) {
					unblockAllGates()
					wg.Wait()
					t.Fatalf("timed out waiting for %s: got %d, want %d", label, g.entered.Load(), want)
				}
				time.Sleep(100 * time.Microsecond)
			}
		}
		launchCaller := func(callerID int) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				// Wave 0 (warmup to reach inflight==4).
				w0 := make([][]byte, valuesPerCaller)
				for i := range w0 {
					w0[i] = bytes.Repeat([]byte{byte((callerID*31 + i + 1) % 251)}, 256)
				}
				if _, err := appender.AppendValues(w0); err != nil {
					outs[callerID].err = fmt.Errorf("wave0: %w", err)
					return
				}

				// Wave 1 (steady-state active==4).
				w1 := make([][]byte, valuesPerCaller)
				for i := range w1 {
					v := make([]byte, 512+(i%32))
					tag := byte((callerID*67 + i + 1) % 251)
					for j := range v {
						v[j] = tag ^ byte(j)
					}
					w1[i] = v
				}
				ptrs, err := appender.AppendValues(w1)
				if err != nil {
					outs[callerID].err = fmt.Errorf("wave1: %w", err)
					return
				}
				laneSet := make(map[uint32]struct{}, wantLanesPerCall)
				for _, ptr := range ptrs {
					laneID, _ := valuelog.DecodeFileID(ptr.FileID)
					laneSet[laneID] = struct{}{}
				}
				outs[callerID] = callerOut{
					round1Values: w1,
					round1Ptrs:   ptrs,
					round1Lanes:  laneSet,
				}
			}()
		}

		// Launch wave 0 callers sequentially: active=1 (16), active=2 (8),
		// active=3 (4), active=4 (4).
		wave0Expected := [callers]int32{16, 8, 4, 4}
		for c := 0; c < callers; c++ {
			activeGate.Store(wave0Gates[c])
			launchCaller(c)
			waitCount(wave0Gates[c], wave0Expected[c], fmt.Sprintf("wave0 caller %d", c))
		}

		// Transition to wave 1: release wave 0 callers one by one so inflight
		// never drops below 3 and every caller observes active == 4 in wave 1.
		activeGate.Store(round1Gate)
		for c := 0; c < callers; c++ {
			closeGate(wave0Gates[c])
			waitCount(round1Gate, int32((c+1)*wantLanesPerCall), fmt.Sprintf("wave1 caller %d", c))
		}

		// While all 4 callers are simultaneously inside wave 1, every lane
		// must have occupancy == 1 (zero overlap across all 16 lanes).
		for l := 0; l < laneCount; l++ {
			if cur := laneInUse[l].Load(); cur != 1 {
				closeGate(round1Gate)
				wg.Wait()
				t.Fatalf("lane %d concurrent occupancy in wave 1 = %d, want 1", l, cur)
			}
			if peak := maxOnLane[l].Load(); peak != 1 {
				closeGate(round1Gate)
				wg.Wait()
				t.Fatalf("lane %d peak concurrent occupancy in wave 1 = %d, want 1", l, peak)
			}
		}

		closeGate(round1Gate)
		wg.Wait()

		union := make(map[uint32]struct{}, laneCount)
		for c := 0; c < callers; c++ {
			out := outs[c]
			if out.err != nil {
				t.Fatalf("caller %d: %v", c, out.err)
			}
			if len(out.round1Lanes) != wantLanesPerCall {
				t.Fatalf("caller %d wave 1 used %d lanes (%v), want %d", c, len(out.round1Lanes), out.round1Lanes, wantLanesPerCall)
			}
			for laneID := range out.round1Lanes {
				if _, exists := union[laneID]; exists {
					t.Fatalf("caller %d wave 1 overlapped on lane %d (all=%v)", c, laneID, outs)
				}
				union[laneID] = struct{}{}
			}
			if len(out.round1Ptrs) != len(out.round1Values) {
				t.Fatalf("caller %d len(ptrs)=%d, want %d", c, len(out.round1Ptrs), len(out.round1Values))
			}
			for i, ptr := range out.round1Ptrs {
				got, err := db.ReadValueLogRecord(ptr)
				if err != nil {
					t.Fatalf("caller %d read %d: %v", c, i, err)
				}
				if !bytes.Equal(got, out.round1Values[i]) {
					t.Fatalf("caller %d value %d mismatch", c, i)
				}
			}
		}
		if len(union) != laneCount {
			t.Fatalf("wave 1 union covered %d lanes, want %d", len(union), laneCount)
		}
	})

	// 3. When concurrency >= laneCount (chunks == 1), skip spawning extra
	// goroutines and append directly to a single lane per caller.
	t.Run("chunks_one_direct_single_lane", func(t *testing.T) {
		const callers = laneCount
		appender.testBeforeLaneAppend = func(l *lane, allowPrepWorkers bool) func() {
			time.Sleep(3 * time.Millisecond)
			return nil
		}
		defer func() { appender.testBeforeLaneAppend = nil }()

		type callOut struct {
			lanes  map[uint32]struct{}
			values [][]byte
			ptrs   []page.ValuePtr
			err    error
		}
		const rounds = 4
		outs := make([][]callOut, callers)
		for c := range outs {
			outs[c] = make([]callOut, rounds)
		}
		var wg sync.WaitGroup
		for c := 0; c < callers; c++ {
			wg.Add(1)
			go func(callerID int) {
				defer wg.Done()
				for r := 0; r < rounds; r++ {
					vals := make([][]byte, 8)
					for i := range vals {
						vals[i] = bytes.Repeat([]byte{byte((callerID*17 + r*5 + i + 1) % 251)}, 256)
					}
					ptrs, err := appender.AppendValues(vals)
					ls := make(map[uint32]struct{}, 2)
					for _, ptr := range ptrs {
						laneID, _ := valuelog.DecodeFileID(ptr.FileID)
						ls[laneID] = struct{}{}
					}
					outs[callerID][r] = callOut{lanes: ls, values: vals, ptrs: ptrs, err: err}
				}
			}(c)
		}
		wg.Wait()

		singleLaneObserved := 0
		for c := 0; c < callers; c++ {
			for r := 0; r < rounds; r++ {
				o := outs[c][r]
				if o.err != nil {
					t.Fatalf("caller %d round %d AppendValues: %v", c, r, o.err)
				}
				if len(o.lanes) == 1 {
					singleLaneObserved++
				}
				for i, ptr := range o.ptrs {
					got, err := db.ReadValueLogRecord(ptr)
					if err != nil {
						t.Fatalf("caller %d round %d read %d: %v", c, r, i, err)
					}
					if !bytes.Equal(got, o.values[i]) {
						t.Fatalf("caller %d round %d value %d mismatch", c, r, i)
					}
				}
			}
		}
		if singleLaneObserved == 0 {
			t.Fatalf("expected chunks==1 single-lane appends under %d concurrent callers", callers)
		}
	})
}

func BenchmarkW8AppendValuesSequentialConcurrent4(b *testing.B) {
	dir := b.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		b.Fatalf("backend Open: %v", err)
	}
	const laneCount = 16
	db, err := Open(dir, backend, Options{
		AllowUnsafe:              true,
		DisableWAL:               true,
		RelaxedSync:              true,
		JournalLanes:             laneCount,
		ValueLogPointerThreshold: 1,
		ValueLogCompression:      uint8(vlogCompressionBlock),
		ValueLogBlockCodec:       uint8(valuelog.BlockCodecZSTD),
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
	})
	if err != nil {
		_ = backend.Close()
		b.Fatalf("cache Open: %v", err)
	}
	defer func() {
		_ = db.Close()
		_ = backend.Close()
	}()

	appender := &cachingValueLogAppender{db: db, lane: &db.lanes[0]}

	const (
		numWorkers = 4
		numValues  = 2048
		valueSize  = 1024
	)
	values := make([][]byte, numValues)
	for i := range values {
		buf := make([]byte, valueSize)
		prefix := fmt.Sprintf("w8-bench-record-%06d-", i)
		for off := 0; off < len(buf); {
			n := copy(buf[off:], prefix)
			off += n
		}
		values[i] = buf
	}

	b.ReportAllocs()
	b.SetBytes(int64(numValues * valueSize))
	b.ResetTimer()

	var next atomic.Int64
	var errOnce sync.Once
	var firstErr error
	var wg sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				idx := next.Add(1) - 1
				if idx >= int64(b.N) {
					return
				}
				if _, err := appender.AppendValues(values); err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
			}
		}()
	}
	wg.Wait()
	b.StopTimer()
	if firstErr != nil {
		b.Fatalf("AppendValues: %v", firstErr)
	}
}
