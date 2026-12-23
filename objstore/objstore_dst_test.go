package objstore_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"

	"treedb.dev/objstore"
)

var errObjStoreDST503 = errors.New("dst: simulated HTTP 503 Service Unavailable")

type faultingMemoryBackend struct {
	inner      *objstore.MemoryBackend
	failBefore float64
	failAfter  float64

	mu      sync.Mutex
	enabled bool

	conflicts412 atomic.Int64
	injected503  atomic.Int64

	// Optional barrier hook triggered once per manifest GetWithETag so DST can
	// deterministically align multiple GC collectors on the same ETag.
	onManifestGet func(key string)
}

func newFaultingMemoryBackend(failBefore, failAfter float64) *faultingMemoryBackend {
	return &faultingMemoryBackend{
		inner:      objstore.NewMemoryBackend(),
		failBefore: failBefore,
		failAfter:  failAfter,
		enabled:    true,
	}
}

func (f *faultingMemoryBackend) setEnabled(v bool) {
	f.mu.Lock()
	f.enabled = v
	f.mu.Unlock()
}

func (f *faultingMemoryBackend) shouldFail(ctx context.Context, prob float64) bool {
	if prob <= 0 {
		return false
	}
	f.mu.Lock()
	on := f.enabled
	f.mu.Unlock()
	if !on {
		return false
	}
	w := dst.FromContext(ctx)
	if w == nil {
		w = dst.Current()
	}
	if w == nil {
		return false
	}
	return w.Rand().Float64() < prob
}

func (f *faultingMemoryBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if f.shouldFail(ctx, f.failBefore) {
		f.injected503.Add(1)
		return errObjStoreDST503
	}
	if err := f.inner.Put(ctx, key, data, contentType); err != nil {
		return err
	}
	if f.shouldFail(ctx, f.failAfter) {
		f.injected503.Add(1)
		return errObjStoreDST503
	}
	return nil
}

func (f *faultingMemoryBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if f.shouldFail(ctx, f.failBefore) {
		f.injected503.Add(1)
		return nil, errObjStoreDST503
	}
	return f.inner.Get(ctx, key)
}

func (f *faultingMemoryBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if f.shouldFail(ctx, f.failBefore) {
		f.injected503.Add(1)
		return nil, "", errObjStoreDST503
	}
	data, etag, err := f.inner.GetWithETag(ctx, key)
	if err == nil && f.onManifestGet != nil {
		f.onManifestGet(key)
	}
	return data, etag, err
}

func (f *faultingMemoryBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if f.shouldFail(ctx, f.failBefore) {
		f.injected503.Add(1)
		return nil, errObjStoreDST503
	}
	return f.inner.GetRange(ctx, key, offset, length)
}

func (f *faultingMemoryBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	if f.shouldFail(ctx, f.failBefore) {
		f.injected503.Add(1)
		return objstore.ObjectMeta{}, errObjStoreDST503
	}
	return f.inner.Stat(ctx, key)
}

func (f *faultingMemoryBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if f.shouldFail(ctx, f.failBefore) {
		f.injected503.Add(1)
		return "", errObjStoreDST503
	}
	etag, err := f.inner.PutIfAbsent(ctx, key, data, contentType)
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			f.conflicts412.Add(1)
		}
		return "", err
	}
	if f.shouldFail(ctx, f.failAfter) {
		f.injected503.Add(1)
		return "", errObjStoreDST503
	}
	return etag, nil
}

func (f *faultingMemoryBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	if f.shouldFail(ctx, f.failBefore) {
		f.injected503.Add(1)
		return "", errObjStoreDST503
	}
	etag, err := f.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			f.conflicts412.Add(1)
		}
		return "", err
	}
	if f.shouldFail(ctx, f.failAfter) {
		f.injected503.Add(1)
		return "", errObjStoreDST503
	}
	return etag, nil
}

func (f *faultingMemoryBackend) List(ctx context.Context, prefix, cursor string, limit int) (objstore.ListPage, error) {
	if f.shouldFail(ctx, f.failBefore) {
		f.injected503.Add(1)
		return objstore.ListPage{}, errObjStoreDST503
	}
	return f.inner.List(ctx, prefix, cursor, limit)
}

func (f *faultingMemoryBackend) Delete(ctx context.Context, key string) error {
	if f.shouldFail(ctx, f.failBefore) {
		f.injected503.Add(1)
		return errObjStoreDST503
	}
	if err := f.inner.Delete(ctx, key); err != nil {
		return err
	}
	if f.shouldFail(ctx, f.failAfter) {
		f.injected503.Add(1)
		return errObjStoreDST503
	}
	return nil
}

func TestObjStore_DST_ConcurrentGCAndManifestFencing(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 500,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		gcSucceeded := h.Sometimes("gc_succeeded")
		gcCASConflict412 := h.Sometimes("gc_cas_conflict_412")
		const prefix = "dst-tenant/p1"
		const walKey = prefix + "/wal/e00000000000000000001/i00000000000000000001-00000000000000000001.wal"

		store := newFaultingMemoryBackend(0.08, 0.04)

		h.Host("gc", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)
			baseTime := w.Now().UTC().Add(-2 * time.Hour)
			store.inner.SetNow(func() time.Time { return baseTime })

			// Seed an active WAL object (MUST NEVER be touched by GC).
			walPayload := []byte("wal-segment-must-survive-gc")
			if err := store.inner.Put(ctx, walKey, walPayload, "application/octet-stream"); err != nil {
				h.Failf("seed wal: %v", err)
				return
			}

			// Seed live + orphan objects using valid TreeDB content-addressed GC keys
			// (objects/<sha[:2]>/<sha>/<filename>) and prefix-relative manifest refs.
			liveBytes := []byte("live-data")
			liveSum := sha256.Sum256(liveBytes)
			liveSHA := hex.EncodeToString(liveSum[:])
			liveRel := "value_vlog/value-l0-000001.log"
			liveObjRel := fmt.Sprintf("objects/%s/%s/value-l0-000001.log", liveSHA[:2], liveSHA)
			liveObjKey := prefix + "/" + liveObjRel

			orphanBytes := []byte("orphan-data")
			orphanSum := sha256.Sum256(orphanBytes)
			orphanSHA := hex.EncodeToString(orphanSum[:])
			orphanObjRel := fmt.Sprintf("objects/%s/%s/value-l0-000002.log", orphanSHA[:2], orphanSHA)
			orphanObjKey := prefix + "/" + orphanObjRel

			if err := store.inner.Put(ctx, liveObjKey, liveBytes, "application/octet-stream"); err != nil {
				h.Failf("seed live obj: %v", err)
				return
			}
			if err := store.inner.Put(ctx, orphanObjKey, orphanBytes, "application/octet-stream"); err != nil {
				h.Failf("seed orphan obj: %v", err)
				return
			}

			snapID := "snap-0001"
			metaBytes := []byte("meta-tar-zst-stub")
			metaHash := sha256.Sum256(metaBytes)
			metaRel := "snapshots/" + snapID + "/meta.tar.zst"
			metaKey := prefix + "/" + metaRel
			if err := store.inner.Put(ctx, metaKey, metaBytes, "application/zstd"); err != nil {
				h.Failf("seed meta: %v", err)
				return
			}
			m := objstore.SnapshotManifest{
				SchemaVersion: objstore.SnapshotManifestSchemaVersion,
				SnapshotID:    snapID,
				CreatedAtUTC:  baseTime.Format(time.RFC3339Nano),
				MetaFile:      metaRel,
				MetaSHA256:    hex.EncodeToString(metaHash[:]),
				MetaBytes:     int64(len(metaBytes)),
				BlockSize:     objstore.DefaultBlockSize,
				RemoteSegments: []objstore.RemoteObjectRef{
					{
						Path:      liveRel,
						ObjectKey: liveObjRel,
						Bytes:     int64(len(liveBytes)),
						SHA256:    liveSHA,
					},
				},
			}
			mRaw, err := json.Marshal(m)
			if err != nil {
				h.Failf("marshal manifest: %v", err)
				return
			}
			manifestKey := prefix + "/manifest.json"
			versionedKey := prefix + "/snapshots/" + snapID + "/manifest.json"
			if err := store.inner.Put(ctx, versionedKey, mRaw, "application/json"); err != nil {
				h.Failf("seed versioned manifest: %v", err)
				return
			}
			if err := store.inner.Put(ctx, manifestKey, mRaw, "application/json"); err != nil {
				h.Failf("seed live manifest: %v", err)
				return
			}

			// Advance store clock so orphan object is older than MinObjectAge.
			nowTime := baseTime.Add(2 * time.Hour)
			store.inner.SetNow(func() time.Time { return nowTime })

			// Track monotonic GCGeneration across concurrent fenced GC runs.
			var maxGCGen atomic.Uint64

			// Run 3 concurrent GC sweeps against the faulting conditional backend.
			done := dst.MakeChan[struct{}](w, 3)
			for i := 0; i < 3; i++ {
				w.Go(func() {
					defer done.Send(struct{}{})
					for pass := 0; pass < 3; pass++ {
						_, gcErr := objstore.GarbageCollectRemote(ctx, store, prefix, objstore.GCOptions{
							KeepRecentSnapshots: 1,
							MinRetentionAge:     30 * time.Minute,
							MinObjectAge:        30 * time.Minute,
							LeaseTTL:            5 * time.Minute,
							World:               w,
						})
						if gcErr == nil {
							gcSucceeded()
						} else if !errors.Is(gcErr, errObjStoreDST503) &&
							!errors.Is(gcErr, objstore.ErrPreconditionFailed) &&
							!strings.Contains(gcErr.Error(), "lease") &&
							!strings.Contains(gcErr.Error(), "precondition") {
							h.Failf("unexpected GarbageCollectRemote error: %v", gcErr)
							return
						}
						// Observe monotonic GCGeneration whenever manifest is readable.
						if raw, gerr := store.inner.Get(ctx, manifestKey); gerr == nil {
							var cur objstore.SnapshotManifest
							if json.Unmarshal(raw, &cur) == nil {
								for {
									prev := maxGCGen.Load()
									if cur.GCGeneration < prev {
										h.Failf("intermediate GCGeneration regressed: %d < %d", cur.GCGeneration, prev)
										return
									}
									if cur.GCGeneration == prev || maxGCGen.CompareAndSwap(prev, cur.GCGeneration) {
										break
									}
								}
							}
						}
						w.Sleep(time.Millisecond)
					}
				})
			}

			for i := 0; i < 3; i++ {
				done.Recv()
			}

			// Heal faults and run a deterministically aligned 2-collector GC race on
			// the same manifest ETag (after any stranded lease expires) to guarantee
			// HTTP 412 CAS conflict fencing is exercised on every seed.
			store.setEnabled(false)
			rawPreRace, _, err := store.inner.GetWithETag(ctx, manifestKey)
			if err != nil {
				h.Failf("pre-race GetWithETag(manifest): %v", err)
				return
			}
			var preRaceManifest objstore.SnapshotManifest
			if err := json.Unmarshal(rawPreRace, &preRaceManifest); err != nil {
				h.Failf("unmarshal pre-race manifest: %v", err)
				return
			}
			preRaceGen := preRaceManifest.GCGeneration

			raceTime := w.Now().UTC().Add(6 * time.Minute)
			raceStart412 := store.conflicts412.Load()
			var (
				gcGetCount atomic.Int32
				gcBarrier  = dst.MakeChan[struct{}](w, 0)
				raceErrs   [2]error
			)
			store.onManifestGet = func(key string) {
				if key != manifestKey {
					return
				}
				n := gcGetCount.Add(1)
				if n == 2 {
					gcBarrier.Close()
				} else if n == 1 {
					_, _ = gcBarrier.Recv()
				}
			}
			raceDone := dst.MakeChan[struct{}](w, 2)
			for i := 0; i < 2; i++ {
				idx := i
				w.Go(func() {
					defer raceDone.Send(struct{}{})
					_, raceErrs[idx] = objstore.GarbageCollectRemote(ctx, store, prefix, objstore.GCOptions{
						KeepRecentSnapshots: 1,
						MinRetentionAge:     30 * time.Minute,
						MinObjectAge:        30 * time.Minute,
						LeaseTTL:            5 * time.Minute,
						Now:                 func() time.Time { return raceTime },
						World:               w,
					})
				})
			}
			raceDone.Recv()
			raceDone.Recv()
			store.onManifestGet = nil

			var nilCount, precondCount int
			for i, rerr := range raceErrs {
				switch {
				case rerr == nil:
					nilCount++
				case errors.Is(rerr, objstore.ErrPreconditionFailed):
					precondCount++
				default:
					h.Failf("aligned GC collector %d returned unexpected error: %v", i, rerr)
					return
				}
			}
			if nilCount != 1 || precondCount != 1 {
				h.Failf("aligned GC race expected 1 nil and 1 ErrPreconditionFailed, got nil=%d precond=%d errs=%v", nilCount, precondCount, raceErrs)
				return
			}
			if store.conflicts412.Load() <= raceStart412 {
				h.Failf("expected HTTP 412 CAS conflict between aligned concurrent GC collectors")
				return
			}
			rawPostRace, _, err := store.inner.GetWithETag(ctx, manifestKey)
			if err != nil {
				h.Failf("post-race GetWithETag(manifest): %v", err)
				return
			}
			var postRaceManifest objstore.SnapshotManifest
			if err := json.Unmarshal(rawPostRace, &postRaceManifest); err != nil {
				h.Failf("unmarshal post-race manifest: %v", err)
				return
			}
			if postRaceManifest.GCGeneration != preRaceGen+1 {
				h.Failf("post-race GCGeneration=%d, want preRaceGen+1=%d", postRaceManifest.GCGeneration, preRaceGen+1)
				return
			}
			if postRaceManifest.GCLeaseID != "" || postRaceManifest.GCLeaseExpiresAtUTC != "" {
				h.Failf("post-race GC lease not cleared: id=%q exp=%q", postRaceManifest.GCLeaseID, postRaceManifest.GCLeaseExpiresAtUTC)
				return
			}
			gcCASConflict412()
			gotWAL, err := store.inner.Get(ctx, walKey)
			if err != nil || string(gotWAL) != string(walPayload) {
				h.Failf("WAL object corrupted or deleted by GC: err=%v got=%q", err, string(gotWAL))
				return
			}
			// 2. Live referenced object survived every GC pass untouched.
			gotLive, err := store.inner.Get(ctx, liveObjKey)
			if err != nil || string(gotLive) != "live-data" {
				h.Failf("live manifest object corrupted or deleted by GC: err=%v got=%q", err, string(gotLive))
				return
			}
			// 3. Final fault-free GC after lease window advances cleanly clears any
			// stranded lease and collects the orphan object.
			if raw, _, gerr := store.inner.GetWithETag(ctx, manifestKey); gerr == nil {
				var cur objstore.SnapshotManifest
				if json.Unmarshal(raw, &cur) == nil && cur.GCGeneration < maxGCGen.Load() {
					h.Failf("GCGeneration regressed: %d < %d", cur.GCGeneration, maxGCGen.Load())
					return
				}
			}
			// Read beforeGen immediately before the fault-free final GC pass.
			rawBefore, _, err := store.inner.GetWithETag(ctx, manifestKey)
			if err != nil {
				h.Failf("pre-final GetWithETag(manifest): %v", err)
				return
			}
			var beforeManifest objstore.SnapshotManifest
			if err := json.Unmarshal(rawBefore, &beforeManifest); err != nil {
				h.Failf("unmarshal pre-final manifest: %v", err)
				return
			}
			beforeGen := beforeManifest.GCGeneration
			if beforeGen < maxGCGen.Load() {
				h.Failf("GCGeneration regressed before final GC: %d < %d", beforeGen, maxGCGen.Load())
				return
			}

			// Advance past any stranded GC lease TTL and run one clean GC pass.
			afterLease := w.Now().UTC().Add(10 * time.Minute)
			stats, finalErr := objstore.GarbageCollectRemote(ctx, store.inner, prefix, objstore.GCOptions{
				KeepRecentSnapshots: 1,
				MinRetentionAge:     30 * time.Minute,
				MinObjectAge:        30 * time.Minute,
				LeaseTTL:            5 * time.Minute,
				Now:                 func() time.Time { return afterLease },
				World:               w,
			})
			if finalErr != nil {
				h.Failf("final fault-free GarbageCollectRemote failed: %v", finalErr)
				return
			}
			_ = stats
			// Orphan object MUST be deleted by GC.
			if _, err := store.inner.Get(ctx, orphanObjKey); !errors.Is(err, objstore.ErrNotFound) {
				h.Failf("expected orphan object %q to be deleted (ErrNotFound), got err=%v", orphanObjKey, err)
				return
			}
			// Live object, metadata object, and WAL object MUST still exist.
			if _, err := store.inner.Get(ctx, walKey); err != nil {
				h.Failf("WAL object missing after final GC: %v", err)
				return
			}
			if _, err := store.inner.Get(ctx, liveObjKey); err != nil {
				h.Failf("live object missing after final GC: %v", err)
				return
			}
			if _, err := store.inner.Get(ctx, metaKey); err != nil {
				h.Failf("manifest metadata object missing after final GC: %v", err)
				return
			}
			// Reread manifest: GCGeneration must equal beforeGen + 1 and lease fields must be cleared.
			rawAfter, _, err := store.inner.GetWithETag(ctx, manifestKey)
			if err != nil {
				h.Failf("final GetWithETag(manifest): %v", err)
				return
			}
			var afterManifest objstore.SnapshotManifest
			if err := json.Unmarshal(rawAfter, &afterManifest); err != nil {
				h.Failf("unmarshal final manifest: %v", err)
				return
			}
			if afterManifest.GCGeneration != beforeGen+1 {
				h.Failf("expected final GCGeneration=%d (beforeGen+1), got %d", beforeGen+1, afterManifest.GCGeneration)
				return
			}
			if afterManifest.GCLeaseID != "" || afterManifest.GCLeaseExpiresAtUTC != "" {
				h.Failf("GC lease not cleared after final GC: id=%q exp=%q", afterManifest.GCLeaseID, afterManifest.GCLeaseExpiresAtUTC)
				return
			}
		})
	})
}

func TestObjStore_DST_MemoryBackendCASContention(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 500,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		casContentionObserved := h.Sometimes("cas_contention_observed")
		store := objstore.NewMemoryBackend()
		const key = "cas/counter"

		h.Host("cas", func(w *dst.World) {
			ctx := dst.WithWorld(context.Background(), w)

			// 1. Exactly one PutIfAbsent winner across 4 concurrent racers.
			var winners atomic.Int64
			done := dst.MakeChan[struct{}](w, 4)
			for i := 0; i < 4; i++ {
				id := i
				w.Go(func() {
					defer done.Send(struct{}{})
					_, err := store.PutIfAbsent(ctx, key, []byte(fmt.Sprintf("winner-%d", id)), "text/plain")
					if err == nil {
						winners.Add(1)
					} else if !errors.Is(err, objstore.ErrPreconditionFailed) {
						h.Failf("unexpected PutIfAbsent error: %v", err)
					}
				})
			}
			for i := 0; i < 4; i++ {
				done.Recv()
			}
			if winners.Load() != 1 {
				h.Failf("expected exactly 1 PutIfAbsent winner, got %d", winners.Load())
				return
			}

			// 2. Concurrent PutIfMatch increments with a deterministic barrier on the
			// first round so all workers read the same ETag before attempting writes,
			// proving real CAS contention (ErrPreconditionFailed) and zero lost updates.
			const goroutines = 3
			const perG = 5
			var (
				totalUpdates atomic.Int64
				casConflicts atomic.Int64
				barrierRead  atomic.Int32
				barrierOpen  = dst.MakeChan[struct{}](w, 0)
			)
			done2 := dst.MakeChan[struct{}](w, goroutines)
			for i := 0; i < goroutines; i++ {
				w.Go(func() {
					defer done2.Send(struct{}{})
					for u := 0; u < perG; u++ {
						for firstAttempt := true; ; firstAttempt = false {
							raw, etag, err := store.GetWithETag(ctx, key)
							if err != nil {
								h.Failf("GetWithETag: %v", err)
								return
							}
							if u == 0 && firstAttempt {
								if barrierRead.Add(1) == goroutines {
									barrierOpen.Close()
								} else {
									_, _ = barrierOpen.Recv()
								}
							} else {
								w.Gosched()
							}
							var cur int
							_, _ = fmt.Sscanf(string(raw), "%d", &cur)
							next := fmt.Sprintf("%d", cur+1)
							if _, perr := store.PutIfMatch(ctx, key, []byte(next), "text/plain", etag); perr == nil {
								totalUpdates.Add(1)
								break
							} else if errors.Is(perr, objstore.ErrPreconditionFailed) {
								casConflicts.Add(1)
							} else {
								h.Failf("unexpected PutIfMatch error: %v", perr)
								return
							}
						}
					}
				})
			}
			for i := 0; i < goroutines; i++ {
				done2.Recv()
			}
			if casConflicts.Load() == 0 {
				h.Failf("expected real PutIfMatch CAS contention (ErrPreconditionFailed > 0)")
				return
			}
			casContentionObserved()

			raw, _, err := store.GetWithETag(ctx, key)
			if err != nil {
				h.Failf("final GetWithETag: %v", err)
				return
			}
			var finalVal int
			_, _ = fmt.Sscanf(string(raw), "%d", &finalVal)
			if int64(finalVal) != totalUpdates.Load() || finalVal != goroutines*perG {
				h.Failf("lost update detected: finalVal=%d totalUpdates=%d want=%d", finalVal, totalUpdates.Load(), goroutines*perG)
			}
		})
	})
}
