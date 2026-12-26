//go:build !wasm

package kv

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/stableio"
)

const kvDSTDir = "kv-ext-recovery"
const kvDSTIdentity = "dst-owner/shard-1"

type kvDSTExpectedGen struct {
	gen      uint64
	digest   string
	metadata []byte
	root     backenddb.RetainedPhysicalRootV1
}

// publishDSTCheckpoint mirrors publishCut's durable filesystem protocol on
// w.FS() so DST can inject power loss, torn writes, unordered directory ops,
// and I/O errors without depending on unmigrated engine/db internals.
func publishDSTCheckpoint(
	o *ExternalRecovery,
	gen uint64,
	prevGen uint64,
	prevDigest string,
	metadata []byte,
	root backenddb.RetainedPhysicalRootV1,
) (ExternalRecoveryCheckpoint, error) {
	stage, err := externalMkdirTempW(o.world, filepath.Join(o.dir, "checkpoints"), ".staging-")
	if err != nil {
		return ExternalRecoveryCheckpoint{}, err
	}
	defer externalRemoveAllW(o.world, stage)

	image := filepath.Join(stage, "db")
	if err := externalEnsureDirW(o.world, 0o700, image); err != nil {
		return ExternalRecoveryCheckpoint{}, err
	}
	rootBytes, err := json.Marshal(root)
	if err != nil {
		return ExternalRecoveryCheckpoint{}, err
	}
	if err := externalAtomicFileW(o.world, filepath.Join(image, "root.json"), rootBytes); err != nil {
		return ExternalRecoveryCheckpoint{}, err
	}
	sum := sha256.Sum256(rootBytes)
	cert := ExternalRecoveryCheckpoint{
		Version:            2,
		Identity:           o.config.Identity,
		Generation:         gen,
		Root:               root.State,
		Metadata:           append([]byte(nil), metadata...),
		PreviousGeneration: prevGen,
		PreviousDigest:     prevDigest,
		DataDirectory:      "working",
		Files: []externalCheckpointFile{{
			Path:   "root.json",
			Bytes:  int64(len(rootBytes)),
			SHA256: hex.EncodeToString(sum[:]),
		}},
	}
	cert.Digest, err = externalDigest(cert)
	if err != nil {
		return ExternalRecoveryCheckpoint{}, err
	}
	raw, err := json.Marshal(cert)
	if err != nil {
		return ExternalRecoveryCheckpoint{}, err
	}
	if err := externalAtomicFileW(o.world, filepath.Join(stage, "certificate.json"), raw); err != nil {
		return ExternalRecoveryCheckpoint{}, err
	}
	final := filepath.Join(o.dir, "checkpoints", fmt.Sprintf("%020d", gen))
	if err := externalRemoveAllW(o.world, final); err != nil {
		return ExternalRecoveryCheckpoint{}, err
	}
	if err := externalRenameW(o.world, stage, final); err != nil {
		return ExternalRecoveryCheckpoint{}, err
	}
	if err := externalSyncDirW(o.world, filepath.Dir(final)); err != nil {
		return ExternalRecoveryCheckpoint{}, err
	}
	pointer, err := json.Marshal(struct {
		Generation uint64
		Digest     string
	}{gen, cert.Digest})
	if err != nil {
		return ExternalRecoveryCheckpoint{}, err
	}
	if err := externalAtomicFileW(o.world, filepath.Join(o.dir, "CURRENT"), pointer); err != nil {
		return ExternalRecoveryCheckpoint{}, err
	}
	o.checkpoint = cert
	if err := o.cleanupImages(); err != nil {
		return cert, err
	}
	return cert, nil
}

func makeDSTOwner(w *dst.World, dir string) *ExternalRecovery {
	return &ExternalRecovery{
		dir: dir,
		config: ExternalRecoveryConfig{
			Identity:           kvDSTIdentity,
			MaxCheckpointBytes: 1 << 20,
			MaxCheckpointFiles: 64,
			World:              w,
		},
		dataDirectory: "working",
		world:         w,
	}
}

func makeDSTRoot(gen uint64) backenddb.RetainedPhysicalRootV1 {
	return backenddb.RetainedPhysicalRootV1{
		State: backenddb.StateToken{
			CommitSeq: gen * 10,
		},
		ResourceBytes: 128 + gen,
		ResourceFiles: 2,
	}
}

func TestExternalRecovery_DST_CrashAndPowerLossDurability(t *testing.T) {
	opts := dsttest.Options{
		Seeds:  500,
		Faults: fault.Enable("disk.dirs-unordered", "disk.torn", "disk.errors.*"),
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		genesisRecovered := h.Sometimes("genesis recovered")
		checkpointRecovered := h.Sometimes("checkpoint recovered and verified")
		var (
			mu          sync.Mutex
			expected    = make(map[uint64]kvDSTExpectedGen)
			durableGen  uint64
			nextGen     uint64 = 1
			prevDigest  string
			prevGen     uint64
			bootCount   int
			powerCycled bool
		)

		var host *dsttest.Host
		host = h.Host("kv", func(w *dst.World) {
			mu.Lock()
			bootCount++
			isRecovery := bootCount > 1
			ackGen := durableGen
			mu.Unlock()

			o := makeDSTOwner(w, kvDSTDir)
			if !isRecovery {
				if err := externalEnsureDirW(w, 0o700, filepath.Join(kvDSTDir, "checkpoints")); err != nil {
					h.Mark("init io error")
					return
				}
				if err := externalEnsureDirW(w, 0o700, filepath.Join(kvDSTDir, "working")); err != nil {
					h.Mark("init io error")
					return
				}
				if err := externalSyncDirW(w, kvDSTDir); err != nil {
					h.Mark("init io error")
					return
				}
			} else {
				// Recovery phase: verify CURRENT + certificate + root.json + metadata byte-for-byte.
				cert, ok, err := o.readCurrent()
				if err != nil {
					// Transient disk.errors.read EIO during recovery is not a durability loss.
					if !errors.Is(err, ErrExternalRecovery) && errors.Is(err, syscall.EIO) && h.FaultOn("disk.errors.read") {
						h.Mark("recovery transient read error")
						return
					}
					h.Failf("recovery readCurrent failed (durableGen=%d): %v", ackGen, err)
					return
				}
				if !ok {
					if ackGen > 0 {
						h.Failf("lost durable checkpoint gen=%d after power loss", ackGen)
						return
					}
					// Matches OpenExternalRecovery line 183: ensure checkpoints dir exists before validateUncertifiedGenesis.
					if err := externalEnsureDirW(w, 0o700, filepath.Join(kvDSTDir, "checkpoints")); err != nil {
						h.Mark("recovery mkdir checkpoints error")
						return
					}
					if err := o.validateUncertifiedGenesis(); err != nil {
						// Transient disk.errors.read (certificate.json) or disk.errors.meta
						// (ReadDir on checkpoints) EIO during recovery is not a durability loss.
						if !errors.Is(err, ErrExternalRecovery) && errors.Is(err, syscall.EIO) &&
							(h.FaultOn("disk.errors.read") || h.FaultOn("disk.errors.meta")) {
							h.Mark("recovery transient read error")
							return
						}
						// Under torn writes / unordered dir ops before gen-1 CURRENT is synced,
						// validateUncertifiedGenesis must fail closed with ErrExternalRecovery
						// rather than silently resetting past an invalid state.
						if !errors.Is(err, ErrExternalRecovery) {
							h.Failf("unexpected non-ErrExternalRecovery from validateUncertifiedGenesis: %v", err)
						}
						h.Mark("genesis refused fail-closed")
						return
					}
					genesisRecovered()
				} else {
					if cert.Generation < ackGen {
						h.Failf("recovered stale gen=%d < durable ack gen=%d", cert.Generation, ackGen)
						return
					}
					if err := o.verifyImage(cert); err != nil {
						if !errors.Is(err, ErrExternalRecovery) && errors.Is(err, syscall.EIO) && h.FaultOn("disk.errors.read") {
							h.Mark("recovery transient read error")
							return
						}
						h.Failf("verifyImage failed for gen=%d: %v", cert.Generation, err)
						return
					}
					root, err := o.readRetainedRoot(cert)
					if err != nil {
						if !errors.Is(err, ErrExternalRecovery) && errors.Is(err, syscall.EIO) && h.FaultOn("disk.errors.read") {
							h.Mark("recovery transient read error")
							return
						}
						h.Failf("readRetainedRoot failed for gen=%d: %v", cert.Generation, err)
						return
					}
					mu.Lock()
					exp, exists := expected[cert.Generation]
					mu.Unlock()
					if !exists {
						h.Failf("recovered unknown generation %d", cert.Generation)
						return
					}
					if exp.digest != "" && cert.Digest != exp.digest {
						h.Failf("gen=%d digest mismatch: got %s want %s", cert.Generation, cert.Digest, exp.digest)
						return
					}
					if recomputed, err := externalDigest(cert); err != nil || recomputed != cert.Digest {
						h.Failf("gen=%d recomputed digest mismatch: got %s err %v", cert.Generation, cert.Digest, err)
						return
					}
					if !bytes.Equal(cert.Metadata, exp.metadata) {
						h.Failf("gen=%d metadata mismatch: got %x want %x", cert.Generation, cert.Metadata, exp.metadata)
						return
					}
					if root != exp.root {
						h.Failf("gen=%d root mismatch: got %+v want %+v", cert.Generation, root, exp.root)
						return
					}
					if cert.PreviousGeneration != 0 {
						prior, err := o.readCertificate(cert.PreviousGeneration, cert.PreviousDigest)
						if err != nil {
							if !errors.Is(err, ErrExternalRecovery) && errors.Is(err, syscall.EIO) && h.FaultOn("disk.errors.read") {
								h.Mark("recovery transient read error")
								return
							}
							h.Failf("previous cert gen=%d unreadable after recovery of gen=%d: %v", cert.PreviousGeneration, cert.Generation, err)
							return
						}
						if err := o.verifyImage(prior); err != nil {
							if !errors.Is(err, ErrExternalRecovery) && errors.Is(err, syscall.EIO) && h.FaultOn("disk.errors.read") {
								h.Mark("recovery transient read error")
								return
							}
							h.Failf("previous image gen=%d verification failed: %v", prior.Generation, err)
							return
						}
					}
					o.checkpoint = cert
					checkpointRecovered()
					return
				}
			}

			// Publish 3 sequential checkpoints on initial boot, then power off and recover.
			for i := 0; i < 3; i++ {
				mu.Lock()
				gen := nextGen
				nextGen++
				pg := prevGen
				pd := prevDigest
				mu.Unlock()

				meta := []byte(fmt.Sprintf("seed=%d-gen=%d-payload=%08x", h.Seed(), gen, w.Rand().Uint32()))
				root := makeDSTRoot(gen)
				// Record intent before publication so a crash after CURRENT rename
				// (but before the caller observes return) is verified on reboot.
				mu.Lock()
				expected[gen] = kvDSTExpectedGen{gen: gen, digest: "", metadata: meta, root: root}
				mu.Unlock()
				cert, err := publishDSTCheckpoint(o, gen, pg, pd, meta, root)
				if err != nil {
					if cert.Generation == gen {
						// cleanupImages failed after CURRENT was atomically installed.
						mu.Lock()
						expected[gen] = kvDSTExpectedGen{gen: gen, digest: cert.Digest, metadata: meta, root: root}
						durableGen = gen
						prevGen = gen
						prevDigest = cert.Digest
						mu.Unlock()
						h.Mark("publish cleanup error after CURRENT")
					} else {
						h.Mark("publish io error")
					}
					break
				}
				mu.Lock()
				expected[gen] = kvDSTExpectedGen{gen: gen, digest: cert.Digest, metadata: meta, root: root}
				durableGen = gen
				prevGen = gen
				prevDigest = cert.Digest
				mu.Unlock()
			}
		})

		h.Go(func(w *dst.World) {
			w.Sleep(25 * 1e6) // 25ms simulated time
			host.PowerOff()
			w.Sleep(10 * 1e6)
			host.PowerOn()
			mu.Lock()
			powerCycled = true
			mu.Unlock()
		})

		h.Final("power-cycle-ran", func(w *dst.World) error {
			mu.Lock()
			defer mu.Unlock()
			if !powerCycled {
				return errors.New("expected power cycle to complete")
			}
			return nil
		})
	})
}

func TestExternalRecovery_DST_SilentCorruptionDetection(t *testing.T) {
	opts := dsttest.Options{
		Seeds: 500,
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		silentCorruptionDetected := h.Sometimes("silent corruption detected")
		h.Host("kv", func(w *dst.World) {
			o := makeDSTOwner(w, kvDSTDir)
			if err := externalEnsureDirW(w, 0o700, filepath.Join(kvDSTDir, "checkpoints")); err != nil {
				h.Failf("mkdir checkpoints: %v", err)
				return
			}
			if err := externalEnsureDirW(w, 0o700, filepath.Join(kvDSTDir, "working")); err != nil {
				h.Failf("mkdir working: %v", err)
				return
			}

			meta1 := []byte("gen1-meta-durable")
			root1 := makeDSTRoot(1)
			c1, err := publishDSTCheckpoint(o, 1, 0, "", meta1, root1)
			if err != nil {
				h.Failf("publish gen1: %v", err)
				return
			}
			meta2 := []byte("gen2-meta-durable")
			root2 := makeDSTRoot(2)
			c2, err := publishDSTCheckpoint(o, 2, c1.Generation, c1.Digest, meta2, root2)
			if err != nil {
				h.Failf("publish gen2: %v", err)
				return
			}

			// Pick one of the 3 durable artifacts and silently corrupt 1 byte.
			var target string
			switch w.Rand().IntN(3) {
			case 0:
				target = filepath.Join(kvDSTDir, "CURRENT")
			case 1:
				target = filepath.Join(kvDSTDir, "checkpoints", fmt.Sprintf("%020d", c2.Generation), "certificate.json")
			case 2:
				target = filepath.Join(kvDSTDir, "checkpoints", fmt.Sprintf("%020d", c2.Generation), "db", "root.json")
			}

			data, err := readExternalBoundedW(w, target, 1<<20)
			if err != nil || len(data) == 0 {
				h.Failf("read %s: %v (len=%d)", target, err, len(data))
				return
			}
			idx := w.Rand().IntN(len(data))
			data[idx] ^= 0x5A
			if err := externalAtomicFileW(w, target, data); err != nil {
				h.Failf("write corrupted %s: %v", target, err)
				return
			}

			// Recovery MUST fail closed on silent corruption.
			rec, ok, err := o.readCurrent()
			if err == nil && ok {
				err = o.verifyImage(rec)
			}
			if err == nil && ok {
				_, err = o.readRetainedRoot(rec)
			}
			if err == nil {
				h.Failf("silent corruption in %s at byte %d/%d was NOT detected!", target, idx, len(data))
				return
			}
			silentCorruptionDetected()
		})
	})
}

func TestExternalRecovery_DST_DirLayoutAndOwnershipGuards(t *testing.T) {
	opts := dsttest.Options{
		Seeds:  500,
		Faults: fault.Enable("disk.errors.*"),
	}

	dsttest.Run(t, opts, func(h *dsttest.Harness) {
		guardChecksCompleted := h.Sometimes("guard checks completed")
		h.Host("kv", func(w *dst.World) {
			rootDir := "root-guard"
			childDir := filepath.Join(rootDir, "child")

			// Missing directory: allowed (unless disk error injected).
			if err := refuseExternalRecoveryDirectoryW(w, rootDir); err != nil && !h.FaultOn("disk.errors") {
				// Ignore transient injected disk errors.
				if !errors.Is(err, ErrExternalRecovery) {
					return
				}
				h.Failf("unexpected ErrExternalRecovery on missing dir: %v", err)
				return
			}

			if err := externalEnsureDirW(w, 0o700, childDir); err != nil {
				return
			}

			// index.db as a directory must be refused by resolveOpenDirW.
			if err := externalEnsureDirW(w, 0o700, filepath.Join(rootDir, "index.db")); err != nil {
				return
			}
			if _, err := resolveOpenDirW(w, rootDir); err == nil {
				h.Failf("resolveOpenDirW allowed index.db directory")
				return
			}

			// Enclosing directory containing index.db must be refused.
			if err := refuseExternalRecoveryEnclosingLayoutW(w, childDir, rootDir); err == nil {
				h.Failf("refuseExternalRecoveryEnclosingLayoutW allowed enclosing index.db")
				return
			}

			// Marker file must cause refuseExternalRecoveryDirectoryW to refuse.
			marker := filepath.Join(childDir, externalRecoveryMarker)
			if err := externalAtomicFileW(w, marker, []byte(`{"Version":2,"Identity":"x"}`)); err != nil {
				return
			}
			if err := refuseExternalRecoveryDirectoryW(w, childDir); err == nil {
				h.Failf("refuseExternalRecoveryDirectoryW allowed external-recovery marker dir")
				return
			} else if !errors.Is(err, ErrExternalRecovery) {
				// Transient injected disk error is allowed.
				return
			}

			guardChecksCompleted()
		})
	})
}

func TestExternalRecovery_DST_NilWorldCompatibility(t *testing.T) {
	dir := t.TempDir()
	if got, err := resolveOpenDirW(nil, dir); err != nil || got != filepath.Clean(dir) {
		t.Fatalf("resolveOpenDirW(nil) = (%q, %v), want (%q, nil)", got, err, filepath.Clean(dir))
	}
	if err := refuseExternalRecoveryDirectoryW(nil, dir); err != nil {
		t.Fatalf("refuseExternalRecoveryDirectoryW(nil) = %v, want nil", err)
	}
	marker := filepath.Join(dir, externalRecoveryMarker)
	if err := externalAtomicFileW(nil, marker, []byte(`{"Version":2,"Identity":"ok"}`)); err != nil {
		if runtime.GOOS != "windows" || !errors.Is(err, stableio.ErrFilePersistenceUnsupported) {
			t.Fatalf("externalAtomicFileW(nil) = %v", err)
		}
	}
	got, err := readExternalBoundedW(nil, marker, 1024)
	if err != nil || string(got) != `{"Version":2,"Identity":"ok"}` {
		t.Fatalf("readExternalBoundedW(nil) = (%q, %v)", got, err)
	}
	if err := refuseExternalRecoveryDirectoryW(nil, dir); !errors.Is(err, ErrExternalRecovery) {
		t.Fatalf("refuseExternalRecoveryDirectoryW(nil) after marker = %v, want ErrExternalRecovery", err)
	}
	if err := os.Mkdir(filepath.Join(dir, "index.db"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveOpenDirW(nil, dir); err == nil {
		t.Fatalf("resolveOpenDirW(nil) allowed index.db directory")
	}
}

// Regression test for #917: silent corruption of a zero-valued JSON field name
// (e.g. "RootPageID":0 -> "RootPa=eID":0) must be rejected by strict decoding.
func TestExternalRecovery_StrictJSONRejectsCorruptedFieldName(t *testing.T) {
	var cert ExternalRecoveryCheckpoint
	corrupted := []byte(`{"version":2,"identity":"dst-owner/shard-1","generation":2,"root":{"CommitSeq":20,"RootPa=eID":0,"SystemRootPageID":0,"AppliedCommandLSN":0,"MaxEntryRevision":0,"LeafGenerationStateVersion":0},"metadata":"Z2VuMi1tZXRhLWR1cmFibGU=","files":[{"path":"root.json","bytes":1,"sha256":"0000000000000000000000000000000000000000000000000000000000000000"}],"digest":"70d625876edb8c020e05fe913979a48fe78879065f672f8a98312c769f763145","data_directory":"working"}`)
	if err := decodeExternalJSONStrict(corrupted, &cert); !errors.Is(err, ErrExternalRecovery) {
		t.Fatalf("expected ErrExternalRecovery for corrupted field name, got %v", err)
	}

	valid := []byte(`{"version":2,"identity":"dst-owner/shard-1","generation":2,"root":{"CommitSeq":20,"RootPageID":0,"SystemRootPageID":0,"AppliedCommandLSN":0,"MaxEntryRevision":0,"LeafGenerationStateVersion":0},"metadata":"Z2VuMi1tZXRhLWR1cmFibGU=","files":[{"path":"root.json","bytes":1,"sha256":"0000000000000000000000000000000000000000000000000000000000000000"}],"digest":"70d625876edb8c020e05fe913979a48fe78879065f672f8a98312c769f763145","data_directory":"working"}`)
	if err := decodeExternalJSONStrict(valid, &cert); err != nil {
		t.Fatalf("expected valid certificate JSON to decode cleanly, got %v", err)
	}

	trailing := append(append([]byte(nil), valid...), []byte(`{"extra":true}`)...)
	if err := decodeExternalJSONStrict(trailing, &cert); !errors.Is(err, ErrExternalRecovery) {
		t.Fatalf("expected ErrExternalRecovery for trailing JSON data, got %v", err)
	}
}

// Regression test for #918: resolveOpenDir must propagate non-ErrNotExist stat
// errors (e.g. ENOTDIR when parent path is a regular file) instead of ignoring them.
func TestResolveOpenDir_PropagatesNonNotExistErrors(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "not-a-dir")
	if err := os.WriteFile(filePath, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveOpenDir(filePath); err == nil {
		t.Fatalf("resolveOpenDir(%q) = nil, want ENOTDIR error", filePath)
	}
}

// TestExternalRecovery_DST_OpenInitializesWorldFS verifies that
// OpenExternalRecovery's metadata initialization helper (initRecoveryMetadata)
// creates the owner marker and checkpoints directory on World.FS() so a fresh
// simdisk passes readCurrent + validateUncertifiedGenesis, and fails closed on
// identity mismatch or nonempty unowned directories.
//
// Full end-to-end OpenExternalRecovery with simdisk also requires migrating
// internal/lockfile and engine/db (Phase C3) off host-OS filepath.Abs.
func TestExternalRecovery_DST_OpenInitializesWorldFS(t *testing.T) {
	dsttest.Run(t, dsttest.Options{Seeds: 100}, func(h *dsttest.Harness) {
		openMetadataInitialized := h.Sometimes("open metadata initialized World.FS()")
		h.Host("kv", func(w *dst.World) {
			const dir = "kv-open-fresh"
			o := makeDSTOwner(w, dir)
			markerPath := filepath.Join(dir, externalRecoveryMarker)
			markerBytes, err := json.Marshal(struct {
				Version  int
				Identity string
			}{2, kvDSTIdentity})
			if err != nil {
				h.Failf("marshal marker: %v", err)
				return
			}

			// 1. Fresh simulated directory: creates marker + checkpoints on World.FS().
			if err := o.initRecoveryMetadata(markerPath, markerBytes); err != nil {
				h.Failf("initRecoveryMetadata on fresh simdisk failed: %v", err)
				return
			}
			if _, err := w.FS().Stat(markerPath); err != nil {
				h.Failf("owner marker missing from World.FS(): %v", err)
				return
			}
			if info, err := w.FS().Stat(filepath.Join(dir, "checkpoints")); err != nil || !info.IsDir() {
				h.Failf("checkpoints dir missing from World.FS(): %v", err)
				return
			}
			if _, ok, err := o.readCurrent(); err != nil || ok {
				h.Failf("readCurrent on fresh simdisk = (ok=%v, err=%v), want (false, nil)", ok, err)
				return
			}
			if err := o.validateUncertifiedGenesis(); err != nil {
				h.Failf("validateUncertifiedGenesis failed after initRecoveryMetadata: %v", err)
				return
			}

			// 2. Re-open with matching identity succeeds.
			if err := o.initRecoveryMetadata(markerPath, markerBytes); err != nil {
				h.Failf("idempotent initRecoveryMetadata failed: %v", err)
				return
			}

			// 3. Re-open with mismatched identity fails closed with ErrExternalRecovery.
			wrong := makeDSTOwner(w, dir)
			wrong.config.Identity = "wrong-owner"
			if err := wrong.initRecoveryMetadata(markerPath, markerBytes); !errors.Is(err, ErrExternalRecovery) {
				h.Failf("expected ErrExternalRecovery on identity mismatch, got %v", err)
				return
			}

			// 4. Nonempty unowned directory fails closed with ErrExternalRecovery.
			const unowned = "kv-unowned-nonempty"
			if err := externalEnsureDirW(w, 0o700, unowned); err != nil {
				h.Failf("mkdir unowned: %v", err)
				return
			}
			if err := externalAtomicFileW(w, filepath.Join(unowned, "stray"), []byte("x")); err != nil {
				h.Failf("write stray: %v", err)
				return
			}
			oUnowned := makeDSTOwner(w, unowned)
			if err := oUnowned.initRecoveryMetadata(filepath.Join(unowned, externalRecoveryMarker), markerBytes); !errors.Is(err, ErrExternalRecovery) {
				h.Failf("expected ErrExternalRecovery on nonempty unowned dir, got %v", err)
				return
			}
			openMetadataInitialized()
		})
	})
}
