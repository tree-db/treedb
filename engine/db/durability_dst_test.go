//go:build !wasm

package db

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/prince776/go-dst-kit/dsttest"
	"github.com/prince776/go-dst-kit/fault"
	"github.com/prince776/go-dst-kit/fault/faults"
)

func dbStrictPowerLossMix() fault.Mix {
	return fault.Enable("host.power-loss").
		Enable(faults.PowerLossEffects()...).
		Enable(faults.StrictPOSIX()...)
}

func saveFormatConfigForDST(w *dstWorld, dir string, cfg FormatConfig) error {
	data, err := marshalFormatConfigWithIntegrity(cfg)
	if err != nil {
		return err
	}
	return writeFileAtomicWithWorld(w, filepath.Join(dir, formatConfigFileName), data, 0o600)
}

func loadFormatConfigForDST(w *dstWorld, dir string) (FormatConfig, bool, error) {
	filePath := filepath.Join(dir, formatConfigFileName)
	data, err := readFileWithWorld(w, filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return FormatConfig{}, false, nil
		}
		return FormatConfig{}, false, err
	}
	if len(data) == 0 {
		return FormatConfig{}, false, nil
	}
	cfg, err := decodeFormatConfigBytes(data, formatConfigFileName)
	if err != nil {
		return FormatConfig{}, false, err
	}
	return cfg, true, nil
}

func TestFormatConfig_DST_PowerLossAndStrictPOSIX(t *testing.T) {
	dsttest.Run(t, dsttest.Options{
		Seeds:         1000,
		Faults:        dbStrictPowerLossMix(),
		FaultPhase:    3 * time.Second,
		RecoveryPhase: 2 * time.Second,
	}, func(h *dsttest.Harness) {
		formatAcked := h.Sometimes("format acked")
		const dir = "db"
		var (
			mu         sync.Mutex
			states     []FormatConfig
			lastAckIdx = -1
			runs       int
		)

		h.Host("node", func(w *dst.World) {
			mu.Lock()
			runs++
			isRestart := runs > 1
			mu.Unlock()

			if !isRestart {
				if err := mkdirAllWithWorld(w, dir, 0o700); err != nil {
					return
				}
				if err := dst.SyncDir(w.FS(), "."); err != nil {
					return
				}
				for i := 1; i <= 5; i++ {
					cfg := FormatConfig{
						Version:                    formatConfigStoreIDVersion,
						RequiredFeatures:           []string{RequiredFeatureCommandWALV2, RequiredFeatureFreelistPatriciaV2},
						DurabilityProfile:          ProfileCommandWALDurable,
						StoreID:                    4242, // fixed StoreID matches SaveFormatConfig invariants
						RelaxedStandaloneWALStream: i%2 == 0,
						IndexOuterLeavesInValueLog: true,
						LeafPrefixCompression:      i%2 == 1,
						IndexColumnarLeaves:        true,
						ValueLogCompression:        "block",
						ValueLogBlockCodec:         "lz4",
						ValueLogAutoPolicy:         "balanced",
					}
					mu.Lock()
					idx := len(states)
					states = append(states, cfg)
					mu.Unlock()
					if err := saveFormatConfigForDST(w, dir, cfg); err != nil {
						return
					}
					mu.Lock()
					lastAckIdx = idx
					mu.Unlock()
					formatAcked()
					w.Sleep(10 * time.Millisecond)
				}
				return
			}

			got, ok, err := loadFormatConfigForDST(w, dir)
			if err != nil {
				h.Failf("loadFormatConfig after crash: %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if lastAckIdx >= 0 && !ok {
				h.Failf("acknowledged format.json disappeared after crash: want idx>=%d", lastAckIdx)
				return
			}
			if !ok {
				return
			}
			start := 0
			if lastAckIdx >= 0 {
				start = lastAckIdx
			}
			for _, candidate := range states[start:] {
				if reflect.DeepEqual(got, candidate) {
					return
				}
			}
			h.Failf("recovered format.json is older than lastAckIdx=%d or unknown: got=%+v", lastAckIdx, got)
		})
	})
}

func TestFormatConfig_DST_DiskCorrupt(t *testing.T) {
	dsttest.Run(t, dsttest.Options{
		Seeds:         500,
		Faults:        fault.Enable("disk.corrupt"),
		FaultPhase:    2 * time.Second,
		RecoveryPhase: 1 * time.Second,
	}, func(h *dsttest.Harness) {
		corruptRejectedOnRead := h.Sometimes("corruption rejected on read")
		const dir = "db"
		want := FormatConfig{
			Version:                    formatConfigStoreIDVersion,
			RequiredFeatures:           []string{RequiredFeatureCommandWALV2, RequiredFeatureFreelistPatriciaV2},
			DurabilityProfile:          ProfileCommandWALDurable,
			StoreID:                    424242,
			RelaxedStandaloneWALStream: true,
			IndexOuterLeavesInValueLog: true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
			IndexInternalBaseDelta:     true,
			IndexAdaptiveLeafEncoding:  true,
			ValueLogCompression:        "block",
			ValueLogBlockCodec:         "lz4",
			ValueLogAutoPolicy:         "balanced",
			AllowOuterLeafZSTD:         true,
		}
		var (
			mu    sync.Mutex
			saved bool
			runs  int
		)

		h.Host("node", func(w *dst.World) {
			mu.Lock()
			runs++
			isRestart := runs > 1
			mu.Unlock()
			if !isRestart {
				if err := mkdirAllWithWorld(w, dir, 0o700); err != nil {
					return
				}
				if err := dst.SyncDir(w.FS(), "."); err != nil {
					return
				}
				if err := saveFormatConfigForDST(w, dir, want); err != nil {
					return
				}
				mu.Lock()
				saved = true
				mu.Unlock()
				// Wait across the fault window so disk.corrupt can flip bytes on disk.
				w.Sleep(1500 * time.Millisecond)
				// Read back repeatedly during fault phase to exercise disk.corrupt on reads.
				for i := 0; i < 5; i++ {
					got, ok, err := loadFormatConfigForDST(w, dir)
					if err != nil {
						corruptRejectedOnRead()
						continue
					}
					if ok && !reflect.DeepEqual(got, want) {
						h.Failf("silent format.json corruption accepted: got=%+v want=%+v", got, want)
						return
					}
					w.Sleep(10 * time.Millisecond)
				}
				return
			}
			mu.Lock()
			wasSaved := saved
			mu.Unlock()
			if !wasSaved {
				return
			}
			got, ok, err := loadFormatConfigForDST(w, dir)
			if err != nil {
				// Leave as h.Mark: Faults only enables disk.corrupt (no host.power-loss),
				// so the restart/recovery branch (runs > 1) is never reached in this sweep.
				h.Mark("corruption rejected on recovery")
				return
			}
			if ok && !reflect.DeepEqual(got, want) {
				h.Failf("silent format.json corruption accepted on recovery: got=%+v want=%+v", got, want)
			}
		})
	})
}

func TestLeafGenerationManifest_DST_PowerLossAndStrictPOSIX(t *testing.T) {
	dsttest.Run(t, dsttest.Options{
		Seeds:         1000,
		Faults:        dbStrictPowerLossMix(),
		FaultPhase:    3 * time.Second,
		RecoveryPhase: 2 * time.Second,
	}, func(h *dsttest.Harness) {
		manifestAcked := h.Sometimes("manifest acked")
		const dir = "leaf_vlog"
		var (
			mu         sync.Mutex
			states     []*leafGenerationManifest
			lastAckIdx = -1
			runs       int
		)

		h.Host("node", func(w *dst.World) {
			mu.Lock()
			runs++
			isRestart := runs > 1
			mu.Unlock()

			if !isRestart {
				if err := mkdirAllWithWorld(w, dir, 0o700); err != nil {
					return
				}
				if err := dst.SyncDir(w.FS(), "."); err != nil {
					return
				}
				m := newLeafGenerationManifest(1)
				for i := uint64(1); i <= 4; i++ {
					m = m.clone()
					m.ManifestRevision = i
					if _, err := m.registerCurrentGenerationFileID(uint32(i), i); err != nil {
						return
					}
					data, err := marshalLeafGenerationManifestWithIntegrity(m)
					if err != nil {
						return
					}
					mu.Lock()
					idx := len(states)
					states = append(states, m.clone())
					mu.Unlock()
					if err := writeFileAtomicWithWorld(w, filepath.Join(dir, leafGenerationManifestFileName), data, 0o600); err != nil {
						return
					}
					mu.Lock()
					lastAckIdx = idx
					mu.Unlock()
					manifestAcked()
					w.Sleep(10 * time.Millisecond)
				}
				return
			}

			data, err := readFileWithWorld(w, filepath.Join(dir, leafGenerationManifestFileName))
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					mu.Lock()
					defer mu.Unlock()
					if lastAckIdx >= 0 {
						h.Failf("acknowledged leaf manifest disappeared after crash: want idx>=%d", lastAckIdx)
					}
					return
				}
				h.Failf("read leaf manifest after crash: %v", err)
				return
			}
			got, err := decodeLeafGenerationManifest(data, leafGenerationManifestFileName)
			if err != nil {
				h.Failf("decode leaf manifest after crash: %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			start := 0
			if lastAckIdx >= 0 {
				start = lastAckIdx
			}
			for _, candidate := range states[start:] {
				if reflect.DeepEqual(got, candidate) {
					return
				}
			}
			h.Failf("recovered leaf manifest is older than lastAckIdx=%d or unknown: got=%+v", lastAckIdx, got)
		})
	})
}

func TestLeafGenerationManifest_DST_DiskCorrupt(t *testing.T) {
	dsttest.Run(t, dsttest.Options{
		Seeds:         500,
		Faults:        fault.Enable("disk.corrupt"),
		FaultPhase:    2 * time.Second,
		RecoveryPhase: 1 * time.Second,
	}, func(h *dsttest.Harness) {
		corruptRejectedOnRead := h.Sometimes("corruption rejected on read")
		const dir = "leaf_vlog"
		want := newLeafGenerationManifest(10)
		want.ManifestRevision = 7
		if _, err := want.registerCurrentGenerationFileID(101, 10); err != nil {
			t.Fatalf("register file 101: %v", err)
		}
		if _, err := want.registerCurrentGenerationFileID(102, 11); err != nil {
			t.Fatalf("register file 102: %v", err)
		}
		var (
			mu    sync.Mutex
			saved bool
			runs  int
		)

		h.Host("node", func(w *dst.World) {
			mu.Lock()
			runs++
			isRestart := runs > 1
			mu.Unlock()
			if !isRestart {
				if err := mkdirAllWithWorld(w, dir, 0o700); err != nil {
					return
				}
				if err := dst.SyncDir(w.FS(), "."); err != nil {
					return
				}
				data, err := marshalLeafGenerationManifestWithIntegrity(want)
				if err != nil {
					return
				}
				if err := writeFileAtomicWithWorld(w, filepath.Join(dir, leafGenerationManifestFileName), data, 0o600); err != nil {
					return
				}
				mu.Lock()
				saved = true
				mu.Unlock()
				// Wait across the fault window so disk.corrupt can flip bytes on disk.
				w.Sleep(1500 * time.Millisecond)
				for i := 0; i < 5; i++ {
					raw, readErr := readFileWithWorld(w, filepath.Join(dir, leafGenerationManifestFileName))
					if readErr != nil {
						w.Sleep(10 * time.Millisecond)
						continue
					}
					got, decErr := decodeLeafGenerationManifest(raw, leafGenerationManifestFileName)
					if decErr != nil {
						corruptRejectedOnRead()
						continue
					}
					if !reflect.DeepEqual(got, want) {
						h.Failf("silent leaf manifest corruption accepted: got=%+v want=%+v", got, want)
						return
					}
					w.Sleep(10 * time.Millisecond)
				}
				return
			}
			mu.Lock()
			wasSaved := saved
			mu.Unlock()
			if !wasSaved {
				return
			}
			raw, readErr := readFileWithWorld(w, filepath.Join(dir, leafGenerationManifestFileName))
			if readErr != nil {
				return
			}
			got, decErr := decodeLeafGenerationManifest(raw, leafGenerationManifestFileName)
			if decErr != nil {
				// Leave as h.Mark: Faults only enables disk.corrupt (no host.power-loss),
				// so the restart/recovery branch (runs > 1) is never reached in this sweep.
				h.Mark("corruption rejected on recovery")
				return
			}
			if !reflect.DeepEqual(got, want) {
				h.Failf("silent leaf manifest corruption accepted on recovery: got=%+v want=%+v", got, want)
			}
		})
	})
}

func TestFormatConfig_StrictJSONAndRelaxedWALRecovery(t *testing.T) {
	// Field-name corruption must fail closed instead of silently flipping bools.
	corrupted := []byte(`{"version":5,"durability_profile":"command_wal_durable","store_id":42,"leaf_prefix_compressio=":true}`)
	if _, err := decodeFormatConfigBytes(corrupted, formatConfigFileName); err == nil {
		t.Fatal("expected decodeFormatConfigBytes to reject corrupted field name")
	}
	// Trailing garbage must fail closed.
	trailing := []byte(`{"version":5,"durability_profile":"command_wal_durable","store_id":42} {}`)
	if _, err := decodeFormatConfigBytes(trailing, formatConfigFileName); err == nil {
		t.Fatal("expected decodeFormatConfigBytes to reject trailing JSON data")
	}
	// Leaf generation manifest must reject corrupted field names and trailing garbage.
	corruptManifest := []byte(`{"version":2,"manifest_revision":1,"current_generation_id":1,"next_generation_id":2,"generations":[{"generation_id":1,"state":"writable","file_i=s":[101]}]}`)
	if _, err := decodeLeafGenerationManifest(corruptManifest, leafGenerationManifestFileName); err == nil {
		t.Fatal("expected decodeLeafGenerationManifest to reject corrupted field name")
	}
	trailingManifest := []byte(`{"version":2,"manifest_revision":1,"current_generation_id":1,"next_generation_id":2,"generations":[{"generation_id":1,"state":"writable"}]} true`)
	if _, err := decodeLeafGenerationManifest(trailingManifest, leafGenerationManifestFileName); err == nil {
		t.Fatal("expected decodeLeafGenerationManifest to reject trailing JSON data")
	}
	// recoverFormatConfigForIgnoreFormat must preserve relaxed_standalone_ext4_wal_stream.
	dir := t.TempDir()
	raw := []byte(`{"version":5,"durability_profile":"command_wal_durable","store_id":7,"relaxed_standalone_ext4_wal_stream":true}`)
	if err := os.WriteFile(formatConfigPath(dir), raw, 0o600); err != nil {
		t.Fatalf("write format.json: %v", err)
	}
	opts := Options{Dir: dir, ResolvedProfile: ProfileCommandWALDurable, IgnoreFormatConfig: true}
	cfg, err := recoverFormatConfigForIgnoreFormat(opts, errors.New("synthetic"))
	if err != nil {
		t.Fatalf("recoverFormatConfigForIgnoreFormat: %v", err)
	}
	if !cfg.RelaxedStandaloneWALStream {
		t.Fatal("expected recoverFormatConfigForIgnoreFormat to preserve relaxed_standalone_ext4_wal_stream=true")
	}
	// Value bit-flip detection via integrity_sha256 on format.json.
	validFmt, err := marshalFormatConfigWithIntegrity(FormatConfig{
		Version:           formatConfigStoreIDVersion,
		DurabilityProfile: ProfileCommandWALDurable,
		StoreID:           42,
	})
	if err != nil {
		t.Fatalf("marshalFormatConfigWithIntegrity: %v", err)
	}
	mutatedFmt := []byte(string(validFmt))
	for i := 0; i+2 < len(mutatedFmt); i++ {
		if mutatedFmt[i] == '4' && mutatedFmt[i+1] == '2' {
			mutatedFmt[i+1] = '3'
			break
		}
	}
	if _, err := decodeFormatConfigBytes(mutatedFmt, formatConfigFileName); err == nil {
		t.Fatal("expected decodeFormatConfigBytes to reject value bit flip via integrity_sha256")
	}
	// Value bit-flip detection via integrity_sha256 on manifest.json (repro of #941 seed 74).
	m := newLeafGenerationManifest(10)
	m.ManifestRevision = 7
	if _, err := m.registerCurrentGenerationFileID(101, 10); err != nil {
		t.Fatalf("register file 101: %v", err)
	}
	if _, err := m.registerCurrentGenerationFileID(102, 11); err != nil {
		t.Fatalf("register file 102: %v", err)
	}
	validMan, err := marshalLeafGenerationManifestWithIntegrity(m)
	if err != nil {
		t.Fatalf("marshalLeafGenerationManifestWithIntegrity: %v", err)
	}
	mutatedMan := []byte(string(validMan))
	idx := -1
	needle := []byte(`"published_commit_seq": 11`)
	for i := 0; i+len(needle) <= len(mutatedMan); i++ {
		if string(mutatedMan[i:i+len(needle)]) == string(needle) {
			idx = i + len(needle) - 1
			break
		}
	}
	if idx < 0 {
		t.Fatalf("could not locate published_commit_seq: 11 in %s", validMan)
	}
	mutatedMan[idx] = '0' // 11 -> 10
	if _, err := decodeLeafGenerationManifest(mutatedMan, leafGenerationManifestFileName); err == nil {
		t.Fatal("expected decodeLeafGenerationManifest to reject published_commit_seq 11->10 via integrity_sha256")
	}
}
