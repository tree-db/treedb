package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/typedcolumn"
)

func buildDeferOpenVerifyCollectionInDir(t *testing.T, opts treedb.Options) (*Collection, *backenddb.DB, func()) {
	t.Helper()
	d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	cleanup := func() {
		if d != nil {
			_ = globalColumnAssetMmapPool.InvalidateRoot(d.ColumnAssetRootDir())
			if bc := activeColumnBlockCache(); bc != nil {
				bc.InvalidateRoot(d.ColumnAssetRootDir())
			}
		}
		_ = cleanupErr()
	}
	mgr := NewCollectionManager(d)
	cols := []ColumnStoreColumn{
		{Name: "adv_engine_id", Path: "adv_engine_id", ValueType: ColumnStoreValueInt16, Owner: TypedStorageOwnerColumnPart},
		{Name: "event_time", Path: "event_time", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "small_tag", Path: "small_tag", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
		DocumentFormat:      DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     ColumnRetainedPayloadNonColumn,
		ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		cleanup()
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "wide_cold_io", Options: colOpts}); err != nil {
		cleanup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("wide_cold_io")
	if err != nil {
		cleanup()
		t.Fatalf("OpenCollection: %v", err)
	}
	const nRows = 256
	ids := make([][]byte, nRows)
	docs := make([][]byte, nRows)
	for r := 0; r < nRows; r++ {
		raw, err := json.Marshal(map[string]any{
			"adv_engine_id": int16(r % 25),
			"event_time":    int64(1_000_000 + r*13),
			"small_tag":     fmt.Sprintf("tag_%02d", r%16),
		})
		if err != nil {
			cleanup()
			t.Fatalf("json.Marshal: %v", err)
		}
		ids[r] = []byte(fmt.Sprintf("r%06d", r))
		docs[r] = raw
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		cleanup()
		t.Fatalf("InsertBatch: %v", err)
	}
	return col, d, cleanup
}

func TestDeferColumnAssetOpenChecksumVerify_ReopenAndTamper(t *testing.T) {
	ctx := context.Background()

	modes := []struct {
		name      string
		makeOpts  func(dir string) treedb.Options
		checkMode func(t *testing.T, err error)
	}{
		{
			name: "default_manifest",
			makeOpts: func(dir string) treedb.Options {
				return treedb.Options{Dir: dir}
			},
		},
		{
			name: "command_wal_durable_directory_v2",
			makeOpts: func(dir string) treedb.Options {
				return treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
			},
		},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			dir := t.TempDir()

			// Build a durable column-store DB with a live .tca asset and capture
			// the column part ref + section offset before closing cleanly.
			col, d, cleanup := buildDeferOpenVerifyCollectionInDir(t, mode.makeOpts(dir))
			view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
			if err != nil {
				cleanup()
				t.Fatalf("prepare view: %v", err)
			}
			if len(view.TypedColumnPartRefs) == 0 {
				closeView()
				cleanup()
				t.Fatalf("expected at least one typed column part ref")
			}
			ref := view.TypedColumnPartRefs[0].Ref
			closeView()

			raw, err := readColumnPhysicalAssetFromManagerIntoWithIntegrity(d.ColumnAssetRootDir(), ref, nil, ColumnAssetReadIntegrityVerify)
			if err != nil {
				cleanup()
				t.Fatalf("read column part: %v", err)
			}
			img, err := typedcolumn.ParseColumnPartImage(raw)
			if err != nil {
				cleanup()
				t.Fatalf("ParseColumnPartImage: %v", err)
			}
			var targetSec typedcolumn.ColumnPartImageSection
			found := false
			for _, s := range img.Sections {
				if s.Kind == typedcolumn.ColumnPartImageSectionColumnData && s.Column == "adv_engine_id" {
					targetSec = s
					found = true
					break
				}
			}
			if !found || targetSec.Length == 0 {
				cleanup()
				t.Fatalf("missing adv_engine_id column data section")
			}
			colAssetRoot := d.ColumnAssetRootDir()
			cleanup()
			resetAllColdColumnCachesForRoot(colAssetRoot)

			openWithMode := func(readOnly, deferVerify bool) (*backenddb.DB, func() error, error) {
				opts := mode.makeOpts(dir)
				opts.ReadOnly = readOnly
				opts.DeferColumnAssetOpenChecksumVerify = deferVerify
				if readOnly {
					return treedb.OpenBackend(opts)
				}
				return treedb.OpenBackendWithCachedLeafLog(opts)
			}

			scanCount := func(t *testing.T, readOnly, deferVerify bool, integrity ColumnAssetReadIntegrity) (int, error) {
				t.Helper()
				backend, closeFn, openErr := openWithMode(readOnly, deferVerify)
				if openErr != nil {
					return 0, openErr
				}
				mgr := NewCollectionManager(backend)
				defer func() {
					resetAllColdColumnCachesForRoot(backend.ColumnAssetRootDir())
					_ = mgr.Close()
					if err := closeFn(); err != nil {
						t.Errorf("close reopened db: %v", err)
					}
				}()

				resetAllColdColumnCachesForRoot(backend.ColumnAssetRootDir())
				reCol, err := mgr.OpenCollection("wide_cold_io")
				if err != nil {
					return 0, err
				}
				var rows atomic.Int64
				_, err = reCol.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
					ReadIntegrity: integrity,
				}, func(_ int, batch *ProjectedColumnBatch) error {
					rows.Add(int64(batch.Rows))
					return nil
				})
				return int(rows.Load()), err
			}

			// 1. Valid DB reopens cleanly with DeferColumnAssetOpenChecksumVerify=true
			// in both writable and read-only modes and reads all 256 rows.
			t.Run("valid_reopen_writable_and_readonly", func(t *testing.T) {
				for _, ro := range []bool{false, true} {
					rows, err := scanCount(t, ro, true, ColumnAssetReadIntegrityVerify)
					if err != nil {
						t.Fatalf("reopen valid (ReadOnly=%v, Defer=true): %v", ro, err)
					}
					if rows != 256 {
						t.Fatalf("reopen valid (ReadOnly=%v, Defer=true): rows=%d want 256", ro, rows)
					}
				}
			})

			// 2. Flip a single payload byte in-place (preserving physical inode):
			//    - Defer=false (default) MUST fail Open with ErrResourceConflict / checksum mismatch.
			//    - Defer=true MUST succeed on Open, and MUST fail closed with a checksum
			//      error when scanning under both Verify and CachedVerify read integrity.
			assetPath := corruptPartFileByteAt(t, colAssetRoot, ref, int64(targetSec.Offset+targetSec.Length/2))
			resetAllColdColumnCachesForRoot(colAssetRoot)

			t.Run("tampered_tca_default_fails_open", func(t *testing.T) {
				for _, ro := range []bool{false, true} {
					_, closeFn, openErr := openWithMode(ro, false)
					if closeFn != nil {
						_ = closeFn()
					}
					if openErr == nil || (!errors.Is(openErr, rootpublication.ErrResourceConflict) && !strings.Contains(openErr.Error(), rootpublication.ErrResourceConflict.Error())) {
						t.Fatalf("tampered open (ReadOnly=%v, Defer=false) err=%v want ErrResourceConflict", ro, openErr)
					}
					if !strings.Contains(openErr.Error(), "column logical obligation checksum mismatch") {
						t.Fatalf("tampered open (ReadOnly=%v, Defer=false) err=%v want checksum mismatch detail", ro, openErr)
					}
				}
			})

			t.Run("tampered_tca_deferred_opens_and_fails_closed_on_read", func(t *testing.T) {
				for _, ro := range []bool{false, true} {
					for _, integrity := range []ColumnAssetReadIntegrity{
						ColumnAssetReadIntegrityVerify,
						ColumnAssetReadIntegrityCachedVerify,
					} {
						_, err := scanCount(t, ro, true, integrity)
						if err == nil || !strings.Contains(err.Error(), "checksum") {
							t.Fatalf("tampered deferred read (ReadOnly=%v, integrity=%s) err=%v want checksum failure", ro, integrity, err)
						}
					}
				}
			})

			// 3. Truncating the .tca file below its durable frontier MUST still fail Open
			// even when DeferColumnAssetOpenChecksumVerify=true.
			t.Run("truncated_tca_still_fails_open_when_deferred", func(t *testing.T) {
				info, err := os.Stat(assetPath)
				if err != nil {
					t.Fatalf("stat %s: %v", assetPath, err)
				}
				if err := os.Truncate(assetPath, info.Size()-16); err != nil {
					t.Fatalf("truncate %s: %v", assetPath, err)
				}
				for _, ro := range []bool{false, true} {
					_, closeFn, openErr := openWithMode(ro, true)
					if closeFn != nil {
						_ = closeFn()
					}
					if openErr == nil || (!errors.Is(openErr, rootpublication.ErrFrontierBeyondResource) && !strings.Contains(openErr.Error(), rootpublication.ErrFrontierBeyondResource.Error())) {
						t.Fatalf("truncated open (ReadOnly=%v, Defer=true) err=%v want ErrFrontierBeyondResource", ro, openErr)
					}
				}
			})

			// 4. Removing the .tca file MUST still fail Open when DeferColumnAssetOpenChecksumVerify=true.
			t.Run("missing_tca_still_fails_open_when_deferred", func(t *testing.T) {
				if err := os.Remove(assetPath); err != nil {
					t.Fatalf("remove %s: %v", assetPath, err)
				}
				_, closeFn, openErr := openWithMode(false, true)
				if closeFn != nil {
					_ = closeFn()
				}
				foundNotExist := errors.Is(openErr, os.ErrNotExist)
				if !foundNotExist {
					var metaErr *backenddb.NoRecoverableMetaError
					if errors.As(openErr, &metaErr) && metaErr != nil {
						allNonNilMatch := true
						for _, reason := range metaErr.SlotReasons {
							if reason == nil {
								continue
							}
							if !errors.Is(reason, os.ErrNotExist) {
								allNonNilMatch = false
								break
							}
							foundNotExist = true
						}
						if !allNonNilMatch {
							foundNotExist = false
						}
					}
				}
				if openErr == nil || !foundNotExist {
					t.Fatalf("missing .tca open (Defer=true) err=%v want os.ErrNotExist", openErr)
				}
			})
		})
	}
}
