package collections

import (
	"errors"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func TestColumnSidecarsOnlyCreateRejectedBeforePublicationOnRelaxedProfiles(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	for _, profile := range []treedb.Profile{treedb.ProfileCommandWALRelaxed, treedb.ProfileNoWALFast} {
		t.Run(string(profile), func(t *testing.T) {
			dir := t.TempDir()
			opts := treedb.OptionsFor(profile, dir)
			opts.MemtableMode = "cow_btree"
			opts.FlushThreshold, opts.MaxWALBytes = 1<<30, -1
			opts.BackgroundCheckpointInterval, opts.BackgroundCheckpointIdleDuration = -1, -1
			opts.BackgroundIndexVacuumInterval = -1
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("Open(%s): %v", profile, err)
			}
			defer func() {
				if err := owner.Close(); err != nil {
					t.Error(err)
				}
			}()
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			native, err := NewNativeJSONManager(backend)
			if err != nil {
				t.Fatalf("NewNativeJSONManager: %v", err)
			}
			mgr := NewCollectionManager(backend)

			beforeToken, valid := backend.StateToken()
			if !valid {
				t.Fatal("expected valid StateToken before create")
			}
			beforeLSN := backend.CommandWALNextLSN()
			beforeFrames := countCollectionCommandWALFrames(t, dir)

			sidecarCfg := testColumnStoreConfig(nil)
			meta := CollectionMeta{
				Name: "sidecars_only",
				Options: CollectionOptions{
					ColumnSidecars: &ProjectedColumnSidecarsConfig{
						Columns:           sidecarCfg.Columns,
						AggregateMetadata: sidecarCfg.AggregateMetadata,
					},
				},
			}
			created, existed, err := native.CreateCollectionWithStatus(meta)
			if created != nil || existed || !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
				t.Fatalf("NativeJSONManager.CreateCollectionWithStatus(sidecars_only) = (%v, %v, %v), want (nil, false, ErrNativeSemanticUnsupported)", created, existed, err)
			}
			if _, err := mgr.OpenCollection("sidecars_only"); !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("OpenCollection(sidecars_only) err=%v, want ErrCollectionNotFound", err)
			}
			afterToken, valid := backend.StateToken()
			if !valid || afterToken != beforeToken {
				t.Fatalf("StateToken changed after rejected sidecars create: before=%v after=%v valid=%v", beforeToken, afterToken, valid)
			}
			if gotLSN := backend.CommandWALNextLSN(); gotLSN != beforeLSN {
				t.Fatalf("CommandWALNextLSN changed after rejected sidecars create: got=%d want=%d", gotLSN, beforeLSN)
			}
			if gotFrames := countCollectionCommandWALFrames(t, dir); gotFrames != beforeFrames {
				t.Fatalf("command WAL frames changed after rejected sidecars create: got=%d want=%d", gotFrames, beforeFrames)
			}
		})
	}
}
