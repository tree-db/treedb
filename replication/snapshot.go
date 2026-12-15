package replication

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"strings"

	treedb "treedb.dev"
	"treedb.dev/objstore"
)

// SnapshotCutOptions configures consensus-watermarked snapshot export/install.
// PublishOpts.SnapshotID controls the snapshot ID (auto-generated when empty).
type SnapshotCutOptions struct {
	ExpectedETag string // empty for initial manifest; non-empty for CAS-fenced update
	PublishOpts  objstore.PublishOptions
	// KeyPrefix must match StateApplier's Options.KeyPrefix (defaults to "__treedb_repl/")
	// so ExportSnapshotCut verifies the persisted DB watermark matches wm before publishing.
	KeyPrefix string
	// Applier, when non-nil, serializes the checkpoint/cut against concurrent Apply
	// calls on wm.PartitionID so data from Index > wm.Index cannot leak into the cut.
	Applier *StateApplier
}

func joinObjstoreKey(prefix, name string) string {
	p := strings.Trim(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	n := strings.Trim(strings.ReplaceAll(strings.TrimSpace(name), "\\", "/"), "/")
	if p == "" {
		return n
	}
	if n == "" {
		return p
	}
	return path.Join(p, n)
}

// ExportSnapshotCut publishes a validated, consensus-watermarked whole-dbDir
// SnapshotManifest at wm via objstore.StageIncrementalSnapshot +
// objstore.PublishManifestConditional (when backend implements ConditionalBackend;
// falling back to PublishManifest only for non-conditional backends). Fails closed
// with ErrWatermarkMismatch if the DB's persisted watermark for wm.PartitionID != wm.
func ExportSnapshotCut(
	ctx context.Context,
	db *treedb.DB,
	dbDir string,
	backend objstore.Backend,
	prefix string,
	wm Watermark,
	opts SnapshotCutOptions,
) (manifest *objstore.SnapshotManifest, newETag string, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if db == nil {
		return nil, "", errors.New("replication: db is nil")
	}
	if strings.TrimSpace(dbDir) == "" {
		return nil, "", errors.New("replication: dbDir is empty")
	}
	if backend == nil {
		return nil, "", errors.New("replication: backend is nil")
	}
	if err := validateWatermark(wm); err != nil {
		return nil, "", err
	}

	keyPrefix := opts.KeyPrefix
	if opts.Applier != nil {
		if opts.Applier.db != db {
			return nil, "", errors.New("replication: opts.Applier does not match db")
		}
		if keyPrefix != "" && keyPrefix != opts.Applier.keyPrefix {
			return nil, "", fmt.Errorf("replication: opts.KeyPrefix %q does not match Applier KeyPrefix %q", keyPrefix, opts.Applier.keyPrefix)
		}
		keyPrefix = opts.Applier.keyPrefix
	}
	if keyPrefix == "" {
		keyPrefix = defaultKeyPrefix
	}

	var (
		unlock func()
		locked bool
	)
	if opts.Applier != nil {
		mu := opts.Applier.partitionMutex(wm.PartitionID)
		mu.Lock()
		locked = true
		unlock = func() {
			if locked {
				locked = false
				mu.Unlock()
			}
		}
		defer unlock()
	}

	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	persistedMeta, hasCur, err := readPersistedWatermark(db, keyPrefix, wm.PartitionID)
	if err != nil {
		return nil, "", err
	}
	if !hasCur {
		return nil, "", fmt.Errorf("%w: partition %q has no persisted watermark (want %+v)", ErrWatermarkMismatch, wm.PartitionID, wm)
	}
	persistedWM := Watermark{
		PartitionID: wm.PartitionID,
		Epoch:       persistedMeta.epoch,
		Term:        persistedMeta.term,
		Index:       persistedMeta.index,
	}
	if persistedWM != wm {
		return nil, "", fmt.Errorf("%w: partition %q persisted watermark %+v != requested %+v", ErrWatermarkMismatch, wm.PartitionID, persistedWM, wm)
	}

	pubOpts := opts.PublishOpts
	pubOpts.PartitionID = wm.PartitionID
	pubOpts.ConsensusEpoch = wm.Epoch
	pubOpts.ConsensusTerm = wm.Term
	pubOpts.ConsensusIndex = wm.Index

	manifest, err = objstore.StageIncrementalSnapshot(ctx, db, dbDir, backend, prefix, nil, pubOpts)
	if err != nil {
		return nil, "", err
	}
	manifest.PartitionID = wm.PartitionID
	manifest.ConsensusEpoch = wm.Epoch
	manifest.ConsensusTerm = wm.Term
	manifest.ConsensusIndex = wm.Index

	// Release the partition apply mutex once the checkpoint and archive/segment
	// staging cut are complete so network manifest publication does not stall
	// subsequent applies on the partition.
	if unlock != nil {
		unlock()
	}

	if cond, ok := backend.(objstore.ConditionalBackend); ok {
		newETag, err = objstore.PublishManifestConditional(ctx, cond, prefix, manifest, opts.ExpectedETag)
		if err != nil {
			return nil, "", err
		}
		return manifest, newETag, nil
	}

	if strings.TrimSpace(opts.ExpectedETag) != "" {
		return nil, "", fmt.Errorf("replication: ExpectedETag fencing requires objstore.ConditionalBackend: %w", errors.ErrUnsupported)
	}
	if err := objstore.PublishManifest(ctx, backend, prefix, manifest); err != nil {
		return nil, "", err
	}
	if meta, statErr := backend.Stat(ctx, joinObjstoreKey(prefix, objstore.DefaultManifestFileName)); statErr == nil {
		newETag = strings.TrimSpace(meta.ETag)
	}
	return manifest, newETag, nil
}

// InstallSnapshotCut restores a verified whole-dbDir snapshot via
// objstore.RestoreSnapshot into dstDir and returns the restored SnapshotManifest,
// its embedded consensus Watermark, and the manifest's observed ETag (for subsequent
// CAS-fenced ExportSnapshotCut calls without a TOCTOU re-read).
func InstallSnapshotCut(
	ctx context.Context,
	backend objstore.Backend,
	prefix string,
	dstDir string,
) (manifest *objstore.SnapshotManifest, wm Watermark, etag string, err error) {
	manifest, etag, err = objstore.RestoreSnapshot(ctx, backend, prefix, dstDir)
	if err != nil {
		return nil, Watermark{}, "", err
	}
	wm = Watermark{
		PartitionID: manifest.PartitionID,
		Epoch:       manifest.ConsensusEpoch,
		Term:        manifest.ConsensusTerm,
		Index:       manifest.ConsensusIndex,
	}
	if err := validateWatermark(wm); err != nil {
		_ = os.RemoveAll(dstDir)
		return nil, Watermark{}, "", err
	}
	return manifest, wm, etag, nil
}
