package replication

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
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

func verifyDBDirMatches(db *treedb.DB, dbDir string) error {
	openDir := strings.TrimSpace(db.Dir())
	if openDir == "" {
		return errors.New("replication: db has empty directory")
	}
	cleanOpen := filepath.Clean(openDir)
	cleanArg := filepath.Clean(dbDir)
	openInfo := db.DirInfo()
	if openInfo == nil || !openInfo.IsDir() {
		return fmt.Errorf("replication: open DB %q has no open-time directory identity", cleanOpen)
	}
	argInfo, err := os.Stat(cleanArg)
	if err != nil {
		return fmt.Errorf("replication: stat dbDir %q: %w", cleanArg, err)
	}
	if !os.SameFile(openInfo, argInfo) {
		return fmt.Errorf("replication: dbDir %q does not match open DB directory %q", cleanArg, cleanOpen)
	}
	return nil
}

func verifyPersistedWatermarkMatches(db *treedb.DB, keyPrefix string, wm Watermark) error {
	persistedMeta, hasCur, err := readPersistedWatermark(db, keyPrefix, wm.PartitionID)
	if err != nil {
		return err
	}
	if !hasCur {
		return fmt.Errorf("%w: partition %q has no persisted watermark (want %+v)", ErrWatermarkMismatch, wm.PartitionID, wm)
	}
	persistedWM := Watermark{
		PartitionID: wm.PartitionID,
		Epoch:       persistedMeta.epoch,
		Term:        persistedMeta.term,
		Index:       persistedMeta.index,
	}
	if persistedWM != wm {
		return fmt.Errorf("%w: partition %q persisted watermark %+v != requested %+v", ErrWatermarkMismatch, wm.PartitionID, persistedWM, wm)
	}
	return nil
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
	if err := verifyDBDirMatches(db, dbDir); err != nil {
		return nil, "", err
	}

	var keyPrefix string
	if opts.Applier != nil {
		if opts.Applier.db != db {
			return nil, "", errors.New("replication: opts.Applier does not match db")
		}
		if opts.KeyPrefix != "" {
			normPrefix, prefixErr := normalizeAndValidateKeyPrefix(opts.KeyPrefix)
			if prefixErr != nil {
				return nil, "", prefixErr
			}
			if normPrefix != opts.Applier.keyPrefix {
				return nil, "", fmt.Errorf("replication: opts.KeyPrefix %q does not match Applier KeyPrefix %q", normPrefix, opts.Applier.keyPrefix)
			}
		}
		keyPrefix = opts.Applier.keyPrefix
	} else {
		var prefixErr error
		keyPrefix, prefixErr = normalizeAndValidateKeyPrefix(opts.KeyPrefix)
		if prefixErr != nil {
			return nil, "", prefixErr
		}
	}

	var unlock func()
	if opts.Applier != nil {
		var lockErr error
		unlock, lockErr = acquirePartitionLock(ctx, db, keyPrefix, wm.PartitionID)
		if lockErr != nil {
			return nil, "", lockErr
		}
		defer unlock()
	}

	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	if err := verifyPersistedWatermarkMatches(db, keyPrefix, wm); err != nil {
		return nil, "", err
	}
	supportsCond := objstore.SupportsConditional(backend)
	if !supportsCond && objstore.SupportsConditionalThroughTransparent(backend) {
		return nil, "", fmt.Errorf("replication: backend wrapper hides ConditionalBackend over a conditional store: %w", errors.ErrUnsupported)
	}
	if strings.TrimSpace(opts.ExpectedETag) != "" && !supportsCond {
		return nil, "", fmt.Errorf("replication: ExpectedETag fencing requires objstore.ConditionalBackend: %w", errors.ErrUnsupported)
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

	// Re-verify the persisted watermark after staging (before publishing
	// <prefix>/manifest.json) so callers with opts.Applier == nil fail closed if
	// the partition advanced concurrently during checkpoint/upload.
	if err := verifyPersistedWatermarkMatches(db, keyPrefix, wm); err != nil {
		return nil, "", err
	}

	// Release the partition apply lock once the checkpoint and archive/segment
	// staging cut are complete so network manifest publication does not stall
	// subsequent applies on the partition.
	if unlock != nil {
		unlock()
	}

	if supportsCond {
		cond, ok := backend.(objstore.ConditionalBackend)
		if !ok {
			return nil, "", fmt.Errorf("replication: ExpectedETag fencing requires objstore.ConditionalBackend: %w", errors.ErrUnsupported)
		}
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
// objstore.RestoreSnapshotWithOptions into dstDir and returns the restored
// SnapshotManifest, its embedded consensus Watermark, and the manifest's
// observed ETag (for subsequent CAS-fenced ExportSnapshotCut calls without a
// TOCTOU re-read). Both manifest watermark format validation and persisted
// staged-DB watermark verification (using the default KeyPrefix) run BEFORE
// installing into dstDir.
func InstallSnapshotCut(
	ctx context.Context,
	backend objstore.Backend,
	prefix string,
	dstDir string,
) (manifest *objstore.SnapshotManifest, wm Watermark, etag string, err error) {
	return InstallSnapshotCutWithPrefix(ctx, backend, prefix, dstDir, "")
}

// InstallSnapshotCutWithPrefix behaves like InstallSnapshotCut, verifying the
// staged DB's persisted watermark under keyPrefix (defaulting to
// "__treedb_repl/" when empty) before atomically installing dstDir.
func InstallSnapshotCutWithPrefix(
	ctx context.Context,
	backend objstore.Backend,
	prefix string,
	dstDir string,
	keyPrefix string,
) (manifest *objstore.SnapshotManifest, wm Watermark, etag string, err error) {
	normKeyPrefix, err := normalizeAndValidateKeyPrefix(keyPrefix)
	if err != nil {
		return nil, Watermark{}, "", err
	}

	manifest, etag, err = objstore.RestoreSnapshotWithOptions(ctx, backend, prefix, dstDir, objstore.RestoreOptions{
		ValidateManifest: func(m *objstore.SnapshotManifest) error {
			return validateWatermark(Watermark{
				PartitionID: m.PartitionID,
				Epoch:       m.ConsensusEpoch,
				Term:        m.ConsensusTerm,
				Index:       m.ConsensusIndex,
			})
		},
		ValidateStagedDir: func(stagedDir string, m *objstore.SnapshotManifest) error {
			wantWM := Watermark{
				PartitionID: m.PartitionID,
				Epoch:       m.ConsensusEpoch,
				Term:        m.ConsensusTerm,
				Index:       m.ConsensusIndex,
			}
			roDB, openErr := treedb.Open(treedb.Options{
				Dir:      stagedDir,
				ReadOnly: true,
			})
			if openErr != nil {
				return fmt.Errorf("replication: open staged snapshot read-only: %w", openErr)
			}
			verifyErr := verifyPersistedWatermarkMatches(roDB, normKeyPrefix, wantWM)
			closeErr := roDB.Close()
			if verifyErr != nil {
				return verifyErr
			}
			if closeErr != nil {
				return fmt.Errorf("replication: close staged snapshot read-only: %w", closeErr)
			}
			return nil
		},
	})
	if err != nil {
		return nil, Watermark{}, "", err
	}
	wm = Watermark{
		PartitionID: manifest.PartitionID,
		Epoch:       manifest.ConsensusEpoch,
		Term:        manifest.ConsensusTerm,
		Index:       manifest.ConsensusIndex,
	}
	return manifest, wm, etag, nil
}
