package collections

import (
	"context"
	"errors"
	"fmt"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/iterator"
)

// SetBalanceProfile durably updates the collection's semantic compression
// balance profile in CollectionMeta (ColumnStore.BalanceProfile and/or
// ColumnSidecars.BalanceProfile) and updates the in-memory cached metadata and
// catalog immediately.
//
// It does not rewrite existing typed-column parts; subsequent flushes observe
// the new profile and compaction converges existing parts to it.
func (c *Collection) SetBalanceProfile(ctx context.Context, profile CompressionBalanceProfile) error {
	return c.setBalanceProfileWithReplay(ctx, profile, nil)
}

func (c *Collection) setBalanceProfileWithReplay(ctx context.Context, profile CompressionBalanceProfile, replay *backenddb.CommandWALIntent) error {
	if c == nil {
		return errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !profile.Valid() {
		return fmt.Errorf("collections: unsupported balance profile %d", profile)
	}
	if c.nativeJSON != nil {
		return fmt.Errorf("%w: SetBalanceProfile is not supported on native collections", backenddb.ErrNativeSemanticUnsupported)
	}
	if c.db == nil {
		return errCollectionDBNil
	}

	unlockSchema, err := c.lockCollectionSchemaWriteWithContext(ctx)
	if err != nil {
		return err
	}
	defer unlockSchema()

	unlockAdmission := c.lockVectorIndexSynchronousPublicationAdmission()
	defer unlockAdmission()

	unlockMutation, err := c.lockMutationWithContext(ctx)
	if err != nil {
		return err
	}
	defer unlockMutation.Unlock()

	if err := c.flushBufferedWritesWithVectorAdmissionLocked(); err != nil {
		return err
	}

	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return backenddb.ErrClosed
	}
	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	_ = snap.Close()
	if err != nil {
		return err
	}
	if catalog == nil {
		return errCollectionNotFound
	}
	if err := rejectCatalogRootOverlaysForWrite(catalog); err != nil {
		return err
	}

	baseMeta := catalog.meta
	if baseMeta.Options.ColumnStore == nil && baseMeta.Options.ColumnSidecars == nil {
		return fmt.Errorf("collections: collection %q has no column_store or column_sidecars configuration", baseMeta.Name)
	}

	nextMeta := *baseMeta.copy()
	if nextMeta.Options.ColumnStore != nil {
		nextMeta.Options.ColumnStore.BalanceProfile = profile
	}
	if nextMeta.Options.ColumnSidecars != nil {
		nextMeta.Options.ColumnSidecars.BalanceProfile = profile
	}
	newMeta, err := normalizeCollectionMeta(nextMeta)
	if err != nil {
		return err
	}
	if baseMeta.Options.ColumnStore != nil && newMeta.Options.ColumnStore != nil &&
		baseMeta.Options.ColumnStore.SchemaHash != newMeta.Options.ColumnStore.SchemaHash &&
		baseMeta.Options.ColumnStore.ActiveManifest != nil {
		return fmt.Errorf("collections: changing balance profile on %q from %s to %s would change column_store schema_hash (%x -> %x) with an active manifest",
			baseMeta.Name,
			baseMeta.Options.ColumnStore.BalanceProfile,
			profile,
			baseMeta.Options.ColumnStore.SchemaHash,
			newMeta.Options.ColumnStore.SchemaHash,
		)
	}
	if sameCollectionMeta(baseMeta, newMeta) {
		if replay != nil {
			if err := c.withCommandWALPublishCoordinatorForIntent(replay, func() error {
				return c.db.PublishStagedCommandWALNoop(replay, false)
			}); err != nil {
				return err
			}
		}
		c.setMeta(newMeta)
		return nil
	}

	encodedMeta, err := encodeCollectionMeta(newMeta)
	if err != nil {
		return err
	}
	var newSystemRoot uint64
	if c.db.CommandWALEnabled() || replay != nil {
		intent := replay
		if intent == nil {
			intent, err = c.newCatalogBalanceProfileCommandWALIntent(baseMeta.Name, profile)
			if err != nil {
				return err
			}
		}
		err = c.withCommandWALPublishCoordinatorForIntent(intent, func() error {
			var publishErr error
			newSystemRoot, _, publishErr = c.db.PublishStagedOrderedRootDeltaGroupWithPreflightCommandWALContextAndSystemDeltaBuilder(
				nil,
				nil,
				intent,
				func(_ backenddb.CommandWALPublishContext, _ []uint64) (iterator.UnsafeIterator, error) {
					return c.buildSchemaOnlySystemDeltaIterator(baseMeta, encodedMeta, nil)
				},
			)
			return publishErr
		})
	} else {
		newSystemRoot, _, err = c.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
			return c.buildSchemaOnlySystemDeltaIterator(baseMeta, encodedMeta, nil)
		})
	}
	if err != nil {
		return err
	}
	c.setMeta(newMeta)
	nextCatalog := cloneCatalogAfterSchemaChange(catalog, newMeta, nil, nil)
	c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
	c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
	return nil
}

func (c *Collection) newCatalogBalanceProfileCommandWALIntent(collection string, profile CompressionBalanceProfile) (*backenddb.CommandWALIntent, error) {
	payload, err := commitlog.EncodeCatalogCollectionBalanceProfilePayload(commitlog.CatalogCollectionBalanceProfilePayload{
		Collection:     collection,
		BalanceProfile: uint8(profile),
	})
	if err != nil {
		return nil, err
	}
	return c.db.NewCommandWALIntent(
		commitlog.CommandKindCatalogCollectionBalanceProfile,
		commitlog.CommandScopeCatalog,
		commitlog.PayloadFormatCatalogCollectionBalanceProfileV1,
		payload,
	)
}

func replayCatalogCollectionBalanceProfileCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	p, err := commitlog.DecodeCatalogCollectionBalanceProfilePayload(env.Payload)
	if err != nil {
		return err
	}
	profile := CompressionBalanceProfile(p.BalanceProfile)
	if !profile.Valid() {
		return commitlog.ErrCorrupt
	}
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()
	col, err := manager.OpenCollection(p.Collection)
	if err != nil {
		return err
	}
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	return col.setBalanceProfileWithReplay(context.Background(), profile, intent)
}
