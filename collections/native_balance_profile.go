package collections

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"sort"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/cowbtree"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/txnhistory"
)

type nativeBalanceProfileMutation struct {
	name        string
	incarnation uint64
	profile     CompressionBalanceProfile
	bootstrap   *nativeEngineVersion
	meta        CollectionMeta
	custody     *nativeMutationCustody
	admit       func(uint64) error
}

func (p *nativeBalanceProfileMutation) PrepareNativePublication(latest backenddb.NativeSemanticState, exact *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
	base, ok := latest.(*nativeEngineVersion)
	if latest == nil {
		base = p.bootstrap
		ok = base != nil
	}
	if !ok || exact == nil {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrNativeSemanticUnsupported
	}
	old, found := base.names.Get(p.name)
	if !found || old.incarnation != p.incarnation {
		return backenddb.NativeFinalizedPublication{}, backenddb.ErrConcurrentModification
	}
	baseMeta := *old.schema.meta
	newMeta, err := computeUpdatedBalanceProfileMeta(baseMeta, p.profile)
	if err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	if sameCollectionMeta(baseMeta, newMeta) {
		next, prepErr := prepareNativeCommandWALNoop(base)
		if prepErr != nil {
			return backenddb.NativeFinalizedPublication{}, prepErr
		}
		p.meta = newMeta
		return backenddb.NativeFinalizedPublication{State: next}, nil
	}
	if err := nativeIndexSchemaScratch(newMeta, nil, p.admit); err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	encoded, err := encodeNormalizedCollectionMeta(newMeta)
	if err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	effects, err := nativeBalanceProfileCatalogEffects(newMeta.Name, encoded, old.incarnation, base.nextIncarnation, p.admit)
	if err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	next, err := prepareNativeBalanceProfileReplacement(base, old, newMeta, effects)
	if err != nil {
		return backenddb.NativeFinalizedPublication{State: next}, err
	}
	collection, _ := next.collections.Get(old.incarnation)
	(nativeCollectionLifetime{}).Retain(collection)
	p.custody.adoptCollection(collection)
	p.meta = newMeta
	return backenddb.NativeFinalizedPublication{State: next}, nil
}

func computeUpdatedBalanceProfileMeta(baseMeta CollectionMeta, profile CompressionBalanceProfile) (CollectionMeta, error) {
	if baseMeta.Options.ColumnStore == nil && baseMeta.Options.ColumnSidecars == nil {
		return CollectionMeta{}, fmt.Errorf("collections: collection %q has no column_store or column_sidecars configuration", baseMeta.Name)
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
		return CollectionMeta{}, err
	}
	if baseMeta.Options.ColumnStore != nil && newMeta.Options.ColumnStore != nil &&
		baseMeta.Options.ColumnStore.SchemaHash != newMeta.Options.ColumnStore.SchemaHash &&
		baseMeta.Options.ColumnStore.ActiveManifest != nil {
		return CollectionMeta{}, fmt.Errorf("collections: changing balance profile on %q from %s to %s would change column_store schema_hash (%x -> %x) with an active manifest",
			baseMeta.Name,
			baseMeta.Options.ColumnStore.BalanceProfile,
			profile,
			baseMeta.Options.ColumnStore.SchemaHash,
			newMeta.Options.ColumnStore.SchemaHash,
		)
	}
	return newMeta, nil
}

func nativeBalanceProfileCatalogEffects(name string, encoded []byte, incarnation, nextIncarnation uint64, admit func(uint64) error) ([]memtable.COWMutation, error) {
	identity, err := nativeCatalogIdentityRecord(incarnation, false)
	if err != nil {
		return nil, err
	}
	counter, err := nativeCatalogIdentityRecord(nextIncarnation, true)
	if err != nil {
		return nil, err
	}
	if err = admitNativeInsertArray(3, uint64(unsafe.Sizeof(memtable.COWMutation{})), admit); err != nil {
		return nil, err
	}
	effects := make([]memtable.COWMutation, 0, 3)
	add := func(key string, value []byte) error {
		if e := admit(uint64(len(key)) + uint64(len(value))); e != nil {
			return e
		}
		effects = append(effects, memtable.COWMutation{Key: []byte(key), Value: value, Flags: node.FlagInline})
		return nil
	}
	if err = add(systemCollectionMetaKey(name), encoded); err != nil {
		return nil, err
	}
	if err = add(nativeCatalogIncarnationPrefix+name, bytes.Clone(identity[:])); err != nil {
		return nil, err
	}
	if err = add(nativeCatalogNextIncarnationKey, bytes.Clone(counter[:])); err != nil {
		return nil, err
	}
	sort.Slice(effects, func(i, j int) bool { return bytes.Compare(effects[i].Key, effects[j].Key) < 0 })
	return effects, nil
}

func prepareNativeBalanceProfileReplacement(base *nativeEngineVersion, old *nativeCollectionState, meta CollectionMeta, effects []memtable.COWMutation) (next *nativeEngineVersion, resultErr error) {
	scratch, err := newNativeEnginePreparation(base, 1, 0, base.allocator)
	if err != nil {
		return nil, err
	}
	p := scratch.preparation
	defer func() {
		p.sealPrivateBuilders(scratch)
		p = nil
		work := scratch.Release()
		scratch = nil
		resultErr = joinErrors(resultErr, finishPrivateNative(work))
	}()
	admit := func(n uint64) (cowbtree.OwnedMapLease, error) { return base.allocator.AdmitNativeBytes(n) }
	p.schema, err = newNativeSchemaState(&meta, admit)
	if err != nil {
		return nil, err
	}
	p.domainBuilder, err = cowbtree.NewOwnedMapBuilder(old.domains, 0, nativeDomainLifetime{}, admit)
	if err != nil {
		return nil, err
	}
	p.pendingDomainBuilder, err = cowbtree.NewOwnedMapBuilder(old.pending, 0, nativeDomainLifetime{}, admit)
	if err != nil {
		return nil, err
	}
	p.domains, p.pendingDomains = p.domainBuilder.Seal(), p.pendingDomainBuilder.Seal()
	p.domainBuilder, p.pendingDomainBuilder = nil, nil
	collection, err := newNativeCollectionState(old.incarnation, old.documentGeneration, p.schema, p.domains, p.pendingDomains, admit)
	if err != nil {
		return nil, err
	}
	collection.pendingTextBackfill = old.pendingTextBackfill
	p.schema, p.domains, p.pendingDomains = nil, nil, nil
	p.ownedCollections = append(p.ownedCollections, collection)
	return prepareNativeCatalogReplacement(base, old, collection, effects)
}

func (c *Collection) nativeSetBalanceProfile(ctx context.Context, profile CompressionBalanceProfile) (resultErr error) {
	if c.manager == nil || c.manager.isClosing() {
		return backenddb.ErrClosed
	}
	if err := c.nativeJSON.db.PrepareNativeProducer(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.manager == nil || c.manager.isClosing() {
		return backenddb.ErrClosed
	}
	unlockSchema, err := c.lockCollectionSchemaWriteWithContext(ctx)
	if err != nil {
		return err
	}
	defer unlockSchema()

	unlockVector := c.lockVectorIndexMutation()
	defer unlockVector()

	m := c.nativeJSON
	m.mu.Lock()
	defer m.mu.Unlock()

	read, err := c.captureNativeRead()
	if err != nil {
		return err
	}
	defer func() { resultErr = joinErrors(resultErr, read.Close()) }()

	baseMeta := read.meta
	newMeta, err := computeUpdatedBalanceProfileMeta(baseMeta, profile)
	if err != nil {
		return err
	}
	if sameCollectionMeta(baseMeta, newMeta) {
		c.setMeta(newMeta)
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	base := read.engine
	lease, err := base.allocator.AdmitNativeBytes(0)
	if err != nil {
		return err
	}
	var charge uint64
	admit := func(n uint64) error {
		n = memtable.COWAllocationCharge(n)
		if n > ^uint64(0)-charge {
			return memtable.ErrCOWCapacity
		}
		if e := lease.Resize(charge + n); e != nil {
			return e
		}
		charge += n
		return nil
	}
	defer lease.Close()

	if err = admit(uint64(unsafe.Sizeof(nativeBalanceProfileMutation{}))); err != nil {
		return err
	}
	if err = admit(uint64(unsafe.Sizeof(backenddb.NativePreparedPublication{})) + uint64(unsafe.Sizeof(backenddb.CommandWALIntent{})) + uint64(unsafe.Sizeof(txnhistory.Effect{})) + uint64(unsafe.Sizeof(txnhistory.Dependency{})) + uint64(len(c.name))); err != nil {
		return err
	}
	backing, err := nativeSchemaBackingCharge(reflect.ValueOf(&newMeta), 0)
	if err != nil {
		return err
	}
	if err = admit(backing); err != nil {
		return err
	}
	payload, err := commitlog.EncodeCatalogCollectionBalanceProfilePayload(commitlog.CatalogCollectionBalanceProfilePayload{
		Collection:     c.name,
		BalanceProfile: uint8(profile),
	})
	if err != nil {
		return err
	}
	if err = admit(uint64(len(payload))); err != nil {
		return err
	}
	custody, err := newNativeMutationCustody(0, 1, base.allocator)
	if err != nil {
		return err
	}
	logical := &nativeBalanceProfileMutation{
		name:        c.name,
		incarnation: read.collection.incarnation,
		profile:     profile,
		bootstrap:   base,
		meta:        newMeta,
		custody:     custody,
		admit:       admit,
	}
	changed := []txnhistory.Effect{{
		Namespace: txnhistory.Namespace{Kind: txnhistory.CatalogNamespace},
		Kind:      txnhistory.PointEffect,
		Key:       []byte(c.name),
	}}
	dependencies := []txnhistory.Dependency{changed[0]}
	publication := &backenddb.NativePreparedPublication{
		Basis:         read.capture.State(),
		StartSequence: read.capture.LogicalSequence(),
		Reprepare:     logical,
		Custody:       custody,
		Effects:       changed,
		Dependencies:  dependencies,
	}
	intent, err := m.db.NewTrustedCommandWALIntent(
		commitlog.CommandKindCatalogCollectionBalanceProfile,
		commitlog.CommandScopeCatalog,
		commitlog.PayloadFormatCatalogCollectionBalanceProfileV1,
		payload,
	)
	if err != nil {
		return joinErrors(err, cancelPrivateNativePublication(publication))
	}
	result, err := m.db.WriteNativePublication(publication, intent, false)
	if err != nil && (result.Assigned || result.LogicalInstalled) {
		err = commitAmbiguousError("native balance profile update completion", err)
	}
	if !result.Consumed {
		err = joinErrors(err, cancelPrivateNativePublication(publication))
	}
	if err == nil || result.LogicalInstalled {
		c.setMeta(logical.meta)
	}
	if err != nil {
		return err
	}
	return nil
}
