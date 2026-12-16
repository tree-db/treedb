package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"strings"

	"treedb.dev/engine/batch"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
)

// A schema transition changes scalar, vector, or text indexes only. In
// particular a malformed catalog frame cannot change storage interpretation,
// collection identity, or typed/columnar configuration through this command.
func decodeNativeIndexMutation(payload []byte) (commitlog.CatalogIndexMutationPayload, CollectionMeta, CollectionMeta, error) {
	p, err := commitlog.DecodeCatalogIndexMutationPayload(payload)
	if err != nil {
		return p, CollectionMeta{}, CollectionMeta{}, err
	}
	before, err := decodeCollectionMeta(p.BeforeMetadata)
	if err != nil {
		return p, before, CollectionMeta{}, err
	}
	after, err := decodeCollectionMeta(p.Metadata)
	if err != nil {
		return p, before, after, err
	}
	if before.Name != p.Collection || after.Name != p.Collection {
		return p, before, after, backenddb.ErrNativeSemanticUnsupported
	}
	before, err = nativeJSONMeta(before)
	if err != nil {
		return p, before, after, err
	}
	after, err = nativeJSONMeta(after)
	if err != nil {
		return p, before, after, err
	}
	same := before
	same.Indexes = after.Indexes
	same.VectorIndexes = after.VectorIndexes
	same.TextIndexes = after.TextIndexes
	same, err = nativeJSONMeta(same)
	if err != nil {
		return p, before, after, err
	}
	if !sameCollectionMeta(same, after) {
		return p, before, after, backenddb.ErrNativeSemanticUnsupported
	}
	if !reflect.DeepEqual(before.TextIndexes, after.TextIndexes) {
		if before.Options.ColumnStore != nil || after.Options.ColumnStore != nil || !nativeTextDocumentFormat(after.Options.DocumentFormat) {
			return p, before, after, backenddb.ErrNativeSemanticUnsupported
		}
		for _, def := range after.TextIndexes {
			if prev, existed := findTextIndex(before.TextIndexes, def.Name); !existed || !reflect.DeepEqual(prev, def) {
				normalizedDef, normErr := normalizeTextIndexDefinition(def)
				if normErr != nil || normalizedDef.Version != TextIndexVersionV2 {
					return p, before, after, backenddb.ErrNativeSemanticUnsupported
				}
			}
		}
	}
	if before.Options.ColumnStore != nil && !nativeIndexSubsetRemoval(before.Indexes, after.Indexes) {
		return p, before, after, backenddb.ErrNativeSemanticUnsupported
	}
	return p, before, after, nil
}

func replayBuildTextIndexDomains(
	snapshot *backenddb.Snapshot,
	token backenddb.StateToken,
	after CollectionMeta,
	addedTextDefs []TextIndexDefinition,
	noAdmission func(uint64) error,
) ([]nativeJSONDomainChange, error) {
	if len(addedTextDefs) == 0 {
		return nil, nil
	}
	primaryName := collectionPrimaryRootName(after.Name)
	if _, err := snapshot.GetAtRoot(token.SystemRootPageID, []byte(systemCollectionRootOverlayKey(primaryName))); err == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	} else if !errors.Is(err, tree.ErrKeyNotFound) {
		return nil, err
	}
	primaryRoot := uint64(0)
	if encoded, err := snapshot.GetAtRoot(token.SystemRootPageID, []byte(systemCollectionRootKey(primaryName))); err == nil {
		primaryRoot, err = decodeRootID(encoded)
		if err != nil {
			return nil, err
		}
	} else if !errors.Is(err, tree.ErrKeyNotFound) {
		return nil, err
	}
	roots := map[string]uint64{primaryName: primaryRoot}
	opts, err := collectionPlannerOptions(after)
	if err != nil {
		return nil, err
	}
	if normalizedDocumentFormat(after.Options.DocumentFormat) == DocumentFormatTemplateV1 {
		templateName := collectionTemplateRootName(after.Name)
		if _, err = snapshot.GetAtRoot(token.SystemRootPageID, []byte(systemCollectionRootOverlayKey(templateName))); err == nil {
			return nil, backenddb.ErrNativeSemanticUnsupported
		} else if !errors.Is(err, tree.ErrKeyNotFound) {
			return nil, err
		}
		templateRoot := uint64(0)
		if encoded, err := snapshot.GetAtRoot(token.SystemRootPageID, []byte(systemCollectionRootKey(templateName))); err == nil {
			templateRoot, err = decodeRootID(encoded)
			if err != nil {
				return nil, err
			}
		} else if !errors.Is(err, tree.ErrKeyNotFound) {
			return nil, err
		}
		roots[templateName] = templateRoot
		opts.templateResolver = &templateV1SnapshotResolver{snap: snapshot, rootID: templateRoot}
	}
	catalog := newCollectionCatalog(after, roots)
	var out []nativeJSONDomainChange
	for _, def := range addedTextDefs {
		part, err := func() ([]nativeJSONDomainChange, error) {
			plan, err := buildCreateTextIndexBackfillPlan(snapshot, catalog, def, opts)
			if err != nil {
				return nil, err
			}
			defer resetCollectionTables(plan.tables)
			return nativeTextTables(plan.rootNames, plan.policies, plan.tables, noAdmission)
		}()
		if err != nil {
			return nil, err
		}
		for i := range part {
			if len(part[i].entries) == 0 {
				continue
			}
			part[i].name = strings.TrimPrefix(part[i].name, after.Name+"/")
			out = append(out, part[i])
		}
	}
	return out, nil
}

// Startup rebuilds index domains from the exact preceding physical cut and
// publishes schema and all roots together through its ORIGINAL replay group.
func replayNativeIndexMutation(db *backenddb.DB, env commitlog.CommandEnvelope) (resultErr error) {
	p, before, after, err := decodeNativeIndexMutation(env.Payload)
	if err != nil {
		return err
	}
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	if err = db.ValidateCommandWALReplayOperationV1(intent); err != nil {
		return err
	}
	snapshot := db.AcquireSnapshot()
	if snapshot == nil {
		return backenddb.ErrClosed
	}
	defer func() { resultErr = errors.Join(resultErr, snapshot.Close()) }()
	token, ok := snapshot.StateToken()
	if !ok {
		return backenddb.ErrClosed
	}
	encoded, err := snapshot.GetAtRoot(token.SystemRootPageID, []byte(systemCollectionMetaKey(p.Collection)))
	if err != nil {
		return err
	}
	actual, err := decodeCollectionMeta(encoded)
	if err != nil {
		return err
	}
	if !nativeIndexLogicalMetaEqual(actual, before) {
		return backenddb.ErrConcurrentModification
	}
	encoded, err = snapshot.GetAtRoot(token.SystemRootPageID, []byte(nativeCatalogIncarnationPrefix+p.Collection))
	if err != nil {
		return err
	}
	identity, err := nativeCatalogIdentityValue(encoded, false)
	if err != nil {
		return err
	}
	if identity != p.Incarnation {
		return errNativeCatalogIdentity
	}
	encoded, err = snapshot.GetAtRoot(token.SystemRootPageID, []byte(nativeCatalogNextIncarnationKey))
	if err != nil {
		return err
	}
	counter, err := nativeCatalogIdentityValue(encoded, true)
	if err != nil {
		return err
	}
	noAdmission := func(uint64) error { return nil }
	pureDrop := nativeIndexSubsetRemoval(before.Indexes, after.Indexes)
	metadata := p.Metadata
	if before.Options.ColumnStore != nil {
		// Earlier canonical typed members may have materialized more physical
		// history during startup than was sealed when this frame was appended.
		// The command changes declarations only; retain that original history.
		after.Options.ColumnStore = actual.Options.ColumnStore
		metadata, err = encodeNormalizedCollectionMeta(after)
		if err != nil {
			return err
		}
	}
	var domains []nativeJSONDomainChange
	if !pureDrop && !reflect.DeepEqual(before.Indexes, after.Indexes) {
		root := uint64(0)
		encoded, err = snapshot.GetAtRoot(token.SystemRootPageID, []byte(systemCollectionRootKey(collectionPrimaryRootName(p.Collection))))
		if err == nil {
			root, err = decodeRootID(encoded)
		} else if errors.Is(err, tree.ErrKeyNotFound) {
			err = nil
		}
		if err != nil {
			return err
		}
		if _, err = snapshot.GetAtRoot(token.SystemRootPageID, []byte(systemCollectionRootOverlayKey(collectionPrimaryRootName(p.Collection)))); err == nil {
			return backenddb.ErrNativeSemanticUnsupported
		} else if !errors.Is(err, tree.ErrKeyNotFound) {
			return err
		}
		// Startup's original transport/construction scope owns these temporary rows,
		// as in aggregate replay; no live COW budget or second allocator is created.
		var rows nativeJSONRows
		if root != 0 {
			it, e := snapshot.IteratorAtRoot(root, nil, nil)
			if e != nil {
				return e
			}
			e = func() (ret error) {
				defer func() { ret = errors.Join(ret, it.Close()) }()
				for ; it.Valid(); it.Next() {
					if it.IsDeleted() {
						continue
					}
					id := bytes.Clone(it.UnsafeKey())
					doc := it.ValueCopy(nil)
					if e := it.Error(); e != nil {
						return e
					}
					row, e := rows.touch(id, func([]byte) ([]byte, error) { return nil, nil }, noAdmission)
					if e != nil {
						return e
					}
					row.current = doc
				}
				return it.Error()
			}()
			if e != nil {
				return e
			}
		}
		var resolver templateV1Resolver
		if normalizedDocumentFormat(after.Options.DocumentFormat) == DocumentFormatTemplateV1 {
			if _, err = snapshot.GetAtRoot(token.SystemRootPageID, []byte(systemCollectionRootOverlayKey(collectionTemplateRootName(p.Collection)))); err == nil {
				return backenddb.ErrNativeSemanticUnsupported
			} else if !errors.Is(err, tree.ErrKeyNotFound) {
				return err
			}
			templateRoot := uint64(0)
			encoded, err = snapshot.GetAtRoot(token.SystemRootPageID, []byte(systemCollectionRootKey(collectionTemplateRootName(p.Collection))))
			if err == nil {
				templateRoot, err = decodeRootID(encoded)
			} else if errors.Is(err, tree.ErrKeyNotFound) {
				err = nil
			}
			if err != nil {
				return err
			}
			resolver = &templateV1SnapshotResolver{snap: snapshot, rootID: templateRoot}
		}
		plan, _, _, err := nativeJSONFinalRowsResolved(p.Collection, after, &rows, noAdmission, nil, updateBatchModeAny, resolver)
		if err != nil {
			return err
		}
		primary := make([]memtable.COWMutation, len(plan.primaryEntries))
		domains, _, err = extractNativeInsertEffects(p.Collection, p.Incarnation, plan, primary, noAdmission)
		if err != nil {
			return err
		}
	}
	var addedTextDefs []TextIndexDefinition
	for _, def := range after.TextIndexes {
		if prev, existed := findTextIndex(before.TextIndexes, def.Name); !existed || !reflect.DeepEqual(prev, def) {
			addedTextDefs = append(addedTextDefs, def)
		}
	}
	if len(addedTextDefs) > 0 {
		textDomains, err := replayBuildTextIndexDomains(snapshot, token, after, addedTextDefs, noAdmission)
		if err != nil {
			return err
		}
		domains = append(domains, textDomains...)
	}
	effects, err := nativeIndexCatalogEffects(before, after, metadata, p.Incarnation, counter, noAdmission)
	if err != nil {
		return err
	}
	capture, err := db.AcquireStableResourceCaptureLease()
	if err != nil {
		return err
	}
	defer capture.Release()
	group, err := db.BeginRootPublicationBuildGroupBorrowingLease(snapshot, capture)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, group.Close()) }()
	system := batch.New(nil, int(^uint(0)>>1))
	defer system.CloseWithoutPooling()
	for _, effect := range effects {
		if effect.Flags&node.FlagTombstone != 0 {
			err = system.Delete(effect.Key)
		} else {
			err = system.Set(effect.Key, effect.Value)
		}
		if err != nil {
			return err
		}
	}
	for _, domain := range domains {
		if !nativeIndexDomain(domain.name) && !nativeTextDomainDeclared(after, domain.name) {
			continue // Preserve original primary/template domains.
		}
		delta := batch.New(nil, int(^uint(0)>>1))
		var built uint64
		err = func() (ret error) {
			defer delta.CloseWithoutPooling()
			for _, entry := range domain.entries {
				if entry.Flags&node.FlagTombstone != 0 {
					ret = delta.Delete(entry.Key)
				} else {
					ret = delta.Set(entry.Key, entry.Value)
				}
				if ret != nil {
					return ret
				}
			}
			built, ret = group.BuildNativeOrderedRoot(backenddb.OrderedRootDeltaBatchPublishInput{StoragePolicy: domain.policy, Delta: delta})
			return ret
		}()
		if err != nil {
			return err
		}
		var value [8]byte
		binary.BigEndian.PutUint64(value[:], built)
		if err = system.Set([]byte(systemCollectionRootKey(p.Collection+"/"+domain.name)), value[:]); err != nil {
			return err
		}
	}
	// Explicit zero descriptors distinguish an empty new index from stale roots.
	if !pureDrop && !reflect.DeepEqual(before.Indexes, after.Indexes) {
		for _, index := range after.Indexes {
			found := false
			for _, d := range domains {
				found = found || d.name == "index/"+index.Name
			}
			if !found {
				if err = system.Set([]byte(systemCollectionRootKey(collectionSecondaryRootName(p.Collection, index.Name))), make([]byte, 8)); err != nil {
					return err
				}
			}
		}
	}
	for _, def := range addedTextDefs {
		for _, fullRoot := range collectionTextRootNamesForDefinition(after.Name, def) {
			rel := strings.TrimPrefix(fullRoot, after.Name+"/")
			found := false
			for _, d := range domains {
				if d.name == rel {
					found = true
					break
				}
			}
			if !found {
				if err = system.Set([]byte(systemCollectionRootKey(fullRoot)), make([]byte, 8)); err != nil {
					return err
				}
			}
		}
	}
	if err = group.BuildNativeSystemDelta(system); err != nil {
		return err
	}
	physical := db.NewPhysicalBatch().(*backenddb.Batch)
	defer func() { resultErr = errors.Join(resultErr, physical.Close()) }()
	if err = physical.AttachCatalogIndexReplayGroup(intent, group); err != nil {
		return err
	}
	return physical.WriteSync()
}
