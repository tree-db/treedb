package collections

import (
	"encoding/json"
	"errors"
	"sort"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
)

func (c *Collection) newCatalogCreateIndexCommandWALIntent(collection string, def IndexDefinition) (*backenddb.CommandWALIntent, error) {
	defJSON, err := json.Marshal(def)
	if err != nil {
		return nil, err
	}
	payload, err := commitlog.EncodeCatalogCollectionIndexMutationPayload(commitlog.CatalogCollectionIndexMutationPayload{
		Op:         commitlog.CatalogCollectionIndexMutationCreate,
		Collection: collection,
		IndexJSON:  defJSON,
	})
	if err != nil {
		return nil, err
	}
	return c.db.NewCommandWALIntent(
		commitlog.CommandKindCatalogCollectionIndexMutation,
		commitlog.CommandScopeCatalog,
		commitlog.PayloadFormatCatalogCollectionIndexMutationV1,
		payload,
	)
}

func (c *Collection) newCatalogDropIndexesCommandWALIntent(collection string, names map[string]struct{}, all bool) (*backenddb.CommandWALIntent, error) {
	op := commitlog.CatalogCollectionIndexMutationDropAll
	var sortedNames []string
	if !all {
		op = commitlog.CatalogCollectionIndexMutationDrop
		sortedNames = make([]string, 0, len(names))
		for name := range names {
			sortedNames = append(sortedNames, name)
		}
		sort.Strings(sortedNames)
	}
	payload, err := commitlog.EncodeCatalogCollectionIndexMutationPayload(commitlog.CatalogCollectionIndexMutationPayload{
		Op:         op,
		Collection: collection,
		Names:      sortedNames,
	})
	if err != nil {
		return nil, err
	}
	return c.db.NewCommandWALIntent(
		commitlog.CommandKindCatalogCollectionIndexMutation,
		commitlog.CommandScopeCatalog,
		commitlog.PayloadFormatCatalogCollectionIndexMutationV1,
		payload,
	)
}

func replayCatalogCollectionIndexMutationCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	p, err := commitlog.DecodeCatalogCollectionIndexMutationPayload(env.Payload)
	if err != nil {
		return err
	}
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()
	col, err := manager.openCollectionWithCommandWALIntent(p.Collection, intent)
	if err != nil {
		return err
	}
	switch p.Op {
	case commitlog.CatalogCollectionIndexMutationCreate:
		var def IndexDefinition
		if err := json.Unmarshal(p.IndexJSON, &def); err != nil {
			return err
		}
		unlockSchema := col.lockCollectionSchemaWrite()
		defer unlockSchema()
		_, err = col.createIndexOnceSchemaLockedWithReplay(def, intent)
		return err
	case commitlog.CatalogCollectionIndexMutationDrop:
		nameSet := make(map[string]struct{}, len(p.Names))
		for _, name := range p.Names {
			nameSet[name] = struct{}{}
		}
		_, err = col.dropIndexesWithReplay(nameSet, false, intent)
		return err
	case commitlog.CatalogCollectionIndexMutationDropAll:
		_, err = col.dropIndexesWithReplay(nil, true, intent)
		return err
	default:
		return commitlog.ErrCorrupt
	}
}
