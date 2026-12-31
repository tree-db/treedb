package collections

import (
	"strings"

	backenddb "treedb.dev/engine/db"
)

// listCollectionsBounded reads one complete logical cut, including pending
// catalog and schema changes. The immutable names directory is ordered and has
// an exact count, so a bounded list copies at most the requested schemas without
// scanning remaining names. A nil engine uses the existing full physical
// catalog import first. Returned metadata belongs to the caller.
func (m *NativeJSONManager) listCollectionsBounded(maxCollections int) (out []CollectionMeta, truncated bool, resultErr error) {
	if m == nil || m.db == nil {
		return nil, false, backenddb.ErrClosed
	}
	capture, err := m.db.CaptureNativeSemanticState()
	if err != nil {
		return nil, false, err
	}
	defer func() { resultErr = joinErrors(resultErr, capture.Close()) }()
	base, ok := capture.State().(*nativeEngineVersion)
	if capture.State() != nil && !ok {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	if base == nil {
		base, err = importNativeJSONCatalog(capture)
		if base != nil {
			defer func() {
				record := base.Release()
				base = nil
				resultErr = joinErrors(resultErr, finishPrivateNative(record))
			}()
		}
		if err != nil {
			return nil, false, err
		}
	}
	if base.names.Len() == 0 {
		return nil, false, nil
	}
	capHint := base.names.Len()
	if maxCollections > 0 && capHint > maxCollections {
		capHint = maxCollections
	}
	out = make([]CollectionMeta, 0, capHint)
	visited := 0
	base.names.Scan(func(_ string, collection *nativeCollectionState) bool {
		if maxCollections > 0 && visited >= maxCollections {
			return false
		}
		visited++
		if collection.schema.meta.PrivateStaging {
			return true
		}
		out = append(out, *collection.schema.meta.copy())
		return true
	})
	truncated = maxCollections > 0 && visited < base.names.Len()
	return out, truncated, nil
}

type privateStagingCatalogEntry struct {
	name        string
	incarnation uint64
}

func (m *NativeJSONManager) listPrivateStagingCatalogEntries() (out []privateStagingCatalogEntry, resultErr error) {
	if m == nil || m.db == nil {
		return nil, backenddb.ErrClosed
	}
	capture, err := m.db.CaptureNativeSemanticState()
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = joinErrors(resultErr, capture.Close()) }()
	base, ok := capture.State().(*nativeEngineVersion)
	if capture.State() != nil && !ok {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if base == nil {
		base, err = importNativeJSONCatalog(capture)
		if base != nil {
			defer func() {
				record := base.Release()
				base = nil
				resultErr = joinErrors(resultErr, finishPrivateNative(record))
			}()
		}
		if err != nil {
			return nil, err
		}
	}
	if base.names.Len() == 0 {
		return nil, nil
	}
	base.names.Scan(func(_ string, collection *nativeCollectionState) bool {
		if collection == nil || collection.schema == nil || collection.schema.meta == nil {
			return true
		}
		if collection.schema.meta.PrivateStaging && collection.incarnation != 0 {
			out = append(out, privateStagingCatalogEntry{
				name:        collection.schema.meta.Name,
				incarnation: collection.incarnation,
			})
		}
		return true
	})
	return out, nil
}

func (m *NativeJSONManager) hasPersistedRequiresRLSForScope(exact, scopePrefix string) bool {
	if m == nil || m.db == nil {
		return false
	}
	capture, err := m.db.CaptureNativeSemanticState()
	if err != nil {
		return false
	}
	defer func() { _ = capture.Close() }()
	base, ok := capture.State().(*nativeEngineVersion)
	if capture.State() != nil && !ok {
		return false
	}
	if base == nil {
		base, err = importNativeJSONCatalog(capture)
		if base != nil {
			defer func() {
				record := base.Release()
				base = nil
				_ = finishPrivateNative(record)
			}()
		}
		if err != nil {
			return false
		}
	}
	if base.names.Len() == 0 {
		return false
	}
	if exact != "" {
		col, found := base.names.Get(exact)
		return found && col != nil && col.schema != nil && col.schema.meta != nil && col.schema.meta.RequiresRLS
	}
	found := false
	visit := func(name string, collection *nativeCollectionState) bool {
		if scopePrefix != "" && !strings.HasPrefix(name, scopePrefix) {
			return false
		}
		if collection == nil || collection.schema == nil || collection.schema.meta == nil {
			return true
		}
		meta := collection.schema.meta
		if meta.RequiresRLS && !meta.PrivateStaging && (scopePrefix == "" || strings.HasPrefix(meta.Name, scopePrefix)) {
			found = true
			return false
		}
		return true
	}
	if scopePrefix != "" {
		base.names.Ascend(scopePrefix, visit)
	} else {
		base.names.Scan(visit)
	}
	return found
}
