package collections

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// testUpdateBatchContextAfterMaterializerHook is an internal test hook invoked
// after UpdateBatchContext opens its initial TemplateV1 materializer and before
// updateBatchUnchecked acquires its batch snapshot.
var testUpdateBatchContextAfterMaterializerHook func()

// UpdateBatchContext updates multiple existing documents atomically while
// enforcing engine-level Row-Level Security when enabled on c:
//   - With a bypass principal (or when RLS is disabled), all items execute in a
//     single atomic UpdateBatch commit with zero per-document commit overhead.
//   - With a tenant-scoped principal, every matched document must satisfy
//     ReadPredicate before its update callback runs (hidden cross-tenant targets
//     are skipped with Matched=false, Modified=false to avoid leaking existence),
//     and every modified replacement must satisfy WriteCheck before commit.
func (c *Collection) UpdateBatchContext(ctx context.Context, items []UpdateBatchItem) ([]UpdateBatchResult, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if !c.RLSEnabled() {
		return c.updateBatchUnchecked(items)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if bypass || len(items) == 0 {
		return c.updateBatchUnchecked(items)
	}
	for i, item := range items {
		if item.Update == nil {
			return nil, &UpdateBatchItemError{
				Index: i,
				Err:   errors.New("collections: update callback is nil"),
			}
		}
	}

	format := c.rlsDocFormat()
	var (
		rlsMu       sync.Mutex
		mat         *StoredDocumentJSONMaterializer
		jsonScratch []byte
		hidden      = make([]bool, len(items))
	)
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() {
			rlsMu.Lock()
			if mat != nil {
				_ = mat.Close()
				mat = nil
			}
			rlsMu.Unlock()
		}()
		if hook := testUpdateBatchContextAfterMaterializerHook; hook != nil {
			hook()
		}
	}

	isRetriableTemplateLookupErr := func(err error) bool {
		if err == nil || format != DocumentFormatTemplateV1 {
			return false
		}
		if errors.Is(err, errRLSHiddenTarget) || errors.Is(err, ErrRLSDenied) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return false
		}
		return true
	}

	refreshMaterializerLocked := func() error {
		fresh, mErr := c.NewStoredDocumentJSONMaterializer()
		if mErr != nil {
			return mErr
		}
		if mat != nil {
			_ = mat.Close()
		}
		mat = fresh
		return nil
	}

	wrapped := make([]UpdateBatchItem, len(items))
	for i := range items {
		idx := i
		orig := items[i]
		wrapped[i] = UpdateBatchItem{
			DocumentID: orig.DocumentID,
			Update: func(current []byte) ([]byte, bool, error) {
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						return nil, false, err
					}
				}
				rlsMu.Lock()
				hidden[idx] = false
				preErr := c.checkRLSMutatePreimageWithMaterializer(ctx, p, policy, format, current, mat, &jsonScratch, errRLSHiddenTarget)
				if isRetriableTemplateLookupErr(preErr) {
					if refreshErr := refreshMaterializerLocked(); refreshErr == nil {
						preErr = c.checkRLSMutatePreimageWithMaterializer(ctx, p, policy, format, current, mat, &jsonScratch, errRLSHiddenTarget)
					}
				}
				if preErr != nil {
					if errors.Is(preErr, errRLSHiddenTarget) {
						hidden[idx] = true
						rlsMu.Unlock()
						return current, false, nil
					}
					rlsMu.Unlock()
					return nil, false, preErr
				}
				rlsMu.Unlock()

				replacement, changed, err := orig.Update(current)
				if err != nil || !changed {
					return replacement, changed, err
				}
				rlsMu.Lock()
				writeErr := c.checkRLSWriteWithMaterializer(ctx, p, policy, format, replacement, mat, &jsonScratch)
				if isRetriableTemplateLookupErr(writeErr) {
					if refreshErr := refreshMaterializerLocked(); refreshErr == nil {
						writeErr = c.checkRLSWriteWithMaterializer(ctx, p, policy, format, replacement, mat, &jsonScratch)
					}
				}
				rlsMu.Unlock()
				if writeErr != nil {
					return nil, false, writeErr
				}
				return replacement, true, nil
			},
		}
	}

	results, err := c.updateBatchUnchecked(wrapped)
	if err != nil {
		return nil, err
	}
	if len(results) != len(items) {
		return nil, fmt.Errorf("collections: update batch result count %d does not match input length %d", len(results), len(items))
	}
	rlsMu.Lock()
	for i, isHidden := range hidden {
		if isHidden {
			results[i] = UpdateBatchResult{}
		}
	}
	rlsMu.Unlock()
	return results, nil
}
