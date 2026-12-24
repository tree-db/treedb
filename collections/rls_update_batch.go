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
	)
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() {
			rlsMu.Lock()
			defer rlsMu.Unlock()
			if mat != nil {
				_ = mat.Close()
				mat = nil
			}
		}()
		if hook := testUpdateBatchContextAfterMaterializerHook; hook != nil {
			hook()
		}
	}

	isMissingTemplateErr := func(err error) bool {
		return err != nil && format == DocumentFormatTemplateV1 &&
			(errors.Is(err, errTemplateV1TemplateNotFound) || errors.Is(err, errTemplateV1MissingTemplateRoot))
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

	materializeLocked := func(doc []byte) ([]byte, DocumentFormat, error) {
		evalDoc, evalFormat, mErr := c.materializeRLSDoc(doc, format, mat, &jsonScratch)
		if isMissingTemplateErr(mErr) {
			if refreshErr := refreshMaterializerLocked(); refreshErr == nil {
				evalDoc, evalFormat, mErr = c.materializeRLSDoc(doc, format, mat, &jsonScratch)
			}
		}
		return evalDoc, evalFormat, mErr
	}

	checkPreimage := func(current []byte) error {
		rlsMu.Lock()
		defer rlsMu.Unlock()
		evalDoc, evalFormat, mErr := materializeLocked(current)
		if mErr != nil {
			return mErr
		}
		return c.checkRLSMutatePreimageWithMaterializer(ctx, p, policy, evalFormat, evalDoc, nil, nil, errRLSHiddenTarget)
	}

	checkWrite := func(replacement []byte) error {
		rlsMu.Lock()
		defer rlsMu.Unlock()
		evalDoc, evalFormat, mErr := materializeLocked(replacement)
		if mErr != nil {
			return mErr
		}
		return c.checkRLSWriteWithMaterializer(ctx, p, policy, evalFormat, evalDoc, nil, nil)
	}

	wrapped := make([]UpdateBatchItem, len(items))
	for i := range items {
		orig := items[i]
		wrapped[i] = UpdateBatchItem{
			DocumentID: orig.DocumentID,
			Update: func(current []byte) ([]byte, bool, error) {
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						return nil, false, err
					}
				}
				if preErr := checkPreimage(current); preErr != nil {
					return nil, false, preErr
				}

				replacement, changed, err := orig.Update(current)
				if err != nil || !changed {
					return replacement, changed, err
				}
				if writeErr := checkWrite(replacement); writeErr != nil {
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
	return results, nil
}
