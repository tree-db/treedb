package collections

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// rlsTerminalError wraps an RLS authorization or materialization error without
// exposing Unwrap so batch mutation retry classifiers (e.g. ErrConcurrentMutation)
// never re-execute a rejected policy hook. UpdateBatchContext unwraps it back
// to the caller's original error before returning.
type rlsTerminalError struct {
	err error
}

func (e *rlsTerminalError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func unwrapRLSTerminalError(err error) error {
	var itemErr *UpdateBatchItemError
	if errors.As(err, &itemErr) {
		var term *rlsTerminalError
		if errors.As(itemErr.Err, &term) {
			return &UpdateBatchItemError{Index: itemErr.Index, Err: term.err}
		}
	}
	var term *rlsTerminalError
	if errors.As(err, &term) {
		return term.err
	}
	return err
}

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

	checkPreparedWrite := func(prepared []byte, resolver templateV1Resolver) error {
		rlsMu.Lock()
		defer rlsMu.Unlock()
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return &rlsTerminalError{err: err}
			}
		}
		evalDoc := prepared
		evalFormat := format
		if format == DocumentFormatTemplateV1 && hasTemplateV1Magic(prepared, templateV1StoredMagic) {
			rawJSON, mErr := templateV1StoredDocumentJSON(prepared, resolver)
			if mErr != nil {
				return &rlsTerminalError{err: mErr}
			}
			evalDoc = rawJSON
			evalFormat = DocumentFormatJSON
		}
		if writeErr := c.checkRLSWriteWithMaterializer(ctx, p, policy, evalFormat, evalDoc, nil, nil); writeErr != nil {
			return &rlsTerminalError{err: writeErr}
		}
		return nil
	}

	wrapped := make([]UpdateBatchItem, len(items))
	for i := range items {
		orig := items[i]
		deferredCheck := false
		wrapped[i] = UpdateBatchItem{
			DocumentID: orig.DocumentID,
			Update: func(current []byte) ([]byte, bool, error) {
				deferredCheck = false
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						return nil, false, err
					}
				}
				if preErr := checkPreimage(current); preErr != nil {
					if errors.Is(preErr, errRLSHiddenTarget) {
						return nil, false, preErr
					}
					return nil, false, &rlsTerminalError{err: preErr}
				}

				replacement, changed, err := orig.Update(current)
				if err != nil || !changed {
					return replacement, changed, err
				}
				// Bare TD1H replacements reference templates that may be stored
				// or supplied by a later TD1I envelope in the same batch; defer
				// write-policy evaluation until after batch template preparation.
				if format == DocumentFormatTemplateV1 && hasTemplateV1Magic(replacement, templateV1InsertDocumentMagic) {
					deferredCheck = true
					return replacement, true, nil
				}
				if writeErr := checkWrite(replacement); writeErr != nil {
					return nil, false, &rlsTerminalError{err: writeErr}
				}
				return replacement, true, nil
			},
			checkPreparedReplacement: func(prepared []byte, resolver templateV1Resolver) error {
				if !deferredCheck {
					return nil
				}
				return checkPreparedWrite(prepared, resolver)
			},
		}
	}

	results, err := c.updateBatchUnchecked(wrapped)
	if err != nil {
		return nil, unwrapRLSTerminalError(err)
	}
	if len(results) != len(items) {
		return nil, fmt.Errorf("collections: update batch result count %d does not match input length %d", len(results), len(items))
	}
	return results, nil
}
