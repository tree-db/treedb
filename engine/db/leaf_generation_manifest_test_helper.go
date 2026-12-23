package db

import "errors"

// SplitLeafGenerationManifestForTest splits multi-file leaf generations into
// 1-file generations (keeping the latest file writable when includeWritable is
// true) so tests can simulate legacy 1-file-per-generation layouts after
// same-epoch co-grouping.
func (db *DB) SplitLeafGenerationManifestForTest(includeWritable bool) error {
	if db == nil {
		return errors.New("missing db")
	}
	db.mu.Lock()
	base := db.leafGenerationManifest.clone()
	db.mu.Unlock()
	if base == nil {
		return errors.New("missing leaf generation manifest")
	}
	next := &leafGenerationManifest{
		Version:          base.Version,
		ManifestRevision: base.ManifestRevision,
		NextGenerationID: 1,
	}
	changed := false
	for _, gen := range base.Generations {
		if (gen.State == leafGenerationStateSealed || (includeWritable && gen.State == leafGenerationStateWritable)) && len(gen.FileIDs) > 1 {
			changed = true
			for i, fid := range gen.FileIDs {
				id := next.NextGenerationID
				next.NextGenerationID++
				state := leafGenerationStateSealed
				sealedSeq := gen.SealedCommitSeq
				if gen.State == leafGenerationStateWritable && i == len(gen.FileIDs)-1 {
					state = leafGenerationStateWritable
					sealedSeq = 0
					next.CurrentGenerationID = id
				} else if sealedSeq == 0 {
					sealedSeq = gen.PublishedCommitSeq
				}
				next.Generations = append(next.Generations, leafGenerationRecord{
					GenerationID:       id,
					State:              state,
					FileIDs:            []uint32{fid},
					CreatedCommitSeq:   gen.CreatedCommitSeq,
					SealedCommitSeq:    sealedSeq,
					PublishedCommitSeq: gen.PublishedCommitSeq,
				})
			}
			continue
		}
		id := next.NextGenerationID
		next.NextGenerationID++
		rec := gen
		rec.GenerationID = id
		rec.FileIDs = append([]uint32(nil), gen.FileIDs...)
		if rec.State == leafGenerationStateWritable {
			next.CurrentGenerationID = id
		}
		next.Generations = append(next.Generations, rec)
	}
	if !changed {
		return nil
	}
	if err := db.replaceLeafGenerationManifest(next); err != nil {
		return err
	}
	if l := db.existingLeafGenerationLedger(); l != nil {
		l.invalidate()
	}
	db.mu.Lock()
	db.leafGenerationManifest = next
	db.mu.Unlock()
	return db.publishLeafGenerationState(false)
}
