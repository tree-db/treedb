package collections

// HasStagedWrite reports whether tx currently has a staged write (insert,
// replace, rebase, or delete) for (collectionName, id).
func (tx *Transaction) HasStagedWrite(collectionName string, id []byte) bool {
	if tx == nil || len(id) == 0 {
		return false
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return false
	}
	st := tx.lookupColLocked(collectionName)
	if st == nil {
		return false
	}
	return st.staged.hasWriteBytes(id)
}
