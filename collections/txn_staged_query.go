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
	if st == nil || st.writes == nil {
		return false
	}
	_, ok := st.writes[unsafeStringFromBytes(id)]
	return ok
}
