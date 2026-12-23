package collections

import "errors"

// joinErrors combines two errors without allocating or calling errors.Join
// when either or both are nil.
func joinErrors(a, b error) error {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return errors.Join(a, b)
}
