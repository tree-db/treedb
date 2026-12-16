package sql

import (
	"context"
	"database/sql/driver"
	"testing"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
)

func TestPGAutocommitConstraintIsolation(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mgr := collections.NewCollectionManager(db)
	defer mgr.Close()
	c := &sqlConn{connector: NewConnector(mgr)}
	for _, tc := range []struct {
		level string
		want  collections.IsolationLevel
	}{
		{"", collections.IsolationRepeatableRead},
		{"read uncommitted", collections.IsolationReadCommitted},
		{"read committed", collections.IsolationReadCommitted},
		{"repeatable read", collections.IsolationRepeatableRead},
		{"serializable", collections.IsolationSerializable},
	} {
		ctx := context.Background()
		if tc.level != "" {
			ctx = WithSessionParamLookup(ctx, func(k string) (string, bool) {
				return tc.level, k == "default_transaction_isolation"
			})
		}
		check := func() {
			if got := c.activeTx.Isolation(); got != tc.want {
				t.Errorf("level %q: got %v, want %v", tc.level, got, tc.want)
			}
		}
		if _, err := c.execAutocommitInConstraintTx(ctx, func() (driver.Result, error) {
			check()
			return driver.RowsAffected(1), nil
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.execAutocommitQueryInConstraintTx(ctx, func() (driver.Rows, error) {
			check()
			return nil, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}
