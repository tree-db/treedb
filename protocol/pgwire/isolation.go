package pgwire

import (
	stdsql "database/sql"
	"strings"

	tdbsql "treedb.dev/sql"
)

// Keep the session default distinct from the level of the open transaction.
// SET LOCAL shadows the last persistent SET until the transaction ends.
// Store changes only on SET, so ordinary BEGIN does not copy session state.
type isolationSettings struct {
	session stdsql.IsolationLevel
	changes []isolationChange
}

type isolationChange struct {
	depth int
	local bool
	level stdsql.IsolationLevel
}

func (s *isolationSettings) rollback(depth int) {
	for n := len(s.changes); n > 0 && s.changes[n-1].depth > depth; n-- {
		s.changes = s.changes[:n-1]
	}
}

func (s *isolationSettings) release(depth int) {
	for i := len(s.changes) - 1; i >= 0 && s.changes[i].depth > depth; i-- {
		s.changes[i].depth = depth
	}
}

func (c *connHandler) finishIsolation(commit bool) {
	s := &c.isolation
	if commit {
		for i := len(s.changes) - 1; i >= 0; i-- {
			if !s.changes[i].local {
				s.session = s.changes[i].level
				break
			}
		}
	}
	s.changes = nil
}

func (c *connHandler) defaultIsolation() stdsql.IsolationLevel {
	s := &c.isolation
	if n := len(s.changes); n > 0 {
		return s.changes[n-1].level
	}
	if s.session == stdsql.LevelDefault {
		return stdsql.LevelReadCommitted
	}
	return s.session
}

func (c *connHandler) chainOptions() *stdsql.TxOptions {
	if c.txOpts != nil {
		return cloneTxOptions(c.txOpts)
	}
	level := c.defaultIsolation()
	if c.implicitTx != nil {
		level = c.implicitIsolation
	}
	return &stdsql.TxOptions{Isolation: level}
}

func (c *connHandler) beginPGTx(opts *stdsql.TxOptions) (*stdsql.Tx, error) {
	// PostgreSQL reports READ UNCOMMITTED but provides READ COMMITTED visibility.
	if opts.Isolation == stdsql.LevelReadUncommitted {
		physical := *opts
		physical.Isolation = stdsql.LevelReadCommitted
		return c.sqlConn.BeginTx(c.srv.baseCtx, &physical)
	}
	return c.sqlConn.BeginTx(c.srv.baseCtx, opts)
}

func parseIsolationLevelValue(value string) (stdsql.IsolationLevel, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "read committed":
		return stdsql.LevelReadCommitted, nil
	case "read uncommitted":
		return stdsql.LevelReadUncommitted, nil
	case "repeatable read":
		return stdsql.LevelSnapshot, nil
	case "serializable":
		return stdsql.LevelSerializable, nil
	default:
		return stdsql.LevelDefault, &PGError{Code: "22023", Message: "invalid transaction isolation level"}
	}
}

func isolationName(level stdsql.IsolationLevel) string {
	switch level {
	case stdsql.LevelSnapshot, stdsql.LevelRepeatableRead:
		return "repeatable read"
	case stdsql.LevelSerializable:
		return "serializable"
	case stdsql.LevelReadUncommitted:
		return "read uncommitted"
	default:
		return "read committed"
	}
}

func (c *connHandler) setCurrentOptions(opts *stdsql.TxOptions, tag string) error {
	// A pipelined write starts an implicit transaction before Sync. It has
	// already executed a statement, even though the explicit tx is nil.
	if c.implicitTx != nil {
		return &PGError{Code: SQLStateActiveSQLTransaction, Message: "SET TRANSACTION must be called before any query"}
	}
	if c.tx == nil {
		// Outside BEGIN PostgreSQL emits a warning and preserves session settings.
		return c.wc.writeCommandComplete(tag)
	}
	if c.txHasExecutedQuery || len(c.savepointNames) > 0 {
		return &PGError{Code: SQLStateActiveSQLTransaction, Message: "SET TRANSACTION must be called before any query"}
	}
	if c.sqlConn == nil {
		return &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
	}
	if err := c.tx.Rollback(); err != nil {
		return err
	}
	c.tx = nil
	tx, err := c.beginPGTx(opts)
	if err != nil {
		// Keep txOpts until transaction end for ROLLBACK AND CHAIN.
		c.finishIsolation(false)
		return err
	}
	c.tx = tx
	c.txOpts = opts
	return c.wc.writeCommandComplete(tag)
}

func (c *connHandler) handleIsolation(sql string) (bool, error) {
	kw := firstKeywordUpper(sql)
	if kw != "SET" && kw != "RESET" {
		return false, nil
	}
	toks, err := tokenizeSQL(sql)
	if err != nil || len(toks) < 2 {
		return false, nil
	}
	word := func(i int) string {
		if i >= len(toks) {
			return ""
		}
		return strings.ToLower(toks[i].Raw)
	}
	i := 1
	local := word(1) == "local"
	if local || word(1) == "session" {
		i++
	}
	key := unquoteToken(word(i))
	reset := word(0) == "reset"
	level := stdsql.LevelReadCommitted
	tag := "SET"
	syntax := &PGError{Code: SQLStateSyntaxError, Message: "invalid transaction isolation syntax"}
	switch {
	case reset:
		if key != "all" && key != "default_transaction_isolation" && key != "transaction_isolation" {
			return false, nil
		}
		if len(toks) != 2 {
			return true, syntax
		}
		tag = "RESET"
		if key == "transaction_isolation" {
			level = c.defaultIsolation()
		}
	case word(1) == "session" && key == "characteristics":
		if word(3) != "as" || word(4) != "transaction" || word(5) != "isolation" || word(6) != "level" {
			return false, nil // unsupported modes use the existing fail-closed path
		}
		if len(toks) < 8 || len(toks) > 9 {
			return true, syntax
		}
		opts, err := parseBeginTxOptions(toks[5:])
		if err != nil {
			return true, err
		}
		level = opts.Isolation
	case key == "default_transaction_isolation" || key == "transaction_isolation":
		if len(toks) != i+3 || (word(i+1) != "=" && word(i+1) != "to") {
			return true, syntax
		}
		value := word(i + 2)
		if value == "default" && toks[i+2].Kind != tdbsql.TokString && toks[i+2].Kind != tdbsql.TokQuotedIdent {
			if key == "transaction_isolation" {
				level = c.defaultIsolation()
			}
		} else {
			level, err = parseIsolationLevelValue(value)
			if err != nil {
				return true, err
			}
		}
	default:
		return false, nil
	}
	if key == "transaction_isolation" {
		opts := c.chainOptions()
		opts.Isolation = level
		return true, c.setCurrentOptions(opts, tag)
	}
	c.stageIsolationDefault(level, local)
	return true, c.wc.writeCommandComplete(tag)
}

// Settings share the SQL cycle even before the first physical transaction.
// Successful Query completion, Sync, or an explicit COMMIT makes them durable
// in the session. A failed cycle or explicit ROLLBACK discards them.
func (c *connHandler) stageIsolationDefault(level stdsql.IsolationLevel, local bool) {
	c.isolation.changes = append(c.isolation.changes, isolationChange{len(c.savepointNames), local, level})
}
