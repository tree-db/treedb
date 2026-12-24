package pgwire

import (
	"testing"

	tdbsql "treedb.dev/sql"
)

func TestPGWire_CompactCommandTag(t *testing.T) {
	stmt, err := tdbsql.Parse(`COMPACT TABLE events WITH (mode = 'full', compression_profile = 'balanced')`)
	if err != nil {
		t.Fatalf("Parse COMPACT: %v", err)
	}
	isQuery, tag, hasCount := classifyStmt(stmt, `COMPACT TABLE events`)
	if isQuery || hasCount || tag != "COMPACT" {
		t.Fatalf("classifyStmt(COMPACT) = (%v, %q, %v), want (false, %q, false)", isQuery, tag, hasCount, "COMPACT")
	}
	_, fallbackTag, _ := classifyStmt(nil, `COMPACT events`)
	if fallbackTag != "COMPACT" {
		t.Fatalf("fallback classifyStmt(COMPACT) tag = %q, want COMPACT", fallbackTag)
	}
}
