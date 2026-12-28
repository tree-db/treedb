package pgwire

import (
	"fmt"
	"strings"
	"testing"
)

func buildW25PGWireInList(start, count int) string {
	var sb strings.Builder
	for i := 0; i < count; i++ {
		if i > 0 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "%d", start+i)
	}
	return sb.String()
}

func TestW25_PGWireSimpleQueryLargeLiteralEphemeralArena(t *testing.T) {
	env := w11_2_startNativeRelaxedServer(t)
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if r := c.simpleQuery(`CREATE TABLE w25_pg_items (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, tag TEXT NOT NULL)`); r.err != nil {
		t.Fatalf("CREATE TABLE: %v", r.err)
	}

	// 1. Large multi-row INSERT (> 16 literals, >= 256 B).
	var insSB strings.Builder
	insSB.WriteString("INSERT INTO w25_pg_items (id, val, tag) VALUES ")
	const batch1 = 80
	for i := 1; i <= batch1; i++ {
		if i > 1 {
			insSB.WriteString(", ")
		}
		fmt.Fprintf(&insSB, "(%d, %d, 'tag_%03d')", i, i*10, i)
	}
	if r := c.simpleQuery(insSB.String()); r.err != nil || r.tag != "INSERT 0 80" {
		t.Fatalf("large INSERT: err=%v tag=%q", r.err, r.tag)
	}

	// 2. Large INSERT ... RETURNING (goes through ParseEphemeralAutoParamWithArena in execSimpleStatement).
	var insRetSB strings.Builder
	insRetSB.WriteString("INSERT INTO w25_pg_items (id, val, tag) VALUES ")
	const batch2 = 30
	for i := batch1 + 1; i <= batch1+batch2; i++ {
		if i > batch1+1 {
			insRetSB.WriteString(", ")
		}
		fmt.Fprintf(&insRetSB, "(%d, %d, 'tag_%03d')", i, i*10, i)
	}
	insRetSB.WriteString(" RETURNING id")
	if r := c.simpleQuery(insRetSB.String()); r.err != nil || len(r.rows) != batch2 {
		t.Fatalf("large INSERT RETURNING: err=%v rows=%d want=%d", r.err, len(r.rows), batch2)
	}

	// 3. Large SELECT ... WHERE id IN (...) across repeated calls and explicit tx with FOR UPDATE.
	for round := 0; round < 3; round++ {
		start := 1 + round*10
		q := fmt.Sprintf("SELECT id, val, tag FROM w25_pg_items WHERE id IN (%s)", buildW25PGWireInList(start, 60))
		if len(q) < 256 {
			t.Fatalf("expected large SELECT >= 256 B, got %d", len(q))
		}
		r := c.simpleQuery(q)
		if r.err != nil {
			t.Fatalf("round %d large SELECT: %v", round, r.err)
		}
		if len(r.rows) != 60 {
			t.Fatalf("round %d large SELECT rows=%d, want 60", round, len(r.rows))
		}
		seen := make(map[string]bool, 60)
		for _, row := range r.rows {
			if len(row) != 3 {
				t.Fatalf("round %d row len=%d, want 3", round, len(row))
			}
			idStr := string(row[0])
			seen[idStr] = true
		}
		for i := start; i < start+60; i++ {
			idStr := fmt.Sprintf("%d", i)
			if !seen[idStr] {
				t.Fatalf("round %d missing id %s in large SELECT result", round, idStr)
			}
		}
	}

	// Explicit tx with SELECT ... FOR UPDATE + UPDATE RETURNING + DELETE RETURNING.
	if r := c.simpleQuery(`BEGIN`); r.err != nil || r.state != 'T' {
		t.Fatalf("BEGIN: err=%v state=%q", r.err, r.state)
	}
	forUpdQ := fmt.Sprintf("SELECT id, val FROM w25_pg_items WHERE id IN (%s) FOR UPDATE", buildW25PGWireInList(1, 60))
	if r := c.simpleQuery(forUpdQ); r.err != nil || len(r.rows) != 60 {
		t.Fatalf("large SELECT FOR UPDATE: err=%v rows=%d want 60", r.err, len(r.rows))
	}
	updRetQ := fmt.Sprintf("UPDATE w25_pg_items SET val = val + 1 WHERE id IN (%s) RETURNING id", buildW25PGWireInList(1, 50))
	if r := c.simpleQuery(updRetQ); r.err != nil || len(r.rows) != 50 {
		t.Fatalf("large UPDATE RETURNING: err=%v rows=%d want 50", r.err, len(r.rows))
	}
	delRetQ := fmt.Sprintf("DELETE FROM w25_pg_items WHERE id IN (%s) RETURNING id", buildW25PGWireInList(81, 30))
	if r := c.simpleQuery(delRetQ); r.err != nil || len(r.rows) != 30 {
		t.Fatalf("large DELETE RETURNING: err=%v rows=%d want 30", r.err, len(r.rows))
	}
	if r := c.simpleQuery(`COMMIT`); r.err != nil || r.state != 'I' {
		t.Fatalf("COMMIT: err=%v state=%q", r.err, r.state)
	}

	// 4. Malformed large-literal SELECT must return syntax error cleanly and leave server/arena healthy.
	badQ := fmt.Sprintf("SELECT id FROM w25_pg_items WHERE id IN (%s) WHERE BOGUS", buildW25PGWireInList(1, 60))
	if r := c.simpleQuery(badQ); r.err == nil || !strings.Contains(r.err.Error(), "syntax") {
		t.Fatalf("expected syntax error for malformed large SELECT, got: %v", r.err)
	}

	// 5. Post-error large SELECT and auto-param point SELECT must both return exact values.
	verifyQ := fmt.Sprintf("SELECT id, val FROM w25_pg_items WHERE id IN (%s)", buildW25PGWireInList(1, 50))
	if r := c.simpleQuery(verifyQ); r.err != nil || len(r.rows) != 50 {
		t.Fatalf("post-error large SELECT: err=%v rows=%d want 50", r.err, len(r.rows))
	}
	if r := c.simpleQuery(`SELECT val FROM w25_pg_items WHERE id = 1`); r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "11" {
		t.Fatalf("post-error auto-param SELECT: err=%v rows=%v", r.err, r.rows)
	}
	if r := c.simpleQuery(`SELECT COUNT(*) FROM w25_pg_items`); r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "80" {
		t.Fatalf("final COUNT(*): err=%v rows=%v", r.err, r.rows)
	}
}
