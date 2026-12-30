package pgwire

import (
	"encoding/binary"
	"testing"
)

func TestPGWire_RandomSQLCompat_DateTruncCastDate(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE hits_r53 (
		id BIGINT PRIMARY KEY,
		UserID BIGINT,
		CounterID BIGINT,
		ClientTimeZone BIGINT,
		EventDate DATE,
		Referer TEXT
	) ENGINE = row`); res.err != nil {
		t.Fatalf("CREATE TABLE hits_r53: %v", res.err)
	}
	for _, ins := range []string{
		`INSERT INTO hits_r53 (id, UserID, CounterID, ClientTimeZone, EventDate, Referer) VALUES (1, 101, 62, 3, '2013-07-15', 'http://www.Example.com/a')`,
		`INSERT INTO hits_r53 (id, UserID, CounterID, ClientTimeZone, EventDate, Referer) VALUES (2, 202, 62, 4, '2013-07-17', 'http://Alpha.io/b')`,
		`INSERT INTO hits_r53 (id, UserID, CounterID, ClientTimeZone, EventDate, Referer) VALUES (3, 202, 100, 4, '2013-07-24', 'http://www.Beta.net/c')`,
	} {
		if res := c.simpleQuery(ins); res.err != nil {
			t.Fatalf("INSERT %q: %v", ins, res.err)
		}
	}

	const q = `SELECT CAST(DATE_TRUNC('week', EventDate) AS DATE) AS week_start, CounterID, COUNT(*) AS cnt
		FROM hits_r53
		GROUP BY CAST(DATE_TRUNC('week', EventDate) AS DATE), CounterID
		ORDER BY week_start, CounterID`

	// Text protocol check: OIDDate + canonical YYYY-MM-DD output.
	cols, rows, err := c.simpleQueryRawCols(q)
	if err != nil {
		t.Fatalf("PGWire text R53 failed: %v", err)
	}
	if len(cols) != 3 || cols[0].OID != OIDDate {
		t.Fatalf("R53 cols = %+v, want col[0].OID == OIDDate (%d)", cols, OIDDate)
	}
	if len(rows) != 2 ||
		string(rows[0][0]) != "2013-07-15" || string(rows[0][1]) != "62" || string(rows[0][2]) != "2" ||
		string(rows[1][0]) != "2013-07-22" || string(rows[1][1]) != "100" || string(rows[1][2]) != "1" {
		t.Fatalf("R53 text rows = %q, want [2013-07-15,62,2] and [2013-07-22,100,1]", rows)
	}

	// Extended protocol binary result format check.
	c.writeParse("r53_bin", q, nil)
	c.writeBind("r53_bin_p", "r53_bin", nil, nil, []int16{FormatBinary})
	c.writeDescribe('P', "r53_bin_p")
	c.writeExecute("r53_bin_p", 0)
	c.writeSync()
	binRes := c.readUntilReady(t)
	if binRes.err != nil {
		t.Fatalf("PGWire binary R53 failed: %v", binRes.err)
	}
	if len(binRes.rows) != 2 {
		t.Fatalf("R53 binary row count = %d, want 2", len(binRes.rows))
	}
	// Days from 2000-01-01 to 2013-07-15 = 4944; to 2013-07-22 = 4951.
	wantDays := []int32{4944, 4951}
	for i, want := range wantDays {
		raw := binRes.rows[i][0]
		if len(raw) != 4 {
			t.Fatalf("row[%d] binary date len = %d, want 4", i, len(raw))
		}
		if got := int32(binary.BigEndian.Uint32(raw)); got != want {
			t.Fatalf("row[%d] binary date days = %d, want %d", i, got, want)
		}
	}

	// R14/R25/R55 over PGWire too.
	if _, rows, err := c.simpleQueryRawCols(`SELECT (SELECT COUNT(*) FROM (SELECT UserID FROM hits_r53 WHERE CounterID = 62 GROUP BY UserID INTERSECT SELECT UserID FROM hits_r53 WHERE CounterID = 100 GROUP BY UserID) t)`); err != nil || len(rows) != 1 || string(rows[0][0]) != "1" {
		t.Fatalf("PGWire R14 INTERSECT = (%q, %v), want [[1]]", rows, err)
	}
	if _, rows, err := c.simpleQueryRawCols(`SELECT id FROM hits_r53 WHERE ClientTimeZone IN (SELECT ClientTimeZone FROM hits_r53 WHERE CounterID = 62 GROUP BY ClientTimeZone EXCEPT SELECT ClientTimeZone FROM hits_r53 WHERE CounterID = 100 GROUP BY ClientTimeZone)`); err != nil || len(rows) != 1 || string(rows[0][0]) != "1" {
		t.Fatalf("PGWire R25 EXCEPT = (%q, %v), want [[1]]", rows, err)
	}
	if _, rows, err := c.simpleQueryRawCols(`SELECT LOWER(CASE WHEN Referer LIKE 'http://www.%' THEN SUBSTRING(Referer, 12, 1) ELSE SUBSTRING(Referer, 8, 1) END) AS first_char, CounterID FROM hits_r53 WHERE Referer LIKE 'http://%' ORDER BY id`); err != nil || len(rows) != 3 ||
		string(rows[0][0]) != "e" || string(rows[1][0]) != "a" || string(rows[2][0]) != "b" {
		t.Fatalf("PGWire R55 SUBSTRING = (%q, %v), want [e, a, b]", rows, err)
	}
}
