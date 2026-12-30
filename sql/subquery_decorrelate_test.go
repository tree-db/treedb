package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"

	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func setupDecorrelateHitsFixture(t *testing.T) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	db := tdbsql.OpenDB(mgr)

	if _, err := db.Exec(`
		CREATE TABLE hits (
			id BIGINT,
			UserAgent INT,
			IsMobile INT,
			ClientIP INT,
			CounterID INT,
			AdvEngineID INT,
			NetMajor INT,
			HTTPError INT,
			ResponseTime INT,
			OptVal INT,
			Region TEXT
		) ENGINE = column
	`); err != nil {
		_ = db.Close()
		cleanup()
		t.Fatalf("create hits: %v", err)
	}

	// Rows designed to exercise:
	// - ClientIP 100: has IsMobile=0 (UA=10) AND IsMobile=1 -> EXISTS true, NOT EXISTS false
	// - ClientIP 200: has IsMobile=0 (UA=20) only -> EXISTS false, NOT EXISTS true
	// - ClientIP 300: has IsMobile=1 only
	// - ClientIP NULL: has IsMobile=0 (UA=30) AND IsMobile=1 -> SQL NULL never matches (EXISTS false, NOT EXISTS true!)
	// - CounterID 1: has AdvEngineID=5 -> NOT EXISTS (AdvEngineID <> 0) false
	// - CounterID 2: only AdvEngineID=0 -> NOT EXISTS (AdvEngineID <> 0) true
	// - CounterID NULL: has AdvEngineID=7 -> NOT EXISTS true for NULL outer key
	// - NetMajor 10: 3 rows (2 with HTTPError<>0, 2 distinct ClientIPs, ResponseTime 10,20,30, OptVal 1,NULL,3)
	// - NetMajor 20: 1 row (0 with HTTPError<>0, OptVal NULL, ResponseTime 50)
	// - NetMajor 30: absent from hits (for empty-group COUNT=0 vs SUM/MIN/MAX/AVG=NULL)
	// - NetMajor NULL: present in hits (must NEVER match outer NetMajor NULL!)
	inserts := []string{
		`(1, 10, 0, 100, 1, 0, 10, 0, 10, 1, 'us')`,
		`(2, 10, 0, 100, 1, 5, 10, 404, 20, NULL, 'us')`,
		`(3, 10, 1, 100, 1, 0, 10, 500, 30, 3, 'eu')`,
		`(4, 20, 0, 200, 2, 0, 20, 0, 50, NULL, 'eu')`,
		`(5, 20, 1, 300, 2, 0, NULL, 503, 99, 9, NULL)`,
		`(6, 30, 0, NULL, NULL, 0, NULL, 500, 77, 7, 'ap')`,
		`(7, 30, 1, NULL, NULL, 7, 10, 0, 40, 4, NULL)`,
	}
	for _, vals := range inserts {
		if _, err := db.Exec(`INSERT INTO hits VALUES ` + vals); err != nil {
			_ = db.Close()
			cleanup()
			t.Fatalf("insert hits %s: %v", vals, err)
		}
	}

	if _, err := db.Exec(`CREATE TABLE empty_hits (id BIGINT, ClientIP INT, NetMajor INT, ResponseTime INT) ENGINE = column`); err != nil {
		_ = db.Close()
		cleanup()
		t.Fatalf("create empty_hits: %v", err)
	}

	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func TestSubqueryDecorrelate_ExistsAndNotExists_R03_R11_NullSemantics(t *testing.T) {
	db, cleanup := setupDecorrelateHitsFixture(t)
	defer cleanup()

	// 1. Exact R03 shape on columnar table (native pushdown path):
	// ClientIP=100 has IsMobile=0 (2 rows, UA=10) and IsMobile=1 (1 row).
	// ClientIP=NULL has IsMobile=0 AND IsMobile=1, but NULL = NULL is UNKNOWN -> must NOT match!
	rows, err := db.Query(`
		SELECT h.UserAgent, COUNT(*) AS cnt
		FROM hits h
		WHERE h.IsMobile = 0
		  AND EXISTS (SELECT 1 FROM hits m WHERE m.ClientIP = h.ClientIP AND m.IsMobile = 1)
		GROUP BY h.UserAgent
		ORDER BY h.UserAgent
	`)
	if err != nil {
		t.Fatalf("R03 EXISTS query: %v", err)
	}
	type uaCnt struct {
		ua  int64
		cnt int64
	}
	var got []uaCnt
	for rows.Next() {
		var r uaCnt
		if err := rows.Scan(&r.ua, &r.cnt); err != nil {
			_ = rows.Close()
			t.Fatalf("scan R03: %v", err)
		}
		got = append(got, r)
	}
	_ = rows.Close()
	if len(got) != 1 || got[0] != (uaCnt{ua: 10, cnt: 2}) {
		t.Fatalf("R03 EXISTS got %+v, want [{ua:10 cnt:2}]", got)
	}

	// 2. Outer columnar table with NOT EXISTS:
	// IsMobile=0 rows: id=1,2 (ClientIP=100 -> matched, excluded), id=4 (ClientIP=200 -> UA=20),
	// id=6 (ClientIP=NULL -> NOT EXISTS MUST BE TRUE even though inner has ClientIP=NULL!).
	rows, err = db.Query(`
		SELECT h.UserAgent, COUNT(*) AS cnt
		FROM hits h
		WHERE h.IsMobile = 0
		  AND NOT EXISTS (SELECT 1 FROM hits m WHERE m.ClientIP = h.ClientIP AND m.IsMobile = 1)
		GROUP BY h.UserAgent
		ORDER BY h.UserAgent
	`)
	if err != nil {
		t.Fatalf("columnar NOT EXISTS query: %v", err)
	}
	got = got[:0]
	for rows.Next() {
		var r uaCnt
		if err := rows.Scan(&r.ua, &r.cnt); err != nil {
			_ = rows.Close()
			t.Fatalf("scan NOT EXISTS: %v", err)
		}
		got = append(got, r)
	}
	_ = rows.Close()
	if len(got) != 2 || got[0] != (uaCnt{ua: 20, cnt: 1}) || got[1] != (uaCnt{ua: 30, cnt: 1}) {
		t.Fatalf("columnar NOT EXISTS got %+v, want [{20 1} {30 1}]", got)
	}

	// 3. Exact R11 shape: CTE outer table + columnar inner table with NOT EXISTS (including NULL CounterID!).
	rows, err = db.Query(`
		WITH t AS (
			SELECT CounterID, COUNT(*) AS cnt
			FROM hits
			GROUP BY CounterID
		)
		SELECT t.CounterID, t.cnt
		FROM t
		WHERE NOT EXISTS (SELECT 1 FROM hits h WHERE h.CounterID = t.CounterID AND h.AdvEngineID <> 0)
		ORDER BY t.CounterID NULLS LAST
	`)
	if err != nil {
		t.Fatalf("R11 CTE NOT EXISTS: %v", err)
	}
	type cidCnt struct {
		cid stdsql.NullInt64
		cnt int64
	}
	var gotR11 []cidCnt
	for rows.Next() {
		var r cidCnt
		if err := rows.Scan(&r.cid, &r.cnt); err != nil {
			_ = rows.Close()
			t.Fatalf("scan R11: %v", err)
		}
		gotR11 = append(gotR11, r)
	}
	_ = rows.Close()
	// CounterID=1 has AdvEngineID=5 -> excluded.
	// CounterID=2 has only AdvEngineID=0 (2 rows) -> included.
	// CounterID=NULL has AdvEngineID=7, but NULL=NULL never matches -> included (2 rows)!
	if len(gotR11) != 2 ||
		!gotR11[0].cid.Valid || gotR11[0].cid.Int64 != 2 || gotR11[0].cnt != 2 ||
		gotR11[1].cid.Valid || gotR11[1].cnt != 2 {
		t.Fatalf("R11 CTE NOT EXISTS got %+v, want [{Valid:true 2, cnt:2} {Valid:false, cnt:2}]", gotR11)
	}

	// 4. Empty inner table: EXISTS returns 0 rows, NOT EXISTS returns ALL 7 rows (including NULL keys).
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM hits h WHERE EXISTS (SELECT 1 FROM empty_hits e WHERE e.ClientIP = h.ClientIP)`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("EXISTS empty inner = (%d, %v), want (0, nil)", cnt, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM hits h WHERE NOT EXISTS (SELECT 1 FROM empty_hits e WHERE e.ClientIP = h.ClientIP)`).Scan(&cnt); err != nil || cnt != 7 {
		t.Fatalf("NOT EXISTS empty inner = (%d, %v), want (7, nil)", cnt, err)
	}

	// 5. Disjunction (OR) and unary NOT(EXISTS(...)) preserve 2-valued NULL semantics!
	// For id=6 (ClientIP=NULL), NOT (EXISTS (...)) MUST be TRUE (not UNKNOWN/NULL!).
	if err := db.QueryRow(`
		SELECT COUNT(*)
		FROM hits h
		WHERE h.IsMobile = 0
		  AND NOT (EXISTS (SELECT 1 FROM hits m WHERE m.ClientIP = h.ClientIP AND m.IsMobile = 1))
	`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("NOT(EXISTS(...)) with NULL outer key = (%d, %v), want (2, nil)", cnt, err)
	}
	// Outer NULL key with OR: id=6 (ClientIP=NULL) has EXISTS=FALSE, h.id=6 is TRUE -> FALSE OR TRUE = TRUE.
	if err := db.QueryRow(`
		SELECT COUNT(*)
		FROM hits h
		WHERE h.IsMobile = 0
		  AND (EXISTS (SELECT 1 FROM hits m WHERE m.ClientIP = h.ClientIP AND m.IsMobile = 1) OR h.id = 6)
	`).Scan(&cnt); err != nil || cnt != 3 {
		t.Fatalf("EXISTS OR id=6 = (%d, %v), want (3, nil)", cnt, err)
	}

	// 6. Outer real columnar table with CTE used INSIDE EXISTS (ensures rewritten.With=nil native fast path!).
	if err := db.QueryRow(`
		WITH mobile_ips AS (SELECT ClientIP FROM hits WHERE IsMobile = 1)
		SELECT COUNT(*)
		FROM hits h
		WHERE h.IsMobile = 0
		  AND EXISTS (SELECT 1 FROM mobile_ips m WHERE m.ClientIP = h.ClientIP)
	`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("outer table with CTE inside EXISTS = (%d, %v), want (2, nil)", cnt, err)
	}

	// 7. String-key EXISTS and NOT EXISTS on columnar table (including NULL Region).
	// IsMobile=1 regions: 'eu' (id=3), NULL (id=5,7).
	// IsMobile=0 rows: id=1,2 ('us'), id=4 ('eu'), id=6 ('ap').
	// EXISTS -> only id=4 ('eu'). NOT EXISTS -> id=1,2,6 (3 rows).
	if err := db.QueryRow(`
		SELECT COUNT(*)
		FROM hits h
		WHERE h.IsMobile = 0
		  AND EXISTS (SELECT 1 FROM hits m WHERE m.Region = h.Region AND m.IsMobile = 1)
	`).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("string-key EXISTS = (%d, %v), want (1, nil)", cnt, err)
	}
	if err := db.QueryRow(`
		SELECT COUNT(*)
		FROM hits h
		WHERE h.IsMobile = 0
		  AND NOT EXISTS (SELECT 1 FROM hits m WHERE m.Region = h.Region AND m.IsMobile = 1)
	`).Scan(&cnt); err != nil || cnt != 3 {
		t.Fatalf("string-key NOT EXISTS = (%d, %v), want (3, nil)", cnt, err)
	}
}

func TestSubqueryDecorrelate_ExistsMultiKeyAndHighCardDomainSet(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE outer_mk (id INT, k1 INT, k2 TEXT) ENGINE = column`); err != nil {
		t.Fatalf("create outer_mk: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE inner_mk (id INT, k1 INT, k2 TEXT, active INT) ENGINE = column`); err != nil {
		t.Fatalf("create inner_mk: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO outer_mk VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 1, NULL), (4, NULL, 'a'), (5, 2, 'a')`); err != nil {
		t.Fatalf("insert outer_mk: %v", err)
	}
	// Include duplicate matching tuples and partial-NULL tuples in inner_mk.
	if _, err := db.Exec(`INSERT INTO inner_mk VALUES (1, 1, 'a', 1), (2, 1, 'a', 1), (3, 1, 'a', 1), (4, 1, NULL, 1), (5, NULL, 'a', 1), (6, 2, 'a', 0)`); err != nil {
		t.Fatalf("insert inner_mk: %v", err)
	}

	// Multi-key EXISTS: only id=1 matches (1, 'a') with active=1.
	rows, err := db.Query(`
		SELECT o.id FROM outer_mk o
		WHERE EXISTS (SELECT 1 FROM inner_mk i WHERE i.k1 = o.k1 AND i.k2 = o.k2 AND i.active = 1)
		ORDER BY o.id
	`)
	if err != nil {
		t.Fatalf("multi-key EXISTS: %v", err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	_ = rows.Close()
	if len(ids) != 1 || ids[0] != 1 {
		t.Fatalf("multi-key EXISTS got %v, want [1]", ids)
	}

	// Multi-key NOT EXISTS: ids 2, 3 (partial NULL), 4 (partial NULL), 5 (active=0) must all match!
	rows, err = db.Query(`
		SELECT o.id FROM outer_mk o
		WHERE NOT EXISTS (SELECT 1 FROM inner_mk i WHERE i.k1 = o.k1 AND i.k2 = o.k2 AND i.active = 1)
		ORDER BY o.id
	`)
	if err != nil {
		t.Fatalf("multi-key NOT EXISTS: %v", err)
	}
	ids = ids[:0]
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	_ = rows.Close()
	if len(ids) != 4 || ids[0] != 2 || ids[1] != 3 || ids[2] != 4 || ids[3] != 5 {
		t.Fatalf("multi-key NOT EXISTS got %v, want [2 3 4 5]", ids)
	}

	// High-cardinality (>64 distinct int64 keys with duplicates) exercising both:
	// (a) native columnar InExpr pushdown (direct table outer)
	// (b) Int64DomainSet path (CTE outer -> extended resolvedExistsExpr)
	if _, err := db.Exec(`CREATE TABLE hc_outer (id INT, k INT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE hc_inner (id INT, k INT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 150; i++ {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO hc_outer VALUES (%d, %d)`, i, i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO hc_outer VALUES (999, NULL)`); err != nil {
		t.Fatal(err)
	}
	// Insert 100 distinct even keys (0, 2, ..., 198), each duplicated 3 times, plus NULL.
	rowID := 1
	for k := 0; k < 200; k += 2 {
		for dup := 0; dup < 3; dup++ {
			if _, err := db.Exec(fmt.Sprintf(`INSERT INTO hc_inner VALUES (%d, %d)`, rowID, k)); err != nil {
				t.Fatal(err)
			}
			rowID++
		}
	}
	if _, err := db.Exec(fmt.Sprintf(`INSERT INTO hc_inner VALUES (%d, NULL)`, rowID)); err != nil {
		t.Fatal(err)
	}

	// Outer has 0..149 (75 evens, 75 odds) + 1 NULL = 151 rows.
	var cExists, cNotExists int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM hc_outer o WHERE EXISTS (SELECT 1 FROM hc_inner i WHERE i.k = o.k)`).Scan(&cExists); err != nil || cExists != 75 {
		t.Fatalf("high-card native EXISTS = (%d, %v), want (75, nil)", cExists, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM hc_outer o WHERE NOT EXISTS (SELECT 1 FROM hc_inner i WHERE i.k = o.k)`).Scan(&cNotExists); err != nil || cNotExists != 76 {
		t.Fatalf("high-card native NOT EXISTS = (%d, %v), want (76, nil)", cNotExists, err)
	}
	// Same over CTE outer to exercise Int64DomainSet in resolvedExistsExpr!
	if err := db.QueryRow(`WITH c AS (SELECT id, k FROM hc_outer) SELECT COUNT(*) FROM c WHERE EXISTS (SELECT 1 FROM hc_inner i WHERE i.k = c.k)`).Scan(&cExists); err != nil || cExists != 75 {
		t.Fatalf("high-card CTE Int64DomainSet EXISTS = (%d, %v), want (75, nil)", cExists, err)
	}
	if err := db.QueryRow(`WITH c AS (SELECT id, k FROM hc_outer) SELECT COUNT(*) FROM c WHERE NOT EXISTS (SELECT 1 FROM hc_inner i WHERE i.k = c.k)`).Scan(&cNotExists); err != nil || cNotExists != 76 {
		t.Fatalf("high-card CTE Int64DomainSet NOT EXISTS = (%d, %v), want (76, nil)", cNotExists, err)
	}
}

func TestSubqueryDecorrelate_ScalarAgg_R05_AllAggsAndEmptyGroupSemantics(t *testing.T) {
	db, cleanup := setupDecorrelateHitsFixture(t)
	defer cleanup()

	// Create an outer dimension table with:
	// - NetMajor 10 (matches 4 rows total: ids 1,2,3,7; 2 rows with HTTPError<>0; 3 non-null OptVals; 1 distinct non-null ClientIP=100; ResponseTime 10,20,30,40 -> sum=100, min=10, max=40, avg=25)
	// - NetMajor 20 (matches 1 row: id=4; 0 rows with HTTPError<>0; 0 non-null OptVals; ResponseTime=50)
	// - NetMajor 30 (matches 0 rows in hits -> COUNT*=0, COUNT(col)=0, COUNT(DISTINCT)=0, SUM/MIN/MAX/AVG=NULL!)
	// - NetMajor NULL (must match 0 rows even though hits has NetMajor NULL rows -> COUNT*=0, SUM/MIN/MAX/AVG=NULL!)
	if _, err := db.Exec(`CREATE TABLE nets (ord INT PRIMARY KEY, NetMajor INT)`); err != nil {
		t.Fatalf("create nets: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO nets VALUES (1, 10), (2, 20), (3, 30), (4, NULL)`); err != nil {
		t.Fatalf("insert nets: %v", err)
	}

	// Exact R05 multi-subquery SELECT list shape!
	rows, err := db.Query(`
		SELECT
			n.ord,
			n.NetMajor,
			(SELECT COUNT(*) FROM hits h WHERE h.NetMajor = n.NetMajor AND h.HTTPError <> 0) AS err_hits,
			(SELECT COUNT(h.OptVal) FROM hits h WHERE h.NetMajor = n.NetMajor) AS opt_cnt,
			(SELECT COUNT(DISTINCT h.ClientIP) FROM hits h WHERE h.NetMajor = n.NetMajor) AS dist_ip,
			(SELECT SUM(h.ResponseTime) FROM hits h WHERE h.NetMajor = n.NetMajor) AS sum_rt,
			(SELECT MIN(h.ResponseTime) FROM hits h WHERE h.NetMajor = n.NetMajor) AS min_rt,
			(SELECT MAX(h.ResponseTime) FROM hits h WHERE h.NetMajor = n.NetMajor) AS max_rt,
			(SELECT AVG(h.ResponseTime) FROM hits h WHERE h.NetMajor = n.NetMajor) AS avg_rt
		FROM (SELECT ord, NetMajor FROM nets) n
		ORDER BY n.ord
	`)
	if err != nil {
		t.Fatalf("R05 multi-scalar-agg query: %v", err)
	}
	type rowRes struct {
		ord      int64
		netMajor stdsql.NullInt64
		errHits  int64
		optCnt   int64
		distIP   int64
		sumRT    stdsql.NullInt64
		minRT    stdsql.NullInt64
		maxRT    stdsql.NullInt64
		avgRT    stdsql.NullFloat64
	}
	var got []rowRes
	for rows.Next() {
		var r rowRes
		if err := rows.Scan(&r.ord, &r.netMajor, &r.errHits, &r.optCnt, &r.distIP, &r.sumRT, &r.minRT, &r.maxRT, &r.avgRT); err != nil {
			_ = rows.Close()
			t.Fatalf("scan R05: %v", err)
		}
		got = append(got, r)
	}
	_ = rows.Close()
	if len(got) != 4 {
		t.Fatalf("R05 got %d rows, want 4: %+v", len(got), got)
	}

	// Row 1: NetMajor=10
	r0 := got[0]
	if !r0.netMajor.Valid || r0.netMajor.Int64 != 10 ||
		r0.errHits != 2 || r0.optCnt != 3 || r0.distIP != 1 ||
		!r0.sumRT.Valid || r0.sumRT.Int64 != 100 ||
		!r0.minRT.Valid || r0.minRT.Int64 != 10 ||
		!r0.maxRT.Valid || r0.maxRT.Int64 != 40 ||
		!r0.avgRT.Valid || math.Abs(r0.avgRT.Float64-25.0) > 1e-9 {
		t.Fatalf("row 0 (NetMajor=10) mismatch: %+v", r0)
	}

	// Row 2: NetMajor=20 (matched row has HTTPError=0 -> errHits=0; OptVal=NULL -> optCnt=0; ClientIP=200 -> distIP=1)
	r1 := got[1]
	if !r1.netMajor.Valid || r1.netMajor.Int64 != 20 ||
		r1.errHits != 0 || r1.optCnt != 0 || r1.distIP != 1 ||
		!r1.sumRT.Valid || r1.sumRT.Int64 != 50 ||
		!r1.minRT.Valid || r1.minRT.Int64 != 50 ||
		!r1.maxRT.Valid || r1.maxRT.Int64 != 50 ||
		!r1.avgRT.Valid || math.Abs(r1.avgRT.Float64-50.0) > 1e-9 {
		t.Fatalf("row 1 (NetMajor=20) mismatch: %+v", r1)
	}

	// Row 3: NetMajor=30 (NO matching rows -> COUNT*=0, COUNT(col)=0, COUNT(DISTINCT)=0, SUM/MIN/MAX/AVG=NULL!)
	r2 := got[2]
	if !r2.netMajor.Valid || r2.netMajor.Int64 != 30 ||
		r2.errHits != 0 || r2.optCnt != 0 || r2.distIP != 0 ||
		r2.sumRT.Valid || r2.minRT.Valid || r2.maxRT.Valid || r2.avgRT.Valid {
		t.Fatalf("row 2 (NetMajor=30 missing group) mismatch: %+v", r2)
	}

	// Row 4: NetMajor=NULL (NULL outer key -> COUNT=0, SUM/MIN/MAX/AVG=NULL!)
	r3 := got[3]
	if r3.netMajor.Valid ||
		r3.errHits != 0 || r3.optCnt != 0 || r3.distIP != 0 ||
		r3.sumRT.Valid || r3.minRT.Valid || r3.maxRT.Valid || r3.avgRT.Valid {
		t.Fatalf("row 3 (NetMajor=NULL) mismatch: %+v", r3)
	}

	// Completely empty inner table: COUNT(*)=0 and SUM=NULL for every outer row.
	rows, err = db.Query(`
		SELECT n.ord,
			(SELECT COUNT(*) FROM empty_hits e WHERE e.NetMajor = n.NetMajor),
			(SELECT SUM(e.ResponseTime) FROM empty_hits e WHERE e.NetMajor = n.NetMajor)
		FROM nets n
		ORDER BY n.ord
	`)
	if err != nil {
		t.Fatalf("empty inner scalar agg: %v", err)
	}
	var emptyCnt int
	for rows.Next() {
		var ord, c int64
		var s stdsql.NullInt64
		if err := rows.Scan(&ord, &c, &s); err != nil {
			_ = rows.Close()
			t.Fatal(err)
		}
		if c != 0 || s.Valid {
			_ = rows.Close()
			t.Fatalf("empty inner row ord=%d got (cnt=%d, sum=%+v), want (0, NULL)", ord, c, s)
		}
		emptyCnt++
	}
	_ = rows.Close()
	if emptyCnt != 4 {
		t.Fatalf("empty inner got %d rows, want 4", emptyCnt)
	}
}

func TestSubqueryDecorrelate_ScalarAgg_WhereHavingGroupByWindowAndMultiKey(t *testing.T) {
	db, cleanup := setupDecorrelateHitsFixture(t)
	defer cleanup()

	if _, err := db.Exec(`CREATE TABLE nets (ord INT PRIMARY KEY, NetMajor INT, Region TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO nets VALUES (1, 10, 'us'), (2, 10, 'eu'), (3, 20, 'eu'), (4, 30, 'us'), (5, NULL, 'us')`); err != nil {
		t.Fatal(err)
	}

	// 1. Correlated scalar aggregate in WHERE (including COALESCE on SUM for missing group).
	rows, err := db.Query(`
		SELECT n.ord
		FROM nets n
		WHERE (SELECT COUNT(*) FROM hits h WHERE h.NetMajor = n.NetMajor AND h.Region = n.Region) >= 1
		ORDER BY n.ord
	`)
	if err != nil {
		t.Fatalf("multi-key scalar agg in WHERE: %v", err)
	}
	var ords []int64
	for rows.Next() {
		var o int64
		if err := rows.Scan(&o); err != nil {
			t.Fatal(err)
		}
		ords = append(ords, o)
	}
	_ = rows.Close()
	// (10,'us'): ids 1,2 -> 2; (10,'eu'): id 3 -> 1; (20,'eu'): id 4 -> 1; (30,'us'): 0; (NULL,'us'): 0.
	if len(ords) != 3 || ords[0] != 1 || ords[1] != 2 || ords[2] != 3 {
		t.Fatalf("multi-key scalar agg in WHERE got %v, want [1 2 3]", ords)
	}

	// 2. Correlated scalar aggregate in outer GROUP BY + HAVING + SELECT + COALESCE + ORDER BY.
	rows, err = db.Query(`
		SELECT n.NetMajor,
			COALESCE((SELECT SUM(h.ResponseTime) FROM hits h WHERE h.NetMajor = n.NetMajor), -1) AS sum_rt,
			(SELECT COUNT(*) FROM hits h WHERE h.NetMajor = n.NetMajor) AS hit_cnt
		FROM nets n
		GROUP BY n.NetMajor
		HAVING (SELECT COUNT(*) FROM hits h WHERE h.NetMajor = n.NetMajor) >= 0
		ORDER BY hit_cnt DESC, n.NetMajor ASC NULLS LAST
	`)
	if err != nil {
		t.Fatalf("grouped outer + HAVING + ORDER BY scalar agg: %v", err)
	}
	type grpRow struct {
		nm    stdsql.NullInt64
		sumRT int64
		cnt   int64
	}
	var grps []grpRow
	for rows.Next() {
		var r grpRow
		if err := rows.Scan(&r.nm, &r.sumRT, &r.cnt); err != nil {
			_ = rows.Close()
			t.Fatal(err)
		}
		grps = append(grps, r)
	}
	_ = rows.Close()
	// Groups: NetMajor=10 (sum=100, cnt=4), NetMajor=20 (sum=50, cnt=1), NetMajor=30 (sum=-1, cnt=0), NetMajor=NULL (sum=-1, cnt=0).
	if len(grps) != 4 ||
		grps[0].nm.Int64 != 10 || grps[0].sumRT != 100 || grps[0].cnt != 4 ||
		grps[1].nm.Int64 != 20 || grps[1].sumRT != 50 || grps[1].cnt != 1 ||
		grps[2].nm.Int64 != 30 || grps[2].sumRT != -1 || grps[2].cnt != 0 ||
		grps[3].nm.Valid || grps[3].sumRT != -1 || grps[3].cnt != 0 {
		t.Fatalf("grouped scalar agg got %+v", grps)
	}

	// 3. Correlated scalar aggregate alongside a window function.
	rows, err = db.Query(`
		SELECT n.ord,
			ROW_NUMBER() OVER (ORDER BY n.ord) AS rn,
			(SELECT COUNT(*) FROM hits h WHERE h.NetMajor = n.NetMajor) AS hit_cnt
		FROM nets n
		WHERE n.ord <= 3
		ORDER BY n.ord
	`)
	if err != nil {
		t.Fatalf("scalar agg with window: %v", err)
	}
	type winRow struct{ ord, rn, cnt int64 }
	var wrs []winRow
	for rows.Next() {
		var r winRow
		if err := rows.Scan(&r.ord, &r.rn, &r.cnt); err != nil {
			_ = rows.Close()
			t.Fatal(err)
		}
		wrs = append(wrs, r)
	}
	_ = rows.Close()
	if len(wrs) != 3 ||
		wrs[0] != (winRow{1, 1, 4}) ||
		wrs[1] != (winRow{2, 2, 4}) ||
		wrs[2] != (winRow{3, 3, 1}) {
		t.Fatalf("scalar agg with window got %+v", wrs)
	}
}

func TestSubqueryDecorrelate_FailClosedUnsupportedShapes(t *testing.T) {
	db, cleanup := setupDecorrelateHitsFixture(t)
	defer cleanup()

	failClosed := []string{
		// Non-aggregate correlated scalar subquery
		`SELECT h.id, (SELECT m.UserAgent FROM hits m WHERE m.ClientIP = h.ClientIP) FROM hits h`,
		// Correlated scalar aggregate with non-equality predicate
		`SELECT h.id, (SELECT COUNT(*) FROM hits m WHERE m.ClientIP > h.ClientIP) FROM hits h`,
		// Correlated scalar aggregate with OR across outer reference
		`SELECT h.id, (SELECT COUNT(*) FROM hits m WHERE m.NetMajor = h.NetMajor OR m.HTTPError <> 0) FROM hits h`,
		// Correlated scalar aggregate with explicit GROUP BY
		`SELECT h.id, (SELECT COUNT(*) FROM hits m WHERE m.NetMajor = h.NetMajor GROUP BY m.Region) FROM hits h`,
		// Correlated scalar aggregate with HAVING
		`SELECT h.id, (SELECT COUNT(*) FROM hits m WHERE m.NetMajor = h.NetMajor HAVING COUNT(*) > 0) FROM hits h`,
		// Correlated scalar aggregate with LIMIT
		`SELECT h.id, (SELECT COUNT(*) FROM hits m WHERE m.NetMajor = h.NetMajor LIMIT 1) FROM hits h`,
		// Correlated scalar aggregate with outer ref in JOIN ON
		`SELECT h.id, (SELECT COUNT(*) FROM hits a JOIN hits b ON b.ClientIP = h.ClientIP) FROM hits h`,
		// Correlated scalar aggregate wrapped in outer expression inside subquery SELECT
		`SELECT h.id, (SELECT COUNT(*) + 1 FROM hits m WHERE m.NetMajor = h.NetMajor) FROM hits h`,
		// Non-equality correlated EXISTS
		`SELECT h.id FROM hits h WHERE EXISTS (SELECT 1 FROM hits m WHERE m.ClientIP > h.ClientIP)`,
		// Correlated EXISTS in JOIN ON
		`SELECT h.id FROM hits h WHERE EXISTS (SELECT 1 FROM hits a JOIN hits b ON b.ClientIP = h.ClientIP)`,
	}
	for _, q := range failClosed {
		if _, err := db.Query(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("query %q: got err=%v, want ErrUnsupportedSQL", q, err)
		}
	}
}

func TestSubqueryDecorrelate_ContextCancelMemoryBudgetAndRace(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE r_hits (id BIGINT, k INT, v INT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 200; i++ {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO r_hits VALUES (%d, %d, %d)`, i, i%40, i*10)); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Pre-cancelled context must fail promptly with context.Canceled.
	ctxCancel, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.QueryContext(ctxCancel, `SELECT h.k FROM r_hits h WHERE EXISTS (SELECT 1 FROM r_hits m WHERE m.k = h.k)`); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled EXISTS got err=%v, want context.Canceled", err)
	}
	if _, err := db.QueryContext(ctxCancel, `SELECT o.k, (SELECT COUNT(*) FROM r_hits h WHERE h.k = o.k) FROM (SELECT DISTINCT k FROM r_hits) o`); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled scalar agg got err=%v, want context.Canceled", err)
	}

	// 2. Tight MaxMemoryBytes must return query.ErrMemoryLimitExceeded cleanly.
	tightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(512))
	defer func() { _ = tightDB.Close() }()
	if _, err := tightDB.Query(`SELECT h.k FROM r_hits h WHERE EXISTS (SELECT 1 FROM r_hits m WHERE m.k = h.k)`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("tight memory EXISTS got err=%v, want ErrMemoryLimitExceeded", err)
	}
	if _, err := tightDB.Query(`SELECT o.k, (SELECT SUM(h.v) FROM r_hits h WHERE h.k = o.k) FROM (SELECT k FROM r_hits GROUP BY k) o`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("tight memory scalar agg got err=%v, want ErrMemoryLimitExceeded", err)
	}

	// 3. Concurrent -race stress across EXISTS, NOT EXISTS, and correlated scalar aggregates.
	const workers = 8
	var wg sync.WaitGroup
	errCh := make(chan error, workers*3)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var c int64
			if err := db.QueryRow(`
				SELECT COUNT(*) FROM r_hits h
				WHERE EXISTS (SELECT 1 FROM r_hits m WHERE m.k = h.k AND m.v > 100)
			`).Scan(&c); err != nil {
				errCh <- fmt.Errorf("concurrent EXISTS: %w", err)
				return
			}
			if c != 200 {
				errCh <- fmt.Errorf("concurrent EXISTS got %d, want 200", c)
				return
			}
			if err := db.QueryRow(`
				SELECT COUNT(*) FROM r_hits h
				WHERE NOT EXISTS (SELECT 1 FROM r_hits m WHERE m.k = h.k AND m.v > 1000000)
			`).Scan(&c); err != nil {
				errCh <- fmt.Errorf("concurrent NOT EXISTS: %w", err)
				return
			}
			if c != 200 {
				errCh <- fmt.Errorf("concurrent NOT EXISTS got %d, want 200", c)
				return
			}
			if err := db.QueryRow(`
				SELECT SUM(sub_cnt) FROM (
					SELECT (SELECT COUNT(*) FROM r_hits h WHERE h.k = o.k) AS sub_cnt
					FROM (SELECT k FROM r_hits GROUP BY k) o
				) x
			`).Scan(&c); err != nil {
				errCh <- fmt.Errorf("concurrent scalar agg: %w", err)
				return
			}
			if c != 200 {
				errCh <- fmt.Errorf("concurrent scalar agg sum got %d, want 200", c)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestSubqueryDecorrelate_ReviewRegressions_NonScalarUUIDAndVolatileInner(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Non-scalar single-key correlation (BYTEA) under EXISTS and NOT EXISTS
	// on schema-declared tables: must fall through to tuple hash probe instead of
	// treating non-scalar collectUniqueSingleKeyValues as empty.
	if _, err := db.Exec(`CREATE TABLE bin_outer (id INT PRIMARY KEY, payload BYTEA)`); err != nil {
		t.Fatalf("create bin_outer: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE bin_inner (id INT PRIMARY KEY, payload BYTEA)`); err != nil {
		t.Fatalf("create bin_inner: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO bin_outer VALUES (1, '\xdeadbeef'), (2, '\xcafebabe'), (3, NULL)`); err != nil {
		t.Fatalf("insert bin_outer: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO bin_inner VALUES (1, '\xdeadbeef'), (2, NULL)`); err != nil {
		t.Fatalf("insert bin_inner: %v", err)
	}

	rows, err := db.Query(`SELECT o.id FROM bin_outer o WHERE EXISTS (SELECT 1 FROM bin_inner i WHERE i.payload = o.payload) ORDER BY o.id`)
	if err != nil {
		t.Fatalf("BYTEA EXISTS: %v", err)
	}
	var gotIDs []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			t.Fatal(err)
		}
		gotIDs = append(gotIDs, id)
	}
	_ = rows.Close()
	if len(gotIDs) != 1 || gotIDs[0] != 1 {
		t.Fatalf("BYTEA EXISTS got %v, want [1]", gotIDs)
	}

	rows, err = db.Query(`SELECT o.id FROM bin_outer o WHERE NOT EXISTS (SELECT 1 FROM bin_inner i WHERE i.payload = o.payload) ORDER BY o.id`)
	if err != nil {
		t.Fatalf("BYTEA NOT EXISTS: %v", err)
	}
	gotIDs = gotIDs[:0]
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			t.Fatal(err)
		}
		gotIDs = append(gotIDs, id)
	}
	_ = rows.Close()
	if len(gotIDs) != 2 || gotIDs[0] != 2 || gotIDs[1] != 3 {
		t.Fatalf("BYTEA NOT EXISTS got %v, want [2 3]", gotIDs)
	}

	// 2. UUID outer column vs TEXT inner column containing 'not-a-uuid' + a valid matching UUID:
	// must NOT raise invalid-UUID syntax error on 'not-a-uuid', and must match valid UUID cleanly.
	const uuidMatch = "550e8400-e29b-41d4-a716-446655440000"
	const uuidMiss = "550e8400-e29b-41d4-a716-446655440001"
	if _, err := db.Exec(`CREATE TABLE uuid_outer (id INT PRIMARY KEY, uid UUID)`); err != nil {
		t.Fatalf("create uuid_outer: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE txt_inner (id INT PRIMARY KEY, raw TEXT)`); err != nil {
		t.Fatalf("create txt_inner: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`INSERT INTO uuid_outer VALUES (1, '%s'), (2, '%s'), (3, NULL)`, uuidMatch, uuidMiss)); err != nil {
		t.Fatalf("insert uuid_outer: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`INSERT INTO txt_inner VALUES (1, 'not-a-uuid'), (2, '%s'), (3, NULL)`, uuidMatch)); err != nil {
		t.Fatalf("insert txt_inner: %v", err)
	}

	rows, err = db.Query(`SELECT o.id FROM uuid_outer o WHERE EXISTS (SELECT 1 FROM txt_inner i WHERE i.raw = o.uid) ORDER BY o.id`)
	if err != nil {
		t.Fatalf("UUID outer vs TEXT inner EXISTS: %v", err)
	}
	gotIDs = gotIDs[:0]
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			t.Fatal(err)
		}
		gotIDs = append(gotIDs, id)
	}
	_ = rows.Close()
	if len(gotIDs) != 1 || gotIDs[0] != 1 {
		t.Fatalf("UUID outer vs TEXT inner EXISTS got %v, want [1]", gotIDs)
	}

	rows, err = db.Query(`SELECT o.id FROM uuid_outer o WHERE NOT EXISTS (SELECT 1 FROM txt_inner i WHERE i.raw = o.uid) ORDER BY o.id`)
	if err != nil {
		t.Fatalf("UUID outer vs TEXT inner NOT EXISTS: %v", err)
	}
	gotIDs = gotIDs[:0]
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			t.Fatal(err)
		}
		gotIDs = append(gotIDs, id)
	}
	_ = rows.Close()
	if len(gotIDs) != 2 || gotIDs[0] != 2 || gotIDs[1] != 3 {
		t.Fatalf("UUID outer vs TEXT inner NOT EXISTS got %v, want [2 3]", gotIDs)
	}

	// 3. Volatile inner subqueries (e.g. RANDOM() in WHERE, correlation key, or
	// aggregate arg) must fail closed with ErrUnsupportedSQL rather than sharing
	// a single materialized result across outer rows.
	if _, err := db.Exec(`CREATE TABLE vol_outer (id INT PRIMARY KEY, k INT)`); err != nil {
		t.Fatalf("create vol_outer: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE vol_inner (id INT PRIMARY KEY, k INT)`); err != nil {
		t.Fatalf("create vol_inner: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO vol_outer VALUES (1, 10), (2, 10), (3, NULL)`); err != nil {
		t.Fatalf("insert vol_outer: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO vol_inner VALUES (1, 10), (2, NULL)`); err != nil {
		t.Fatalf("insert vol_inner: %v", err)
	}

	volatileQueries := []string{
		`SELECT o.id FROM vol_outer o WHERE EXISTS (SELECT 1 FROM vol_inner i WHERE i.k = o.k AND RANDOM() < 0.5)`,
		`SELECT o.id FROM vol_outer o WHERE EXISTS (SELECT 1 FROM vol_inner i WHERE (CASE WHEN RANDOM() >= 0 THEN i.k ELSE NULL END) = o.k)`,
		`SELECT o.id, (SELECT COUNT(*) FROM vol_inner i WHERE i.k = o.k AND RANDOM() < 0.5) FROM vol_outer o`,
		`SELECT o.id, (SELECT COUNT(*) FROM vol_inner i WHERE (CASE WHEN RANDOM() >= 0 THEN i.k ELSE NULL END) = o.k) FROM vol_outer o`,
		`SELECT o.id, (SELECT SUM(i.k + RANDOM()) FROM vol_inner i WHERE i.k = o.k) FROM vol_outer o`,
	}
	for _, q := range volatileQueries {
		if _, err := db.Query(q); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("volatile inner query %q: got err=%v, want ErrUnsupportedSQL", q, err)
		}
	}

	// 4. Distinct Int64DomainSet EXISTS subqueries with identical size (70) and
	// identical min/max endpoints (1..200) must produce distinct grouping keys in
	// execMemGroupBy (regression for sql/compiler.go:3186).
	if _, err := db.Exec(`CREATE TABLE dom_outer (id INT PRIMARY KEY, k INT)`); err != nil {
		t.Fatalf("create dom_outer: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE dom_inner_a (id INT PRIMARY KEY, k INT)`); err != nil {
		t.Fatalf("create dom_inner_a: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE dom_inner_b (id INT PRIMARY KEY, k INT)`); err != nil {
		t.Fatalf("create dom_inner_b: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO dom_outer VALUES (1, 1), (2, 2), (3, 3), (4, 999)`); err != nil {
		t.Fatalf("insert dom_outer: %v", err)
	}
	// Populate 70 distinct int64 keys in each inner table (>64 threshold for Int64DomainSet),
	// with identical min=1, max=200, and 68 shared keys {1, 10..76, 200}, differing only in 2 vs 3!
	if _, err := db.Exec(`INSERT INTO dom_inner_a VALUES (1, 1), (2, 2), (3, 200)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO dom_inner_b VALUES (1, 1), (2, 3), (3, 200)`); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 67; i++ {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO dom_inner_a VALUES (%d, %d)`, 4+i, 10+i)); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO dom_inner_b VALUES (%d, %d)`, 4+i, 10+i)); err != nil {
			t.Fatal(err)
		}
	}

	rows, err = db.Query(`
		WITH o AS (SELECT id, k FROM dom_outer)
		SELECT
			o.k,
			EXISTS (SELECT 1 FROM dom_inner_a a WHERE a.k = o.k) AS in_a,
			EXISTS (SELECT 1 FROM dom_inner_b b WHERE b.k = o.k) AS in_b,
			COUNT(*) AS cnt
		FROM o
		GROUP BY
			o.k,
			EXISTS (SELECT 1 FROM dom_inner_a a WHERE a.k = o.k),
			EXISTS (SELECT 1 FROM dom_inner_b b WHERE b.k = o.k)
		ORDER BY o.k
	`)
	if err != nil {
		t.Fatalf("distinct Int64Domain GROUP BY EXISTS: %v", err)
	}
	type domRow struct {
		k        int64
		inA, inB bool
		cnt      int64
	}
	var domGot []domRow
	for rows.Next() {
		var r domRow
		if err := rows.Scan(&r.k, &r.inA, &r.inB, &r.cnt); err != nil {
			_ = rows.Close()
			t.Fatal(err)
		}
		domGot = append(domGot, r)
	}
	_ = rows.Close()
	wantDom := []domRow{
		{k: 1, inA: true, inB: true, cnt: 1},
		{k: 2, inA: true, inB: false, cnt: 1},
		{k: 3, inA: false, inB: true, cnt: 1},
		{k: 999, inA: false, inB: false, cnt: 1},
	}
	if len(domGot) != len(wantDom) {
		t.Fatalf("distinct Int64Domain GROUP BY got %+v, want %+v", domGot, wantDom)
	}
	for i := range wantDom {
		if domGot[i] != wantDom[i] {
			t.Fatalf("distinct Int64Domain GROUP BY row %d got %+v, want %+v", i, domGot[i], wantDom[i])
		}
	}

	// 5. Repeated correlated scalar aggregate subquery in both SELECT and GROUP BY
	// (without alias or ordinal) must resolve to the same canonical group key in
	// execMemGroupBy (regression for review comment 5094024032).
	if _, err := db.Exec(`CREATE TABLE sagg_grp_o (id INT PRIMARY KEY, k INT, s TEXT)`); err != nil {
		t.Fatalf("create sagg_grp_o: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE sagg_grp_i (id INT PRIMARY KEY, k INT, s TEXT, v INT)`); err != nil {
		t.Fatalf("create sagg_grp_i: %v", err)
	}
	// Outer rows:
	// - k=1 -> 2 inner matches (id=1,2), k=2 -> 2 inner matches (id=3), k=3 -> 1 inner match (id=4), k=4 -> 0 inner matches (id=5)
	// So grouping by (SELECT COUNT(*) FROM sagg_grp_i i WHERE i.k = o.k) yields:
	//   (sub_cnt=0, grp_rows=1), (sub_cnt=1, grp_rows=1), (sub_cnt=2, grp_rows=3).
	if _, err := db.Exec(`INSERT INTO sagg_grp_o VALUES (1, 1, 'a'), (2, 1, 'a'), (3, 2, 'b'), (4, 3, 'c'), (5, 4, 'd')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sagg_grp_i VALUES (1, 1, 'a', 10), (2, 1, 'a', 20), (3, 2, 'b', 5), (4, 2, 'b', 15), (5, 3, 'c', 7)`); err != nil {
		t.Fatal(err)
	}

	// Int64Map path: repeated correlated scalar COUNT(*) in SELECT and GROUP BY without alias/ordinal.
	rows, err = db.Query(`
		SELECT
			(SELECT COUNT(*) FROM sagg_grp_i i WHERE i.k = o.k),
			COUNT(*)
		FROM sagg_grp_o o
		GROUP BY (SELECT COUNT(*) FROM sagg_grp_i i WHERE i.k = o.k)
		ORDER BY 1
	`)
	if err != nil {
		t.Fatalf("repeated scalar agg in SELECT and GROUP BY (Int64Map): %v", err)
	}
	type saggGrpRow struct{ subCnt, grpRows int64 }
	var saggGot []saggGrpRow
	for rows.Next() {
		var r saggGrpRow
		if err := rows.Scan(&r.subCnt, &r.grpRows); err != nil {
			_ = rows.Close()
			t.Fatal(err)
		}
		saggGot = append(saggGot, r)
	}
	_ = rows.Close()
	wantSagg := []saggGrpRow{
		{subCnt: 0, grpRows: 1},
		{subCnt: 1, grpRows: 1},
		{subCnt: 2, grpRows: 3},
	}
	if len(saggGot) != len(wantSagg) {
		t.Fatalf("repeated scalar agg GROUP BY (Int64Map) got %+v, want %+v", saggGot, wantSagg)
	}
	for i := range wantSagg {
		if saggGot[i] != wantSagg[i] {
			t.Fatalf("repeated scalar agg GROUP BY (Int64Map) row %d got %+v, want %+v", i, saggGot[i], wantSagg[i])
		}
	}

	// ValMap (string key) path + two distinct scalar aggs in SELECT & GROUP BY.
	rows, err = db.Query(`
		SELECT
			(SELECT COUNT(*) FROM sagg_grp_i i WHERE i.s = o.s),
			(SELECT SUM(i.v) FROM sagg_grp_i i WHERE i.s = o.s),
			COUNT(*)
		FROM sagg_grp_o o
		GROUP BY
			(SELECT COUNT(*) FROM sagg_grp_i i WHERE i.s = o.s),
			(SELECT SUM(i.v) FROM sagg_grp_i i WHERE i.s = o.s)
		ORDER BY 1, 2 NULLS FIRST
	`)
	if err != nil {
		t.Fatalf("repeated scalar agg in SELECT and GROUP BY (ValMap): %v", err)
	}
	type saggValRow struct {
		subCnt  int64
		subSum  stdsql.NullInt64
		grpRows int64
	}
	var saggValGot []saggValRow
	for rows.Next() {
		var r saggValRow
		if err := rows.Scan(&r.subCnt, &r.subSum, &r.grpRows); err != nil {
			_ = rows.Close()
			t.Fatal(err)
		}
		saggValGot = append(saggValGot, r)
	}
	_ = rows.Close()
	// Groups: (0, NULL, 1 row), (1, 7, 1 row), (2, 20, 1 row), (2, 30, 2 rows).
	if len(saggValGot) != 4 ||
		saggValGot[0].subCnt != 0 || saggValGot[0].subSum.Valid || saggValGot[0].grpRows != 1 ||
		saggValGot[1].subCnt != 1 || !saggValGot[1].subSum.Valid || saggValGot[1].subSum.Int64 != 7 || saggValGot[1].grpRows != 1 ||
		saggValGot[2].subCnt != 2 || !saggValGot[2].subSum.Valid || saggValGot[2].subSum.Int64 != 20 || saggValGot[2].grpRows != 1 ||
		saggValGot[3].subCnt != 2 || !saggValGot[3].subSum.Valid || saggValGot[3].subSum.Int64 != 30 || saggValGot[3].grpRows != 2 {
		t.Fatalf("repeated scalar agg GROUP BY (ValMap) got %+v", saggValGot)
	}
}

func TestSubqueryDecorrelate_NativeWhereInAndNotIn_SemanticsAndParity(t *testing.T) {
	db, cleanup := setupDecorrelateHitsFixture(t)
	defer cleanup()

	// Helper to collect int64 IDs from a query.
	queryIDs := func(q string) []int64 {
		t.Helper()
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer func() { _ = rows.Close() }()
		var out []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan %q: %v", q, err)
			}
			out = append(out, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err %q: %v", q, err)
		}
		return out
	}

	// Compare native columnar outer table execution directly against a CTE outer
	// table (which forces the memTable extended path) for exact SQL 3-valued parity.
	parityCases := []struct {
		name      string
		whereExpr string
		wantIDs   []int64
	}{
		{
			name:      "IN_small_int_set_non_null",
			whereExpr: `ClientIP IN (SELECT ClientIP FROM hits WHERE IsMobile = 1 AND ClientIP IS NOT NULL)`,
			wantIDs:   []int64{1, 2, 3, 5},
		},
		{
			name:      "IN_int_set_with_inner_NULL",
			whereExpr: `ClientIP IN (SELECT ClientIP FROM hits WHERE IsMobile = 1)`,
			wantIDs:   []int64{1, 2, 3, 5},
		},
		{
			name:      "IN_empty_set",
			whereExpr: `ClientIP IN (SELECT ClientIP FROM empty_hits)`,
			wantIDs:   nil,
		},
		{
			name:      "NOT_IN_empty_set_includes_NULL_outer",
			whereExpr: `ClientIP NOT IN (SELECT ClientIP FROM empty_hits)`,
			wantIDs:   []int64{1, 2, 3, 4, 5, 6, 7},
		},
		{
			name:      "NOT_IN_non_null_set_excludes_NULL_outer",
			whereExpr: `ClientIP NOT IN (SELECT ClientIP FROM hits WHERE IsMobile = 1 AND ClientIP IS NOT NULL)`,
			wantIDs:   []int64{4},
		},
		{
			name:      "NOT_IN_set_containing_NULL_returns_empty",
			whereExpr: `ClientIP NOT IN (SELECT ClientIP FROM hits WHERE IsMobile = 1)`,
			wantIDs:   nil,
		},
		{
			name:      "NOT_IN_only_NULL_returns_empty",
			whereExpr: `ClientIP NOT IN (SELECT ClientIP FROM hits WHERE ClientIP IS NULL)`,
			wantIDs:   nil,
		},
		{
			name:      "NOT_wrapping_IN_with_inner_NULL_3vl",
			whereExpr: `NOT (ClientIP IN (SELECT ClientIP FROM hits WHERE IsMobile = 1))`,
			wantIDs:   nil,
		},
		{
			name:      "NOT_wrapping_IN_without_inner_NULL_3vl",
			whereExpr: `NOT (ClientIP IN (SELECT ClientIP FROM hits WHERE IsMobile = 1 AND ClientIP IS NOT NULL))`,
			wantIDs:   []int64{4},
		},
		{
			name:      "NOT_wrapping_NOT_IN_with_inner_NULL_3vl",
			whereExpr: `NOT (ClientIP NOT IN (SELECT ClientIP FROM hits WHERE IsMobile = 1))`,
			wantIDs:   []int64{1, 2, 3, 5},
		},
		{
			name:      "IN_with_inner_NULL_OR_id6_3vl",
			whereExpr: `(ClientIP IN (SELECT ClientIP FROM hits WHERE IsMobile = 1)) OR id = 6`,
			wantIDs:   []int64{1, 2, 3, 5, 6},
		},
		{
			name:      "IN_with_inner_NULL_IS_NULL_3vl",
			whereExpr: `(ClientIP IN (SELECT ClientIP FROM hits WHERE IsMobile = 1)) IS NULL`,
			wantIDs:   []int64{4, 6, 7},
		},
		{
			name:      "IN_string_set_non_null",
			whereExpr: `Region IN (SELECT Region FROM hits WHERE IsMobile = 1 AND Region IS NOT NULL)`,
			wantIDs:   []int64{3, 4},
		},
		{
			name:      "NOT_IN_string_set_non_null",
			whereExpr: `Region NOT IN (SELECT Region FROM hits WHERE IsMobile = 1 AND Region IS NOT NULL)`,
			wantIDs:   []int64{1, 2, 6},
		},
		{
			name:      "NOT_IN_string_set_with_NULL",
			whereExpr: `Region NOT IN (SELECT Region FROM hits WHERE IsMobile = 1)`,
			wantIDs:   nil,
		},
	}

	for _, tc := range parityCases {
		t.Run(tc.name, func(t *testing.T) {
			nativeSQL := fmt.Sprintf(`SELECT id FROM hits WHERE %s ORDER BY id`, tc.whereExpr)
			cteSQL := fmt.Sprintf(`WITH h AS (SELECT id, UserAgent, IsMobile, ClientIP, CounterID, AdvEngineID, NetMajor, HTTPError, ResponseTime, OptVal, Region FROM hits) SELECT id FROM h WHERE %s ORDER BY id`, tc.whereExpr)

			gotNative := queryIDs(nativeSQL)
			gotCTE := queryIDs(cteSQL)
			if fmt.Sprint(gotNative) != fmt.Sprint(tc.wantIDs) {
				t.Fatalf("native %s: got %v, want %v", tc.name, gotNative, tc.wantIDs)
			}
			if fmt.Sprint(gotCTE) != fmt.Sprint(gotNative) {
				t.Fatalf("parity %s: native=%v vs cte=%v", tc.name, gotNative, gotCTE)
			}
		})
	}

	// CTE source consumed by IN subquery on a columnar outer table.
	cteInIDs := queryIDs(`
		WITH top_c AS (
			SELECT CounterID FROM hits WHERE CounterID IS NOT NULL GROUP BY CounterID HAVING COUNT(*) >= 3
		)
		SELECT id FROM hits WHERE CounterID IN (SELECT CounterID FROM top_c) ORDER BY id
	`)
	if fmt.Sprint(cteInIDs) != "[1 2 3]" {
		t.Fatalf("CTE IN subquery got %v, want [1 2 3]", cteInIDs)
	}

	// Large (>100) distinct int64 IN / NOT IN set on columnar tables (with duplicates & NULL).
	if _, err := db.Exec(`CREATE TABLE lg_outer (id INT, k INT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE lg_inner (id INT, k INT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	{
		var b strings.Builder
		b.WriteString(`INSERT INTO lg_outer VALUES `)
		for i := 0; i < 200; i++ {
			if i > 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "(%d, %d)", i, i)
		}
		b.WriteString(", (999, NULL)")
		if _, err := db.Exec(b.String()); err != nil {
			t.Fatal(err)
		}
	}
	{
		var b strings.Builder
		b.WriteString(`INSERT INTO lg_inner VALUES `)
		rid := 1
		for k := 0; k < 240; k += 2 {
			for dup := 0; dup < 2; dup++ {
				if rid > 1 {
					b.WriteString(", ")
				}
				fmt.Fprintf(&b, "(%d, %d)", rid, k)
				rid++
			}
		}
		fmt.Fprintf(&b, ", (%d, NULL)", rid)
		if _, err := db.Exec(b.String()); err != nil {
			t.Fatal(err)
		}
	}

	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM lg_outer WHERE k IN (SELECT k FROM lg_inner WHERE k IS NOT NULL)`).Scan(&cnt); err != nil || cnt != 100 {
		t.Fatalf("large IN non-null got (%d, %v), want (100, nil)", cnt, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM lg_outer WHERE k NOT IN (SELECT k FROM lg_inner WHERE k IS NOT NULL)`).Scan(&cnt); err != nil || cnt != 100 {
		t.Fatalf("large NOT IN non-null got (%d, %v), want (100, nil)", cnt, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM lg_outer WHERE k NOT IN (SELECT k FROM lg_inner)`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("large NOT IN with NULL got (%d, %v), want (0, nil)", cnt, err)
	}

	// Non-scalar BYTEA IN subquery falls back cleanly via preResolvedWhere without error.
	if _, err := db.Exec(`CREATE TABLE bin_in_o (id INT PRIMARY KEY, payload BYTEA)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE bin_in_i (id INT PRIMARY KEY, payload BYTEA)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO bin_in_o VALUES (1, '\xdeadbeef'), (2, '\xcafebabe'), (3, NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO bin_in_i VALUES (1, '\xdeadbeef')`); err != nil {
		t.Fatal(err)
	}
	binIDs := queryIDs(`SELECT id FROM bin_in_o WHERE payload IN (SELECT payload FROM bin_in_i) ORDER BY id`)
	if fmt.Sprint(binIDs) != "[1]" {
		t.Fatalf("BYTEA IN got %v, want [1]", binIDs)
	}

	// UUID IN subquery: normalizes uppercase/lowercase and errors on invalid UUID.
	const u1 = "550e8400-e29b-41d4-a716-446655440000"
	const u1Upper = "550E8400-E29B-41D4-A716-446655440000"
	const u2 = "550e8400-e29b-41d4-a716-446655440001"
	if _, err := db.Exec(`CREATE TABLE uuid_in_o (id INT PRIMARY KEY, uid UUID)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE uuid_in_txt (id INT PRIMARY KEY, raw TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(fmt.Sprintf(`INSERT INTO uuid_in_o VALUES (1, '%s'), (2, '%s'), (3, NULL)`, u1, u2)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(fmt.Sprintf(`INSERT INTO uuid_in_txt VALUES (1, '%s')`, u1Upper)); err != nil {
		t.Fatal(err)
	}
	uuidIDs := queryIDs(`SELECT id FROM uuid_in_o WHERE uid IN (SELECT raw FROM uuid_in_txt) ORDER BY id`)
	if fmt.Sprint(uuidIDs) != "[1]" {
		t.Fatalf("UUID IN valid text got %v, want [1]", uuidIDs)
	}
	if _, err := db.Exec(`INSERT INTO uuid_in_txt VALUES (2, 'not-a-uuid')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Query(`SELECT id FROM uuid_in_o WHERE uid IN (SELECT raw FROM uuid_in_txt)`); err == nil || !strings.Contains(err.Error(), "invalid input syntax for type uuid") {
		t.Fatalf("UUID IN invalid text got err=%v, want invalid uuid syntax error", err)
	}

	// Error cases: multi-column IN subquery -> ErrSyntax; correlated IN -> ErrUnsupportedSQL.
	if _, err := db.Query(`SELECT id FROM hits WHERE ClientIP IN (SELECT ClientIP, CounterID FROM hits)`); !errors.Is(err, tdbsql.ErrSyntax) {
		t.Fatalf("multi-col IN subquery got err=%v, want ErrSyntax", err)
	}
	if _, err := db.Query(`SELECT h.id FROM hits h WHERE h.ClientIP IN (SELECT m.ClientIP FROM hits m WHERE m.CounterID = h.CounterID)`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("correlated IN subquery got err=%v, want ErrUnsupportedSQL", err)
	}
}

func TestSubqueryDecorrelate_NativeWhereScalarSubquery_SemanticsAndParity(t *testing.T) {
	db, cleanup := setupDecorrelateHitsFixture(t)
	defer cleanup()

	if _, err := db.Exec(`
		CREATE TABLE events (
			id BIGINT,
			EventDate DATE,
			EventTime TIMESTAMP,
			CounterID INT,
			Score DOUBLE PRECISION,
			Tag TEXT
		) ENGINE = column
	`); err != nil {
		t.Fatalf("create events: %v", err)
	}
	eventInserts := []string{
		`(1, '2013-07-01', '2013-07-01 10:00:00', 10, 1.5, 'a')`,
		`(2, '2013-07-15', '2013-07-15 12:30:00', 10, 2.5, 'b')`,
		`(3, '2013-07-31', '2013-07-31 23:59:59', 10, 3.5, 'c')`,
		`(4, '2013-07-31', '2013-07-31 23:59:59', 20, 4.5, 'c')`,
		`(5, '2013-07-10', '2013-07-10 08:00:00', 20, NULL, NULL)`,
	}
	for _, vals := range eventInserts {
		if _, err := db.Exec(`INSERT INTO events VALUES ` + vals); err != nil {
			t.Fatalf("insert events %s: %v", vals, err)
		}
	}

	queryIDs := func(q string) []int64 {
		t.Helper()
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer func() { _ = rows.Close() }()
		var out []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("scan %q: %v", q, err)
			}
			out = append(out, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err %q: %v", q, err)
		}
		return out
	}

	// 1. WHERE EventDate = (SELECT MAX(EventDate) FROM events)
	got := queryIDs(`SELECT id FROM events WHERE EventDate = (SELECT MAX(EventDate) FROM events) ORDER BY id`)
	if fmt.Sprint(got) != "[3 4]" {
		t.Fatalf("MAX(EventDate) scalar WHERE got %v, want [3 4]", got)
	}
	gotCTE := queryIDs(`WITH e AS (SELECT id, EventDate, EventTime, CounterID, Score, Tag FROM events) SELECT id FROM e WHERE EventDate = (SELECT MAX(EventDate) FROM events) ORDER BY id`)
	if fmt.Sprint(gotCTE) != fmt.Sprint(got) {
		t.Fatalf("MAX(EventDate) parity: native=%v vs cte=%v", got, gotCTE)
	}

	// 2. WHERE EventTime = (SELECT MAX(EventTime) FROM events)
	got = queryIDs(`SELECT id FROM events WHERE EventTime = (SELECT MAX(EventTime) FROM events) ORDER BY id`)
	if fmt.Sprint(got) != "[3 4]" {
		t.Fatalf("MAX(EventTime) scalar WHERE got %v, want [3 4]", got)
	}

	// 3. WHERE CounterID = (SELECT CounterID FROM events GROUP BY CounterID ORDER BY COUNT(*) DESC LIMIT 1)
	got = queryIDs(`SELECT id FROM events WHERE CounterID = (SELECT CounterID FROM events GROUP BY CounterID ORDER BY COUNT(*) DESC LIMIT 1) ORDER BY id`)
	if fmt.Sprint(got) != "[1 2 3]" {
		t.Fatalf("top CounterID scalar WHERE got %v, want [1 2 3]", got)
	}

	// 4. WHERE Score BETWEEN (SELECT MIN(Score) ...) AND (SELECT MAX(Score) ...)
	got = queryIDs(`SELECT id FROM events WHERE Score BETWEEN (SELECT MIN(Score) FROM events WHERE CounterID = 10) AND (SELECT MAX(Score) FROM events WHERE CounterID = 10) ORDER BY id`)
	if fmt.Sprint(got) != "[1 2 3]" {
		t.Fatalf("BETWEEN scalar subqueries got %v, want [1 2 3]", got)
	}

	// 5. 0-row scalar subquery -> NULL.
	got = queryIDs(`SELECT id FROM hits WHERE ClientIP = (SELECT ClientIP FROM empty_hits LIMIT 1) ORDER BY id`)
	if len(got) != 0 {
		t.Fatalf("0-row scalar eq got %v, want empty", got)
	}
	got = queryIDs(`SELECT id FROM hits WHERE ClientIP = COALESCE((SELECT ClientIP FROM empty_hits LIMIT 1), 200) ORDER BY id`)
	if fmt.Sprint(got) != "[4]" {
		t.Fatalf("0-row scalar COALESCE got %v, want [4]", got)
	}

	// 6. Combined scalar + IN + EXISTS in the same WHERE clause!
	got = queryIDs(`
		SELECT h.id
		FROM hits h
		WHERE h.CounterID = (SELECT CounterID FROM hits WHERE CounterID IS NOT NULL GROUP BY CounterID ORDER BY COUNT(*) DESC LIMIT 1)
		  AND h.ClientIP IN (SELECT ClientIP FROM hits WHERE IsMobile = 1 AND ClientIP IS NOT NULL)
		  AND EXISTS (SELECT 1 FROM hits m WHERE m.Region = h.Region AND m.IsMobile = 1)
		ORDER BY h.id
	`)
	if fmt.Sprint(got) != "[3]" {
		t.Fatalf("combined scalar+IN+EXISTS WHERE got %v, want [3]", got)
	}

	// 7. Mixed correlated scalar agg + uncorrelated IN falls back cleanly to extended path.
	got = queryIDs(`
		SELECT h.id
		FROM hits h
		WHERE h.CounterID IN (SELECT CounterID FROM hits WHERE CounterID IS NOT NULL)
		  AND (SELECT COUNT(*) FROM hits m WHERE m.CounterID = h.CounterID AND m.AdvEngineID <> 0) > 0
		ORDER BY h.id
	`)
	if fmt.Sprint(got) != "[1 2 3]" {
		t.Fatalf("mixed correlated scalar agg + IN got %v, want [1 2 3]", got)
	}

	// 8. Error cases: 2-row scalar subquery -> cardinality error; 2-column -> ErrSyntax.
	if _, err := db.Query(`SELECT id FROM events WHERE CounterID = (SELECT CounterID FROM events LIMIT 2)`); err == nil || !strings.Contains(err.Error(), "more than one row") {
		t.Fatalf("2-row scalar subquery got err=%v, want cardinality error", err)
	}
	if _, err := db.Query(`SELECT id FROM events WHERE CounterID = (SELECT CounterID, Tag FROM events LIMIT 1)`); !errors.Is(err, tdbsql.ErrSyntax) {
		t.Fatalf("2-col scalar subquery got err=%v, want ErrSyntax", err)
	}
}

func TestSubqueryDecorrelate_NativeWhereInAndScalar_ProvesColumnarPathWithoutMemTable(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	setupDB := tdbsql.OpenDB(mgr)
	defer func() { _ = setupDB.Close() }()

	if _, err := setupDB.Exec(`
		CREATE TABLE big_col (
			id BIGINT,
			CounterID INT,
			EventDate TEXT,
			Payload TEXT
		) ENGINE = column
	`); err != nil {
		t.Fatalf("create big_col: %v", err)
	}

	// Insert 2,000 rows each carrying a 2 KiB Payload (~4 MiB total) in batched
	// multi-row INSERTs. Under a 512 KiB MaxMemoryBytes budget, materializing
	// big_col into a memTable fails with query.ErrMemoryLimitExceeded, whereas
	// native columnar execution projects only CounterID/EventDate and succeeds
	// well inside the budget!
	pad := strings.Repeat("x", 2048)
	const batchSize = 200
	for start := 1; start <= 2000; start += batchSize {
		end := start + batchSize - 1
		if end > 2000 {
			end = 2000
		}
		var b strings.Builder
		b.WriteString(`INSERT INTO big_col VALUES `)
		args := make([]any, 0, (end-start+1)*4)
		pIdx := 1
		for i := start; i <= end; i++ {
			if i > start {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "($%d, $%d, $%d, $%d)", pIdx, pIdx+1, pIdx+2, pIdx+3)
			pIdx += 4
			// CounterID distribution: 1..100, with CounterID=7 boosted so it is the unique top CounterID.
			cid := (i % 100) + 1
			if i <= 150 {
				cid = 7
			}
			evDate := fmt.Sprintf("2013-07-%02d", (i%31)+1)
			args = append(args, i, cid, evDate, pad)
		}
		if _, err := setupDB.Exec(b.String(), args...); err != nil {
			t.Fatalf("insert batch %d..%d: %v", start, end, err)
		}
	}

	// Open DB with tight 512 KiB memory budget.
	tightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(512*1024))
	defer func() { _ = tightDB.Close() }()

	// Sanity check: forcing memTable materialization of big_col via CTE MUST fail
	// with ErrMemoryLimitExceeded under the 512 KiB budget.
	var dummy int64
	if err := tightDB.QueryRow(`
		WITH c AS (SELECT id, CounterID, EventDate, Payload FROM big_col)
		SELECT COUNT(*) FROM c WHERE EventDate = '2013-07-31'
	`).Scan(&dummy); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected CTE memTable materialization to hit ErrMemoryLimitExceeded, got (%d, %v)", dummy, err)
	}

	// Compute expected counts on unconstrained DB first.
	var wantMaxDate, wantTopCID, wantIn, wantNotIn, wantCTEIn int64
	qMaxDate := `SELECT COUNT(*) FROM big_col WHERE EventDate = (SELECT MAX(EventDate) FROM big_col)`
	qTopCID := `SELECT COUNT(*) FROM big_col WHERE CounterID = (SELECT CounterID FROM big_col GROUP BY CounterID ORDER BY COUNT(*) DESC LIMIT 1)`
	qIn := `SELECT COUNT(*) FROM big_col WHERE CounterID IN (SELECT CounterID FROM big_col WHERE EventDate = '2013-07-31')`
	qNotIn := `SELECT COUNT(*) FROM big_col WHERE CounterID NOT IN (SELECT CounterID FROM big_col WHERE CounterID <= 10)`
	qCTEIn := `WITH top_c AS (SELECT CounterID FROM big_col GROUP BY CounterID ORDER BY COUNT(*) DESC LIMIT 5) SELECT COUNT(*) FROM big_col WHERE CounterID IN (SELECT CounterID FROM top_c)`

	if err := setupDB.QueryRow(qMaxDate).Scan(&wantMaxDate); err != nil {
		t.Fatal(err)
	}
	if err := setupDB.QueryRow(qTopCID).Scan(&wantTopCID); err != nil {
		t.Fatal(err)
	}
	if err := setupDB.QueryRow(qIn).Scan(&wantIn); err != nil {
		t.Fatal(err)
	}
	if err := setupDB.QueryRow(qNotIn).Scan(&wantNotIn); err != nil {
		t.Fatal(err)
	}
	if err := setupDB.QueryRow(qCTEIn).Scan(&wantCTEIn); err != nil {
		t.Fatal(err)
	}

	// All 5 queries MUST succeed under the tight 512 KiB budget (proving native
	// columnar execution skipped outer memTable materialization!) with exact counts.
	checks := []struct {
		name string
		sql  string
		want int64
	}{
		{"scalar_MAX_EventDate", qMaxDate, wantMaxDate},
		{"scalar_top_CounterID", qTopCID, wantTopCID},
		{"uncorrelated_IN", qIn, wantIn},
		{"uncorrelated_NOT_IN", qNotIn, wantNotIn},
		{"CTE_IN", qCTEIn, wantCTEIn},
	}
	for _, tc := range checks {
		var got int64
		if err := tightDB.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s under 512 KiB budget failed (did it fall back to memTable?): %v", tc.name, err)
		}
		if got != tc.want {
			t.Fatalf("%s got %d, want %d", tc.name, got, tc.want)
		}
	}

	// Pre-cancelled context must fail promptly with context.Canceled.
	ctxCancel, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := setupDB.QueryContext(ctxCancel, qIn); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled native IN got err=%v, want context.Canceled", err)
	}
	if _, err := setupDB.QueryContext(ctxCancel, qMaxDate); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled native scalar got err=%v, want context.Canceled", err)
	}

	// Concurrent -race stress across native IN, NOT IN, and scalar WHERE pushdown.
	const workers = 8
	var wg sync.WaitGroup
	errCh := make(chan error, workers*3)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var c int64
			if err := setupDB.QueryRow(qIn).Scan(&c); err != nil || c != wantIn {
				errCh <- fmt.Errorf("concurrent IN: got (%d, %v), want (%d, nil)", c, err, wantIn)
				return
			}
			if err := setupDB.QueryRow(qNotIn).Scan(&c); err != nil || c != wantNotIn {
				errCh <- fmt.Errorf("concurrent NOT IN: got (%d, %v), want (%d, nil)", c, err, wantNotIn)
				return
			}
			if err := setupDB.QueryRow(qTopCID).Scan(&c); err != nil || c != wantTopCID {
				errCh <- fmt.Errorf("concurrent scalar: got (%d, %v), want (%d, nil)", c, err, wantTopCID)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
