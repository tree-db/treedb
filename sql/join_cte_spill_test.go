package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func cb1b6OpenTestDB(t *testing.T) (*collections.CollectionManager, *stdsql.DB, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	db := OpenDB(mgr)
	return mgr, db, func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func cb1b6ExecMust(t *testing.T, db *stdsql.DB, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

func cb1b6QueryRows(t *testing.T, db *stdsql.DB, q string) [][]any {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("query failed: %s\nerr: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("Columns: %v", err)
	}
	var out [][]any
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		out = append(out, vals)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	return out
}

func cb1b6AssertRowsEqual(t *testing.T, label string, got, want [][]any) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count mismatch: got %d, want %d\ngot:  %v\nwant: %v", label, len(got), len(want), got, want)
	}
	for i := range got {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("%s row %d: col count mismatch: got %v, want %v", label, i, got[i], want[i])
		}
		for j := range got[i] {
			gv, wv := got[i][j], want[i][j]
			gf, gok := gv.(float64)
			wf, wok := wv.(float64)
			if gok && wok {
				if math.IsNaN(gf) && math.IsNaN(wf) {
					continue
				}
				if math.Abs(gf-wf) <= 1e-9*(1+math.Abs(wf)) {
					continue
				}
				t.Fatalf("%s row %d col %d: got %v, want %v", label, i, j, gv, wv)
			}
			if !reflect.DeepEqual(gv, wv) {
				t.Fatalf("%s row %d col %d: got %T(%v), want %T(%v)\ngotRow:  %v\nwantRow: %v", label, i, j, gv, gv, wv, wv, got[i], want[i])
			}
		}
	}
}

func cb1b6TrackRawLoads(t *testing.T) *atomic.Int64 {
	t.Helper()
	return cb1b6TrackRawLoadsFor(t, "hits")
}

func cb1b6TrackRawLoadsFor(t *testing.T, tableName string) *atomic.Int64 {
	t.Helper()
	var count atomic.Int64
	fn := func(name string) {
		if name == tableName {
			count.Add(1)
		}
	}
	prev := testOnLoadCollectionToMemTable.Swap(&fn)
	t.Cleanup(func() {
		testOnLoadCollectionToMemTable.Store(prev)
	})
	return &count
}

func cb1b6CreateAndSeedHits(t *testing.T, mgr *collections.CollectionManager, db *stdsql.DB, numRows int) {
	t.Helper()
	cb1b6ExecMust(t, db, `CREATE TABLE hits (
		WatchID BIGINT NOT NULL,
		UserID BIGINT NOT NULL,
		EventDate DATE NOT NULL,
		EventTime TIMESTAMP NOT NULL,
		UserAgent SMALLINT NOT NULL,
		WindowClientHeight INT NOT NULL,
		RegionID INT NOT NULL,
		CounterClass SMALLINT NOT NULL,
		NetMajor INT NOT NULL,
		IsRefresh SMALLINT NOT NULL,
		SilverlightVersion3 INT NOT NULL,
		JavaEnable SMALLINT NOT NULL,
		ResolutionDepth SMALLINT NOT NULL,
		HasGCLID SMALLINT NOT NULL,
		RemoteIP BIGINT NOT NULL,
		TraficSourceID SMALLINT NOT NULL,
		SearchPhrase TEXT NOT NULL,
		AdvEngineID SMALLINT NOT NULL,
		Age SMALLINT NOT NULL
	) ENGINE = column`)

	const batchSize = 200
	var b strings.Builder
	for start := 0; start < numRows; start += batchSize {
		end := start + batchSize
		if end > numRows {
			end = numRows
		}
		b.Reset()
		b.WriteString(`INSERT INTO hits (_id, WatchID, UserID, EventDate, EventTime, UserAgent, WindowClientHeight, RegionID, CounterClass, NetMajor, IsRefresh, SilverlightVersion3, JavaEnable, ResolutionDepth, HasGCLID, RemoteIP, TraficSourceID, SearchPhrase, AdvEngineID, Age) VALUES `)
		for i := start; i < end; i++ {
			if i > start {
				b.WriteByte(',')
			}
			// Deterministic rich distribution covering all CB1B-6 query shapes:
			// - ~numRows/2 distinct UserIDs across multiple EventDates (days 1..28)
			// - RemoteIPs with multiple regions for q025 self-join and early/late split for q022
			// - UserAgent (0..11) skewed toward 1..5 for q041
			// - (RegionID, CounterClass) with refresh clusters for q073
			// - SilverlightVersion3 (0..6) for q100
			// - HasGCLID 1 on early days, 0 on later days for q079
			// - SearchPhrase / AdvEngineID overlapping on subsets of users for q050/q055/q098
			uid := int64((i % (numRows / 2)) + 1)
			day := (i % 28) + 1
			if i >= numRows/2 {
				day = ((i + 3) % 28) + 1
			}
			eventDate := fmt.Sprintf("2013-07-%02d", day)
			hour := i % 24
			minute := (i / 24) % 60
			sec := i % 60
			eventTime := fmt.Sprintf("%s %02d:%02d:%02d", eventDate, hour, minute, sec)

			ua := i % 12
			if i%3 == 0 {
				ua = (i % 5) + 1
			}
			wch := 600 + (i%6)*100
			if i%17 == 0 {
				wch = 0
			}
			regionID := (i % 8) + 1
			counterClass := i % 4
			netMajor := 100 + (i % 7)
			isRefresh := 0
			if i%2 == 0 {
				isRefresh = 1
			}
			sv3 := i % 6
			javaEnable := i % 2
			resDepth := 16 + (i%3)*8
			hasGCLID := 0
			if day <= 5 && uid%3 == 0 {
				hasGCLID = 1
			}
			// RemoteIP: group into /24 subnets (net24 = ip - ip%256)
			subnet := int64((i % (numRows / 8)) + 1)
			remoteIP := subnet*256 + int64(i%16)
			if day >= 25 {
				// Half of subnets vanish before day 25 for q022.
				remoteIP = (subnet/2+1)*256 + int64(i%8)
			}
			traficSource := int((uid + int64(day)) % 5)
			searchPhrase := ""
			if uid%2 == 0 {
				searchPhrase = fmt.Sprintf("q%d", uid%19)
			}
			advEngine := 0
			if uid%3 == 0 {
				advEngine = int((uid % 4) + 1)
			}
			age := int(18 + (uid % 40))

			fmt.Fprintf(&b, "('%d',%d,%d,'%s','%s',%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,'%s',%d,%d)",
				i+1, i+1, uid, eventDate, eventTime, ua, wch, regionID, counterClass, netMajor,
				isRefresh, sv3, javaEnable, resDepth, hasGCLID, remoteIP, traficSource, searchPhrase, advEngine, age)
		}
		cb1b6ExecMust(t, db, b.String())
	}

	col, err := mgr.OpenCollection("hits")
	if err != nil {
		t.Fatalf("open hits: %v", err)
	}
	if _, err := col.FlushColumnarBuffer(); err != nil {
		t.Fatalf("FlushColumnarBuffer(hits): %v", err)
	}
}

func TestJoinSmallSideColumnarPushdown_Q041_Q073_Q100_ZeroFullTableLoad(t *testing.T) {
	mgr, db, cleanup := cb1b6OpenTestDB(t)
	defer cleanup()

	cb1b6CreateAndSeedHits(t, mgr, db, 600)

	// Reference oracle uses ec.loadTable != nil (the unmodified standard
	// execMemJoin fallback path) so we simultaneously verify:
	// (a) exact parity against standard execMemJoin semantics, and
	// (b) Anti-Hydra fail-closed boundary when ec.loadTable != nil.
	refQuery := func(q string) [][]any {
		parsed, err := Parse(q)
		if err != nil {
			t.Fatalf("ref Parse(%s): %v", q, err)
		}
		sel, ok := parsed.(*SelectStmt)
		if !ok {
			t.Fatalf("ref expected *SelectStmt, got %T", parsed)
		}
		resolved, err := resolveSelectWithSearchPath(context.Background(), mgr, nil, sel)
		if err != nil {
			t.Fatalf("ref resolveSelect: %v", err)
		}
		opts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}
		var ec *extendedExecCtx
		ec = &extendedExecCtx{
			ctx:    context.Background(),
			mgr:    mgr,
			opts:   opts,
			budget: newMemBudget(opts),
			ctes:   make(map[string]*memTable),
			loadTable: func(_ context.Context, col *collections.Collection, name, alias string, _ *memBudget) (*memTable, error) {
				if col == nil {
					return nil, collections.ErrCollectionNotFound
				}
				return ec.loadCollectionToMemTable(col, name, alias)
			},
		}
		tbl, err := ec.evalSelect(resolved, nil)
		if err != nil {
			t.Fatalf("ref evalSelect(%s): %v", q, err)
		}
		var out [][]any
		for _, r := range tbl.rows {
			row := make([]any, len(r))
			for i, v := range r {
				switch v.Kind {
				case query.KindNull, query.KindMissing:
					row[i] = nil
				case query.KindInt64:
					row[i] = v.I64
				case query.KindUint64:
					row[i] = v.U64
				case query.KindFloat64:
					row[i] = v.F64
				case query.KindBool:
					row[i] = v.Bool
				case query.KindString:
					row[i] = v.AsString()
				default:
					row[i] = v.AsString()
				}
			}
			out = append(out, row)
		}
		return out
	}

	var pushdownHits atomic.Int64
	hooks := &joinCTESpillTestHooks{
		onSmallSidePushdown: func(table string, _ []string, _ int, _ bool) {
			if table == "hits" {
				pushdownHits.Add(1)
			}
		},
	}
	prevHooks := testJoinCTESpillHooks.Swap(hooks)
	defer testJoinCTESpillHooks.Store(prevHooks)

	rawLoads := cb1b6TrackRawLoads(t)

	// 1. q041: hits x INNER JOIN small CTE b (LIMIT 5) + WHERE x.WindowClientHeight > 0 + GROUP BY + RANK() <= 3
	q041 := `WITH b AS (
			SELECT UserAgent AS ua, COUNT(*) AS n
			FROM hits
			WHERE WindowClientHeight > 0
			GROUP BY UserAgent
			ORDER BY n DESC, ua
			LIMIT 5
		),
		h AS (
			SELECT x.UserAgent AS ua, x.WindowClientHeight AS wch, COUNT(*) AS n
			FROM hits x
			INNER JOIN b ON x.UserAgent = b.ua
			WHERE x.WindowClientHeight > 0
			GROUP BY x.UserAgent, x.WindowClientHeight
		),
		r AS (
			SELECT ua, wch, n, RANK() OVER (PARTITION BY ua ORDER BY n DESC, wch) AS rk
			FROM h
		)
		SELECT ua, wch, n, rk FROM r WHERE rk <= 3 ORDER BY ua, rk, wch`
	want041 := refQuery(q041)
	rawLoads.Store(0)
	got041 := cb1b6QueryRows(t, db, q041)
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q041: expected 0 raw loadCollectionToMemTable calls on hits, got %d", n)
	}
	cb1b6AssertRowsEqual(t, "q041", got041, want041)

	// 1b. q041 join stage directly (without the RANK() Top-K wrapper, which
	// #2572's fused deferred window Top-K hook handles directly with 0 raw loads):
	// verifies small-side columnar IN pushdown on hits x INNER JOIN b.
	q041Join := `WITH b AS (
			SELECT UserAgent AS ua, COUNT(*) AS n
			FROM hits
			WHERE WindowClientHeight > 0
			GROUP BY UserAgent
			ORDER BY n DESC, ua
			LIMIT 5
		)
		SELECT x.UserAgent AS ua, x.WindowClientHeight AS wch, COUNT(*) AS n
		FROM hits x
		INNER JOIN b ON x.UserAgent = b.ua
		WHERE x.WindowClientHeight > 0
		GROUP BY x.UserAgent, x.WindowClientHeight
		ORDER BY n DESC, ua, wch
		LIMIT 20`
	want041Join := refQuery(q041Join)
	rawLoads.Store(0)
	got041Join := cb1b6QueryRows(t, db, q041Join)
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q041_join: expected 0 raw loadCollectionToMemTable calls on hits, got %d", n)
	}
	cb1b6AssertRowsEqual(t, "q041_join", got041Join, want041Join)

	// 2. q073: hits h JOIN derived subquery rc on composite (RegionID, CounterClass) + COUNT(DISTINCT)
	q073 := `SELECT h.NetMajor, COUNT(*) AS hit_count, COUNT(DISTINCT h.RegionID) AS regions, SUM(h.IsRefresh) AS refreshes
		FROM hits h
		JOIN (
			SELECT RegionID, CounterClass
			FROM hits
			WHERE IsRefresh = 1
			GROUP BY RegionID, CounterClass
			HAVING COUNT(*) >= 8
		) rc ON h.RegionID = rc.RegionID AND h.CounterClass = rc.CounterClass
		GROUP BY h.NetMajor
		ORDER BY hit_count DESC, h.NetMajor
		LIMIT 20`
	want073 := refQuery(q073)
	rawLoads.Store(0)
	got073 := cb1b6QueryRows(t, db, q073)
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q073: expected 0 raw loadCollectionToMemTable calls on hits, got %d", n)
	}
	cb1b6AssertRowsEqual(t, "q073", got073, want073)

	// 3. q100: hits h JOIN CTE versions on SilverlightVersion3
	q100 := `WITH versions AS (
			SELECT SilverlightVersion3 AS sv, COUNT(DISTINCT UserID) AS users
			FROM hits
			WHERE SilverlightVersion3 <> 0
			GROUP BY SilverlightVersion3
			HAVING COUNT(DISTINCT UserID) >= 10
		)
		SELECT h.SilverlightVersion3 AS sv3, v.users, COUNT(*) AS views, SUM(h.JavaEnable) AS java_views,
		       AVG(CAST(h.ResolutionDepth AS DOUBLE PRECISION)) AS avg_depth
		FROM hits h
		JOIN versions v ON h.SilverlightVersion3 = v.sv
		GROUP BY h.SilverlightVersion3, v.users
		ORDER BY views DESC, sv3
		LIMIT 20`
	want100 := refQuery(q100)
	rawLoads.Store(0)
	got100 := cb1b6QueryRows(t, db, q100)
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q100: expected 0 raw loadCollectionToMemTable calls on hits, got %d", n)
	}
	cb1b6AssertRowsEqual(t, "q100", got100, want100)

	// 4. Empty / all-NULL build side short-circuit (0 full loads) + duplicate build multiplicity + NULL exclusion.
	qEmptyInner := `WITH empty_v AS (
			SELECT SilverlightVersion3 AS sv FROM hits WHERE SilverlightVersion3 = 999999
		)
		SELECT h.SilverlightVersion3, COUNT(*) AS c
		FROM hits h JOIN empty_v v ON h.SilverlightVersion3 = v.sv
		GROUP BY h.SilverlightVersion3`
	rawLoads.Store(0)
	gotEmpty := cb1b6QueryRows(t, db, qEmptyInner)
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("empty INNER JOIN: expected 0 raw loads on hits, got %d", n)
	}
	if len(gotEmpty) != 0 {
		t.Fatalf("empty INNER JOIN: expected 0 rows, got %v", gotEmpty)
	}

	// Ungrouped COUNT(*) over empty INNER JOIN must still return 1 row with 0.
	qEmptyUngrouped := `WITH empty_v AS (
			SELECT SilverlightVersion3 AS sv FROM hits WHERE SilverlightVersion3 = 999999
		)
		SELECT COUNT(*) FROM hits h JOIN empty_v v ON h.SilverlightVersion3 = v.sv`
	rawLoads.Store(0)
	gotEmptyCount := cb1b6QueryRows(t, db, qEmptyUngrouped)
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("empty ungrouped INNER JOIN: expected 0 raw loads on hits, got %d", n)
	}
	cb1b6AssertRowsEqual(t, "empty_ungrouped", gotEmptyCount, [][]any{{int64(0)}})

	// Duplicate build-side keys + NULL exclusion:
	qDupNull := `WITH dup_b(sv, lbl) AS (
			VALUES (1, 'a'), (1, 'b'), (NULL, 'nil')
		)
		SELECT b.lbl, COUNT(*) AS c
		FROM hits h
		INNER JOIN dup_b b ON h.SilverlightVersion3 = b.sv
		GROUP BY b.lbl
		ORDER BY b.lbl`
	wantDupNull := refQuery(qDupNull)
	rawLoads.Store(0)
	gotDupNull := cb1b6QueryRows(t, db, qDupNull)
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("dup+null INNER JOIN: expected 0 raw loads on hits, got %d", n)
	}
	cb1b6AssertRowsEqual(t, "dup_null_inner", gotDupNull, wantDupNull)

	// LEFT JOIN where physical table is on the right (non-preserved probe side):
	qLeftRightPhys := `WITH small_l(sv, tag) AS (
			VALUES (1, 'hit'), (999, 'miss'), (NULL, 'null_key')
		)
		SELECT l.tag, COUNT(h.WatchID) AS matched_hits
		FROM small_l l
		LEFT JOIN hits h ON l.sv = h.SilverlightVersion3
		GROUP BY l.tag
		ORDER BY l.tag`
	wantLeftRight := refQuery(qLeftRightPhys)
	rawLoads.Store(0)
	gotLeftRight := cb1b6QueryRows(t, db, qLeftRightPhys)
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("LEFT JOIN right physical: expected 0 raw loads on hits, got %d", n)
	}
	cb1b6AssertRowsEqual(t, "left_right_phys", gotLeftRight, wantLeftRight)
	if pushdownHits.Load() < 7 {
		t.Fatalf("expected >= 7 small-side pushdown activations on hits, got %d", pushdownHits.Load())
	}
}

func TestJoinAndCTESpill_GraceHashJoin_MultiCTE_AndStreamingAgg_Q007_Q014_Q022_Q025_Q029_Q050_Q079_Q098(t *testing.T) {
	mgr, refDB, cleanup := cb1b6OpenTestDB(t)
	defer cleanup()

	// Seed 2,400 rows (~1,200 distinct UserIDs, ~300 subnets) so CTEs + joins
	// exceed a tight 512 KiB - 1 MiB budget unless spilled via queryspill.Store.
	cb1b6CreateAndSeedHits(t, mgr, refDB, 2400)

	// Tight budget DB (1 MiB, >= 256 KiB spill threshold).
	tightDB := OpenDB(mgr, WithMaxMemoryBytes(1<<20))
	defer func() { _ = tightDB.Close() }()

	// Very tight budget DB (512 KiB) to stress CTE + Grace hash join spilling.
	veryTightDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
	defer func() { _ = veryTightDB.Close() }()

	cases := []struct {
		name string
		db   *stdsql.DB
		q    string
	}{
		{
			name: "q007_firsts_join_utot",
			db:   veryTightDB,
			q: `WITH firsts AS (
					SELECT UserID, TraficSourceID,
					       ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime, WatchID) AS rn
					FROM hits
					WHERE EventDate >= '2013-07-01' AND EventDate <= '2013-07-07'
				),
				utot AS (
					SELECT UserID, COUNT(*) AS total_hits, COUNT(DISTINCT EventDate) AS active_days
					FROM hits
					WHERE EventDate >= '2013-07-01' AND EventDate <= '2013-07-07'
					GROUP BY UserID
				)
				SELECT f.TraficSourceID AS first_source, COUNT(*) AS users,
				       AVG(u.total_hits) AS avg_hits, AVG(u.active_days) AS avg_days
				FROM firsts f
				JOIN utot u ON f.UserID = u.UserID
				WHERE f.rn = 1
				GROUP BY f.TraficSourceID
				HAVING COUNT(*) >= 5
				ORDER BY users DESC, first_source
				LIMIT 20`,
		},
		{
			name: "q014_per_min_stats_peaks",
			db:   tightDB,
			q: `WITH per_min AS (
					SELECT RemoteIP - RemoteIP % 256 AS net24,
					       EXTRACT(HOUR FROM EventTime) * 60 + EXTRACT(MINUTE FROM EventTime) AS minute_of_day,
					       COUNT(*) AS c
					FROM hits
					GROUP BY RemoteIP - RemoteIP % 256, EXTRACT(HOUR FROM EventTime) * 60 + EXTRACT(MINUTE FROM EventTime)
				),
				stats AS (
					SELECT net24, COUNT(*) AS active_minutes, SUM(c) AS total_hits, MAX(c) AS peak
					FROM per_min
					GROUP BY net24
					HAVING COUNT(*) >= 2
				),
				peaks AS (
					SELECT p.net24, p.minute_of_day, p.c,
					       ROW_NUMBER() OVER (PARTITION BY p.net24 ORDER BY p.c DESC, p.minute_of_day) AS rn
					FROM per_min p
					JOIN stats s ON p.net24 = s.net24
				)
				SELECT s.net24, s.active_minutes, s.total_hits, s.peak, pk.minute_of_day AS peak_minute,
				       CAST(s.peak AS DOUBLE PRECISION) * s.active_minutes / s.total_hits AS burstiness
				FROM stats s
				JOIN peaks pk ON pk.net24 = s.net24 AND pk.rn = 1
				ORDER BY burstiness DESC, s.net24
				LIMIT 25`,
		},
		{
			name: "q022_vanished_ips_join_hits",
			db:   veryTightDB,
			q: `WITH early AS (
					SELECT DISTINCT RemoteIP AS ip FROM hits WHERE EventDate <= '2013-07-07'
				),
				late AS (
					SELECT DISTINCT RemoteIP AS ip FROM hits WHERE EventDate >= '2013-07-25'
				),
				vanished AS (
					SELECT ip FROM early EXCEPT SELECT ip FROM late
				)
				SELECT h.RegionID, COUNT(DISTINCT h.RemoteIP) AS vanished_ips, COUNT(*) AS early_hits
				FROM hits h
				JOIN vanished v ON h.RemoteIP = v.ip
				WHERE h.EventDate <= '2013-07-07'
				GROUP BY h.RegionID
				ORDER BY vanished_ips DESC, early_hits DESC, h.RegionID
				LIMIT 20`,
		},
		{
			name: "q025_ipr_self_join_inequality",
			db:   veryTightDB,
			q: `WITH ipr AS (
					SELECT RemoteIP, RegionID
					FROM hits
					GROUP BY RemoteIP, RegionID
				)
				SELECT a.RegionID AS region_a, b.RegionID AS region_b, COUNT(*) AS shared_ips
				FROM ipr a
				JOIN ipr b ON a.RemoteIP = b.RemoteIP
				WHERE a.RegionID < b.RegionID
				GROUP BY a.RegionID, b.RegionID
				ORDER BY shared_ips DESC, region_a, region_b
				LIMIT 20`,
		},
		{
			name: "q029_ud_self_left_join",
			db:   veryTightDB,
			q: `WITH ud AS (
					SELECT UserID, CAST(EXTRACT(DAY FROM EventDate) AS INTEGER) AS dy
					FROM hits
					GROUP BY UserID, CAST(EXTRACT(DAY FROM EventDate) AS INTEGER)
				)
				SELECT a.dy, COUNT(*) AS active_users,
				       SUM(CASE WHEN COALESCE(b.prev_dy, 0) > 0 THEN 1 ELSE 0 END) AS returned_next_day
				FROM ud a
				LEFT JOIN (SELECT UserID, dy - 1 AS prev_dy FROM ud) b
				  ON a.UserID = b.UserID AND a.dy = b.prev_dy
				WHERE a.dy < 31
				GROUP BY a.dy
				ORDER BY a.dy`,
		},
		{
			name: "q050_multi_cte_inner_join_streaming_agg",
			db:   veryTightDB,
			q: `WITH s AS (
					SELECT UserID, COUNT(*) AS searches FROM hits WHERE SearchPhrase <> '' GROUP BY UserID
				),
				a AS (
					SELECT UserID, COUNT(*) AS ad_hits FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
				)
				SELECT CASE WHEN a.ad_hits >= s.searches THEN 'ad_heavy' ELSE 'search_heavy' END AS profile,
				       COUNT(*) AS users, SUM(a.ad_hits) AS total_ad_hits, SUM(s.searches) AS total_searches,
				       MAX(a.ad_hits) AS max_user_ad_hits
				FROM s
				INNER JOIN a ON s.UserID = a.UserID
				GROUP BY CASE WHEN a.ad_hits >= s.searches THEN 'ad_heavy' ELSE 'search_heavy' END
				ORDER BY profile`,
		},
		{
			name: "q055_multi_cte_alias_groupby_order_agg",
			db:   veryTightDB,
			q: `WITH s AS (
					SELECT UserID, COUNT(*) AS searches FROM hits WHERE SearchPhrase <> '' GROUP BY UserID
				),
				a AS (
					SELECT UserID, COUNT(*) AS ad_hits FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
				)
				SELECT CASE WHEN s.searches = 1 THEN '1' WHEN s.searches <= 5 THEN '2-5' ELSE '6+' END AS search_bucket,
				       COUNT(*) AS users, ROUND(AVG(a.ad_hits), 2) AS avg_ad_hits, MAX(a.ad_hits) AS max_ad_hits
				FROM s
				JOIN a ON s.UserID = a.UserID
				GROUP BY search_bucket
				ORDER BY MIN(s.searches), search_bucket`,
		},
		{
			name: "q079_hits_join_subquery_inequality_where_count_distinct",
			db:   veryTightDB,
			q: `SELECT EXTRACT(DAY FROM h.EventDate) - p.first_day AS days_after,
			       COUNT(*) AS organic_hits, COUNT(DISTINCT h.UserID) AS returning_users
				FROM hits h
				JOIN (
					SELECT UserID, MIN(EXTRACT(DAY FROM EventDate)) AS first_day
					FROM hits
					WHERE HasGCLID = 1
					GROUP BY UserID
				) p ON h.UserID = p.UserID
				WHERE h.HasGCLID = 0 AND EXTRACT(DAY FROM h.EventDate) > p.first_day
				GROUP BY EXTRACT(DAY FROM h.EventDate) - p.first_day
				ORDER BY days_after
				LIMIT 31`,
		},
		{
			name: "q098_not_exists_multi_cte",
			db:   veryTightDB,
			q: `WITH srch AS (
					SELECT UserID, MIN(Age) AS user_age FROM hits WHERE SearchPhrase <> '' GROUP BY UserID
				),
				adv AS (
					SELECT UserID FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
				)
				SELECT s.user_age, COUNT(*) AS searchers_without_ads
				FROM srch s
				WHERE NOT EXISTS (SELECT 1 FROM adv a WHERE a.UserID = s.UserID)
				GROUP BY s.user_age
				ORDER BY s.user_age`,
		},
		{
			name: "multi_cte_3way_left_join_chain",
			db:   veryTightDB,
			q: `WITH s AS (
					SELECT UserID, COUNT(*) AS searches FROM hits WHERE SearchPhrase <> '' GROUP BY UserID
				),
				a AS (
					SELECT UserID, COUNT(*) AS ad_hits FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
				),
				g AS (
					SELECT UserID, COUNT(*) AS gclid_hits FROM hits WHERE HasGCLID = 1 GROUP BY UserID
				)
				SELECT CASE WHEN a.ad_hits IS NOT NULL THEN 1 ELSE 0 END AS has_ad,
				       CASE WHEN g.gclid_hits IS NOT NULL THEN 1 ELSE 0 END AS has_gclid,
				       COUNT(*) AS users,
				       SUM(COALESCE(a.ad_hits, 0)) AS sum_ads,
				       SUM(COALESCE(g.gclid_hits, 0)) AS sum_gclid
				FROM s
				LEFT JOIN a ON s.UserID = a.UserID
				LEFT JOIN g ON s.UserID = g.UserID
				GROUP BY CASE WHEN a.ad_hits IS NOT NULL THEN 1 ELSE 0 END,
				         CASE WHEN g.gclid_hits IS NOT NULL THEN 1 ELSE 0 END
				ORDER BY has_ad, has_gclid`,
		},
		{
			name: "left_join_residual_on_vs_post_where",
			db:   veryTightDB,
			q: `WITH s AS (
					SELECT UserID, COUNT(*) AS searches FROM hits GROUP BY UserID
				),
				a AS (
					SELECT UserID, COUNT(*) AS ad_hits FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
				)
				SELECT CASE WHEN a.UserID IS NULL THEN 'unmatched' ELSE 'matched' END AS status,
				       COUNT(*) AS users, SUM(s.searches) AS total_s
				FROM s
				LEFT JOIN a ON s.UserID = a.UserID AND a.ad_hits >= 2
				WHERE s.UserID <= 600
				GROUP BY CASE WHEN a.UserID IS NULL THEN 'unmatched' ELSE 'matched' END
				ORDER BY status`,
		},
	}

	var spillEvents atomic.Int64
	var graceJoinEvents atomic.Int64
	spillHooks := &joinCTESpillTestHooks{
		onCTESpill: func(_ string, _ string, _ int64, _ int64) {
			spillEvents.Add(1)
		},
		onGraceHashJoin: func(_, _ int64, _ int, _ bool) {
			graceJoinEvents.Add(1)
		},
	}
	prevSpillHooks := testJoinCTESpillHooks.Swap(spillHooks)
	defer testJoinCTESpillHooks.Store(prevSpillHooks)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := cb1b6QueryRows(t, refDB, tc.q)
			got := cb1b6QueryRows(t, tc.db, tc.q)
			cb1b6AssertRowsEqual(t, tc.name, got, want)
		})
	}
	if spillEvents.Load() == 0 {
		t.Fatalf("expected CTE queryspill.Store spills under tight 512 KiB-1 MiB budgets, got 0")
	}
	if graceJoinEvents.Load() == 0 {
		t.Fatalf("expected Grace hash join activations under tight 512 KiB-1 MiB budgets, got 0")
	}

	// Verify < 64 KiB fail-closed budget still returns query.ErrMemoryLimitExceeded.
	t.Run("fail_closed_under_64KiB", func(t *testing.T) {
		tinyDB := OpenDB(mgr, WithMaxMemoryBytes(32<<10))
		defer func() { _ = tinyDB.Close() }()
		rows, err := tinyDB.Query(`WITH s AS (
				SELECT UserID, COUNT(*) AS searches FROM hits GROUP BY UserID
			),
			a AS (
				SELECT UserID, COUNT(*) AS ad_hits FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
			)
			SELECT COUNT(*) FROM s JOIN a ON s.UserID = a.UserID`)
		if err == nil {
			defer func() { _ = rows.Close() }()
			for rows.Next() {
			}
			err = rows.Err()
		}
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded under 32 KiB budget, got %v", err)
		}
	})

	// Verify heavy-hitter single-key skew completes with exact parity under tight budget.
	t.Run("heavy_key_skew_subpartition_and_block_join", func(t *testing.T) {
		skewMgr, skewRefDB, skewCleanup := cb1b6OpenTestDB(t)
		defer skewCleanup()
		cb1b6ExecMust(t, skewRefDB, `CREATE TABLE skew_a (k INT NOT NULL, v INT NOT NULL, pad TEXT NOT NULL) ENGINE = column`)
		cb1b6ExecMust(t, skewRefDB, `CREATE TABLE skew_b (k INT NOT NULL, v INT NOT NULL, pad TEXT NOT NULL) ENGINE = column`)
		pad := strings.Repeat("x", 180)
		var ba, bb strings.Builder
		ba.WriteString(`INSERT INTO skew_a (_id, k, v, pad) VALUES `)
		bb.WriteString(`INSERT INTO skew_b (_id, k, v, pad) VALUES `)
		for i := 0; i < 600; i++ {
			if i > 0 {
				ba.WriteByte(',')
				bb.WriteByte(',')
			}
			// 80% of rows share k=1 (heavy-hitter skew); 20% have distinct keys.
			k := 1
			if i%5 == 0 {
				k = i + 10
			}
			fmt.Fprintf(&ba, "('a%d',%d,%d,'%s')", i, k, i%7, pad)
			fmt.Fprintf(&bb, "('b%d',%d,%d,'%s')", i, k, i%5, pad)
		}
		cb1b6ExecMust(t, skewRefDB, ba.String())
		cb1b6ExecMust(t, skewRefDB, bb.String())
		for _, nm := range []string{"skew_a", "skew_b"} {
			c, err := skewMgr.OpenCollection(nm)
			if err != nil {
				t.Fatalf("open %s: %v", nm, err)
			}
			if _, err := c.FlushColumnarBuffer(); err != nil {
				t.Fatalf("FlushColumnarBuffer(%s): %v", nm, err)
			}
		}
		skewTightDB := OpenDB(skewMgr, WithMaxMemoryBytes(300<<10))
		defer func() { _ = skewTightDB.Close() }()

		q := `WITH a AS (SELECT k, v, pad, COUNT(*) AS c FROM skew_a GROUP BY k, v, pad),
		           b AS (SELECT k, v, pad, COUNT(*) AS c FROM skew_b GROUP BY k, v, pad)
		      SELECT a.k, COUNT(*) AS pairs, SUM(a.v + b.v) AS sv
		      FROM a LEFT JOIN b ON a.k = b.k AND a.v = b.v
		      GROUP BY a.k
		      ORDER BY a.k`
		want := cb1b6QueryRows(t, skewRefDB, q)
		got := cb1b6QueryRows(t, skewTightDB, q)
		cb1b6AssertRowsEqual(t, "heavy_skew", got, want)
	})

	// Verify OnSpillDir fires during CTE/join spill and context cancellation leaves 0 leaked spill dirs.
	t.Run("on_spill_dir_cancel_cleanup", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var (
			mu        sync.Mutex
			spillDirs []string
		)
		hooks := &joinCTESpillTestHooks{
			onSpillDir: func(dir string) {
				mu.Lock()
				spillDirs = append(spillDirs, dir)
				mu.Unlock()
				cancel()
			},
		}
		prev := testJoinCTESpillHooks.Swap(hooks)
		defer testJoinCTESpillHooks.Store(prev)

		q := `WITH s AS (
				SELECT UserID, COUNT(*) AS searches FROM hits WHERE SearchPhrase <> '' GROUP BY UserID
			),
			a AS (
				SELECT UserID, COUNT(*) AS ad_hits FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
			)
			SELECT COUNT(*), SUM(s.searches + a.ad_hits)
			FROM s JOIN a ON s.UserID = a.UserID`
		rows, err := veryTightDB.QueryContext(ctx, q)
		if err == nil {
			defer func() { _ = rows.Close() }()
			for rows.Next() {
			}
			err = rows.Err()
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled when cancelled inside onSpillDir, got %v", err)
		}
		mu.Lock()
		dirs := append([]string(nil), spillDirs...)
		mu.Unlock()
		if len(dirs) == 0 {
			t.Fatalf("expected onSpillDir to fire at least once under 512 KiB budget")
		}
		for _, dir := range dirs {
			if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
				t.Fatalf("spill directory %q leaked after cancellation (stat err=%v)", dir, statErr)
			}
		}
	})
}

func TestJoinAndCTESpill_AdversarialEdgeCases(t *testing.T) {
	mgr, refDB, cleanup := cb1b6OpenTestDB(t)
	defer cleanup()

	cb1b6CreateAndSeedHits(t, mgr, refDB, 1200)
	cb1b6ExecMust(t, refDB, `CREATE TABLE cb1b6_json_setop (k BIGINT NOT NULL, j JSONB)`)
	cb1b6ExecMust(t, refDB, `INSERT INTO cb1b6_json_setop (_id, k, j) VALUES ('1', 1, '"hello"'), ('2', 2, '"world"')`)
	tightDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
	defer func() { _ = tightDB.Close() }()

	cases := []struct {
		name string
		q    string
	}{
		{
			// P0 #1: non-aggregate physical columnar join with qualified columns & colliding names
			name: "non_agg_physical_join_qualified_cols",
			q: `WITH small_v(SilverlightVersion3, RegionID) AS (
					VALUES (1, 99), (2, 88)
				)
				SELECT h.WatchID, h.RegionID AS h_reg, v.RegionID AS v_reg
				FROM hits h
				INNER JOIN small_v v ON h.SilverlightVersion3 = v.SilverlightVersion3
				ORDER BY v.RegionID DESC, h.WatchID ASC
				LIMIT 15`,
		},
		{
			// P0 #1: non-aggregate spilled CTE join with colliding column names & qualified ORDER BY
			name: "non_agg_spilled_cte_join_qualified_cols",
			q: `WITH s AS (
					SELECT UserID, COUNT(*) AS cnt FROM hits WHERE SearchPhrase <> '' GROUP BY UserID
				),
				a AS (
					SELECT UserID, COUNT(*) AS cnt FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
				)
				SELECT s.UserID, s.cnt AS s_cnt, a.cnt AS a_cnt
				FROM s
				INNER JOIN a ON s.UserID = a.UserID
				ORDER BY a.cnt DESC, s.UserID ASC
				LIMIT 15`,
		},
		{
			// P0 #1 (re-review #3): compound ORDER BY expr referencing column sharing a SELECT alias name
			name: "non_agg_physical_join_compound_order_by_alias_collision",
			q: `WITH small_v(SilverlightVersion3, tag) AS (
					VALUES (1, 'a'), (2, 'b')
				)
				SELECT h.WatchID, h.RegionID AS RegionID, v.tag
				FROM hits h
				INNER JOIN small_v v ON h.SilverlightVersion3 = v.SilverlightVersion3
				ORDER BY COALESCE(RegionID, 0) DESC, RegionID + 1 DESC, h.WatchID ASC
				LIMIT 15`,
		},
		{
			// P0 #2 (WHERE-less physical RHS exercising identity projection on non-CTE branch)
			name: "spilled_setop_mixed_cte_and_physical_table_no_where",
			q: `WITH early AS (
					SELECT DISTINCT RemoteIP AS ip FROM hits WHERE EventDate <= '2013-07-07'
				),
				vanished AS (
					SELECT ip FROM early EXCEPT SELECT RemoteIP AS ip FROM hits
				)
				SELECT COUNT(*) FROM vanished`,
		},
		{
			// P0 #1 (re-review): IN (SELECT ...) inside WHERE over spilled CTE falls back cleanly
			name: "spilled_cte_join_with_in_subquery_where",
			q: `WITH s AS (
					SELECT UserID, COUNT(*) AS cnt FROM hits WHERE SearchPhrase <> '' GROUP BY UserID
				),
				a AS (
					SELECT UserID, COUNT(*) AS cnt FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
				)
				SELECT COUNT(*)
				FROM s JOIN a ON s.UserID = a.UserID
				WHERE s.UserID IN (SELECT UserID FROM hits WHERE HasGCLID = 1)`,
		},
		{
			// P0 #2: spilled SetOp CTE where RHS is a physical table (not a CTE) with renamed column
			name: "spilled_setop_mixed_cte_and_physical_table",
			q: `WITH early AS (
					SELECT DISTINCT RemoteIP AS ip FROM hits WHERE EventDate <= '2013-07-07'
				),
				vanished AS (
					SELECT ip FROM early EXCEPT SELECT RemoteIP AS ip FROM hits WHERE EventDate >= '2013-07-25'
				)
				SELECT COUNT(*) FROM vanished`,
		},
		{
			// P0 #3a: unqualified shared column on FROM small_cte JOIN hits (binds to left CTE, not hits!)
			name: "unqualified_shared_col_binds_left_cte",
			q: `WITH c(UserID, UserAgent) AS (
					VALUES (1, 100), (2, 0), (3, 100)
				)
				SELECT c.UserID, COUNT(*) AS n
				FROM c
				INNER JOIN hits h ON c.UserID = h.UserID
				WHERE UserAgent > 50
				GROUP BY c.UserID
				ORDER BY c.UserID`,
		},
		{
			// P0 #3b: fallible WHERE conjunct must not divide-by-zero on non-matching hits rows
			name: "fallible_where_conjunct_not_pushed_before_join",
			q: `WITH only_ua2(ua) AS (VALUES (2))
				SELECT COUNT(*)
				FROM hits h
				INNER JOIN only_ua2 b ON h.UserAgent = b.ua
				WHERE h.WatchID / (h.UserAgent - 1) > 0`,
		},
		{
			// P0 #4b: shadowed same-alias s.UserID = s.UserID inside NOT EXISTS
			name: "spilled_cte_not_exists_shadowed_same_alias",
			q: `WITH srch AS (
					SELECT UserID, MIN(Age) AS user_age FROM hits WHERE SearchPhrase <> '' GROUP BY UserID
				)
				SELECT COUNT(*)
				FROM srch s
				WHERE NOT EXISTS (SELECT 1 FROM srch s WHERE s.UserID = s.UserID)`,
		},
		{
			// P1 #5: LEFT JOIN + ROW_NUMBER() OVER (PARTITION BY right.key) shares ONE NULL partition
			name: "left_join_window_partition_by_right_key",
			q: `WITH s AS (
					SELECT UserID, COUNT(*) AS searches FROM hits GROUP BY UserID
				),
				a AS (
					SELECT UserID, COUNT(*) AS ad_hits FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
				),
				r AS (
					SELECT s.UserID, a.UserID AS a_uid,
					       ROW_NUMBER() OVER (PARTITION BY a.UserID ORDER BY s.UserID) AS rn
					FROM s LEFT JOIN a ON s.UserID = a.UserID
				)
				SELECT COUNT(*) FROM r WHERE rn = 1`,
		},
		{
			// P1 #6: aggregates nested inside ARRAY[...] in streaming post-join GROUP BY
			name: "agg_nested_inside_array_expr",
			q: `WITH s AS (
					SELECT UserID, COUNT(*) AS searches FROM hits WHERE SearchPhrase <> '' GROUP BY UserID
				),
				a AS (
					SELECT UserID, COUNT(*) AS ad_hits FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
				)
				SELECT CASE WHEN a.ad_hits >= s.searches THEN 1 ELSE 0 END AS bucket,
				       ARRAY[COUNT(*), SUM(a.ad_hits)] AS stats
				FROM s JOIN a ON s.UserID = a.UserID
				GROUP BY CASE WHEN a.ad_hits >= s.searches THEN 1 ELSE 0 END
				ORDER BY bucket`,
		},
		{
			// P1 #8: SELECT DISTINCT <int literal> CTE must not lower to positional GROUP BY
			name: "select_distinct_int_literal_cte",
			q: `WITH d AS (
					SELECT DISTINCT 99 AS k FROM hits
				)
				SELECT k FROM d`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := cb1b6QueryRows(t, refDB, tc.q)
			got := cb1b6QueryRows(t, tightDB, tc.q)
			cb1b6AssertRowsEqual(t, tc.name, got, want)
		})
	}

	// Verify q098 spilled anti-join fast path actually executes (not dead code).
	t.Run("q098_spilled_anti_join_executes", func(t *testing.T) {
		antiDB := OpenDB(mgr, WithMaxMemoryBytes(260<<10))
		defer func() { _ = antiDB.Close() }()
		var antiHits atomic.Int64
		prev := testJoinCTESpillHooks.Swap(&joinCTESpillTestHooks{
			onSpilledAntiJoin: func(_, _ string, negated bool) {
				if negated {
					antiHits.Add(1)
				}
			},
		})
		defer testJoinCTESpillHooks.Store(prev)
		q := `WITH srch AS (
				SELECT UserID, MIN(Age) AS user_age, MIN(EventDate) AS first_d, MAX(EventTime) AS last_t
				FROM hits
				GROUP BY UserID
			),
			adv AS (
				SELECT UserID FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
			)
			SELECT s.user_age, COUNT(*) AS searchers_without_ads
			FROM srch s
			WHERE NOT EXISTS (SELECT 1 FROM adv a WHERE a.UserID = s.UserID)
			GROUP BY s.user_age
			ORDER BY s.user_age`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, antiDB, q)
		cb1b6AssertRowsEqual(t, "q098_anti_exec", got, want)
		if antiHits.Load() == 0 {
			t.Fatalf("expected tryExecSpilledCTENotExists anti-join fast path to execute for q098, got 0")
		}
	})

	// P1 #4: persisted SQL view must not be shadowed by caller's spilled CTE.
	t.Run("persisted_view_isolated_from_spilled_cte", func(t *testing.T) {
		cb1b6ExecMust(t, refDB, `CREATE VIEW cb1b6_v_hits_cnt AS SELECT COUNT(*) AS n FROM hits`)
		viewDB := OpenDB(mgr, WithMaxMemoryBytes(260<<10))
		defer func() { _ = viewDB.Close() }()
		var hitsSpilled atomic.Int64
		prev := testJoinCTESpillHooks.Swap(&joinCTESpillTestHooks{
			onCTESpill: func(name, _ string, _, _ int64) {
				if name == "hits" {
					hitsSpilled.Add(1)
				}
			},
		})
		defer testJoinCTESpillHooks.Store(prev)
		q := `WITH hits AS (
				SELECT UserID, MIN(Age) AS min_age, MIN(EventDate) AS first_d, MAX(EventTime) AS last_t
				FROM hits
				GROUP BY UserID
			)
			SELECT n FROM cb1b6_v_hits_cnt`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, viewDB, q)
		cb1b6AssertRowsEqual(t, "view_isolation", got, want)
		if len(got) != 1 || got[0][0] != int64(1200) {
			t.Fatalf("expected view to read real hits (1200 rows), got %v", got)
		}
		if hitsSpilled.Load() == 0 {
			t.Fatalf("expected CTE \"hits\" to spill during persisted_view_isolated_from_spilled_cte")
		}
	})

	// Round-3 P1 #1: a spilled CTE that shadows a physical collection must never
	// be bypassed by native decorrelation or columnar window Top-K fast paths.
	t.Run("spilled_cte_shadows_physical_table_in_subquery_and_window_topk", func(t *testing.T) {
		shadowDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
		defer func() { _ = shadowDB.Close() }()
		var hitsSpilled atomic.Int64
		prev := testJoinCTESpillHooks.Swap(&joinCTESpillTestHooks{
			onCTESpill: func(name, _ string, _, _ int64) {
				if name == "hits" {
					hitsSpilled.Add(1)
				}
			},
		})
		defer testJoinCTESpillHooks.Store(prev)

		qIn := `WITH hits AS (
				SELECT UserID, MIN(Age) AS Age, MIN(EventDate) AS d1, MAX(EventDate) AS d2, MIN(EventTime) AS t1, MAX(EventTime) AS t2
				FROM hits
				WHERE SearchPhrase <> ''
				GROUP BY UserID
			)
			SELECT COUNT(*) AS cnt
			FROM hits
			WHERE UserID IN (SELECT UserID FROM hits WHERE Age >= 20)`
		wantIn := cb1b6QueryRows(t, refDB, qIn)
		gotIn := cb1b6QueryRows(t, shadowDB, qIn)
		cb1b6AssertRowsEqual(t, "shadow_in_subquery", gotIn, wantIn)

		qTopK := `WITH hits AS (
				SELECT UserID, MIN(Age) AS Age, MIN(EventDate) AS d1, MAX(EventDate) AS d2, MIN(EventTime) AS t1, MAX(EventTime) AS t2
				FROM hits
				WHERE SearchPhrase <> ''
				GROUP BY UserID
			),
			r AS (
				SELECT UserID, Age, ROW_NUMBER() OVER (PARTITION BY Age ORDER BY UserID) AS rn
				FROM hits
			)
			SELECT COUNT(*) AS cnt FROM r WHERE rn = 1`
		wantTopK := cb1b6QueryRows(t, refDB, qTopK)
		gotTopK := cb1b6QueryRows(t, shadowDB, qTopK)
		cb1b6AssertRowsEqual(t, "shadow_window_topk", gotTopK, wantTopK)

		if hitsSpilled.Load() < 2 {
			t.Fatalf("expected spilled CTE \"hits\" in both shadow queries, got %d spills", hitsSpilled.Load())
		}

		// Round-4 P1 #1: inner WITH ... UNION shadowing an outer spilled CTE
		// must read the inner materialized CTE, never the shadowed outer spill.
		qNestedShadow := `WITH hits AS (
				SELECT UserID, MIN(Age) AS Age, MIN(EventDate) AS d1, MAX(EventDate) AS d2, MIN(EventTime) AS t1, MAX(EventTime) AS t2
				FROM hits
				WHERE SearchPhrase <> ''
				GROUP BY UserID
			)
			SELECT COUNT(*) AS cnt
			FROM hits
			WHERE UserID IN (
				WITH hits AS (SELECT UserID FROM hits WHERE UserID <= 10)
				SELECT a.UserID FROM hits a JOIN hits b ON a.UserID = b.UserID
				UNION
				SELECT 999999
			)`
		wantNested := cb1b6QueryRows(t, refDB, qNestedShadow)
		gotNested := cb1b6QueryRows(t, shadowDB, qNestedShadow)
		cb1b6AssertRowsEqual(t, "nested_with_union_shadow", gotNested, wantNested)
		if hitsSpilled.Load() < 3 {
			t.Fatalf("expected spilled CTE \"hits\" in nested WITH UNION shadow query, got %d total spills", hitsSpilled.Load())
		}
	})

	// P0 #4a: correlated NOT EXISTS with LIMIT 0 must fall back to standard
	// fail-closed ErrUnsupportedSQL instead of silently dropping LIMIT 0.
	t.Run("spilled_cte_not_exists_limit_zero_fails_closed", func(t *testing.T) {
		q := `WITH srch AS (
				SELECT UserID, MIN(Age) AS user_age FROM hits WHERE SearchPhrase <> '' GROUP BY UserID
			),
			adv AS (
				SELECT UserID FROM hits WHERE AdvEngineID <> 0 GROUP BY UserID
			)
			SELECT COUNT(*)
			FROM srch s
			WHERE NOT EXISTS (SELECT 1 FROM adv a WHERE a.UserID = s.UserID LIMIT 0)`
		rows, err := tightDB.Query(q)
		if err == nil {
			defer func() { _ = rows.Close() }()
			for rows.Next() {
			}
			err = rows.Err()
		}
		if !errors.Is(err, ErrUnsupportedSQL) {
			t.Fatalf("expected ErrUnsupportedSQL for correlated NOT EXISTS with LIMIT 0, got %v", err)
		}
	})

	// Codex P1: semijoin IN pushdown must not collapse nested paths like
	// p.payload.id onto an unrelated top-level column "id".
	t.Run("nested_path_semijoin_pushdown_not_misbound", func(t *testing.T) {
		cb1b6ExecMust(t, refDB, `CREATE TABLE cb1b6_nested_docs (id BIGINT NOT NULL, payload JSONB)`)
		cb1b6ExecMust(t, refDB, `INSERT INTO cb1b6_nested_docs (_id, id, payload) VALUES ('1', 99, '{"id":1}'), ('2', 1, '{"id":99}')`)

		qLeftNested := `WITH c AS (SELECT 1 AS id)
			SELECT p.id
			FROM cb1b6_nested_docs p
			INNER JOIN c ON p.payload.id = c.id`
		gotLeft := cb1b6QueryRows(t, tightDB, qLeftNested)
		if len(gotLeft) != 1 || gotLeft[0][0] != int64(99) {
			t.Fatalf("nested left path join: got %v, want [[99]]", gotLeft)
		}

		qRightNested := `WITH c AS (SELECT id, payload FROM cb1b6_nested_docs WHERE id = 99)
			SELECT p.id
			FROM cb1b6_nested_docs p
			INNER JOIN c ON p.id = c.payload.id`
		gotRight := cb1b6QueryRows(t, tightDB, qRightNested)
		if len(gotRight) != 1 || gotRight[0][0] != int64(1) {
			t.Fatalf("nested right path join: got %v, want [[1]]", gotRight)
		}
	})

	// treedb-autoreview P1: microsecond timestamp tag must survive CTE spill.
	t.Run("micro_timestamp_unit_preserved_across_spill", func(t *testing.T) {
		orig := query.MicroTimestampValue(1700000000123456)
		enc := joinSpillAppendValue(nil, orig)
		dec, rest, err := joinSpillReadValue(enc)
		if err != nil || len(rest) != 0 {
			t.Fatalf("joinSpillReadValue failed: err=%v rest=%d", err, len(rest))
		}
		if dec.Kind != query.KindInt64 || dec.I64 != orig.I64 || !joinSpillIsMicroTimestamp(dec) {
			t.Fatalf("microsecond tag lost in codec round trip: got %+v (isMicro=%v)", dec, joinSpillIsMicroTimestamp(dec))
		}
		plain := query.Int64Value(1700000000123456)
		decPlain, _, err := joinSpillReadValue(joinSpillAppendValue(nil, plain))
		if err != nil || joinSpillIsMicroTimestamp(decPlain) {
			t.Fatalf("plain int64 unexpectedly marked microsecond: err=%v isMicro=%v", err, joinSpillIsMicroTimestamp(decPlain))
		}

		microDB := OpenDB(mgr, WithMaxMemoryBytes(260<<10))
		defer func() { _ = microDB.Close() }()
		var spilled atomic.Int64
		prev := testJoinCTESpillHooks.Swap(&joinCTESpillTestHooks{
			onCTESpill: func(name, _ string, _, _ int64) {
				if name == "ts_cte" {
					spilled.Add(1)
				}
			},
		})
		defer testJoinCTESpillHooks.Store(prev)
		q := `WITH ts_cte AS (
				SELECT UserID,
				       MIN(fromUnixTimestamp64Micro(1700000000123456 + UserID)) AS ts_us,
				       MIN(EventDate) AS d1,
				       MAX(EventTime) AS t1
				FROM hits
				GROUP BY UserID
			),
			u AS (
				SELECT DISTINCT UserID FROM hits WHERE RegionID = 1
			)
			SELECT MIN(toUnixTimestamp(ts_cte.ts_us)) AS min_sec, MAX(toUnixTimestamp(ts_cte.ts_us)) AS max_sec
			FROM ts_cte
			INNER JOIN u ON ts_cte.UserID = u.UserID`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, microDB, q)
		cb1b6AssertRowsEqual(t, "micro_ts_spill", got, want)
		if spilled.Load() == 0 {
			t.Fatalf("expected ts_cte to spill during micro_timestamp_unit_preserved_across_spill")
		}
	})

	// treedb-autoreview P1: nested RHS set operations (e.g. A UNION ALL (B UNION ALL C))
	// must never be truncated by the spilled set-op fast path.
	t.Run("spilled_setop_nested_rhs_preserved", func(t *testing.T) {
		setDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
		defer func() { _ = setDB.Close() }()
		q := `WITH s AS (
				SELECT UserID, MIN(Age) AS a, MIN(EventDate) AS d1, MAX(EventTime) AS t1
				FROM hits
				WHERE SearchPhrase <> ''
				GROUP BY UserID
			),
			u AS (
				SELECT UserID FROM s
				UNION ALL
				(SELECT 999001 UNION ALL SELECT 999002)
			)
			SELECT COUNT(*) AS cnt FROM u`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, setDB, q)
		cb1b6AssertRowsEqual(t, "nested_rhs_setop", got, want)
	})

	// treedb-autoreview P1/P2: spilled set-op must preserve JSON normalization parity.
	t.Run("spilled_setop_json_representation_parity", func(t *testing.T) {
		setDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
		defer func() { _ = setDB.Close() }()
		q := `WITH s AS (
				SELECT UserID, MIN(EventDate) AS d1, MAX(EventTime) AS t1
				FROM hits
				WHERE SearchPhrase <> ''
				GROUP BY UserID
			),
			u AS (
				SELECT j FROM cb1b6_json_setop
				UNION
				SELECT CAST('"hello"' AS JSONB) AS j FROM s
			)
			SELECT COUNT(*) AS cnt FROM u`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, setDB, q)
		cb1b6AssertRowsEqual(t, "json_setop_parity", got, want)
	})

	// Codex P2: streaming post-join GROUP BY must preserve PG array formatting metadata.
	t.Run("streaming_groupby_preserves_pg_array_metadata", func(t *testing.T) {
		q := `WITH c AS (
				SELECT 1 AS k, ARRAY[1, 2] AS a
			)
			SELECT c.a, MIN(c.a) AS min_a, COUNT(*) AS cnt
			FROM hits h
			INNER JOIN c ON h.RegionID = c.k
			GROUP BY c.a`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "pg_array_streaming_groupby", got, want)
	})

	// treedb-autoreview P2: derived join inputs accept partial prefix column alias lists.
	t.Run("derived_join_partial_column_aliases", func(t *testing.T) {
		q := `SELECT d.first_col, d.cnt, COUNT(*) AS joined
			FROM hits h
			INNER JOIN (
				SELECT RegionID, COUNT(*) AS cnt
				FROM hits
				GROUP BY RegionID
			) AS d(first_col) ON h.RegionID = d.first_col
			GROUP BY d.first_col, d.cnt
			ORDER BY d.first_col`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "derived_partial_col_aliases", got, want)
	})

	// treedb-autoreview P1: joinSpillPartitionWriter must strictly bound staging
	// buffers against memBudget, reject oversized frames > maxFrameBytes, and
	// release all staging reservations on FlushAll/Release.
	t.Run("join_spill_partition_writer_budget_and_frame_cap", func(t *testing.T) {
		var curM, pkM atomic.Int64
		st := newJoinSpillStore(4, 4, 4096, &curM, &pkM, "treedb-writer-test-*")
		defer st.Close()
		budget := &memBudget{limit: 8192}
		w := newJoinSpillPartitionWriter(st, budget, 4, 4096)
		defer w.Release()
		for i := 0; i < 20; i++ {
			if err := w.WriteRow(i%4, []query.Value{query.Int64Value(int64(i)), query.StringValue("payload")}); err != nil {
				t.Fatalf("WriteRow(%d): %v", i, err)
			}
		}
		oversized := []query.Value{query.StringValue(strings.Repeat("x", 5000))}
		if err := w.WriteRow(0, oversized); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded for frame > maxFrameBytes, got %v", err)
		}
		if err := w.FlushAll(context.Background()); err != nil {
			t.Fatalf("FlushAll: %v", err)
		}
		if budget.used != 0 {
			t.Fatalf("expected budget.used == 0 after FlushAll, got %d", budget.used)
		}
	})

	// treedb-autoreview P2: synthetic slot names in finalizeNonAggJoinedRows must
	// not collide with explicit SELECT aliases such as __cb1b6_s0.
	t.Run("order_by_slot_alias_collision_avoided", func(t *testing.T) {
		q := `WITH c AS (SELECT 1 AS k UNION ALL SELECT 2 AS k)
			SELECT h.Age AS __cb1b6_s0, h.WatchID
			FROM hits h
			INNER JOIN c ON h.RegionID = c.k
			ORDER BY h.WatchID
			LIMIT 5`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "slot_alias_collision", got, want)
	})

	// Codex P2: mixed decoded JSON + SQL text GROUP BY keys must preserve parity.
	t.Run("mixed_json_groupby_key_parity", func(t *testing.T) {
		q := `WITH c AS (SELECT k, j FROM cb1b6_json_setop)
			SELECT COUNT(*) AS cnt
			FROM hits h
			INNER JOIN c ON h.RegionID = c.k
			GROUP BY CASE WHEN h.Age > 30 THEN c.j ELSE 'hello' END
			ORDER BY cnt`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "mixed_json_groupby", got, want)
	})

	// treedb-autoreview P1: streaming MIN/MAX must charge retained payload bytes
	// to ec.budget and release/adjust them when extrema are replaced or reset.
	t.Run("streaming_minmax_payload_budget_enforced_and_released", func(t *testing.T) {
		ec := &extendedExecCtx{
			ctx:    context.Background(),
			budget: &memBudget{limit: 4096},
		}
		src := newMemTable([]string{"k", "s"})
		parsed, err := Parse(`SELECT k, MIN(s) AS ms FROM t GROUP BY k`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		stmt := parsed.(*SelectStmt)
		acc, ok, err := ec.newStreamingJoinGroupAcc(src, stmt, nil, nil)
		if err != nil || !ok {
			t.Fatalf("newStreamingJoinGroupAcc: ok=%v err=%v", ok, err)
		}
		if err := acc.addRow([]query.Value{query.Int64Value(1), query.StringValue(strings.Repeat("b", 1000))}); err != nil {
			t.Fatalf("addRow initial: %v", err)
		}
		usedAfterFirst := ec.budget.used
		// Replacing with a shorter winner should reduce charged payload bytes.
		if err := acc.addRow([]query.Value{query.Int64Value(1), query.StringValue("a")}); err != nil {
			t.Fatalf("addRow shorter winner: %v", err)
		}
		if ec.budget.used >= usedAfterFirst {
			t.Fatalf("expected budget.used to drop after shorter MIN winner: before=%d after=%d", usedAfterFirst, ec.budget.used)
		}
		// Exceeding budget with a wide extremum on a new group must fail closed.
		err = acc.addRow([]query.Value{query.Int64Value(2), query.StringValue(strings.Repeat("z", 5000))})
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded for oversized MIN payload, got %v", err)
		}
		acc.reset()
		if ec.budget.used != 0 {
			t.Fatalf("expected budget.used == 0 after acc.reset(), got %d", ec.budget.used)
		}
	})

	// treedb-autoreview P1: speculative physical join must not evaluate nested
	// nextval() side effects twice when falling back on a non-equality join.
	t.Run("speculative_physical_join_no_double_nested_nextval", func(t *testing.T) {
		q := `SELECT COUNT(*) AS cnt
			FROM hits h
			INNER JOIN (
				SELECT v FROM (SELECT nextval('cb1b6_vol_seq') AS v) inner_s
			) d ON h.RegionID > d.v`
		_ = cb1b6QueryRows(t, tightDB, q)
		cur := cb1b6QueryRows(t, refDB, `SELECT nextval('cb1b6_vol_seq')`)
		if len(cur) != 1 || cur[0][0] != int64(2) {
			t.Fatalf("expected nextval() to have executed exactly once during non-equality join (next=2), got %v", cur)
		}
	})

	// q027-style spilled self-CTE NOT EXISTS / EXISTS with outer AND inner local
	// filters and non-aggregate outer SELECT (plus post-EXISTS conjunct ordering).
	t.Run("spilled_cte_not_exists_with_outer_and_inner_filters_non_agg", func(t *testing.T) {
		var antiCalls atomic.Int64
		prev := testJoinCTESpillHooks.Swap(&joinCTESpillTestHooks{
			onSpilledAntiJoin: func(leftCTE, rightCTE string, negated bool) {
				antiCalls.Add(1)
			},
		})
		defer testJoinCTESpillHooks.Store(prev)

		qNotExists := `WITH d AS (
				SELECT UserID, RegionID FROM hits GROUP BY UserID, RegionID
			)
			SELECT d1.UserID
			FROM d d1
			WHERE d1.RegionID = 1
			  AND NOT EXISTS (
				SELECT 1 FROM d d2 WHERE d2.UserID = d1.UserID AND d2.RegionID = 2
			  )
			ORDER BY d1.UserID`
		want := cb1b6QueryRows(t, refDB, qNotExists)
		got := cb1b6QueryRows(t, tightDB, qNotExists)
		cb1b6AssertRowsEqual(t, "spilled_cte_not_exists_q027", got, want)
		if antiCalls.Load() == 0 {
			t.Fatalf("expected spilled anti-join fast path to fire for q027-style NOT EXISTS")
		}

		qExistsPostFilter := `WITH d AS (
				SELECT UserID, RegionID FROM hits GROUP BY UserID, RegionID
			)
			SELECT d1.UserID
			FROM d d1
			WHERE EXISTS (
				SELECT 1 FROM d d2 WHERE d2.UserID = d1.UserID AND d2.RegionID = 2
			  )
			  AND d1.RegionID = 1
			ORDER BY d1.UserID`
		wantPos := cb1b6QueryRows(t, refDB, qExistsPostFilter)
		gotPos := cb1b6QueryRows(t, tightDB, qExistsPostFilter)
		cb1b6AssertRowsEqual(t, "spilled_cte_exists_post_filter", gotPos, wantPos)
	})

	// treedb-autoreview P1: projected join must resolve unqualified columns
	// against the full declared physical schema (including BYTEA[] columns that
	// require read decoding) so a shared column name on a left physical table
	// never silently binds to the right build side.
	t.Run("projected_join_unqualified_nonprojectable_left_col", func(t *testing.T) {
		if _, err := refDB.Exec(`CREATE TABLE cb1b6_bytea_arr (id BIGINT PRIMARY KEY, payload BYTEA[])`); err != nil {
			t.Fatalf("create cb1b6_bytea_arr: %v", err)
		}
		if _, err := refDB.Exec(`INSERT INTO cb1b6_bytea_arr (id, payload) VALUES (1, ARRAY['\x0102'::bytea]), (2, ARRAY['\x0304'::bytea])`); err != nil {
			t.Fatalf("insert cb1b6_bytea_arr: %v", err)
		}
		q := `WITH c AS (
				SELECT 1::BIGINT AS id, 'wrong_right_1' AS payload
				UNION ALL
				SELECT 2::BIGINT AS id, 'wrong_right_2' AS payload
			)
			SELECT payload
			FROM cb1b6_bytea_arr
			INNER JOIN c ON cb1b6_bytea_arr.id = c.id
			ORDER BY cb1b6_bytea_arr.id`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "projected_join_bytea_arr_left_precedence", got, want)
	})

	// treedb-autoreview P2: streaming GROUP BY internal slot names must never
	// collide with a SELECT output alias like "__grp_0".
	t.Run("streaming_groupby_order_by_grp_alias_collision", func(t *testing.T) {
		q := `WITH c AS (SELECT DISTINCT RegionID AS k FROM hits)
			SELECT c.k, COUNT(*) AS "__grp_0"
			FROM hits h
			INNER JOIN c ON h.RegionID = c.k
			GROUP BY c.k
			ORDER BY c.k DESC
			LIMIT 3`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "streaming_groupby_grp0_alias_collision", got, want)
	})

	// treedb-autoreview P2: spilled join Top-K with large K uses O(N log K) max-heap
	// and preserves exact tie-break rank parity.
	t.Run("spilled_join_topk_large_k_heap_parity", func(t *testing.T) {
		q := `WITH per_u AS (
				SELECT RegionID, UserID, COUNT(*) AS cnt
				FROM hits
				GROUP BY RegionID, UserID
			),
			reg_tot AS (
				SELECT RegionID, COUNT(*) AS rcnt
				FROM hits
				GROUP BY RegionID
			),
			ranked AS (
				SELECT p.RegionID, p.UserID, p.cnt, r.rcnt,
				       ROW_NUMBER() OVER (PARTITION BY p.RegionID ORDER BY p.cnt DESC, p.UserID ASC) AS rn
				FROM per_u p
				INNER JOIN reg_tot r ON p.RegionID = r.RegionID
			)
			SELECT RegionID, UserID, cnt, rcnt, rn
			FROM ranked
			WHERE rn <= 50
			ORDER BY RegionID, rn`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "spilled_join_topk_large_k_heap", got, want)
	})

	// treedb-autoreview P2 + CodeRabbit P2: LIMIT 0 referencing an already-spilled
	// CTE twice must not materialize or charge rows of the spill.
	t.Run("spilled_cte_limit_zero_no_materialize", func(t *testing.T) {
		schema := newMemTable([]string{"k", "v"})
		st := newJoinSpillStore(2, 2, 64<<10, new(atomic.Int64), new(atomic.Int64), "treedb-limit0-test-*")
		defer st.Close()
		w := newJoinSpillPartitionWriter(st, nil, 2, 64<<10)
		for i := int64(1); i <= 50; i++ {
			if err := w.WriteRow(int(i%2), []query.Value{query.Int64Value(i), query.StringValue(strings.Repeat("x", 200))}); err != nil {
				w.Release()
				t.Fatalf("WriteRow: %v", err)
			}
		}
		if err := w.FlushAll(context.Background()); err != nil {
			w.Release()
			t.Fatalf("FlushAll: %v", err)
		}
		if err := st.SealForRead(); err != nil {
			w.Release()
			t.Fatalf("SealForRead: %v", err)
		}
		w.Release()
		rel := &spilledCTERel{schema: schema, store: st, numParts: 2, partKeySlot: 0, totalRows: 50}
		defer rel.Close()

		parsed, err := Parse(`SELECT d1.k, d2.v FROM d d1 INNER JOIN d d2 ON d1.k = d2.k LIMIT 0`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		ec := &extendedExecCtx{
			ctx:         context.Background(),
			mgr:         mgr,
			opts:        query.QueryOptions{NullSemantics: query.NullSemanticsSQL, MaxMemoryBytes: 1024},
			budget:      &memBudget{limit: 1024},
			ctes:        make(map[string]*memTable),
			spilledCTEs: map[string]*spilledCTERel{"d": rel},
		}
		res, err := ec.evalSelect(parsed.(*SelectStmt), nil)
		if err != nil {
			t.Fatalf("LIMIT 0 over already-spilled CTE failed: %v", err)
		}
		if len(res.rows) != 0 {
			t.Fatalf("expected 0 rows for LIMIT 0, got %d", len(res.rows))
		}
		if rel.cachedMat != nil || ec.budget.used != 0 {
			t.Fatalf("expected LIMIT 0 not to materialize or charge spilled CTE: cached=%v used=%d", rel.cachedMat != nil, ec.budget.used)
		}
	})

	// treedb-autoreview P1 + CodeRabbit P1: streaming outer GROUP BY planner
	// must not bypass a spilled CTE shadowing a physical collection of the same name.
	t.Run("spilled_cte_shadows_physical_table_in_streaming_outer_groupby", func(t *testing.T) {
		shadowDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
		defer func() { _ = shadowDB.Close() }()
		var hitsSpilled atomic.Int64
		prev := testJoinCTESpillHooks.Swap(&joinCTESpillTestHooks{
			onCTESpill: func(name, _ string, _, _ int64) {
				if name == "hits" {
					hitsSpilled.Add(1)
				}
			},
		})
		defer testJoinCTESpillHooks.Store(prev)
		q := `WITH hits AS (
				SELECT UserID, MIN(Age) AS Age, MIN(EventDate) AS d1, MAX(EventDate) AS d2, MIN(EventTime) AS t1, MAX(EventTime) AS t2
				FROM hits
				WHERE SearchPhrase <> ''
				GROUP BY UserID
			),
			agg AS (
				SELECT COUNT(*) AS n
				FROM (SELECT Age, COUNT(*) AS c FROM hits GROUP BY Age) t
			)
			SELECT n FROM agg`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, shadowDB, q)
		cb1b6AssertRowsEqual(t, "shadow_streaming_outer_groupby", got, want)
		if hitsSpilled.Load() == 0 {
			t.Fatalf("expected CTE hits to spill during streaming outer GROUP BY shadow test")
		}
	})

	// CodeRabbit P1: materializeSpilledCTE must cache rows and charge ec.budget
	// once across repeated references (scalar subqueries / LATERAL) and release on Close.
	t.Run("materialize_spilled_cte_cached_single_charge", func(t *testing.T) {
		schema := newMemTable([]string{"k", "v"})
		st := newJoinSpillStore(2, 2, 64<<10, new(atomic.Int64), new(atomic.Int64), "treedb-matcache-test-*")
		defer st.Close()
		w := newJoinSpillPartitionWriter(st, nil, 2, 64<<10)
		for i := int64(1); i <= 40; i++ {
			if err := w.WriteRow(int(i%2), []query.Value{query.Int64Value(i), query.StringValue(strings.Repeat("a", 120))}); err != nil {
				w.Release()
				t.Fatalf("WriteRow: %v", err)
			}
		}
		if err := w.FlushAll(context.Background()); err != nil {
			w.Release()
			t.Fatalf("FlushAll: %v", err)
		}
		if err := st.SealForRead(); err != nil {
			w.Release()
			t.Fatalf("SealForRead: %v", err)
		}
		w.Release()
		rel := &spilledCTERel{schema: schema, store: st, numParts: 2, partKeySlot: 0, totalRows: 40}
		ec := &extendedExecCtx{
			ctx:    context.Background(),
			budget: &memBudget{limit: 64 << 10},
		}
		t1, err := ec.materializeSpilledCTE(rel, "c1", "c")
		if err != nil {
			rel.Close()
			t.Fatalf("first materializeSpilledCTE: %v", err)
		}
		usedAfterFirst := ec.budget.used
		if usedAfterFirst <= 0 || len(t1.rows) != 40 {
			rel.Close()
			t.Fatalf("unexpected first load: rows=%d used=%d", len(t1.rows), usedAfterFirst)
		}
		for i := 0; i < 10; i++ {
			ti, err := ec.materializeSpilledCTE(rel, fmt.Sprintf("c%d", i+2), "c")
			if err != nil {
				rel.Close()
				t.Fatalf("repeat materializeSpilledCTE %d: %v", i, err)
			}
			if len(ti.rows) != 40 {
				rel.Close()
				t.Fatalf("repeat load rows=%d want 40", len(ti.rows))
			}
		}
		if ec.budget.used != usedAfterFirst {
			rel.Close()
			t.Fatalf("repeated materializeSpilledCTE double-charged budget: first=%d after10=%d", usedAfterFirst, ec.budget.used)
		}
		rel.Close()
		if ec.budget.used != 0 {
			t.Fatalf("expected budget.used == 0 after rel.Close(), got %d", ec.budget.used)
		}
	})

	// CodeRabbit P1: streaming GROUP BY ORDER BY SELECT alias must not re-evaluate
	// volatile expressions (e.g. nextval()) during sorting.
	t.Run("streaming_groupby_order_by_alias_no_reeval_nextval", func(t *testing.T) {
		q := `WITH c AS (SELECT DISTINCT RegionID AS k FROM hits WHERE RegionID <= 2)
			SELECT nextval('cb1b6_ord_seq') AS n, COUNT(*) AS cnt
			FROM hits h
			INNER JOIN c ON h.RegionID = c.k
			GROUP BY c.k
			ORDER BY n
			LIMIT 1`
		got := cb1b6QueryRows(t, tightDB, q)
		if len(got) != 1 || got[0][0] != int64(1) {
			t.Fatalf("expected nextval() alias n=1 (not re-evaluated during ORDER BY), got %v", got)
		}
	})

	// CodeRabbit P1: ROW_NUMBER Top-K join over spilled CTE must JSON-normalize
	// mixed decoded JSON + non-JSON CASE projections.
	t.Run("spilled_join_topk_mixed_json_case_projection", func(t *testing.T) {
		q := `WITH per_u AS (
				SELECT RegionID, UserID, COUNT(*) AS cnt
				FROM hits
				GROUP BY RegionID, UserID
			),
			j AS (
				SELECT k, j FROM cb1b6_json_setop
			),
			ranked AS (
				SELECT p.RegionID, p.UserID,
				       CASE WHEN p.cnt > 0 THEN j.j ELSE 'fallback' END AS mixed_j,
				       ROW_NUMBER() OVER (PARTITION BY p.RegionID ORDER BY p.cnt DESC, p.UserID ASC) AS rn
				FROM per_u p
				INNER JOIN j ON p.RegionID = j.k
			)
			SELECT RegionID, UserID, mixed_j, rn
			FROM ranked
			WHERE rn <= 2
			ORDER BY RegionID, rn`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "spilled_join_topk_mixed_json", got, want)
	})

	// treedb-autoreview P1: unqualified _id on a left physical table must
	// preserve left-side synthetic _id precedence rather than binding to the right CTE.
	t.Run("projected_join_unqualified_synthetic_id_left_precedence", func(t *testing.T) {
		q := `WITH c AS (
				SELECT DISTINCT RegionID, 'wrong_right_id' AS _id FROM hits WHERE RegionID <= 2
			)
			SELECT _id, hits.WatchID
			FROM hits
			INNER JOIN c ON hits.RegionID = c.RegionID
			ORDER BY hits.WatchID
			LIMIT 5`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "projected_join_synthetic_id_left_precedence", got, want)
	})

	// treedb-autoreview P2: projected physical join must collect columns used
	// only in window frame bound offsets.
	t.Run("projected_join_window_frame_offset_col", func(t *testing.T) {
		q := `WITH c AS (SELECT DISTINCT RegionID AS k FROM hits WHERE RegionID <= 2)
			SELECT h.WatchID,
			       SUM(h.Age) OVER (ORDER BY h.WatchID ROWS BETWEEN h.RegionID PRECEDING AND CURRENT ROW) AS win_sum
			FROM hits h
			INNER JOIN c ON h.RegionID = c.k
			ORDER BY h.WatchID
			LIMIT 10`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "projected_join_window_frame_offset", got, want)
	})

	// treedb-autoreview P1: speculative physical join must not evaluate a view
	// containing nextval() twice when the outer join has no equijoin predicate.
	t.Run("speculative_physical_join_view_nextval_no_double_eval", func(t *testing.T) {
		cb1b6ExecMust(t, refDB, `CREATE VIEW cb1b6_v_vol_seq AS SELECT nextval('cb1b6_view_vol_seq') AS v`)
		q := `SELECT COUNT(*) AS cnt
			FROM hits h
			INNER JOIN (SELECT v FROM cb1b6_v_vol_seq) d ON h.RegionID > d.v`
		_ = cb1b6QueryRows(t, tightDB, q)
		cur := cb1b6QueryRows(t, refDB, `SELECT nextval('cb1b6_view_vol_seq')`)
		if len(cur) != 1 || cur[0][0] != int64(2) {
			t.Fatalf("expected view nextval() to have executed once (next=2), got %v", cur)
		}
	})

	// treedb-autoreview P1: expression subquery referencing a volatile view inside
	// a derived build input must not be evaluated twice when ON has only a
	// probe-side equality and pushdown declines.
	t.Run("speculative_physical_join_expr_subquery_view_no_double_eval", func(t *testing.T) {
		cb1b6ExecMust(t, refDB, `CREATE VIEW cb1b6_v_expr_vol_seq AS SELECT nextval('cb1b6_expr_view_vol_seq') AS v`)
		q := `SELECT COUNT(*) AS cnt
			FROM hits h
			INNER JOIN (SELECT (SELECT v FROM cb1b6_v_expr_vol_seq) AS k) d ON h.RegionID = h.RegionID AND h.RegionID > d.k`
		_ = cb1b6QueryRows(t, tightDB, q)
		cur := cb1b6QueryRows(t, refDB, `SELECT nextval('cb1b6_expr_view_vol_seq')`)
		if len(cur) != 1 || cur[0][0] != int64(2) {
			t.Fatalf("expected expression-subquery view nextval() to have executed once (next=2), got %v", cur)
		}
	})

	// treedb-autoreview P1: equijoin with derived build expression subquery
	// referencing a volatile view must not execute twice when outer projection
	// forces fallback on non-projectable synthetic column h._id.
	t.Run("speculative_physical_join_expr_subquery_view_equijoin_no_double_eval", func(t *testing.T) {
		cb1b6ExecMust(t, refDB, `CREATE VIEW cb1b6_v_expr_eq_seq AS SELECT nextval('cb1b6_expr_eq_vol_seq') AS v`)
		q := `SELECT COUNT(h._id) AS cnt
			FROM hits h
			INNER JOIN (SELECT (SELECT v FROM cb1b6_v_expr_eq_seq) AS k) d ON h.RegionID = d.k`
		_ = cb1b6QueryRows(t, refDB, q)
		cur := cb1b6QueryRows(t, refDB, `SELECT nextval('cb1b6_expr_eq_vol_seq')`)
		if len(cur) != 1 || cur[0][0] != int64(2) {
			t.Fatalf("expected equijoin expression-subquery view nextval() to have executed once (next=2), got %v", cur)
		}
	})

	// treedb-autoreview P1: spilled set-operation CTE must decline a branch
	// referencing a volatile view BEFORE evaluating it, so JSONB mismatch
	// fallback does not advance nextval() twice.
	t.Run("spilled_setop_cte_volatile_view_json_fallback_no_double_eval", func(t *testing.T) {
		cb1b6ExecMust(t, refDB, `CREATE TABLE cb1b6_setop_j (k INT, payload JSONB)`)
		cb1b6ExecMust(t, refDB, `INSERT INTO cb1b6_setop_j (k, payload) VALUES (1, '{"a":1}'::jsonb)`)
		cb1b6ExecMust(t, refDB, `CREATE VIEW cb1b6_v_setop_vol AS SELECT nextval('cb1b6_setop_vol_seq') AS k, payload FROM cb1b6_setop_j`)
		q := `WITH
			base AS (
				SELECT RegionID, UserID, COUNT(*) AS cnt
				FROM hits
				GROUP BY RegionID, UserID
			),
			u AS (
				SELECT RegionID AS k, '{"b":2}' AS payload FROM base
				UNION ALL
				SELECT k, payload FROM cb1b6_v_setop_vol
			)
			SELECT COUNT(*) AS cnt FROM u`
		_ = cb1b6QueryRows(t, tightDB, q)
		cur := cb1b6QueryRows(t, refDB, `SELECT nextval('cb1b6_setop_vol_seq')`)
		if len(cur) != 1 || cur[0][0] != int64(2) {
			t.Fatalf("expected setop volatile view nextval() to have executed once (next=2), got %v", cur)
		}
	})

	// treedb-autoreview P1: fallback small-side semi-join pushdown must treat
	// unqualified synthetic _id as belonging to the left table when projected,
	// rather than binding it to a conflicting right-side CTE _id column.
	t.Run("fallback_semi_join_pushdown_synthetic_id_left_binding", func(t *testing.T) {
		cb1b6ExecMust(t, refDB, `CREATE TABLE cb1b6_id_push (text_key TEXT, v INT)`)
		cb1b6ExecMust(t, refDB, `INSERT INTO cb1b6_id_push (text_key, v) VALUES ('placeholder', 7)`)
		idRows := cb1b6QueryRows(t, refDB, `SELECT _id FROM cb1b6_id_push`)
		if len(idRows) != 1 {
			t.Fatalf("expected 1 row in cb1b6_id_push, got %d", len(idRows))
		}
		docID, ok := idRows[0][0].(string)
		if !ok || docID == "" {
			t.Fatalf("expected non-empty string _id, got %#v", idRows[0][0])
		}
		cb1b6ExecMust(t, refDB, fmt.Sprintf(`UPDATE cb1b6_id_push SET text_key = '%s' WHERE v = 7`, strings.ReplaceAll(docID, "'", "''")))
		q := `WITH c AS (
				SELECT CAST(NULL AS TEXT) AS _id, 1 AS flag
			)
			SELECT h._id, h.text_key, c.flag
			FROM cb1b6_id_push h
			INNER JOIN c ON h.text_key = _id AND c.flag = 1`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		if len(want) != 1 {
			t.Fatalf("expected 1 matching row when _id binds to left table, got %d (%v)", len(want), want)
		}
		cb1b6AssertRowsEqual(t, "fallback_semi_join_pushdown_synthetic_id_left_binding", got, want)
	})

	// CodeRabbit P2: copyProjectedExprMetadata must preserve docBackedCols on
	// slot-only projections so opaque physical TEXT values are not parsed as JSON.
	t.Run("spilled_groupby_preserves_doc_backed_text_opacity", func(t *testing.T) {
		cb1b6ExecMust(t, refDB, `CREATE TABLE cb1b6_opaque_txt (k BIGINT NOT NULL, s TEXT NOT NULL) ENGINE = column`)
		var sb strings.Builder
		sb.WriteString(`INSERT INTO cb1b6_opaque_txt (_id, k, s) VALUES `)
		for i := 1; i <= 600; i++ {
			if i > 1 {
				sb.WriteString(`, `)
			}
			fmt.Fprintf(&sb, `('%d', %d, '{"x":7}')`, i, i)
		}
		cb1b6ExecMust(t, refDB, sb.String())
		opCol, err := mgr.OpenCollection("cb1b6_opaque_txt")
		if err != nil {
			t.Fatalf("open cb1b6_opaque_txt: %v", err)
		}
		if _, err := opCol.FlushColumnarBuffer(); err != nil {
			t.Fatalf("FlushColumnarBuffer(cb1b6_opaque_txt): %v", err)
		}
		q := `WITH d AS (
				SELECT k, s FROM cb1b6_opaque_txt GROUP BY k, s
			),
			c(k) AS (VALUES (1), (2))
			SELECT d.s.x, COUNT(*) AS cnt
			FROM d
			INNER JOIN c ON d.k = c.k
			GROUP BY d.s`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "spilled_groupby_doc_backed_text_opacity", got, want)
	})

	// treedb-autoreview P1: spilled set-operation CTE must preserve inferred
	// scalar type metadata for computed projections such as CAST(... AS UUID)
	// so downstream comparisons with uppercase UUID literals match.
	t.Run("spilled_setop_computed_uuid_uppercase_literal", func(t *testing.T) {
		q := `WITH
			base AS (
				SELECT UserID, COUNT(*) AS cnt
				FROM hits
				GROUP BY UserID
			),
			u AS (
				SELECT CAST(CASE WHEN UserID = 1 THEN '550e8400-e29b-41d4-a716-446655440000' ELSE '550e8400-e29b-41d4-a716-446655440001' END AS UUID) AS id
				FROM base
				UNION
				SELECT CAST('550e8400-e29b-41d4-a716-446655440002' AS UUID) AS id
			)
			SELECT COUNT(*) AS cnt
			FROM u
			WHERE id = '550E8400-E29B-41D4-A716-446655440000'`
		want := cb1b6QueryRows(t, refDB, q)
		got := cb1b6QueryRows(t, tightDB, q)
		if len(want) != 1 || want[0][0] != int64(1) {
			t.Fatalf("expected uppercase UUID comparison to match 1 row, got %v", want)
		}
		cb1b6AssertRowsEqual(t, "spilled_setop_computed_uuid_uppercase_literal", got, want)
	})
}

func TestCB1B10_BudgetedJoinPushdownOver8192_AndSpillProbePrefilter(t *testing.T) {
	mgr, refDB, cleanup := cb1b6OpenTestDB(t)
	defer cleanup()

	// Seed a flushed columnar table with 10,000 distinct UserIDs and 8,500
	// distinct string keys so Branch A (>8,192 keys) and Branch B (spilled
	// build probe prefilter) are both exercised cleanly.
	cb1b6ExecMust(t, refDB, `CREATE TABLE cb1b10_hits (
		WatchID BIGINT NOT NULL,
		UserID BIGINT NOT NULL,
		KeyStr TEXT NOT NULL,
		RegionID INT NOT NULL,
		HasGCLID SMALLINT NOT NULL,
		Payload BIGINT NOT NULL
	) ENGINE = column`)

	const totalRows = 12000
	const batchSize = 500
	var b strings.Builder
	for start := 0; start < totalRows; start += batchSize {
		end := start + batchSize
		if end > totalRows {
			end = totalRows
		}
		b.Reset()
		b.WriteString(`INSERT INTO cb1b10_hits (_id, WatchID, UserID, KeyStr, RegionID, HasGCLID, Payload) VALUES `)
		for i := start; i < end; i++ {
			if i > start {
				b.WriteByte(',')
			}
			uid := int64((i % 10000) + 1)
			keyStr := fmt.Sprintf("k%05d", (i%9000)+1)
			reg := (i % 10) + 1
			hasG := 0
			if uid <= 8500 {
				hasG = 1
			}
			fmt.Fprintf(&b, "('%d',%d,%d,'%s',%d,%d,%d)", i+1, i+1, uid, keyStr, reg, hasG, (i%97)+1)
		}
		cb1b6ExecMust(t, refDB, b.String())
	}
	col, err := mgr.OpenCollection("cb1b10_hits")
	if err != nil {
		t.Fatalf("open cb1b10_hits: %v", err)
	}
	if _, err := col.FlushColumnarBuffer(); err != nil {
		t.Fatalf("FlushColumnarBuffer(cb1b10_hits): %v", err)
	}

	rawLoads := cb1b6TrackRawLoadsFor(t, "cb1b10_hits")
	var spillDirsMu sync.Mutex
	var spillDirs []string
	var branchADistinct atomic.Int64
	var branchBPrefilterDistinct atomic.Int64
	var branchBShortCircuit atomic.Int64
	var graceLeftRows atomic.Int64

	hooks := &joinCTESpillTestHooks{
		onSpillDir: func(dir string) {
			spillDirsMu.Lock()
			spillDirs = append(spillDirs, dir)
			spillDirsMu.Unlock()
		},
		onSmallSidePushdown: func(table string, _ []string, distinctKeys int, _ bool) {
			if table == "cb1b10_hits" {
				branchADistinct.Store(int64(distinctKeys))
			}
		},
		onSpillProbePrefilter: func(table string, _ []string, distinctKeys int, shortCircuited bool) {
			if table == "cb1b10_hits" {
				branchBPrefilterDistinct.Store(int64(distinctKeys))
				if shortCircuited {
					branchBShortCircuit.Add(1)
				}
			}
		},
		onGraceHashJoin: func(leftRows, _ int64, _ int, _ bool) {
			graceLeftRows.Store(leftRows)
		},
	}
	prevHooks := testJoinCTESpillHooks.Swap(hooks)
	defer testJoinCTESpillHooks.Store(prevHooks)

	t.Run("branch_a_over_8192_distinct_int_keys_q079_shape", func(t *testing.T) {
		genDB := OpenDB(mgr, WithMaxMemoryBytes(64<<20))
		defer func() { _ = genDB.Close() }()
		q := `SELECT h.RegionID, COUNT(*) AS cnt, SUM(h.Payload) AS sum_p
			FROM cb1b10_hits h
			INNER JOIN (
				SELECT UserID, MIN(Payload) AS min_p
				FROM cb1b10_hits
				WHERE HasGCLID = 1
				GROUP BY UserID
			) p ON h.UserID = p.UserID
			WHERE h.Payload >= p.min_p
			GROUP BY h.RegionID
			ORDER BY h.RegionID`
		want := cb1b6QueryRows(t, refDB, q)
		rawLoads.Store(0)
		branchADistinct.Store(0)
		got := cb1b6QueryRows(t, genDB, q)
		if n := rawLoads.Load(); n != 0 {
			t.Fatalf("expected 0 raw loads on cb1b10_hits, got %d", n)
		}
		if d := branchADistinct.Load(); d <= smallSideJoinPushdownMaxKeys {
			t.Fatalf("expected Branch A budgeted pushdown with > %d distinct int keys, got %d", smallSideJoinPushdownMaxKeys, d)
		}
		cb1b6AssertRowsEqual(t, "branch_a_over_8192_int", got, want)
	})

	t.Run("branch_a_over_8192_distinct_string_keys", func(t *testing.T) {
		genDB := OpenDB(mgr, WithMaxMemoryBytes(64<<20))
		defer func() { _ = genDB.Close() }()
		q := `SELECT h.RegionID, COUNT(*) AS cnt
			FROM cb1b10_hits h
			INNER JOIN (
				SELECT KeyStr, COUNT(*) AS c
				FROM cb1b10_hits
				GROUP BY KeyStr
			) p ON h.KeyStr = p.KeyStr
			GROUP BY h.RegionID
			ORDER BY h.RegionID`
		want := cb1b6QueryRows(t, refDB, q)
		rawLoads.Store(0)
		branchADistinct.Store(0)
		got := cb1b6QueryRows(t, genDB, q)
		if n := rawLoads.Load(); n != 0 {
			t.Fatalf("expected 0 raw loads on cb1b10_hits, got %d", n)
		}
		if d := branchADistinct.Load(); d <= smallSideJoinPushdownMaxKeys {
			t.Fatalf("expected Branch A budgeted pushdown with > %d distinct string keys, got %d", smallSideJoinPushdownMaxKeys, d)
		}
		cb1b6AssertRowsEqual(t, "branch_a_over_8192_str", got, want)
	})

	t.Run("branch_b_spilled_build_probe_prefilter_skips_nonmatching_rows", func(t *testing.T) {
		// Tight 512 KiB budget forces build CTE `p` (~3,100 (WatchID, Payload, KeyStr)
		// groups across 25 distinct Payload keys) to spill via queryspill.Store while
		// still fitting its 25 distinct Payload keys in Branch B's budgeted probe
		// prefilter (~3.2 KiB << 64 KiB), skipping ~74% of the 12,000 probe rows!
		tightDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
		defer func() { _ = tightDB.Close() }()
		q := `WITH p AS (
				SELECT WatchID, Payload, KeyStr, COUNT(*) AS c
				FROM cb1b10_hits
				WHERE Payload <= 25
				GROUP BY WatchID, Payload, KeyStr
			)
			SELECT h.RegionID, COUNT(*) AS cnt
			FROM cb1b10_hits h
			INNER JOIN p ON h.Payload = p.Payload
			GROUP BY h.RegionID
			ORDER BY h.RegionID`
		want := cb1b6QueryRows(t, refDB, q)
		branchBPrefilterDistinct.Store(0)
		graceLeftRows.Store(0)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "branch_b_spilled_probe_prefilter", got, want)
		if pf := branchBPrefilterDistinct.Load(); pf != 25 {
			t.Fatalf("expected Branch B probe prefilter to collect 25 distinct keys from spilled build, got %d", pf)
		}
		if lr := graceLeftRows.Load(); lr >= 4000 {
			t.Fatalf("expected Branch B probe prefilter to prune probe rows well below 4000, got %d", lr)
		}
	})

	t.Run("branch_b_spilled_all_null_keys_short_circuit", func(t *testing.T) {
		tightDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
		defer func() { _ = tightDB.Close() }()
		q := `WITH null_p AS (
				SELECT KeyStr, MIN(CASE WHEN UserID < 0 THEN UserID END) AS UserID, COUNT(*) AS c
				FROM cb1b10_hits
				WHERE UserID <= 3000
				GROUP BY KeyStr
			)
			SELECT COUNT(*) AS cnt
			FROM cb1b10_hits h
			INNER JOIN null_p np ON h.UserID = np.UserID`
		want := cb1b6QueryRows(t, refDB, q)
		branchBShortCircuit.Store(0)
		rawLoads.Store(0)
		got := cb1b6QueryRows(t, tightDB, q)
		cb1b6AssertRowsEqual(t, "branch_b_all_null_short_circuit", got, want)
		if len(got) != 1 || got[0][0] != int64(0) {
			t.Fatalf("expected [[0]] for ungrouped COUNT(*) on all-NULL spilled build, got %v", got)
		}
		if n := rawLoads.Load(); n != 0 {
			t.Fatalf("expected 0 raw loads on cb1b10_hits, got %d", n)
		}
		if sc := branchBShortCircuit.Load(); sc != 1 {
			t.Fatalf("expected Branch B all-NULL spilled build short-circuit to trigger once, got %d", sc)
		}
	})

	t.Run("tight_budget_declines_branch_a_to_grace_join_no_oom", func(t *testing.T) {
		tightDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
		defer func() { _ = tightDB.Close() }()
		q := `SELECT h.RegionID, COUNT(*) AS cnt
			FROM cb1b10_hits h
			INNER JOIN (
				SELECT UserID, COUNT(*) AS c
				FROM cb1b10_hits
				WHERE UserID <= 3000
				GROUP BY UserID
			) p ON h.UserID = p.UserID
			GROUP BY h.RegionID
			ORDER BY h.RegionID`
		want := cb1b6QueryRows(t, refDB, q)
		rawLoads.Store(0)
		graceLeftRows.Store(0)
		got := cb1b6QueryRows(t, tightDB, q)
		if n := rawLoads.Load(); n != 0 {
			t.Fatalf("expected 0 raw loads on cb1b10_hits, got %d", n)
		}
		if lr := graceLeftRows.Load(); lr == 0 {
			t.Fatalf("expected Branch B Grace hash join to execute after Branch A declined under tight budget")
		}
		cb1b6AssertRowsEqual(t, "tight_budget_grace_join_fallback", got, want)
	})

	t.Run("branch_a_hash_overflow_hands_off_to_branch_b_with_reused_prefilter", func(t *testing.T) {
		// In-memory build CTE with duplicate keys (5,000 rows <= 8,192 across 50
		// distinct Payloads) whose in-memory hash build (5,000*48 = 240 KiB)
		// exceeds remaining tight budget (192 KiB) must hand off cleanly to
		// Branch B Grace hash join reusing buildPushedKeys (0 raw full-table
		// loads, exact parity, no OOM).
		refQ := `WITH dup_build AS (
				SELECT ((g % 50) + 1) AS Payload FROM generate_series(1, 5000) AS g
			)
			SELECT h.RegionID, COUNT(*) AS cnt
			FROM cb1b10_hits h
			INNER JOIN dup_build d ON h.Payload = d.Payload
			WHERE h.WatchID <= 500
			GROUP BY h.RegionID
			ORDER BY h.RegionID`
		want := cb1b6QueryRows(t, refDB, refQ)

		joinQ := `SELECT h.RegionID, COUNT(*) AS cnt
			FROM cb1b10_hits h
			INNER JOIN dup_build d ON h.Payload = d.Payload
			WHERE h.WatchID <= 500
			GROUP BY h.RegionID
			ORDER BY h.RegionID`
		parsed, err := Parse(joinQ)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		resolved, err := resolveSelectWithSearchPath(context.Background(), mgr, nil, parsed.(*SelectStmt))
		if err != nil {
			t.Fatalf("resolveSelect: %v", err)
		}
		dupRows := make([][]query.Value, 5000)
		for i := range dupRows {
			dupRows[i] = []query.Value{query.Int64Value(int64((i % 50) + 1))}
		}
		dupTbl := newMemTable([]string{"Payload"})
		dupTbl.rows = dupRows

		opts := query.QueryOptions{
			NullSemantics:  query.NullSemanticsSQL,
			MaxMemoryBytes: 512 << 10,
		}
		budget := newMemBudget(opts)
		budget.used = 320 << 10 // 192 KiB remaining: fits 50 pushed keys (~6.4 KiB), overflows 240 KiB hash build
		ec := &extendedExecCtx{
			ctx:    context.Background(),
			mgr:    mgr,
			opts:   opts,
			budget: budget,
			ctes:   map[string]*memTable{"dup_build": dupTbl},
		}
		rawLoads.Store(0)
		branchBPrefilterDistinct.Store(0)
		graceLeftRows.Store(0)
		tbl, err := ec.evalSelect(resolved, nil)
		if err != nil {
			t.Fatalf("evalSelect handoff failed: %v", err)
		}
		if n := rawLoads.Load(); n != 0 {
			t.Fatalf("expected 0 raw loads on cb1b10_hits, got %d", n)
		}
		if pf := branchBPrefilterDistinct.Load(); pf != 50 {
			t.Fatalf("expected Branch B to reuse 50 pushed keys from Branch A, got %d", pf)
		}
		if lr := graceLeftRows.Load(); lr == 0 {
			t.Fatalf("expected Branch A hash-build budget overflow to hand off to Branch B Grace hash join")
		}
		got := make([][]any, len(tbl.rows))
		for i, r := range tbl.rows {
			got[i] = []any{r[0].I64, r[1].I64}
		}
		cb1b6AssertRowsEqual(t, "branch_a_hash_overflow_handoff", got, want)
	})

	spillDirsMu.Lock()
	dirsCopy := append([]string(nil), spillDirs...)
	spillDirsMu.Unlock()
	for _, dir := range dirsCopy {
		if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
			t.Fatalf("leaked join spill temp dir: %s", dir)
		}
	}
}

func TestCB1B13_Q027_Q014_Q007_Q073_Q100(t *testing.T) {
	mgr, refDB, cleanup := cb1b6OpenTestDB(t)
	defer cleanup()

	cb1b6CreateAndSeedHits(t, mgr, refDB, 2400)

	rawLoads := cb1b6TrackRawLoads(t)
	var spillDirsMu sync.Mutex
	var spillDirs []string
	var cteSpillMu sync.Mutex
	cteSpillPartCol := make(map[string]string)
	var cteSpillCount atomic.Int64
	var tinyNativeGBHits atomic.Int64

	hooks := &joinCTESpillTestHooks{
		onSpillDir: func(dir string) {
			spillDirsMu.Lock()
			spillDirs = append(spillDirs, dir)
			spillDirsMu.Unlock()
		},
		onCTESpill: func(cteName, partCol string, _ int64, _ int64) {
			cteSpillCount.Add(1)
			cteSpillMu.Lock()
			cteSpillPartCol[cteName] = partCol
			cteSpillMu.Unlock()
		},
		onTinyJoinNativeGroupBy: func(table string, _ int) {
			if table == "hits" || table == "cb1b13_num_edge" {
				tinyNativeGBHits.Add(1)
			}
		},
	}
	prevHooks := testJoinCTESpillHooks.Swap(hooks)
	defer testJoinCTESpillHooks.Store(prevHooks)

	t.Run("t1_q027_in_mem_cte_not_exists_tight_budget_spill_no_oom", func(t *testing.T) {
		// Pre-populate an in-memory CTE `d` consuming most of a tight 512 KiB
		// budget (exact q027 failure mode where duplicating `d` in RAM OOMs by
		// bytes), and verify both 2-key (b.dy = a.dy - 1) and 1-key + local
		// filter NOT EXISTS queries succeed via queryspill with exact parity.
		const nUsers = 600
		dRows := make([][]query.Value, 0, nUsers*3)
		for u := int64(1); u <= nUsers; u++ {
			dRows = append(dRows,
				[]query.Value{query.Int64Value(u), query.Int64Value(1)},
				[]query.Value{query.Int64Value(u), query.Int64Value(2)},
			)
			if u%2 == 0 {
				dRows = append(dRows, []query.Value{query.Int64Value(u), query.Int64Value(3)})
			}
		}
		dTbl := newMemTable([]string{"UserID", "dy"})
		dTbl.rows = dRows

		queries := []struct {
			name string
			q    string
		}{
			{
				name: "two_key_dy_minus_1",
				q: `SELECT a.dy, COUNT(*) AS cnt
					FROM d a
					WHERE NOT EXISTS (
						SELECT 1 FROM d b WHERE b.UserID = a.UserID AND b.dy = a.dy - 1
					)
					GROUP BY a.dy
					ORDER BY a.dy`,
			},
			{
				name: "one_key_plus_right_local_filter",
				q: `SELECT a.dy, COUNT(*) AS cnt
					FROM d a
					WHERE NOT EXISTS (
						SELECT 1 FROM d b WHERE b.UserID = a.UserID AND b.dy = 3
					)
					GROUP BY a.dy
					ORDER BY a.dy`,
			},
		}
		for _, tc := range queries {
			t.Run(tc.name, func(t *testing.T) {
				parsed, err := Parse(tc.q)
				if err != nil {
					t.Fatalf("Parse: %v", err)
				}
				resolved, err := resolveSelectWithSearchPath(context.Background(), mgr, nil, parsed.(*SelectStmt))
				if err != nil {
					t.Fatalf("resolveSelect: %v", err)
				}
				refOpts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}
				refEC := &extendedExecCtx{
					ctx:    context.Background(),
					mgr:    mgr,
					opts:   refOpts,
					budget: newMemBudget(refOpts),
					ctes:   map[string]*memTable{"d": dTbl},
				}
				wantTbl, err := refEC.evalSelect(resolved, nil)
				if err != nil {
					t.Fatalf("ref evalSelect: %v", err)
				}

				tightOpts := query.QueryOptions{
					NullSemantics:  query.NullSemanticsSQL,
					MaxMemoryBytes: 512 << 10,
				}
				tightBudget := newMemBudget(tightOpts)
				tightBudget.used = 360 << 10 // only 152 KiB remaining while d has 1,500 rows
				tightEC := &extendedExecCtx{
					ctx:    context.Background(),
					mgr:    mgr,
					opts:   tightOpts,
					budget: tightBudget,
					ctes:   map[string]*memTable{"d": dTbl},
				}
				gotTbl, err := tightEC.evalSelect(resolved, nil)
				if err != nil {
					t.Fatalf("tight evalSelect(%s) failed: %v", tc.name, err)
				}
				if len(gotTbl.rows) != len(wantTbl.rows) || len(wantTbl.rows) == 0 {
					t.Fatalf("%s row count mismatch: got=%d want=%d", tc.name, len(gotTbl.rows), len(wantTbl.rows))
				}
				for i := range wantTbl.rows {
					if !valueTuplesEqual(gotTbl.rows[i], wantTbl.rows[i]) {
						t.Fatalf("%s row %d mismatch: got=%v want=%v", tc.name, i, gotTbl.rows[i], wantTbl.rows[i])
					}
				}
			})
		}
	})

	t.Run("t2_q014_production_budget_no_premature_spill", func(t *testing.T) {
		if got := chooseJoinSpillTrigger(100 << 20); got != 75<<20 {
			t.Fatalf("chooseJoinSpillTrigger(100 MiB) = %d, want %d", got, 75<<20)
		}
		if got := chooseJoinSpillTrigger(512 << 10); got != 128<<10 {
			t.Fatalf("chooseJoinSpillTrigger(512 KiB) = %d, want %d", got, 128<<10)
		}
		q014 := `WITH per_min AS (
				SELECT RemoteIP - RemoteIP % 256 AS net24,
				       EXTRACT(HOUR FROM EventTime) * 60 + EXTRACT(MINUTE FROM EventTime) AS minute_of_day,
				       COUNT(*) AS c
				FROM hits
				GROUP BY RemoteIP - RemoteIP % 256, EXTRACT(HOUR FROM EventTime) * 60 + EXTRACT(MINUTE FROM EventTime)
			),
			stats AS (
				SELECT net24, COUNT(*) AS active_minutes, SUM(c) AS total_hits, MAX(c) AS peak
				FROM per_min
				GROUP BY net24
				HAVING COUNT(*) >= 2
			),
			peaks AS (
				SELECT p.net24, p.minute_of_day,
				       ROW_NUMBER() OVER (PARTITION BY p.net24 ORDER BY p.c DESC, p.minute_of_day ASC) AS rn
				FROM per_min p
				JOIN stats s ON p.net24 = s.net24
			)
			SELECT s.net24, s.active_minutes, s.total_hits, s.peak, pk.minute_of_day
			FROM stats s
			JOIN peaks pk ON s.net24 = pk.net24
			WHERE pk.rn = 1
			ORDER BY s.total_hits DESC, s.net24
			LIMIT 20`
		want := cb1b6QueryRows(t, refDB, q014)

		prodDB := OpenDB(mgr, WithMaxMemoryBytes(16<<20))
		defer func() { _ = prodDB.Close() }()
		cteSpillCount.Store(0)
		gotProd := cb1b6QueryRows(t, prodDB, q014)
		if n := cteSpillCount.Load(); n != 0 {
			t.Fatalf("q014 under 16 MiB budget spilled %d CTE(s), expected 0 premature spills", n)
		}
		cb1b6AssertRowsEqual(t, "q014_prod_no_premature_spill", gotProd, want)

		tightDB := OpenDB(mgr, WithMaxMemoryBytes(512<<10))
		defer func() { _ = tightDB.Close() }()
		gotTight := cb1b6QueryRows(t, tightDB, q014)
		cb1b6AssertRowsEqual(t, "q014_tight_spill_parity", gotTight, want)
	})

	t.Run("t3_q007_firsts_topk_spill_aligned_with_utot", func(t *testing.T) {
		q007 := `WITH firsts AS (
				SELECT UserID, TraficSourceID,
				       ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime, WatchID) AS rn
				FROM hits
				WHERE EventDate >= '2013-07-01' AND EventDate <= '2013-07-07'
			),
			utot AS (
				SELECT UserID, COUNT(*) AS total_hits, COUNT(DISTINCT EventDate) AS active_days
				FROM hits
				WHERE EventDate >= '2013-07-01' AND EventDate <= '2013-07-07'
				GROUP BY UserID
			)
			SELECT f.TraficSourceID AS first_source, COUNT(*) AS users,
			       AVG(u.total_hits) AS avg_hits, AVG(u.active_days) AS avg_days
			FROM firsts f
			JOIN utot u ON f.UserID = u.UserID
			WHERE f.rn = 1
			GROUP BY f.TraficSourceID
			HAVING COUNT(*) >= 5
			ORDER BY users DESC, first_source
			LIMIT 20`
		want := cb1b6QueryRows(t, refDB, q007)

		tightDB := OpenDB(mgr, WithMaxMemoryBytes(384<<10))
		defer func() { _ = tightDB.Close() }()
		rawLoads.Store(0)
		cteSpillMu.Lock()
		clear(cteSpillPartCol)
		cteSpillMu.Unlock()
		got := cb1b6QueryRows(t, tightDB, q007)
		if n := rawLoads.Load(); n != 0 {
			t.Fatalf("q007: expected 0 raw loads on hits, got %d", n)
		}
		cteSpillMu.Lock()
		firstsPartCol := cteSpillPartCol["firsts"]
		cteSpillMu.Unlock()
		if !strings.EqualFold(firstsPartCol, "UserID") {
			t.Fatalf("q007: expected firsts Top-K CTE to spill co-partitioned on UserID under 384 KiB, got %q", firstsPartCol)
		}
		cb1b6AssertRowsEqual(t, "q007_firsts_spill_aligned", got, want)
	})

	t.Run("t4_q100_q073_tiny_unique_join_native_columnar_groupby", func(t *testing.T) {
		evalStd := func(q string) [][]any {
			parsed, err := Parse(q)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			resolved, err := resolveSelectWithSearchPath(context.Background(), mgr, nil, parsed.(*SelectStmt))
			if err != nil {
				t.Fatalf("resolveSelect: %v", err)
			}
			opts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}
			var ec *extendedExecCtx
			ec = &extendedExecCtx{
				ctx:    context.Background(),
				mgr:    mgr,
				opts:   opts,
				budget: newMemBudget(opts),
				ctes:   make(map[string]*memTable),
				loadTable: func(_ context.Context, col *collections.Collection, name, alias string, _ *memBudget) (*memTable, error) {
					if col == nil {
						return nil, collections.ErrCollectionNotFound
					}
					return ec.loadCollectionToMemTable(col, name, alias)
				},
			}
			tbl, err := ec.evalSelect(resolved, nil)
			if err != nil {
				t.Fatalf("std evalSelect: %v", err)
			}
			out := make([][]any, len(tbl.rows))
			for i, r := range tbl.rows {
				row := make([]any, len(r))
				for j, v := range r {
					switch v.Kind {
					case query.KindNull, query.KindMissing:
						row[j] = nil
					case query.KindInt64:
						row[j] = v.I64
					case query.KindUint64:
						row[j] = v.U64
					case query.KindFloat64:
						row[j] = v.F64
					case query.KindBool:
						row[j] = v.Bool
					default:
						row[j] = v.AsString()
					}
				}
				out[i] = row
			}
			return out
		}

		// 1. q100: single-key unique build CTE with v.users in GROUP BY + AVG(CAST(...))
		q100 := `WITH versions AS (
				SELECT SilverlightVersion3 AS sv, COUNT(DISTINCT UserID) AS users
				FROM hits
				WHERE SilverlightVersion3 <> 0
				GROUP BY SilverlightVersion3
				HAVING COUNT(DISTINCT UserID) >= 10
			)
			SELECT h.SilverlightVersion3 AS sv3, v.users, COUNT(*) AS views, SUM(h.JavaEnable) AS java_views,
			       AVG(CAST(h.ResolutionDepth AS DOUBLE PRECISION)) AS avg_depth
			FROM hits h
			JOIN versions v ON h.SilverlightVersion3 = v.sv
			GROUP BY h.SilverlightVersion3, v.users
			ORDER BY views DESC, sv3
			LIMIT 20`
		want100 := evalStd(q100)
		rawLoads.Store(0)
		tinyNativeGBHits.Store(0)
		got100 := cb1b6QueryRows(t, refDB, q100)
		if n := rawLoads.Load(); n != 0 {
			t.Fatalf("q100: expected 0 raw loads on hits, got %d", n)
		}
		if n := tinyNativeGBHits.Load(); n != 1 {
			t.Fatalf("q100: expected tryExecTinyUniqueJoinNativeGroupBy to activate once, got %d", n)
		}
		cb1b6AssertRowsEqual(t, "q100_native_gb", got100, want100)

		// 2. q073: composite (RegionID, CounterClass) semi-join + COUNT(DISTINCT h.RegionID)
		q073 := `SELECT h.NetMajor, COUNT(*) AS hit_count, COUNT(DISTINCT h.RegionID) AS regions, SUM(h.IsRefresh) AS refreshes
			FROM hits h
			JOIN (
				SELECT RegionID, CounterClass
				FROM hits
				WHERE IsRefresh = 1
				GROUP BY RegionID, CounterClass
				HAVING COUNT(*) >= 8
			) rc ON h.RegionID = rc.RegionID AND h.CounterClass = rc.CounterClass
			GROUP BY h.NetMajor
			ORDER BY hit_count DESC, h.NetMajor
			LIMIT 20`
		want073 := evalStd(q073)
		rawLoads.Store(0)
		tinyNativeGBHits.Store(0)
		got073 := cb1b6QueryRows(t, refDB, q073)
		if n := rawLoads.Load(); n != 0 {
			t.Fatalf("q073: expected 0 raw loads on hits, got %d", n)
		}
		if n := tinyNativeGBHits.Load(); n != 1 {
			t.Fatalf("q073: expected tryExecTinyUniqueJoinNativeGroupBy to activate once, got %d", n)
		}
		cb1b6AssertRowsEqual(t, "q073_native_gb", got073, want073)

		// 3. Ungrouped aggregates (COUNT/SUM/AVG/MIN/MAX) over unique build key
		qUngrp := `WITH v(sv) AS (VALUES (1), (2))
			SELECT COUNT(*) AS cnt, SUM(h.Age) AS sum_a, AVG(h.Age) AS avg_a, MIN(h.Age) AS min_a, MAX(h.Age) AS max_a
			FROM hits h
			INNER JOIN v ON h.SilverlightVersion3 = v.sv`
		wantUngrp := evalStd(qUngrp)
		rawLoads.Store(0)
		tinyNativeGBHits.Store(0)
		gotUngrp := cb1b6QueryRows(t, refDB, qUngrp)
		if n := tinyNativeGBHits.Load(); n != 1 {
			t.Fatalf("ungrouped unique join: expected native GROUP BY rewrite activation, got %d", n)
		}
		cb1b6AssertRowsEqual(t, "ungrouped_native_gb", gotUngrp, wantUngrp)

		// 4. Duplicate build keys MUST decline native GROUP BY rewrite (multiplicity safety).
		qDup := `WITH dup_v(sv, tag) AS (VALUES (1, 'a'), (1, 'b'))
			SELECT h.SilverlightVersion3, COUNT(*) AS cnt
			FROM hits h
			INNER JOIN dup_v v ON h.SilverlightVersion3 = v.sv
			GROUP BY h.SilverlightVersion3`
		wantDup := evalStd(qDup)
		tinyNativeGBHits.Store(0)
		gotDup := cb1b6QueryRows(t, refDB, qDup)
		if n := tinyNativeGBHits.Load(); n != 0 {
			t.Fatalf("duplicate-key build MUST decline native GROUP BY rewrite, got %d activations", n)
		}
		cb1b6AssertRowsEqual(t, "dup_build_declined", gotDup, wantDup)

		// 5. LEFT JOIN MUST decline native GROUP BY rewrite (NULL extension safety).
		qLeft := `WITH small_l(sv, tag) AS (VALUES (1, 'hit'), (999, 'miss'))
			SELECT l.tag, COUNT(h.WatchID) AS matched_hits
			FROM small_l l
			LEFT JOIN hits h ON l.sv = h.SilverlightVersion3
			GROUP BY l.tag
			ORDER BY l.tag`
		wantLeft := evalStd(qLeft)
		tinyNativeGBHits.Store(0)
		gotLeft := cb1b6QueryRows(t, refDB, qLeft)
		if n := tinyNativeGBHits.Load(); n != 0 {
			t.Fatalf("LEFT JOIN MUST decline native GROUP BY rewrite, got %d activations", n)
		}
		cb1b6AssertRowsEqual(t, "left_join_declined", gotLeft, wantLeft)

		// 6. Constant integer GROUP BY alias (e.g. `SELECT 99 AS tag ... GROUP BY tag`)
		// must NOT fail with ErrSyntax ordinal error in preStmt.GroupBy.
		qConstGrp := `WITH v(sv) AS (VALUES (1), (2))
			SELECT 99 AS tag, COUNT(*) AS cnt
			FROM hits h
			INNER JOIN v ON h.SilverlightVersion3 = v.sv
			GROUP BY tag`
		wantConstGrp := evalStd(qConstGrp)
		gotConstGrp := cb1b6QueryRows(t, refDB, qConstGrp)
		cb1b6AssertRowsEqual(t, "const_int_alias_groupby", gotConstGrp, wantConstGrp)

		// 7. Derived CTE subquery with swapped ColumnAliases ((SELECT * FROM d) AS y(b, a))
		// must preserve aliased column mapping in NOT EXISTS inner correlation evaluation.
		qColAliasSwap := `WITH d(a, b) AS (VALUES (1, 10), (2, 20), (10, 99))
			SELECT x.a, x.b
			FROM d x
			WHERE NOT EXISTS (
				SELECT 1 FROM (SELECT * FROM d) AS y(b, a) WHERE y.a = x.a
			)
			ORDER BY x.a`
		wantSwap := evalStd(qColAliasSwap)
		gotSwap := cb1b6QueryRows(t, refDB, qColAliasSwap)
		cb1b6AssertRowsEqual(t, "cte_derived_column_aliases_swap_not_exists", gotSwap, wantSwap)
	})

	t.Run("r1_review_regressions_overflow_nan_fallible_dedup", func(t *testing.T) {
		ctx := context.Background()
		tightDB := OpenDB(mgr, WithMaxMemoryBytes(384<<10))
		defer func() { _ = tightDB.Close() }()

		// Create a dedicated columnar table with BIGINT and DOUBLE columns for
		// exact >64-bit integer SUM/AVG overflow cancellation and float NaN/+Inf/-Inf parity.
		cb1b6ExecMust(t, refDB, `CREATE TABLE cb1b13_num_edge (
			k BIGINT NOT NULL,
			bigv BIGINT NOT NULL,
			fv DOUBLE PRECISION NOT NULL
		) ENGINE = column`)
		const maxI = int64(math.MaxInt64)
		insertStmts := []string{
			// Key 1: 3*MaxInt64 (overflows int64/uint64 in native SUM -> must decline and preserve exact sumBig)
			fmt.Sprintf("INSERT INTO cb1b13_num_edge (_id, k, bigv, fv) VALUES ('e0', 1, %d, 1.0)", maxI),
			fmt.Sprintf("INSERT INTO cb1b13_num_edge (_id, k, bigv, fv) VALUES ('e1', 1, %d, 2.0)", maxI),
			fmt.Sprintf("INSERT INTO cb1b13_num_edge (_id, k, bigv, fv) VALUES ('e2', 1, %d, 3.0)", maxI),
			// Key 2: 3*-MaxInt64 + 1 (exact total SUM across keys 1+2 = 1)
			fmt.Sprintf("INSERT INTO cb1b13_num_edge (_id, k, bigv, fv) VALUES ('e3', 2, %d, 1.0)", -maxI),
			fmt.Sprintf("INSERT INTO cb1b13_num_edge (_id, k, bigv, fv) VALUES ('e4', 2, %d, 2.0)", -maxI),
			fmt.Sprintf("INSERT INTO cb1b13_num_edge (_id, k, bigv, fv) VALUES ('e5', 2, %d, 3.0)", -maxI),
			"INSERT INTO cb1b13_num_edge (_id, k, bigv, fv) VALUES ('e6', 2, 1, 4.0)",
		}
		for i, ins := range insertStmts {
			if _, eErr := refDB.Exec(ins); eErr != nil {
				t.Fatalf("INSERT edge row %d: %v", i, eErr)
			}
		}

		evalStdEdge := func(q string) [][]any {
			parsed, pErr := Parse(q)
			if pErr != nil {
				t.Fatalf("Parse: %v", pErr)
			}
			resolved, rErr := resolveSelectWithSearchPath(ctx, mgr, nil, parsed.(*SelectStmt))
			if rErr != nil {
				t.Fatalf("resolveSelect: %v", rErr)
			}
			opts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL}
			var ec *extendedExecCtx
			ec = &extendedExecCtx{
				ctx:    ctx,
				mgr:    mgr,
				opts:   opts,
				budget: newMemBudget(opts),
				ctes:   make(map[string]*memTable),
				loadTable: func(_ context.Context, col *collections.Collection, name, alias string, _ *memBudget) (*memTable, error) {
					if col == nil {
						return nil, collections.ErrCollectionNotFound
					}
					return ec.loadCollectionToMemTable(col, name, alias)
				},
			}
			tbl, eErr := ec.evalSelect(resolved, nil)
			if eErr != nil {
				t.Fatalf("std evalSelect: %v", eErr)
			}
			out := make([][]any, len(tbl.rows))
			for i, r := range tbl.rows {
				row := make([]any, len(r))
				for j, v := range r {
					switch v.Kind {
					case query.KindNull, query.KindMissing:
						row[j] = nil
					case query.KindInt64:
						row[j] = v.I64
					case query.KindUint64:
						row[j] = v.U64
					case query.KindFloat64:
						row[j] = v.F64
					case query.KindBool:
						row[j] = v.Bool
					default:
						row[j] = v.AsString()
					}
				}
				out[i] = row
			}
			return out
		}

		// 1. Exact >64-bit integer SUM/AVG overflow cancellation across matched build keys.
		qIntOverflow := `WITH keys(k) AS (VALUES (1), (2))
			SELECT SUM(e.bigv) AS total_big, COUNT(e.bigv) AS cnt_big, AVG(e.bigv) AS avg_big
			FROM cb1b13_num_edge e
			INNER JOIN keys ON e.k = keys.k`
		wantOv := evalStdEdge(qIntOverflow)
		tinyNativeGBHits.Store(0)
		gotOv := cb1b6QueryRows(t, refDB, qIntOverflow)
		if n := tinyNativeGBHits.Load(); n != 0 {
			t.Fatalf("overflowing integer SUM must decline native GROUP BY rewrite, got %d activations", n)
		}
		cb1b6AssertRowsEqual(t, "tiny_join_int_overflow_exact", gotOv, wantOv)

		// 2. Float AVG with NaN (10.0, NaN, 10.0 -> AVG = 10.0, not 20/3) and
		// opposite infinities (+Inf, -Inf -> SUM = NaN, AVG = NaN, not NULL).
		qFloatNaN := `WITH keys(k) AS (VALUES (1))
			SELECT SUM(CASE WHEN e.fv = 2.0 THEN CAST('NaN' AS DOUBLE PRECISION) ELSE 10.0 END) AS s,
			       AVG(CASE WHEN e.fv = 2.0 THEN CAST('NaN' AS DOUBLE PRECISION) ELSE 10.0 END) AS a
			FROM cb1b13_num_edge e
			INNER JOIN keys ON e.k = keys.k`
		wantFNaN := evalStdEdge(qFloatNaN)
		tinyNativeGBHits.Store(0)
		gotFNaN := cb1b6QueryRows(t, refDB, qFloatNaN)
		if n := tinyNativeGBHits.Load(); n != 0 {
			t.Fatalf("float SUM/AVG must decline native GROUP BY rewrite, got %d activations", n)
		}
		cb1b6AssertRowsEqual(t, "tiny_join_float_nan_avg", gotFNaN, wantFNaN)

		qFloatInf := `WITH keys(k) AS (VALUES (2))
			SELECT SUM(CASE WHEN e.fv = 1.0 THEN CAST('Infinity' AS DOUBLE PRECISION) WHEN e.fv = 2.0 THEN CAST('-Infinity' AS DOUBLE PRECISION) ELSE 0.0 END) AS s,
			       AVG(CASE WHEN e.fv = 1.0 THEN CAST('Infinity' AS DOUBLE PRECISION) WHEN e.fv = 2.0 THEN CAST('-Infinity' AS DOUBLE PRECISION) ELSE 0.0 END) AS a
			FROM cb1b13_num_edge e
			INNER JOIN keys ON e.k = keys.k`
		wantFInf := evalStdEdge(qFloatInf)
		gotFInf := cb1b6QueryRows(t, refDB, qFloatInf)
		if len(gotFInf) != 1 || len(wantFInf) != 1 {
			t.Fatalf("float +Inf/-Inf row count mismatch: got=%v want=%v", gotFInf, wantFInf)
		}
		for ci := 0; ci < 2; ci++ {
			gf, gok := gotFInf[0][ci].(float64)
			wf, wok := wantFInf[0][ci].(float64)
			if !gok || !wok || !math.IsNaN(gf) || !math.IsNaN(wf) {
				t.Fatalf("float +Inf/-Inf col %d: expected NaN on both, got=%v want=%v", ci, gotFInf[0][ci], wantFInf[0][ci])
			}
		}

		// 3. Domain-filtered fallible inner key in streamed CTE NOT EXISTS
		// (`r.id = 999` excluded by candidate domain `r.id IN (1, 2)` before
		// `CAST(r.code_s AS BIGINT)` runs -> succeeds with [[2]]).
		qDomainFilterFallible := `WITH l(id, code) AS (VALUES (1, 10), (2, 20)),
			r(id, code_s) AS (VALUES (1, '10'), (999, 'not_a_number'))
			SELECT l.id
			FROM l
			WHERE NOT EXISTS (
				SELECT 1 FROM r WHERE r.id = l.id AND CAST(r.code_s AS BIGINT) = l.code
			)
			ORDER BY l.id`
		wantDF := [][]any{{int64(2)}}
		gotDFRef := cb1b6QueryRows(t, refDB, qDomainFilterFallible)
		cb1b6AssertRowsEqual(t, "not_exists_domain_filtered_fallible_ref", gotDFRef, wantDF)
		gotDFTight := cb1b6QueryRows(t, tightDB, qDomainFilterFallible)
		cb1b6AssertRowsEqual(t, "not_exists_domain_filtered_fallible_tight", gotDFTight, wantDF)

		// 4. Direct tryExecCTENotExistsSpilled infallibility checks:
		//    (a) Fallible right correlation key MUST decline (handled=false).
		//    (b) Fallible secondary left correlation key short-circuits on primary
		//        key match so unmatched `(2, 'not_a_number')` does not error.
		runDirectSpilledNotExists := func(q string, lCols []string, lRows [][]query.Value, rCols []string, rRows [][]query.Value) (*memTable, bool, error) {
			parsed, pErr := Parse(q)
			if pErr != nil {
				t.Fatalf("Parse direct spilled NOT EXISTS: %v", pErr)
			}
			opts := query.QueryOptions{NullSemantics: query.NullSemanticsSQL, MaxMemoryBytes: 512 << 10}
			lTbl := newMemTable(lCols)
			lTbl.rows = lRows
			rTbl := newMemTable(rCols)
			rTbl.rows = rRows
			ec := &extendedExecCtx{
				ctx:    ctx,
				mgr:    mgr,
				opts:   opts,
				budget: newMemBudget(opts),
				ctes:   map[string]*memTable{"l": lTbl, "r": rTbl},
			}
			return ec.tryExecCTENotExistsSpilled(parsed.(*SelectStmt), nil, true)
		}
		_, handledFR, errFR := runDirectSpilledNotExists(
			`SELECT l.id FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.id = l.id AND CAST(r.code_s AS BIGINT) = l.code) ORDER BY l.id`,
			[]string{"id", "code"},
			[][]query.Value{{query.Int64Value(1), query.Int64Value(10)}, {query.Int64Value(2), query.Int64Value(20)}},
			[]string{"id", "code_s"},
			[][]query.Value{{query.Int64Value(1), query.StringValue("10")}, {query.Int64Value(999), query.StringValue("not_a_number")}},
		)
		if errFR != nil || handledFR {
			t.Fatalf("fallible right correlation key must decline tryExecCTENotExistsSpilled: handled=%v err=%v", handledFR, errFR)
		}

		tblFL, handledFL, errFL := runDirectSpilledNotExists(
			`SELECT l.id FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.id = l.id AND r.code = CAST(l.code_s AS BIGINT)) ORDER BY l.id`,
			[]string{"id", "code_s"},
			[][]query.Value{{query.Int64Value(1), query.StringValue("10")}, {query.Int64Value(2), query.StringValue("not_a_number")}},
			[]string{"id", "code"},
			[][]query.Value{{query.Int64Value(1), query.Int64Value(10)}},
		)
		if errFL != nil || !handledFL {
			t.Fatalf("fallible secondary left correlation key should short-circuit on primary key: handled=%v err=%v", handledFL, errFL)
		}
		if len(tblFL.rows) != 1 || tblFL.rows[0][0].I64 != 2 {
			t.Fatalf("fallible secondary left correlation key: expected [[2]], got %v", tblFL.rows)
		}

		// 5. Streamed CTE NOT EXISTS with many repeated inner keys (small distinct set)
		// must deduplicate in memory before triggering an inner-key spill.
		qDedup := `WITH d AS (
				SELECT (WatchID % 4) AS k FROM hits
			)
			SELECT COUNT(*) AS cnt
			FROM d a
			WHERE NOT EXISTS (
				SELECT 1 FROM d b WHERE b.k = a.k AND b.k < 2
			)`
		wantDedup := evalStdEdge(qDedup)
		beforeSpills := cb1b10InnerCorrKeysSpillOps.Load()
		gotDedup := cb1b6QueryRows(t, tightDB, qDedup)
		afterSpills := cb1b10InnerCorrKeysSpillOps.Load()
		if afterSpills != beforeSpills {
			t.Fatalf("repeated-key CTE NOT EXISTS (4 distinct keys) should deduplicate in memory without inner-key spill, got %d spills", afterSpills-beforeSpills)
		}
		cb1b6AssertRowsEqual(t, "streamed_cte_inner_key_dedup_no_spill", gotDedup, wantDedup)
	})

	spillDirsMu.Lock()
	dirsCopy := append([]string(nil), spillDirs...)
	spillDirsMu.Unlock()
	for _, dir := range dirsCopy {
		if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
			t.Fatalf("leaked join spill temp dir: %s", dir)
		}
	}
}
