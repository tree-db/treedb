package sql

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestAutocommitUpdateFromLostUpdates(t *testing.T) {
	cases := []struct {
		name      string
		ddl       string
		nRows     int
		workers   int
		iters     int
		withGuard bool
		fromTable bool
	}{
		{
			name:      "row_4x2_plain",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)",
			nRows:     4,
			workers:   2,
			iters:     20,
			withGuard: false,
		},
		{
			name:      "row_4x2_guard",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)",
			nRows:     4,
			workers:   2,
			iters:     20,
			withGuard: true,
		},
		{
			name:      "json_4x2_plain",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')",
			nRows:     4,
			workers:   2,
			iters:     20,
			withGuard: false,
		},
		{
			name:      "json_4x2_guard",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')",
			nRows:     4,
			workers:   2,
			iters:     20,
			withGuard: true,
		},
		{
			name:      "row_1200x4_plain",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)",
			nRows:     1200,
			workers:   4,
			iters:     3,
			withGuard: false,
		},
		{
			name:      "json_1200x4_plain",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')",
			nRows:     1200,
			workers:   4,
			iters:     3,
			withGuard: false,
		},
		{
			name:      "row_1x2_plain",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)",
			nRows:     1,
			workers:   2,
			iters:     20,
			withGuard: false,
		},
		{
			name:      "row_4x2_from_table",
			ddl:       "CREATE TABLE r (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)",
			nRows:     4,
			workers:   2,
			iters:     20,
			fromTable: true,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, db := w10_4_openNativeCOWDB(t)
			ctx := context.Background()
			db.SetMaxOpenConns(tc.workers + 2)
			db.SetMaxIdleConns(tc.workers + 2)

			if _, err := db.ExecContext(ctx, tc.ddl); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			var seed strings.Builder
			seed.WriteString("INSERT INTO r (id, b) VALUES ")
			for i := 1; i <= tc.nRows; i++ {
				if i > 1 {
					seed.WriteByte(',')
				}
				fmt.Fprintf(&seed, "(%d,0)", i)
			}
			if _, err := db.ExecContext(ctx, seed.String()); err != nil {
				t.Fatalf("seed r: %v", err)
			}

			var updSQL string
			if tc.fromTable {
				if _, err := db.ExecContext(ctx, "CREATE TABLE vsrc (vid BIGINT PRIMARY KEY, d BIGINT NOT NULL)"); err != nil {
					t.Fatalf("CREATE vsrc: %v", err)
				}
				var vseed strings.Builder
				vseed.WriteString("INSERT INTO vsrc (vid, d) VALUES ")
				for i := 1; i <= tc.nRows; i++ {
					if i > 1 {
						vseed.WriteByte(',')
					}
					fmt.Fprintf(&vseed, "(%d,1)", i)
				}
				if _, err := db.ExecContext(ctx, vseed.String()); err != nil {
					t.Fatalf("seed vsrc: %v", err)
				}
				updSQL = "UPDATE r SET b = b + vsrc.d FROM vsrc WHERE r.id = vsrc.vid"
			} else {
				var u strings.Builder
				u.WriteString("UPDATE r SET b = b + v.d FROM (VALUES ")
				for i := 1; i <= tc.nRows; i++ {
					if i > 1 {
						u.WriteByte(',')
					}
					fmt.Fprintf(&u, "(%d,1)", i)
				}
				u.WriteString(") AS v(vid, d) WHERE r.id = v.vid")
				if tc.withGuard {
					u.WriteString(" AND r.b >= 0")
				}
				updSQL = u.String()
			}

			for it := 0; it < tc.iters; it++ {
				start := make(chan struct{})
				errCh := make(chan error, tc.workers)
				var wg sync.WaitGroup
				for w := 0; w < tc.workers; w++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						res, err := db.ExecContext(ctx, updSQL)
						if err != nil {
							errCh <- err
							return
						}
						aff, err := res.RowsAffected()
						if err != nil {
							errCh <- err
							return
						}
						if aff != int64(tc.nRows) {
							errCh <- fmt.Errorf("RowsAffected=%d, want %d", aff, tc.nRows)
						}
					}()
				}
				close(start)
				wg.Wait()
				close(errCh)
				for err := range errCh {
					t.Fatalf("iter %d: autocommit UPDATE ... FROM error: %v", it, err)
				}
			}

			var gotSum int64
			if err := db.QueryRowContext(ctx, "SELECT SUM(b) FROM r").Scan(&gotSum); err != nil {
				t.Fatalf("SELECT SUM(b): %v", err)
			}
			wantSum := int64(tc.nRows * tc.workers * tc.iters)
			if gotSum != wantSum {
				t.Fatalf("LOST UPDATES: SUM(b) = %d, want %d (lost %d updates)", gotSum, wantSum, wantSum-gotSum)
			}
		})
	}
}
