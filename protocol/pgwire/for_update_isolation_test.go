package pgwire

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type forUpdateTableVariant struct {
	name      string
	createSQL string
	insertRow func(id int, status string, val int) string
	idPred    func(id int) string
	idStr     func(id int) string
}

func forUpdateTableVariants() []forUpdateTableVariant {
	return []forUpdateTableVariant{
		{
			name:      "json",
			createSQL: `CREATE TABLE jobs WITH (document_format = 'json')`,
			insertRow: func(id int, status string, val int) string {
				return fmt.Sprintf(`INSERT INTO jobs (_id, id, status, val) VALUES ('%d', %d, '%s', %d)`, id, id, status, val)
			},
			idPred: func(id int) string {
				return fmt.Sprintf(`_id = '%d'`, id)
			},
			idStr: func(id int) string {
				return fmt.Sprintf("%d", id)
			},
		},
		{
			name:      "row",
			createSQL: `CREATE TABLE jobs (id BIGINT PRIMARY KEY, status TEXT, val BIGINT) ENGINE=row`,
			insertRow: func(id int, status string, val int) string {
				return fmt.Sprintf(`INSERT INTO jobs (id, status, val) VALUES (%d, '%s', %d)`, id, status, val)
			},
			idPred: func(id int) string {
				return fmt.Sprintf(`id = %d`, id)
			},
			idStr: func(id int) string {
				return fmt.Sprintf("%d", id)
			},
		},
	}
}

func TestPGWire_ForUpdate_NowaitAndRelease(t *testing.T) {
	for _, v := range forUpdateTableVariants() {
		t.Run(v.name, func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
				v.insertRow(2, "pending", 20),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			// Outside a transaction, SELECT ... FOR UPDATE is a valid autocommit no-op.
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("autocommit FOR UPDATE failed: %v", res.err)
			} else if len(res.rows) != 1 || string(res.rows[0][0]) != "1" {
				t.Fatalf("autocommit FOR UPDATE rows = %v, want [[1]]", res.rows)
			}

			// S1 locks row 1 FOR UPDATE; S2 attempts FOR UPDATE NOWAIT -> 55P03.
			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}

			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE NOWAIT`, v.idPred(1))); res.err == nil || res.err.Code != SQLStateLockNotAvailable {
				t.Fatalf("s2 FOR UPDATE NOWAIT: got err=%v, want SQLSTATE %s", res.err, SQLStateLockNotAvailable)
			}
			if res := s2.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s2 ROLLBACK: %v", res.err)
			}

			// Lock on row 1 does not block locking row 2.
			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN(2): %v", res.err)
			}
			if res := s2.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE NOWAIT`, v.idPred(2))); res.err != nil {
				t.Fatalf("s2 FOR UPDATE NOWAIT row 2: %v", res.err)
			}
			if res := s2.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s2 ROLLBACK(2): %v", res.err)
			}

			// Release S1 via COMMIT -> S2 can now acquire FOR UPDATE NOWAIT on row 1.
			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN(3): %v", res.err)
			}
			if res := s2.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE NOWAIT`, v.idPred(1))); res.err != nil {
				t.Fatalf("s2 FOR UPDATE NOWAIT after COMMIT: %v", res.err)
			}
			// Release S2 via ROLLBACK -> S1 can immediately acquire again.
			if res := s2.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s2 ROLLBACK(3): %v", res.err)
			}
			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN(2): %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE OF jobs NOWAIT`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE OF jobs NOWAIT after ROLLBACK: %v", res.err)
			}
			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT(2): %v", res.err)
			}
		})
	}
}

func TestPGWire_ForUpdate_SkipLockedJobQueue(t *testing.T) {
	for _, v := range forUpdateTableVariants() {
		t.Run(v.name, func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()
			s3 := dialPG(t, "tcp", env.addr, false)
			defer s3.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 100),
				v.insertRow(2, "pending", 200),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			claimSQL := `SELECT id FROM jobs WHERE status = 'pending' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`

			// Worker 1 claims job 1.
			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			res1 := s1.simpleQuery(claimSQL)
			if res1.err != nil {
				t.Fatalf("s1 claim: %v", res1.err)
			}
			if len(res1.rows) != 1 || string(res1.rows[0][0]) != v.idStr(1) {
				t.Fatalf("s1 claimed %v, want job 1", res1.rows)
			}

			// Worker 2 skips locked job 1 and claims job 2.
			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			res2 := s2.simpleQuery(claimSQL)
			if res2.err != nil {
				t.Fatalf("s2 claim: %v", res2.err)
			}
			if len(res2.rows) != 1 || string(res2.rows[0][0]) != v.idStr(2) {
				t.Fatalf("s2 claimed %v, want job 2", res2.rows)
			}

			// Worker 3 sees all matching rows locked and receives 0 rows.
			if res := s3.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s3 BEGIN: %v", res.err)
			}
			res3 := s3.simpleQuery(claimSQL)
			if res3.err != nil {
				t.Fatalf("s3 claim: %v", res3.err)
			}
			if len(res3.rows) != 0 {
				t.Fatalf("s3 claimed %v, want 0 rows", res3.rows)
			}

			// Worker 1 rolls back -> Worker 3 can now claim job 1.
			if res := s1.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s1 ROLLBACK: %v", res.err)
			}
			res3b := s3.simpleQuery(claimSQL)
			if res3b.err != nil {
				t.Fatalf("s3 claim after s1 rollback: %v", res3b.err)
			}
			if len(res3b.rows) != 1 || string(res3b.rows[0][0]) != v.idStr(1) {
				t.Fatalf("s3 claimed %v after rollback, want job 1", res3b.rows)
			}

			_ = s2.simpleQuery(`COMMIT`)
			_ = s3.simpleQuery(`COMMIT`)
		})
	}
}

func TestPGWire_ForShare_CompatibilityAndConflict(t *testing.T) {
	for _, v := range forUpdateTableVariants() {
		t.Run(v.name, func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()
			s3 := dialPG(t, "tcp", env.addr, false)
			defer s3.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "active", 42),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			// S1 acquires FOR SHARE.
			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR SHARE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR SHARE: %v", res.err)
			}

			// S2 also acquires FOR KEY SHARE NOWAIT concurrently -> must succeed.
			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR KEY SHARE NOWAIT`, v.idPred(1))); res.err != nil {
				t.Fatalf("s2 FOR KEY SHARE NOWAIT: %v", res.err)
			}

			// S3 attempts FOR UPDATE NOWAIT and FOR NO KEY UPDATE NOWAIT -> must fail with 55P03.
			if res := s3.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s3 BEGIN: %v", res.err)
			}
			if res := s3.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE NOWAIT`, v.idPred(1))); res.err == nil || res.err.Code != SQLStateLockNotAvailable {
				t.Fatalf("s3 FOR UPDATE NOWAIT: got err=%v, want %s", res.err, SQLStateLockNotAvailable)
			}
			if res := s3.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s3 ROLLBACK: %v", res.err)
			}

			// S1 commits; S2 still holds shared lock -> S3 FOR NO KEY UPDATE NOWAIT still fails with 55P03.
			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			if res := s3.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s3 BEGIN(2): %v", res.err)
			}
			if res := s3.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR NO KEY UPDATE NOWAIT`, v.idPred(1))); res.err == nil || res.err.Code != SQLStateLockNotAvailable {
				t.Fatalf("s3 FOR NO KEY UPDATE NOWAIT while S2 holds share: got err=%v, want %s", res.err, SQLStateLockNotAvailable)
			}
			if res := s3.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s3 ROLLBACK(2): %v", res.err)
			}

			// S2 rolls back -> S3 can now acquire FOR UPDATE NOWAIT.
			if res := s2.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s2 ROLLBACK: %v", res.err)
			}
			if res := s3.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s3 BEGIN(3): %v", res.err)
			}
			if res := s3.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE NOWAIT`, v.idPred(1))); res.err != nil {
				t.Fatalf("s3 FOR UPDATE NOWAIT after all share holders released: %v", res.err)
			}
			if res := s3.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s3 COMMIT: %v", res.err)
			}
		})
	}
}

func TestPGWire_ForUpdate_ReadOnlyTransactionRejected(t *testing.T) {
	for _, v := range forUpdateTableVariants() {
		t.Run(v.name, func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
			} {
				if res := c.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			for _, clause := range []string{"FOR UPDATE", "FOR NO KEY UPDATE", "FOR SHARE", "FOR KEY SHARE"} {
				if res := c.simpleQuery(`BEGIN READ ONLY`); res.err != nil {
					t.Fatalf("BEGIN READ ONLY: %v", res.err)
				}
				res := c.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s %s`, v.idPred(1), clause))
				if res.err == nil || res.err.Code != SQLStateReadOnlySQLTransaction {
					t.Fatalf("BEGIN READ ONLY + %s: got err=%v, want SQLSTATE %s", clause, res.err, SQLStateReadOnlySQLTransaction)
				}
				if res := c.simpleQuery(`ROLLBACK`); res.err != nil {
					t.Fatalf("ROLLBACK after %s: %v", clause, res.err)
				}
			}
		})
	}
}

func TestPGWire_ForUpdate_BlockingWaitAndConflict(t *testing.T) {
	for _, v := range forUpdateTableVariants() {
		t.Run(v.name+"/unblocks_on_rollback", func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}

			done := make(chan queryResult, 1)
			go func() {
				done <- s2.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1)))
			}()

			// S2 must remain blocked while S1 holds the lock.
			select {
			case res := <-done:
				t.Fatalf("s2 returned prematurely while s1 held lock: err=%v rows=%v", res.err, res.rows)
			case <-time.After(60 * time.Millisecond):
			}

			// S1 rolls back -> S2 unblocks and acquires the lock cleanly.
			if res := s1.simpleQuery(`ROLLBACK`); res.err != nil {
				t.Fatalf("s1 ROLLBACK: %v", res.err)
			}
			select {
			case res := <-done:
				if res.err != nil {
					t.Fatalf("s2 FOR UPDATE after s1 rollback: %v", res.err)
				}
				if len(res.rows) != 1 || string(res.rows[0][0]) != v.idStr(1) {
					t.Fatalf("s2 rows = %v, want job 1", res.rows)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for s2 to unblock after s1 rollback")
			}
			if res := s2.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s2 COMMIT: %v", res.err)
			}
		})

		t.Run(v.name+"/conflict_on_commit_update", func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN ISOLATION LEVEL READ COMMITTED`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`UPDATE jobs SET val = 99 WHERE %s`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 UPDATE: %v", res.err)
			}

			done := make(chan queryResult, 1)
			go func() {
				done <- s2.simpleQuery(fmt.Sprintf(`SELECT id, val FROM jobs WHERE %s FOR UPDATE`, v.idPred(1)))
			}()

			select {
			case res := <-done:
				t.Fatalf("s2 returned prematurely while s1 held lock: err=%v rows=%v", res.err, res.rows)
			case <-time.After(60 * time.Millisecond):
			}

			// S1 commits the update -> under READ COMMITTED, S2 refreshes its
			// row snapshot, observes val = 99, updates val = 100, and commits cleanly.
			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			select {
			case res := <-done:
				if res.err != nil {
					t.Fatalf("s2 FOR UPDATE after concurrent update commit: unexpected err=%v", res.err)
				}
				if len(res.rows) != 1 || string(res.rows[0][0]) != "1" || string(res.rows[0][1]) != "99" {
					t.Fatalf("s2 FOR UPDATE rows = %v, want [[1 99]]", res.rows)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for s2 to unblock after s1 commit")
			}
			if res := s2.simpleQuery(fmt.Sprintf(`UPDATE jobs SET val = 100 WHERE %s`, v.idPred(1))); res.err != nil {
				t.Fatalf("s2 UPDATE val=100: %v", res.err)
			}
			if res := s2.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s2 COMMIT: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT val FROM jobs WHERE %s`, v.idPred(1))); res.err != nil {
				t.Fatalf("verify SELECT val: %v", res.err)
			} else if len(res.rows) != 1 || string(res.rows[0][0]) != "100" {
				t.Fatalf("final val = %v, want [[100]]", res.rows)
			}
		})

		t.Run(v.name+"/conflict_on_commit_predicate_drop", func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()
			s3 := dialPG(t, "tcp", env.addr, false)
			defer s3.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN ISOLATION LEVEL READ COMMITTED`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`UPDATE jobs SET status = 'done' WHERE %s`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 UPDATE status='done': %v", res.err)
			}

			done := make(chan queryResult, 1)
			go func() {
				done <- s2.simpleQuery(fmt.Sprintf(`SELECT id, val FROM jobs WHERE %s AND status = 'pending' FOR UPDATE`, v.idPred(1)))
			}()

			select {
			case res := <-done:
				t.Fatalf("s2 returned prematurely while s1 held lock: err=%v rows=%v", res.err, res.rows)
			case <-time.After(60 * time.Millisecond):
			}

			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			select {
			case res := <-done:
				if res.err != nil {
					t.Fatalf("s2 FOR UPDATE after predicate drop: unexpected err=%v", res.err)
				}
				if len(res.rows) != 0 {
					t.Fatalf("s2 FOR UPDATE rows = %v, want 0 rows", res.rows)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for s2 to unblock after s1 commit")
			}

			// Verify s2 did not leak the row lock even while its transaction remains open.
			if res := s3.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s3 BEGIN: %v", res.err)
			}
			if res := s3.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE NOWAIT`, v.idPred(1))); res.err != nil {
				t.Fatalf("s3 FOR UPDATE NOWAIT after predicate drop failed (leaked lock?): %v", res.err)
			}
			_ = s3.simpleQuery(`ROLLBACK`)
			if res := s2.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s2 COMMIT: %v", res.err)
			}
		})

		t.Run(v.name+"/conflict_on_commit_update_repeatable_read", func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN ISOLATION LEVEL REPEATABLE READ`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`UPDATE jobs SET val = 99 WHERE %s`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 UPDATE: %v", res.err)
			}

			done := make(chan queryResult, 1)
			go func() {
				done <- s2.simpleQuery(fmt.Sprintf(`SELECT id, val FROM jobs WHERE %s FOR UPDATE`, v.idPred(1)))
			}()

			select {
			case res := <-done:
				t.Fatalf("s2 returned prematurely while s1 held lock: err=%v rows=%v", res.err, res.rows)
			case <-time.After(60 * time.Millisecond):
			}

			// S1 commits the update -> under REPEATABLE READ, S2 wakes up and raises 40001.
			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			select {
			case res := <-done:
				if res.err == nil {
					t.Fatalf("s2 FOR UPDATE (REPEATABLE READ) after concurrent update commit: expected 40001 conflict, got nil")
				}
				msg := strings.ToLower(res.err.Message)
				if res.err.Code != SQLStateSerializationFailure && !strings.Contains(msg, "conflict") {
					t.Fatalf("s2 FOR UPDATE (REPEATABLE READ): got err=%v, want SQLSTATE %s", res.err, SQLStateSerializationFailure)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for s2 to unblock after s1 commit")
			}
			_ = s2.simpleQuery(`ROLLBACK`)
		})

		t.Run(v.name+"/multi_row_scan_refreshes_sibling_rows", func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
				v.insertRow(2, "pending", 20),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN ISOLATION LEVEL READ COMMITTED`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			// S1 holds lock on row 1 and updates BOTH row 1 and row 2 in one commit.
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`UPDATE jobs SET val = 111 WHERE %s`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 UPDATE row 1: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`UPDATE jobs SET val = 222 WHERE %s`, v.idPred(2))); res.err != nil {
				t.Fatalf("s1 UPDATE row 2: %v", res.err)
			}

			done := make(chan queryResult, 1)
			go func() {
				done <- s2.simpleQuery(`SELECT id, val FROM jobs WHERE status = 'pending' ORDER BY id FOR UPDATE`)
			}()

			select {
			case res := <-done:
				t.Fatalf("s2 returned prematurely while s1 held lock: err=%v rows=%v", res.err, res.rows)
			case <-time.After(60 * time.Millisecond):
			}

			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			select {
			case res := <-done:
				if res.err != nil {
					t.Fatalf("s2 multi-row FOR UPDATE: unexpected err=%v", res.err)
				}
				if len(res.rows) != 2 ||
					string(res.rows[0][0]) != "1" || string(res.rows[0][1]) != "111" ||
					string(res.rows[1][0]) != "2" || string(res.rows[1][1]) != "222" {
					t.Fatalf("s2 multi-row FOR UPDATE rows = %v, want [[1 111] [2 222]]", res.rows)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for s2 to unblock after s1 commit")
			}
			if res := s2.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s2 COMMIT: %v", res.err)
			}
		})

		t.Run(v.name+"/limit_scan_refills_after_predicate_drop", func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
				v.insertRow(2, "pending", 20),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN ISOLATION LEVEL READ COMMITTED`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`UPDATE jobs SET status = 'done' WHERE %s`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 UPDATE status='done': %v", res.err)
			}

			// No ORDER BY, no SKIP LOCKED, LIMIT 1 -> stopAfter must not cut off row 2.
			done := make(chan queryResult, 1)
			go func() {
				done <- s2.simpleQuery(`SELECT id, val FROM jobs WHERE status = 'pending' LIMIT 1 FOR UPDATE`)
			}()

			select {
			case res := <-done:
				t.Fatalf("s2 returned prematurely while s1 held lock: err=%v rows=%v", res.err, res.rows)
			case <-time.After(60 * time.Millisecond):
			}

			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			select {
			case res := <-done:
				if res.err != nil {
					t.Fatalf("s2 LIMIT 1 FOR UPDATE: unexpected err=%v", res.err)
				}
				if len(res.rows) != 1 || string(res.rows[0][0]) != "2" || string(res.rows[0][1]) != "20" {
					t.Fatalf("s2 LIMIT 1 FOR UPDATE rows = %v, want [[2 20]]", res.rows)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for s2 to unblock after s1 commit")
			}
			if res := s2.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s2 COMMIT: %v", res.err)
			}
		})

		t.Run(v.name+"/delete_first_refreshes_sibling_rows", func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
				v.insertRow(2, "pending", 20),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN ISOLATION LEVEL READ COMMITTED`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			// S1 deletes row 1 and updates sibling row 2 in one commit.
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`DELETE FROM jobs WHERE %s`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 DELETE row 1: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`UPDATE jobs SET val = 222 WHERE %s`, v.idPred(2))); res.err != nil {
				t.Fatalf("s1 UPDATE row 2: %v", res.err)
			}

			done := make(chan queryResult, 1)
			go func() {
				done <- s2.simpleQuery(`SELECT id, val FROM jobs WHERE status = 'pending' ORDER BY id FOR UPDATE`)
			}()

			select {
			case res := <-done:
				t.Fatalf("s2 returned prematurely while s1 held lock: err=%v rows=%v", res.err, res.rows)
			case <-time.After(60 * time.Millisecond):
			}

			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			select {
			case res := <-done:
				if res.err != nil {
					t.Fatalf("s2 FOR UPDATE after delete+update: unexpected err=%v", res.err)
				}
				if len(res.rows) != 1 || string(res.rows[0][0]) != "2" || string(res.rows[0][1]) != "222" {
					t.Fatalf("s2 FOR UPDATE rows = %v, want [[2 222]]", res.rows)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for s2 to unblock after s1 commit")
			}
			if res := s2.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s2 COMMIT: %v", res.err)
			}
		})

		t.Run(v.name+"/predicate_drop_does_not_spuriously_conflict_on_commit", func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()
			s3 := dialPG(t, "tcp", env.addr, false)
			defer s3.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
				v.insertRow(2, "pending", 20),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN ISOLATION LEVEL READ COMMITTED`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`UPDATE jobs SET status = 'done' WHERE %s`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 UPDATE status='done': %v", res.err)
			}

			done := make(chan queryResult, 1)
			go func() {
				done <- s2.simpleQuery(`SELECT id, val FROM jobs WHERE status = 'pending' ORDER BY id FOR UPDATE`)
			}()

			select {
			case res := <-done:
				t.Fatalf("s2 returned prematurely while s1 held lock: err=%v rows=%v", res.err, res.rows)
			case <-time.After(60 * time.Millisecond):
			}

			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			select {
			case res := <-done:
				if res.err != nil {
					t.Fatalf("s2 FOR UPDATE: unexpected err=%v", res.err)
				}
				if len(res.rows) != 1 || string(res.rows[0][0]) != "2" || string(res.rows[0][1]) != "20" {
					t.Fatalf("s2 FOR UPDATE rows = %v, want [[2 20]]", res.rows)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for s2 to unblock after s1 commit")
			}

			// S3 modifies the rejected row 1 while S2 holds a lock on row 2.
			if res := s3.simpleQuery(fmt.Sprintf(`UPDATE jobs SET val = 999 WHERE %s`, v.idPred(1))); res.err != nil {
				t.Fatalf("s3 UPDATE rejected row 1: %v", res.err)
			}

			// S2 updates row 2 and commits: must NOT fail with 40001 for rejected row 1.
			if res := s2.simpleQuery(fmt.Sprintf(`UPDATE jobs SET val = 200 WHERE %s`, v.idPred(2))); res.err != nil {
				t.Fatalf("s2 UPDATE row 2: %v", res.err)
			}
			if res := s2.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s2 COMMIT after third-party update to rejected row 1: %v", res.err)
			}
		})

		t.Run(v.name+"/order_by_limit_releases_discarded_locks_after_refresh", func(t *testing.T) {
			env := startNativeTestServer(t, Config{})
			s1 := dialPG(t, "tcp", env.addr, false)
			defer s1.close()
			s2 := dialPG(t, "tcp", env.addr, false)
			defer s2.close()
			s3 := dialPG(t, "tcp", env.addr, false)
			defer s3.close()

			for _, q := range []string{
				v.createSQL,
				v.insertRow(1, "pending", 10),
				v.insertRow(2, "pending", 20),
			} {
				if res := s1.simpleQuery(q); res.err != nil {
					t.Fatalf("setup %q: %v", q, res.err)
				}
			}

			if res := s1.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s1 BEGIN: %v", res.err)
			}
			if res := s2.simpleQuery(`BEGIN ISOLATION LEVEL READ COMMITTED`); res.err != nil {
				t.Fatalf("s2 BEGIN: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 FOR UPDATE: %v", res.err)
			}
			if res := s1.simpleQuery(fmt.Sprintf(`UPDATE jobs SET val = 99 WHERE %s`, v.idPred(1))); res.err != nil {
				t.Fatalf("s1 UPDATE row 1: %v", res.err)
			}

			done := make(chan queryResult, 1)
			go func() {
				done <- s2.simpleQuery(`SELECT id, val FROM jobs WHERE status = 'pending' ORDER BY id LIMIT 1 FOR UPDATE`)
			}()

			select {
			case res := <-done:
				t.Fatalf("s2 returned prematurely while s1 held lock: err=%v rows=%v", res.err, res.rows)
			case <-time.After(60 * time.Millisecond):
			}

			if res := s1.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s1 COMMIT: %v", res.err)
			}
			select {
			case res := <-done:
				if res.err != nil {
					t.Fatalf("s2 ORDER BY LIMIT 1 FOR UPDATE: unexpected err=%v", res.err)
				}
				if len(res.rows) != 1 || string(res.rows[0][0]) != "1" || string(res.rows[0][1]) != "99" {
					t.Fatalf("s2 ORDER BY LIMIT 1 FOR UPDATE rows = %v, want [[1 99]]", res.rows)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for s2 to unblock after s1 commit")
			}

			// Verify S2 did not retain a lock on row 2 (discarded by LIMIT 1).
			if res := s3.simpleQuery(`BEGIN`); res.err != nil {
				t.Fatalf("s3 BEGIN: %v", res.err)
			}
			if res := s3.simpleQuery(fmt.Sprintf(`SELECT id FROM jobs WHERE %s FOR UPDATE NOWAIT`, v.idPred(2))); res.err != nil {
				t.Fatalf("s3 FOR UPDATE NOWAIT row 2 failed (lock retained past LIMIT?): %v", res.err)
			}
			_ = s3.simpleQuery(`ROLLBACK`)
			if res := s2.simpleQuery(`COMMIT`); res.err != nil {
				t.Fatalf("s2 COMMIT: %v", res.err)
			}
		})
	}
}

func TestPGWire_ForUpdate_ContendedDoubleEntryTransfers_ReadCommitted(t *testing.T) {
	env := startNativeTestServer(t, Config{})
	setup := dialPG(t, "tcp", env.addr, false)
	defer setup.close()

	const (
		numAccounts = 4
		initBalance = 1000
		numSessions = 4
		itersPerSes = 30
	)
	if res := setup.simpleQuery(`CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT) ENGINE=row`); res.err != nil {
		t.Fatalf("CREATE TABLE accounts: %v", res.err)
	}
	for i := 1; i <= numAccounts; i++ {
		if res := setup.simpleQuery(fmt.Sprintf(`INSERT INTO accounts (id, balance) VALUES (%d, %d)`, i, initBalance)); res.err != nil {
			t.Fatalf("INSERT account %d: %v", i, res.err)
		}
	}

	var (
		wg        sync.WaitGroup
		conflicts atomic.Int64
		otherErrs atomic.Int64
		firstErr  atomic.Value
	)
	recordErr := func(err *PGError) {
		if err.Code == SQLStateSerializationFailure || strings.Contains(strings.ToLower(err.Message), "conflict") {
			conflicts.Add(1)
		} else {
			otherErrs.Add(1)
		}
		firstErr.CompareAndSwap("", err.Error())
	}

	for w := 0; w < numSessions; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()

			for i := 0; i < itersPerSes; i++ {
				src := ((workerID + i) % numAccounts) + 1
				dst := ((workerID + i + 1) % numAccounts) + 1
				first, second := src, dst
				if second < first {
					first, second = second, first
				}
				if res := c.simpleQuery(`BEGIN ISOLATION LEVEL READ COMMITTED`); res.err != nil {
					recordErr(res.err)
					return
				}
				if res := c.simpleQuery(fmt.Sprintf(`SELECT balance FROM accounts WHERE id = %d FOR UPDATE`, first)); res.err != nil {
					recordErr(res.err)
					_ = c.simpleQuery(`ROLLBACK`)
					continue
				}
				if res := c.simpleQuery(fmt.Sprintf(`SELECT balance FROM accounts WHERE id = %d FOR UPDATE`, second)); res.err != nil {
					recordErr(res.err)
					_ = c.simpleQuery(`ROLLBACK`)
					continue
				}
				if res := c.simpleQuery(fmt.Sprintf(`UPDATE accounts SET balance = balance - 1 WHERE id = %d`, src)); res.err != nil {
					recordErr(res.err)
					_ = c.simpleQuery(`ROLLBACK`)
					continue
				}
				if res := c.simpleQuery(fmt.Sprintf(`UPDATE accounts SET balance = balance + 1 WHERE id = %d`, dst)); res.err != nil {
					recordErr(res.err)
					_ = c.simpleQuery(`ROLLBACK`)
					continue
				}
				if res := c.simpleQuery(`COMMIT`); res.err != nil {
					recordErr(res.err)
					_ = c.simpleQuery(`ROLLBACK`)
					continue
				}
			}
		}(w)
	}
	wg.Wait()

	if c := conflicts.Load(); c != 0 {
		t.Fatalf("expected 0 40001 conflicts under READ COMMITTED ordered FOR UPDATE, got %d (first=%v)", c, firstErr.Load())
	}
	if o := otherErrs.Load(); o != 0 {
		t.Fatalf("expected 0 unexpected errors, got %d (first=%v)", o, firstErr.Load())
	}

	res := setup.simpleQuery(`SELECT SUM(balance) FROM accounts`)
	if res.err != nil {
		t.Fatalf("SELECT SUM(balance): %v", res.err)
	}
	if len(res.rows) != 1 || len(res.rows[0]) != 1 {
		t.Fatalf("SUM(balance) rows = %v, want single row", res.rows)
	}
	gotSum, err := strconv.ParseInt(string(res.rows[0][0]), 10, 64)
	if err != nil {
		t.Fatalf("parse SUM(balance) %q: %v", string(res.rows[0][0]), err)
	}
	wantSum := int64(numAccounts * initBalance)
	if gotSum != wantSum {
		t.Fatalf("SUM(balance) = %d, want %d", gotSum, wantSum)
	}
}
