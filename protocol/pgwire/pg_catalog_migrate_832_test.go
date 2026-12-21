package pgwire

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestPGWire_CatalogMigrate832(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	mustExecOK(t, c, `CREATE TABLE mig_items (id BIGINT NOT NULL PRIMARY KEY, name TEXT) ENGINE = row`, 'I')

	// Virtual tables (qualified and unqualified)
	mustScalarEq(t, c, `SELECT datname FROM pg_catalog.pg_database WHERE dattablespace = 1663`, "treedb")
	mustScalarEq(t, c, `SELECT datname FROM pg_database WHERE datallowconn = true`, "treedb")
	mustScalarEq(t, c, `SELECT oid FROM pg_catalog.pg_tablespace WHERE spcname = 'pg_default'`, "1663")
	mustScalarEq(t, c, `SELECT oid FROM pg_tablespace WHERE spcname = 'pg_global'`, "1664")
	mustScalarEq(t, c, `SELECT COUNT(*) FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_class t ON t.oid = c.conrelid WHERE t.relname = 'mig_items' AND c.contype = 'p'`, "1")
	mustScalarEq(t, c, `SELECT COUNT(*) FROM pg_catalog.pg_inherits`, "0")

	// to_regclass / to_regnamespace (qualified and unqualified)
	oidRes := c.simpleQuery(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'mig_items'`)
	if oidRes.err != nil || len(oidRes.rows) != 1 || len(oidRes.rows[0]) != 1 {
		t.Fatalf("pg_class mig_items: %+v", oidRes)
	}
	wantRelOID := string(oidRes.rows[0][0])
	mustScalarEq(t, c, `SELECT pg_catalog.to_regclass('mig_items')`, wantRelOID)
	mustScalarEq(t, c, `SELECT to_regclass('public.mig_items')`, wantRelOID)
	mustScalarEq(t, c, `SELECT pg_catalog.to_regnamespace('public')`, "2200")
	mustScalarEq(t, c, `SELECT to_regnamespace('pg_catalog')`, "11")

	// default_tablespace & set_config session persistence
	// Verify wire DataRow sends length 0 (empty string), not -1 (NULL).
	// (Note: shared parseDataRow test helper returns nil for 0-length slices.)
	for _, q := range []string{
		`SELECT pg_catalog.current_setting('default_tablespace')`,
		`SELECT current_setting('default_tablespace')`,
	} {
		body := append([]byte(q), 0)
		if err := c.writeMsg(msgQuery, body); err != nil {
			t.Fatalf("%s write: %v", q, err)
		}
		if err := c.w.Flush(); err != nil {
			t.Fatalf("%s flush: %v", q, err)
		}
		var gotLen int32 = -2
		for {
			typ, payload, err := c.readMsg()
			if err != nil {
				t.Fatalf("%s readMsg: %v", q, err)
			}
			switch typ {
			case respDataRow:
				gotLen = int32(binary.BigEndian.Uint32(payload[2:6]))
			case respError:
				t.Fatalf("%s error: %v", q, parseErrorPayload(payload))
			case respReadyForQuery:
				goto tsDone
			}
		}
	tsDone:
		if gotLen != 0 {
			t.Fatalf("%s wire length = %d, want 0 (empty string, not NULL)", q, gotLen)
		}
	}
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('search_path', 'public, pg_catalog', false)`, "public, pg_catalog")
	mustScalarEq(t, c, `SELECT pg_catalog.current_setting('search_path')`, "public, pg_catalog")
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('default_tablespace', 'pg_default', false)`, "pg_default")
	mustScalarEq(t, c, `SELECT pg_catalog.current_setting('default_tablespace')`, "pg_default")

	// Local set_config reverts on ROLLBACK
	mustExecOK(t, c, `BEGIN`, 'T')
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('search_path', 'pg_catalog', true)`, "pg_catalog")
	mustScalarEq(t, c, `SELECT pg_catalog.current_setting('search_path')`, "pg_catalog")
	mustExecOK(t, c, `ROLLBACK`, 'I')
	mustScalarEq(t, c, `SELECT pg_catalog.current_setting('search_path')`, "public, pg_catalog")

	// Non-local set_config reverts on ROLLBACK and survives COMMIT (even after an earlier local write).
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('application_name', 'base-app', false)`, "base-app")
	mustExecOK(t, c, `BEGIN`, 'T')
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('application_name', 'rb-app', false)`, "rb-app")
	mustExecOK(t, c, `ROLLBACK`, 'I')
	mustScalarEq(t, c, `SELECT pg_catalog.current_setting('application_name')`, "base-app")

	mustExecOK(t, c, `BEGIN`, 'T')
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('application_name', 'temp-app', true)`, "temp-app")
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('application_name', 'keep-app', false)`, "keep-app")
	mustExecOK(t, c, `COMMIT`, 'I')
	mustScalarEq(t, c, `SELECT pg_catalog.current_setting('application_name')`, "keep-app")

	// Ordinary SET inside a tx participates in the same undo log as set_config.
	mustExecOK(t, c, `BEGIN`, 'T')
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('application_name', 'temp-set', true)`, "temp-set")
	mustExecOK(t, c, `SET application_name = 'persist-set'`, 'T')
	mustExecOK(t, c, `COMMIT`, 'I')
	mustScalarEq(t, c, `SELECT pg_catalog.current_setting('application_name')`, "persist-set")

	// jsonb_build_object (qualified, unqualified, nested, and ::jsonb vs plain text)
	mustScalarEq(t, c, `SELECT pg_catalog.jsonb_build_object('k', 'v', 'n', 1)`, `{"k":"v","n":1}`)
	mustScalarEq(t, c, `SELECT jsonb_build_object('ok', true)`, `{"ok":true}`)
	mustScalarEq(t, c, `SELECT pg_catalog.jsonb_build_object('outer', pg_catalog.jsonb_build_object('inner', 1))`, `{"outer":{"inner":1}}`)
	mustScalarEq(t, c, `SELECT pg_catalog.jsonb_build_object('doc', '{"a": 1}'::jsonb, 'raw', '{"a": 1}')`, `{"doc":{"a":1},"raw":"{\"a\": 1}"}`)

	// set_config('search_path', ...) updates sqlConn search_path and respects ROLLBACK/COMMIT for is_local=true
	mustExecOK(t, c, `CREATE SCHEMA app832`, 'I')
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('search_path', 'app832, public', false)`, "app832, public")
	mustScalarEq(t, c, `SHOW search_path`, "app832, public")
	mustExecOK(t, c, `CREATE TABLE scoped_tbl (id BIGINT NOT NULL PRIMARY KEY) ENGINE = row`, 'I')
	mustScalarEq(t, c, `SELECT COUNT(*) FROM app832.scoped_tbl`, "0")
	mustScalarEq(t, c, `SELECT COUNT(*) FROM scoped_tbl`, "0")

	mustExecOK(t, c, `BEGIN`, 'T')
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('search_path', 'public', true)`, "public")
	mustScalarEq(t, c, `SHOW search_path`, "public")
	mustExecOK(t, c, `ROLLBACK`, 'I')
	mustScalarEq(t, c, `SHOW search_path`, "app832, public")

	mustExecOK(t, c, `BEGIN`, 'T')
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('search_path', 'public', true)`, "public")
	mustScalarEq(t, c, `SHOW search_path`, "public")
	mustExecOK(t, c, `COMMIT`, 'I')
	mustScalarEq(t, c, `SHOW search_path`, "app832, public")

	// hasCustomSearchPath is restored after local search_path expires so unqualified
	// SELECT does not take the public fast path.
	mustExecOK(t, c, `SET search_path TO public`, 'I')
	mustExecOK(t, c, `CREATE TABLE scoped_tbl (id BIGINT NOT NULL PRIMARY KEY) ENGINE = row`, 'I')
	mustExecOK(t, c, `INSERT INTO scoped_tbl (id) VALUES (99)`, 'I')
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('search_path', 'app832, public', false)`, "app832, public")
	mustExecOK(t, c, `INSERT INTO app832.scoped_tbl (id) VALUES (10)`, 'I')
	mustExecOK(t, c, `BEGIN`, 'T')
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('search_path', 'public', true)`, "public")
	mustExecOK(t, c, `COMMIT`, 'I')
	mustScalarEq(t, c, `SELECT id FROM scoped_tbl`, "10")

	// Ordinary SET search_path survives BEGIN/COMMIT without losing hasCustomSearchPath.
	mustExecOK(t, c, `SET search_path TO app832, public`, 'I')
	mustExecOK(t, c, `BEGIN`, 'T')
	mustExecOK(t, c, `COMMIT`, 'I')
	mustScalarEq(t, c, `SELECT id FROM scoped_tbl`, "10")

	// Extended-protocol SET search_path also updates c.session so BEGIN/COMMIT preserves hasCustomSearchPath.
	mustExecOK(t, c, `SET search_path TO public`, 'I')
	c.writeParse("s_ext_sp", `SET search_path TO app832, public`, nil)
	c.writeBind("p_ext_sp", "s_ext_sp", nil, nil, nil)
	c.writeExecute("p_ext_sp", 0)
	c.writeSync()
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush ext SET search_path: %v", err)
	}
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg ext SET search_path: %v", err)
		}
		if typ == respError {
			t.Fatalf("ext SET search_path error: %v", parseErrorPayload(payload))
		}
		if typ == respReadyForQuery {
			break
		}
	}
	mustExecOK(t, c, `BEGIN`, 'T')
	mustExecOK(t, c, `COMMIT`, 'I')
	mustScalarEq(t, c, `SELECT id FROM scoped_tbl`, "10")

	// Failed multi-statement simple query batch reverts set_config even without a storage tx.
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('application_name', 'pre-batch', false)`, "pre-batch")
	batchRes := c.simpleQuery(`SELECT pg_catalog.set_config('application_name', 'leaked-batch', false); SELECT * FROM missing_batch_tbl`)
	if batchRes.err == nil {
		t.Fatalf("expected error from failing multi-statement batch")
	}
	mustScalarEq(t, c, `SELECT pg_catalog.current_setting('application_name')`, "pre-batch")

	// Failed SELECT-only extended-protocol cycle reverts set_config before Sync.
	c.writeParse("s_ext_set", `SELECT pg_catalog.set_config('application_name', 'ext-leaked', false)`, nil)
	c.writeBind("p_ext_set", "s_ext_set", nil, nil, nil)
	c.writeExecute("p_ext_set", 0)
	c.writeParse("s_ext_fail", `SELECT * FROM missing_ext_tbl`, nil)
	c.writeBind("p_ext_fail", "s_ext_fail", nil, nil, nil)
	c.writeExecute("p_ext_fail", 0)
	c.writeSync()
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush ext failing cycle: %v", err)
	}
	sawSetData := false
	sawSetComplete := false
	sawExtErr := false
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg ext failing cycle: %v", err)
		}
		if typ == respDataRow && !sawExtErr {
			row := parseDataRow(payload)
			if len(row) != 1 || string(row[0]) != "ext-leaked" {
				t.Fatalf("unexpected s_ext_set DataRow: %q", row)
			}
			sawSetData = true
		}
		if typ == respCommandComplete && !sawExtErr {
			sawSetComplete = true
		}
		if typ == respError {
			if !sawSetData || !sawSetComplete {
				t.Fatalf("expected s_ext_set DataRow and CommandComplete before ErrorResponse (data=%v complete=%v)", sawSetData, sawSetComplete)
			}
			sawExtErr = true
		}
		if typ == respReadyForQuery {
			break
		}
	}
	if !sawSetData || !sawSetComplete || !sawExtErr {
		t.Fatalf("expected s_ext_set DataRow, completion, and subsequent error (data=%v complete=%v err=%v)", sawSetData, sawSetComplete, sawExtErr)
	}
	mustScalarEq(t, c, `SELECT pg_catalog.current_setting('application_name')`, "pre-batch")

	// set_config('timezone', NULL, false) keeps default 'UTC' available to SHOW.
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('timezone', 'America/New_York', false)`, "America/New_York")
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('timezone', NULL, false)`, "UTC")
	mustScalarEq(t, c, `SHOW timezone`, "UTC")

	// set_config('application_name', NULL, false) keeps empty-string default available to SHOW.
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('application_name', 'temp-name', false)`, "temp-name")
	mustExecOK(t, c, `SELECT pg_catalog.set_config('application_name', NULL, false)`, 'I')
	if err := c.writeMsg(msgQuery, append([]byte(`SHOW application_name`), 0)); err != nil {
		t.Fatalf("SHOW application_name write: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("SHOW application_name flush: %v", err)
	}
	var appNameLen int32 = -2
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("SHOW application_name readMsg: %v", err)
		}
		if typ == respDataRow {
			appNameLen = int32(binary.BigEndian.Uint32(payload[2:6]))
		}
		if typ == respError {
			t.Fatalf("SHOW application_name error: %v", parseErrorPayload(payload))
		}
		if typ == respReadyForQuery {
			break
		}
	}
	if appNameLen != 0 {
		t.Fatalf("SHOW application_name wire length = %d, want 0 (empty string)", appNameLen)
	}

	// Validation runs before the pgwire setter, and lookupSessionParam canonicalizes aliases.
	if badMemRes := c.simpleQuery(`SELECT pg_catalog.set_config('max_memory_bytes', 'garbage', false)`); badMemRes.err == nil {
		t.Fatalf("expected validation error for invalid max_memory_bytes via pgwire")
	}
	mustExecOK(t, c, `SET treedb.max_memory_bytes TO 2097152`, 'I')
	mustScalarEq(t, c, `SHOW treedb.max_memory_bytes`, "2097152")

	// set_config('default_transaction_isolation', ...) updates authoritative isolation state
	// (with validation and tx rollback/reset); transaction_isolation fails closed with 0A000.
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('default_transaction_isolation', 'serializable', false)`, "serializable")
	mustScalarEq(t, c, `SHOW default_transaction_isolation`, "serializable")
	if badIsoRes := c.simpleQuery(`SELECT pg_catalog.set_config('default_transaction_isolation', 'bogus', false)`); badIsoRes.err == nil || badIsoRes.err.Code != "22023" {
		t.Fatalf("expected SQLSTATE 22023 for invalid default_transaction_isolation, got %+v", badIsoRes.err)
	}
	if txnIsoRes := c.simpleQuery(`SELECT pg_catalog.set_config('transaction_isolation', 'serializable', false)`); txnIsoRes.err == nil || txnIsoRes.err.Code != SQLStateFeatureNotSupported {
		t.Fatalf("expected SQLSTATE 0A000 for set_config('transaction_isolation', ...), got %+v", txnIsoRes.err)
	}
	for _, modeKey := range []string{"transaction_read_only", "default_transaction_read_only", "transaction_deferrable", "default_transaction_deferrable"} {
		if r := c.simpleQuery(`SELECT pg_catalog.set_config('` + modeKey + `', 'on', false)`); r.err == nil || r.err.Code != SQLStateFeatureNotSupported {
			t.Fatalf("expected SQLSTATE 0A000 for set_config(%q, ...), got %+v", modeKey, r.err)
		}
	}
	mustExecOK(t, c, `BEGIN`, 'T')
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('default_transaction_isolation', 'repeatable read', false)`, "repeatable read")
	mustScalarEq(t, c, `SHOW default_transaction_isolation`, "repeatable read")
	mustExecOK(t, c, `ROLLBACK`, 'I')
	mustScalarEq(t, c, `SHOW default_transaction_isolation`, "serializable")
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('default_transaction_isolation', NULL, false)`, "read committed")
	mustScalarEq(t, c, `SHOW default_transaction_isolation`, "read committed")

	// Failed multi-statement simple query batch also reverts SQL search_path state.
	mustExecOK(t, c, `SET search_path TO public`, 'I')
	spBatchRes := c.simpleQuery(`SELECT pg_catalog.set_config('search_path', 'app832, public', false); SELECT * FROM missing_batch_tbl`)
	if spBatchRes.err == nil {
		t.Fatalf("expected error from failing search_path batch")
	}
	mustScalarEq(t, c, `SHOW search_path`, "public")
	pubScopedBatchRes := c.simpleQuery(`SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relname = 'scoped_tbl'`)
	if pubScopedBatchRes.err != nil || len(pubScopedBatchRes.rows) != 1 {
		t.Fatalf("public.scoped_tbl oid lookup: %+v", pubScopedBatchRes)
	}
	mustScalarEq(t, c, `SELECT pg_catalog.to_regclass('scoped_tbl')`, string(pubScopedBatchRes.rows[0][0]))

	// Local search_path applies for the duration of an implicit batch and expires afterwards.
	localBatchRes := c.simpleQuery(`SELECT pg_catalog.set_config('search_path', 'app832, public', true); SELECT id FROM scoped_tbl`)
	if localBatchRes.err != nil {
		t.Fatalf("local search_path batch error: %v", localBatchRes.err)
	}
	if len(localBatchRes.rows) < 2 || string(localBatchRes.rows[len(localBatchRes.rows)-1][0]) != "10" {
		t.Fatalf("local search_path batch rows = %+v, want last row 10", localBatchRes.rows)
	}
	mustScalarEq(t, c, `SHOW search_path`, "public")

	// Quoted mixed-case schema search_path is preserved on failed batch rollback.
	mustExecOK(t, c, `CREATE SCHEMA "MixedApp832"`, 'I')
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('search_path', '"MixedApp832", public', false)`, "MixedApp832, public")
	mixedFailRes := c.simpleQuery(`SELECT pg_catalog.set_config('search_path', 'public', false); SELECT * FROM missing_mixed_tbl`)
	if mixedFailRes.err == nil {
		t.Fatalf("expected error from failing mixed-case search_path batch")
	}
	mustScalarEq(t, c, `SHOW search_path`, "MixedApp832, public")
	// Ordinary SET search_path with quoted mixed-case schema also preserves quoting on rollback.
	mustExecOK(t, c, `SET search_path TO "MixedApp832"`, 'I')
	mixedSetFailRes := c.simpleQuery(`SET search_path TO public; SELECT * FROM missing_mixed_set_tbl`)
	if mixedSetFailRes.err == nil {
		t.Fatalf("expected error from failing ordinary SET search_path batch")
	}
	mustScalarEq(t, c, `SHOW search_path`, "MixedApp832")
	// Quoted "default" schema stays quoted when restored after a failed batch.
	mustScalarEq(t, c, `SELECT pg_catalog.set_config('search_path', '"default"', false)`, "default")
	defSchemaFailRes := c.simpleQuery(`SELECT pg_catalog.set_config('search_path', 'public', false); SELECT * FROM missing_def_schema_tbl`)
	if defSchemaFailRes.err == nil {
		t.Fatalf("expected error from failing default-schema batch")
	}
	mustScalarEq(t, c, `SHOW search_path`, "default")
	// Ordinary SET search_path TO "default" is not treated as DEFAULT reset.
	mustExecOK(t, c, `SET search_path TO "default"`, 'I')
	defOrdinaryFailRes := c.simpleQuery(`SET search_path TO public; SELECT * FROM missing_def_ordinary_tbl`)
	if defOrdinaryFailRes.err == nil {
		t.Fatalf("expected error from failing ordinary default-schema batch")
	}
	mustScalarEq(t, c, `SHOW search_path`, "default")
	// Pre-BEGIN batch local search_path is restored after explicit ROLLBACK.
	mustExecOK(t, c, `SET search_path TO public`, 'I')
	preBeginRB := c.simpleQuery(`SELECT pg_catalog.set_config('search_path', 'app832, public', true); BEGIN; ROLLBACK`)
	if preBeginRB.err != nil {
		t.Fatalf("pre-BEGIN ROLLBACK batch error: %v", preBeginRB.err)
	}
	mustScalarEq(t, c, `SHOW search_path`, "public")
	mustExecOK(t, c, `SET search_path TO app832, public`, 'I')

	// SET search_path TO DEFAULT agrees across SHOW, current_setting, and to_regclass.
	mustExecOK(t, c, `SET search_path TO DEFAULT`, 'I')
	mustScalarEq(t, c, `SHOW search_path`, "public")
	mustScalarEq(t, c, `SELECT pg_catalog.current_setting('search_path')`, `"$user", public`)
	pubScopedRes := c.simpleQuery(`SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relname = 'scoped_tbl'`)
	if pubScopedRes.err != nil || len(pubScopedRes.rows) != 1 {
		t.Fatalf("public.scoped_tbl oid lookup: %+v", pubScopedRes)
	}
	mustScalarEq(t, c, `SELECT pg_catalog.to_regclass('scoped_tbl')`, string(pubScopedRes.rows[0][0]))

	// Explicitly empty search_path resolves no unqualified relations in to_regclass
	// (returns NULL), while schema-qualified lookup still resolves.
	mustExecOK(t, c, `SELECT pg_catalog.set_config('search_path', '', false)`, 'I')
	mustScalarEq(t, c, `SELECT pg_catalog.to_regclass('mig_items')`, "<NULL>")
	mustScalarEq(t, c, `SELECT to_regclass('mig_items')`, "<NULL>")
	mustScalarEq(t, c, `SELECT pg_catalog.to_regclass('public.mig_items')`, wantRelOID)

	// OID inference for extended Describe
	for _, tc := range []struct {
		query   string
		wantOID uint32
	}{
		{`SELECT pg_catalog.to_regclass('mig_items')`, OIDOID},
		{`SELECT pg_catalog.to_regnamespace('public')`, OIDOID},
		{`SELECT pg_catalog.current_setting('default_tablespace')`, OIDText},
		{`SELECT pg_catalog.set_config('default_tablespace', '', false)`, OIDText},
		{`SELECT pg_catalog.jsonb_build_object('k', 'v')`, OIDJSONB},
	} {
		c.parseStmt(t, "s_desc_832", tc.query, nil)
		descPayload := append(append([]byte{'S'}, "s_desc_832"...), 0)
		if err := c.writeMsg(msgDescribe, descPayload); err != nil {
			t.Fatalf("write Describe: %v", err)
		}
		if err := c.writeMsg(msgSync, nil); err != nil {
			t.Fatalf("write Sync: %v", err)
		}
		if err := c.w.Flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
		var cols []colDesc
		for {
			typ, payload, err := c.readMsg()
			if err != nil {
				t.Fatalf("readMsg: %v", err)
			}
			switch typ {
			case respRowDescription:
				n := int(binary.BigEndian.Uint16(payload[:2]))
				pos := 2
				cols = make([]colDesc, n)
				for i := 0; i < n; i++ {
					end := bytes.IndexByte(payload[pos:], 0)
					cols[i].Name = string(payload[pos : pos+end])
					pos += end + 1 + 4 + 2 // skip tableOID + attnum
					cols[i].OID = binary.BigEndian.Uint32(payload[pos : pos+4])
					pos += 4 + 2 + 4 + 2 // skip typeOID + typlen + typmod + fmt
				}
			case respReadyForQuery:
				goto descDone
			case respError:
				t.Fatalf("Describe(%q) error: %v", tc.query, parseErrorPayload(payload))
			}
		}
	descDone:
		if len(cols) != 1 || cols[0].OID != tc.wantOID {
			t.Fatalf("Describe(%q) cols = %+v, want single col OID=%d", tc.query, cols, tc.wantOID)
		}
	}
}
