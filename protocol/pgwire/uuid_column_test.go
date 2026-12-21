package pgwire

import (
	"bytes"
	"encoding/hex"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestPGWire_UUIDColumnTypeAndCodec(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	const (
		upperID    = "550E8400-E29B-41D4-A716-446655440000"
		lowerID    = "550e8400-e29b-41d4-a716-446655440000"
		upperOwner = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"
		lowerOwner = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
	)

	if res := c.simpleQuery(`CREATE TABLE "t_uuid" ("id" UUID NOT NULL PRIMARY KEY, "email" TEXT NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE TABLE t_uuid: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO "t_uuid" ("id", "email") VALUES ('` + upperID + `', 'alice@example.com')`); res.err != nil {
		t.Fatalf("INSERT valid uppercase uuid: %v", res.err)
	}

	sel := c.simpleQuery(`SELECT "id", "email" FROM "t_uuid"`)
	if sel.err != nil {
		t.Fatalf("SELECT t_uuid: %v", sel.err)
	}
	if len(sel.cols) != 2 || sel.cols[0].OID != OIDUUID || sel.cols[1].OID != OIDText {
		t.Fatalf("SELECT cols = %+v, want [OIDUUID(%d), OIDText(%d)]", sel.cols, OIDUUID, OIDText)
	}
	if len(sel.rows) != 1 || string(sel.rows[0][0]) != lowerID || string(sel.rows[0][1]) != "alice@example.com" {
		t.Fatalf("SELECT rows = %q, want [[%q, %q]]", sel.rows, lowerID, "alice@example.com")
	}

	if bad := c.simpleQuery(`INSERT INTO "t_uuid" ("id", "email") VALUES ('not-a-uuid', 'bad@example.com')`); bad.err == nil || bad.err.Code != SQLStateInvalidTextRepr {
		t.Fatalf("invalid uuid insert: got err=%v, want SQLSTATE %s", bad.err, SQLStateInvalidTextRepr)
	}

	if res := c.simpleQuery(`ALTER TABLE "t_uuid" ADD COLUMN owner_id UUID`); res.err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN owner_id UUID: %v", res.err)
	}
	if res := c.simpleQuery(`UPDATE "t_uuid" SET owner_id = '` + upperOwner + `' WHERE id = '` + lowerID + `'`); res.err != nil {
		t.Fatalf("UPDATE owner_id: %v", res.err)
	}

	sel2 := c.simpleQuery(`SELECT "id", "owner_id" FROM "t_uuid"`)
	if sel2.err != nil {
		t.Fatalf("SELECT id, owner_id: %v", sel2.err)
	}
	if len(sel2.cols) != 2 || sel2.cols[0].OID != OIDUUID || sel2.cols[1].OID != OIDUUID {
		t.Fatalf("SELECT2 cols = %+v, want [OIDUUID(%d), OIDUUID(%d)]", sel2.cols, OIDUUID, OIDUUID)
	}
	if len(sel2.rows) != 1 || string(sel2.rows[0][0]) != lowerID || string(sel2.rows[0][1]) != lowerOwner {
		t.Fatalf("SELECT2 rows = %q, want [[%q, %q]]", sel2.rows, lowerID, lowerOwner)
	}

	// Binary and text codec round-trips for OIDUUID.
	wantBytes, err := hex.DecodeString("550e8400e29b41d4a716446655440000")
	if err != nil {
		t.Fatalf("hex.DecodeString: %v", err)
	}
	gotBin, err := appendEncodedQueryValueBinary(nil, query.StringValue(upperID), OIDUUID)
	if err != nil {
		t.Fatalf("appendEncodedQueryValueBinary: %v", err)
	}
	if !bytes.Equal(gotBin, wantBytes) {
		t.Fatalf("binary uuid = %x, want %x", gotBin, wantBytes)
	}
	pvBin, _, err := decodeParamValueBinary(gotBin, OIDUUID, nil)
	if err != nil {
		t.Fatalf("decodeParamValueBinary: %v", err)
	}
	if pvBin.Val.AsString() != lowerID {
		t.Fatalf("decoded binary uuid = %q, want %q", pvBin.Val.AsString(), lowerID)
	}
	pvTxt, _, err := decodeParamValueText([]byte(upperID), OIDUUID, nil)
	if err != nil {
		t.Fatalf("decodeParamValueText: %v", err)
	}
	if pvTxt.Val.AsString() != lowerID {
		t.Fatalf("decoded text uuid = %q, want %q", pvTxt.Val.AsString(), lowerID)
	}
	if _, _, err := decodeParamValueText([]byte("invalid-uuid"), OIDUUID, nil); err == nil {
		t.Fatalf("expected error for invalid text uuid")
	} else if pgErr, ok := err.(*PGError); !ok || pgErr.Code != SQLStateInvalidTextRepr {
		t.Fatalf("invalid text uuid err = %v, want SQLSTATE %s", err, SQLStateInvalidTextRepr)
	}
	if _, _, err := decodeParamValueBinary([]byte{1, 2, 3}, OIDUUID, nil); err == nil {
		t.Fatalf("expected error for invalid binary uuid length")
	} else if pgErr, ok := err.(*PGError); !ok || pgErr.Code != SQLStateInvalidTextRepr {
		t.Fatalf("invalid binary uuid err = %v, want SQLSTATE %s", err, SQLStateInvalidTextRepr)
	}

	// COPY text and binary cell decoding for UUID columns.
	uuidCol := collections.RowColumnDef{Name: "id", Type: collections.RowColString, DeclaredType: "UUID"}
	copyTxtRV, err := decodeCopyTextCell([]byte(upperID), uuidCol)
	if err != nil {
		t.Fatalf("decodeCopyTextCell valid uppercase uuid: %v", err)
	}
	if copyTxtRV.String != lowerID {
		t.Fatalf("decodeCopyTextCell = %q, want %q", copyTxtRV.String, lowerID)
	}
	if _, err := decodeCopyTextCell([]byte("not-a-uuid"), uuidCol); err == nil {
		t.Fatalf("expected error for invalid COPY text uuid")
	} else if pgErr, ok := err.(*PGError); !ok || pgErr.Code != SQLStateInvalidTextRepr {
		t.Fatalf("invalid COPY text uuid err = %v, want SQLSTATE %s", err, SQLStateInvalidTextRepr)
	}
	copyBinRV, err := decodeCopyBinaryCell(wantBytes, uuidCol)
	if err != nil {
		t.Fatalf("decodeCopyBinaryCell valid binary uuid: %v", err)
	}
	if copyBinRV.String != lowerID {
		t.Fatalf("decodeCopyBinaryCell = %q, want %q", copyBinRV.String, lowerID)
	}
	if _, err := decodeCopyBinaryCell([]byte{1, 2, 3}, uuidCol); err == nil {
		t.Fatalf("expected error for invalid COPY binary uuid length")
	} else if pgErr, ok := err.(*PGError); !ok || pgErr.Code != SQLStateInvalidTextRepr {
		t.Fatalf("invalid COPY binary uuid err = %v, want SQLSTATE %s", err, SQLStateInvalidTextRepr)
	}

	// Extended protocol Describe + binary Bind + binary result for SELECT $1::uuid.
	c.writeParse("uuid_cast", `SELECT $1::uuid`, nil)
	c.writeDescribe('S', "uuid_cast")
	c.writeBind("uuid_portal", "uuid_cast", []int16{FormatBinary}, [][]byte{wantBytes}, []int16{FormatBinary})
	c.writeDescribe('P', "uuid_portal")
	c.writeExecute("uuid_portal", 0)
	c.writeSync()
	ext := c.readUntilReady(t)
	if ext.err != nil || !ext.parsed || !ext.bound {
		t.Fatalf("extended SELECT $1::uuid binary: %+v", ext)
	}
	if len(ext.paramOIDs) != 1 || ext.paramOIDs[0] != OIDUUID {
		t.Fatalf("SELECT $1::uuid paramOIDs = %v, want [%d]", ext.paramOIDs, OIDUUID)
	}
	if len(ext.cols) != 1 || ext.cols[0].OID != OIDUUID {
		t.Fatalf("SELECT $1::uuid cols = %+v, want [OIDUUID(%d)]", ext.cols, OIDUUID)
	}
	if len(ext.rows) != 1 || !bytes.Equal(ext.rows[0][0], wantBytes) {
		t.Fatalf("SELECT $1::uuid binary row = %x, want %x", ext.rows, wantBytes)
	}

	// COALESCE and CASE mixing UUID column with untyped string literal preserve OIDUUID (2950).
	for _, q := range []string{
		`SELECT COALESCE("id", '` + lowerID + `') FROM "t_uuid"`,
		`SELECT CASE WHEN "email" = 'alice@example.com' THEN "id" ELSE '` + lowerID + `' END FROM "t_uuid"`,
	} {
		c.writeParse("uuid_expr", q, nil)
		c.writeBind("uuid_expr_p", "uuid_expr", nil, nil, []int16{FormatBinary})
		c.writeDescribe('P', "uuid_expr_p")
		c.writeExecute("uuid_expr_p", 0)
		c.writeSync()
		r := c.readUntilReady(t)
		if r.err != nil || !r.parsed || !r.bound {
			t.Fatalf("%s failed: %+v", q, r)
		}
		if len(r.cols) != 1 || r.cols[0].OID != OIDUUID {
			t.Fatalf("%s cols = %+v, want [OIDUUID(%d)]", q, r.cols, OIDUUID)
		}
		if len(r.rows) != 1 || !bytes.Equal(r.rows[0][0], wantBytes) {
			t.Fatalf("%s binary row = %x, want %x", q, r.rows, wantBytes)
		}
	}

	// Describe + binary Bind for COALESCE(u, $1) and CASE ... THEN u ELSE $1 END (with u IS NULL).
	if res := c.simpleQuery(`INSERT INTO "t_uuid" ("id", "email") VALUES ('` + lowerOwner + `', 'null@example.com')`); res.err != nil {
		t.Fatalf("INSERT null-owner row: %v", res.err)
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"coalesce_param", `SELECT COALESCE("owner_id", $1) FROM "t_uuid" WHERE "email" = 'null@example.com'`},
		{"case_param", `SELECT CASE WHEN "owner_id" IS NOT NULL THEN "owner_id" ELSE $1 END FROM "t_uuid" WHERE "email" = 'null@example.com'`},
	} {
		c.writeParse(tc.name, tc.sql, nil)
		c.writeDescribe('S', tc.name)
		c.writeBind(tc.name+"_p", tc.name, []int16{FormatBinary}, [][]byte{wantBytes}, []int16{FormatBinary})
		c.writeDescribe('P', tc.name+"_p")
		c.writeExecute(tc.name+"_p", 0)
		c.writeSync()
		r := c.readUntilReady(t)
		if r.err != nil || !r.parsed || !r.bound {
			t.Fatalf("%s failed: %+v", tc.name, r)
		}
		if len(r.paramOIDs) != 1 || r.paramOIDs[0] != OIDUUID {
			t.Fatalf("%s paramOIDs = %v, want [%d]", tc.name, r.paramOIDs, OIDUUID)
		}
		if len(r.cols) != 1 || r.cols[0].OID != OIDUUID {
			t.Fatalf("%s cols = %+v, want [OIDUUID(%d)]", tc.name, r.cols, OIDUUID)
		}
		if len(r.rows) != 1 || !bytes.Equal(r.rows[0][0], wantBytes) {
			t.Fatalf("%s binary row = %x, want %x", tc.name, r.rows, wantBytes)
		}
	}

	// Describe + binary Bind for NULLIF(u, $1).
	c.writeParse("nullif_param", `SELECT NULLIF("id", $1) FROM "t_uuid" WHERE "email" = 'alice@example.com'`, nil)
	c.writeDescribe('S', "nullif_param")
	c.writeBind("nullif_param_p", "nullif_param", []int16{FormatBinary}, [][]byte{wantBytes}, []int16{FormatBinary})
	c.writeDescribe('P', "nullif_param_p")
	c.writeExecute("nullif_param_p", 0)
	c.writeSync()
	nr := c.readUntilReady(t)
	if nr.err != nil || !nr.parsed || !nr.bound {
		t.Fatalf("nullif_param failed: %+v", nr)
	}
	if len(nr.paramOIDs) != 1 || nr.paramOIDs[0] != OIDUUID {
		t.Fatalf("nullif_param paramOIDs = %v, want [%d]", nr.paramOIDs, OIDUUID)
	}
	if len(nr.cols) != 1 || nr.cols[0].OID != OIDUUID {
		t.Fatalf("nullif_param cols = %+v, want [OIDUUID(%d)]", nr.cols, OIDUUID)
	}
	if len(nr.rows) != 1 || nr.rows[0][0] != nil {
		t.Fatalf("nullif_param binary row = %x, want [[NULL]]", nr.rows)
	}

	// Describe + binary Bind for simple CASE u WHEN $1 THEN 1 ELSE 0 END.
	c.writeParse("case_when_param", `SELECT CASE "id" WHEN $1 THEN 1 ELSE 0 END FROM "t_uuid" WHERE "email" = 'alice@example.com'`, nil)
	c.writeDescribe('S', "case_when_param")
	c.writeBind("case_when_param_p", "case_when_param", []int16{FormatBinary}, [][]byte{wantBytes}, []int16{FormatText})
	c.writeDescribe('P', "case_when_param_p")
	c.writeExecute("case_when_param_p", 0)
	c.writeSync()
	cr := c.readUntilReady(t)
	if cr.err != nil || !cr.parsed || !cr.bound {
		t.Fatalf("case_when_param failed: %+v", cr)
	}
	if len(cr.paramOIDs) != 1 || cr.paramOIDs[0] != OIDUUID {
		t.Fatalf("case_when_param paramOIDs = %v, want [%d]", cr.paramOIDs, OIDUUID)
	}
	if len(cr.rows) != 1 || string(cr.rows[0][0]) != "1" {
		t.Fatalf("case_when_param row = %q, want [[1]]", cr.rows)
	}

	// Describe + binary Bind for $1 IN ('<lower>'::uuid).
	c.writeParse("in_list_probe_param", `SELECT $1 IN ('`+lowerID+`'::uuid)`, nil)
	c.writeDescribe('S', "in_list_probe_param")
	c.writeBind("in_list_probe_param_p", "in_list_probe_param", []int16{FormatBinary}, [][]byte{wantBytes}, []int16{FormatText})
	c.writeDescribe('P', "in_list_probe_param_p")
	c.writeExecute("in_list_probe_param_p", 0)
	c.writeSync()
	ir := c.readUntilReady(t)
	if ir.err != nil || !ir.parsed || !ir.bound {
		t.Fatalf("in_list_probe_param failed: %+v", ir)
	}
	if len(ir.paramOIDs) != 1 || ir.paramOIDs[0] != OIDUUID {
		t.Fatalf("in_list_probe_param paramOIDs = %v, want [%d]", ir.paramOIDs, OIDUUID)
	}
	if len(ir.rows) != 1 || string(ir.rows[0][0]) != "t" {
		t.Fatalf("in_list_probe_param row = %q, want [[t]]", ir.rows)
	}
}
