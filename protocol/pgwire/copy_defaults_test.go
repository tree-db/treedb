package pgwire

import (
	"strings"
	"testing"

	"treedb.dev/collections"
)

func TestPGWire_CopyOmittingDefaultedColumnRejected(t *testing.T) {
	env := startNativeTestServer(t, Config{
		DefaultEngine: "row",
		DefaultFormat: collections.DocumentFormatTemplateV1,
	})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	res := c.simpleQuery(`CREATE TABLE copy_def (id INT PRIMARY KEY, n INT DEFAULT 7)`)
	if res.err != nil {
		t.Fatalf("CREATE TABLE copy_def: %v", res.err)
	}
	_, pgErr, _ := runCopyIn(t, c, `COPY copy_def (id) FROM STDIN`, []byte("1\n"))
	if pgErr == nil {
		t.Fatal("expected COPY omitting column with DEFAULT expression to fail closed (#766)")
	}
	if pgErr.Code != SQLStateFeatureNotSupported {
		t.Fatalf("SQLSTATE = %q, want %q (err: %v)", pgErr.Code, SQLStateFeatureNotSupported, pgErr)
	}
	if !strings.Contains(pgErr.Message, "#766") {
		t.Fatalf("expected #766 in error message, got %q", pgErr.Message)
	}
}
