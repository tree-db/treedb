package collections

import (
	"fmt"
	"testing"
)

func BenchmarkW12_1_NativeReadSingleTemplateLookup(b *testing.B) {
	owner, mgr, col := openBorrowedScanFixture(b, b.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	var enc TemplateV1Encoder
	env, err := enc.EncodeDocumentJSON([]byte(`{"id":1,"val":1000,"tag":"bench","active":true}`))
	if err != nil {
		b.Fatalf("EncodeDocumentJSON: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), env); err != nil {
		b.Fatalf("Insert: %v", err)
	}
	if err := owner.Checkpoint(); err != nil {
		b.Fatalf("Checkpoint: %v", err)
	}
	stored, err := col.Get([]byte("k1"))
	if err != nil {
		b.Fatalf("Get: %v", err)
	}
	ref, err := parseTemplateV1StoredDocument(stored)
	if err != nil {
		b.Fatalf("parseTemplateV1StoredDocument: %v", err)
	}

	b.Run("FreshCaptureSingleTemplateLookup", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			read, err := col.nativeJSON.Capture(col.name)
			if err != nil {
				b.Fatalf("Capture: %v", err)
			}
			tpl, err := read.lookupTemplateV1(ref.templateID)
			if err != nil || tpl == nil {
				_ = read.Close()
				b.Fatalf("lookupTemplateV1: tpl=%v err=%v", tpl, err)
			}
			tpl2, err := read.lookupTemplateV1(ref.templateID)
			if err != nil || tpl2 != tpl {
				_ = read.Close()
				b.Fatalf("repeat lookupTemplateV1: tpl2=%v err=%v", tpl2, err)
			}
			if err := read.Close(); err != nil {
				b.Fatalf("Close: %v", err)
			}
		}
	})

	b.Run("FreshTxMaterializerPatchSingleRow", func(b *testing.B) {
		patches := []TemplateV1FieldPatch{PatchIncInt64("val", 1)}
		var dst [256]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTransaction: %v", err)
			}
			mat, err := tx.NewStoredDocumentJSONMaterializer(col)
			if err != nil {
				_ = tx.Abort()
				b.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			out, chg, err := mat.PatchTemplateV1DocumentInto(dst[:0], stored, patches)
			if err != nil || !chg || len(out) == 0 {
				_ = mat.Close()
				_ = tx.Abort()
				b.Fatalf("PatchTemplateV1DocumentInto: chg=%v len=%d err=%v", chg, len(out), err)
			}
			if err := mat.Close(); err != nil {
				_ = tx.Abort()
				b.Fatalf("mat.Close: %v", err)
			}
			if err := tx.Abort(); err != nil {
				b.Fatalf("tx.Abort: %v", err)
			}
		}
	})

	_ = fmt.Sprintf
}
