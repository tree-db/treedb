package valuelog

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	templ "treedb.dev/internal/template"
)

func TestReadAppendBoundedWithScratchAdmit_TemplateFallback(t *testing.T) {
	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	path := filepath.Join(dir, "value-l0-000001.log")
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(BlockCodecSnappy, false)

	defBytes, err := templ.EncodeTemplateDef(templ.TemplateDef{
		Kind:    templ.TemplateAnchors,
		Anchors: [][]byte{[]byte(`{"prefix":"anchor_value_0123456789","mid":"`), []byte(`","suffix":"anchor_end_0123456789"}`)},
	}, templ.Config{})
	if err != nil {
		t.Fatalf("EncodeTemplateDef: %v", err)
	}
	templPayload, err := templ.EncodePayload(7, [][]byte{[]byte(""), []byte("small"), []byte("")})
	if err != nil {
		t.Fatalf("EncodePayload: %v", err)
	}
	wantDecoded := []byte(`{"prefix":"anchor_value_0123456789","mid":"small","suffix":"anchor_end_0123456789"}`)

	// Pack the small template-encoded value alongside large sibling payloads in
	// one uncompressed grouped frame so InspectCOWRecord returns ErrCOWReadUnsupported.
	bigSibling := bytes.Repeat([]byte("X"), 4096)
	ptrs, err := w.AppendFrame(0, nil, []Record{
		{RID: 1, Value: templPayload},
		{RID: 2, Value: bigSibling},
		{RID: 3, Value: bigSibling},
	})
	if err != nil {
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	lookup := func(id uint64) ([]byte, error) {
		if id == 7 {
			return defBytes, nil
		}
		return nil, errors.New("unknown template")
	}
	f, err := openFile(path, fileID, nil, lookup, templ.DecodeOptions{}, nil)
	if err != nil {
		t.Fatalf("openFile: %v", err)
	}
	defer func() { _ = f.Close() }()

	// Confirm InspectCOWRecord hits ErrCOWReadUnsupported on the template-encoded sub-record.
	_, inspectErr := f.InspectCOWRecord(ptrs[0], COWReadLimits{
		MaxRecordBytes: 1 << 20,
		MaxRawBytes:    1 << 20,
		MaxValueBytes:  1 << 20,
	})
	if !errors.Is(inspectErr, ErrCOWReadUnsupported) {
		t.Fatalf("InspectCOWRecord err = %v, want ErrCOWReadUnsupported", inspectErr)
	}

	// Tight scratch limit (4096 < ~8200B grouped record) must reject BEFORE read.
	errScratch := errors.New("scratch budget exceeded")
	var live, peak int64
	if _, err := f.ReadAppendBoundedWithScratchAdmit(ptrs[0], true, nil, 256, func(delta int64) error {
		if live+delta > 4096 {
			return errScratch
		}
		live += delta
		return nil
	}); !errors.Is(err, errScratch) {
		t.Fatalf("ReadAppendBoundedWithScratchAdmit(tight scratch) err = %v, want %v", err, errScratch)
	}
	if live != 0 {
		t.Fatalf("live scratch after rejection = %d, want 0", live)
	}

	// Sufficient scratch limit with tight maxDecodedBytes (256, fits 50B decoded doc)
	// must admit the full record buffer, decode cleanly, and refund back to 0.
	got, err := f.ReadAppendBoundedWithScratchAdmit(ptrs[0], true, nil, 256, func(delta int64) error {
		if live+delta > 32768 {
			return errScratch
		}
		live += delta
		if live > peak {
			peak = live
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ReadAppendBoundedWithScratchAdmit(sufficient scratch) err = %v", err)
	}
	if !bytes.Equal(got, wantDecoded) {
		t.Fatalf("decoded = %q, want %q", got, wantDecoded)
	}
	if peak < 8192 || live != 0 {
		t.Fatalf("scratch accounting peak=%d live=%d, want peak>=8192 live=0", peak, live)
	}
}
