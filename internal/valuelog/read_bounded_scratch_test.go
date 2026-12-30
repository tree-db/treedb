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

	// PRRT_kwDOWSOVKs7Kn3p4: Uncompressed grouped read with dst == nil and
	// admitScratch != nil must detach the selected sub-record into a
	// value-sized buffer before refunding scratch (cap == len, not pinning
	// the full >8 KiB grouped record buffer).
	valPath := filepath.Join(dir, "value-l0-000002.log")
	fileID2, err := EncodeFileID(0, 2)
	if err != nil {
		t.Fatalf("EncodeFileID 2: %v", err)
	}
	w2, err := NewWriter(valPath, fileID2)
	if err != nil {
		t.Fatalf("NewWriter 2: %v", err)
	}
	w2.SetBlockCompression(BlockCodecSnappy, false)
	smallVal := []byte(`{"id":"small"}`)
	ptrs2, err := w2.AppendFrame(0, nil, []Record{
		{RID: 10, Value: smallVal},
		{RID: 11, Value: bigSibling},
		{RID: 12, Value: bigSibling},
	})
	if err != nil {
		t.Fatalf("AppendFrame 2: %v", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("Close writer 2: %v", err)
	}
	f2, err := openFile(valPath, fileID2, nil, nil, templ.DecodeOptions{}, nil)
	if err != nil {
		t.Fatalf("openFile 2: %v", err)
	}
	defer func() { _ = f2.Close() }()
	var live2 int64
	gotSmall, err := f2.ReadAppendBoundedWithScratchAdmit(ptrs2[0], true, nil, 256, func(delta int64) error {
		live2 += delta
		return nil
	})
	if err != nil {
		t.Fatalf("ReadAppendBoundedWithScratchAdmit(uncompressed grouped detach): %v", err)
	}
	if !bytes.Equal(gotSmall, smallVal) {
		t.Fatalf("gotSmall = %q, want %q", gotSmall, smallVal)
	}
	if cap(gotSmall) > len(smallVal) {
		t.Fatalf("cap(gotSmall) = %d, want == len(%d) (must not pin >8KiB grouped record buffer)", cap(gotSmall), len(smallVal))
	}
	if live2 != 0 {
		t.Fatalf("live2 after return = %d, want 0", live2)
	}

	// PRRT_kwDOWSOVKs7Kn3qI: boundedValueLogScratchNeed accounts for Zstd
	// decode slack and separate FrameCipher power-of-2 decryption scratch.
	compNeed, err := boundedValueLogScratchNeed(1000, 4096, true, false, true, false)
	if err != nil || compNeed < 1000+4096+zstdDecodeFastSlack {
		t.Fatalf("compressed scratch need = (%d, %v), want >= %d", compNeed, err, 1000+4096+zstdDecodeFastSlack)
	}
	encCompNeed, err := boundedValueLogScratchNeed(1000, 4096, true, true, true, false)
	if err != nil || encCompNeed < compNeed+1024 {
		t.Fatalf("encrypted+compressed scratch need = (%d, %v), want >= %d", encCompNeed, err, compNeed+1024)
	}
}
