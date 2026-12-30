package collections

import (
	"bytes"
	"fmt"
	"testing"
)

func shapeFingerprintForFields(fields []string) uint64 {
	fp := templateV1FNVOffset64
	for _, f := range fields {
		for i := 0; i < len(f); i++ {
			fp ^= uint64(f[i])
			fp *= templateV1FNVPrime64
		}
		fp *= templateV1FNVPrime64
	}
	return fp
}

func TestTemplateV1StreamShapeCacheFreshEncodersNoIDLeakage(t *testing.T) {
	raw := []byte(`{"a":{"b":1}}`)

	rootRec, err := buildTemplateV1Record([]string{"a"})
	if err != nil {
		t.Fatalf("build root record: %v", err)
	}
	nestedRec, err := buildTemplateV1Record([]string{"b"})
	if err != nil {
		t.Fatalf("build nested record: %v", err)
	}

	s := &templateV1JSONStreamEncoder{}

	// Warm both enc1.shapeCache and s.shapeCache with enc1's learned IDs.
	var enc1 TemplateV1Encoder
	enc1.learnTemplateV1Templates(nil, []templateV1LearnedTemplate{
		{hash: rootRec.hash, id: 1},
		{hash: nestedRec.hash, id: 2},
	})
	doc1, err := s.encodeDocument(raw, &enc1)
	if err != nil {
		t.Fatalf("enc1 encodeDocument: %v", err)
	}
	want1, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&enc1, raw)
	if err != nil {
		t.Fatalf("legacy enc1: %v", err)
	}
	if !bytes.Equal(doc1, want1) {
		t.Fatalf("enc1 TD1D mismatch")
	}
	if enc1.shapeCache == nil || enc1.shapeCache.count != 2 {
		t.Fatalf("expected enc1.shapeCache to hold 2 entries after double miss, got %v", enc1.shapeCache)
	}

	// Fresh enc2 with distinct learned IDs (including multi-byte varint >= 128)
	// must hit s.shapeCache with zero enc.shapeCache allocation and zero ID leakage.
	var enc2 TemplateV1Encoder
	enc2.learnTemplateV1Templates(nil, []templateV1LearnedTemplate{
		{hash: rootRec.hash, id: 10},
		{hash: nestedRec.hash, id: 300},
	})
	doc2, err := s.encodeDocument(raw, &enc2)
	if err != nil {
		t.Fatalf("enc2 encodeDocument: %v", err)
	}
	want2, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&enc2, raw)
	if err != nil {
		t.Fatalf("legacy enc2: %v", err)
	}
	if !bytes.Equal(doc2, want2) {
		t.Fatalf("enc2 TD1D mismatch: leaked IDs across encoders via s.shapeCache")
	}
	if bytes.Equal(doc1, doc2) {
		t.Fatalf("expected enc1 and enc2 to emit distinct TD1D IDs")
	}
	if enc2.shapeCache != nil {
		t.Fatalf("expected fresh enc2 to hit s.shapeCache without allocating enc2.shapeCache")
	}

	// Fresh enc3 with no learned IDs (hash mode) must also hit s.shapeCache
	// without allocating enc3.shapeCache or leaking IDs from enc1/enc2.
	var enc3 TemplateV1Encoder
	doc3, err := s.encodeDocument(raw, &enc3)
	if err != nil {
		t.Fatalf("enc3 encodeDocument: %v", err)
	}
	// Legacy encoder mutates enc.emitted, so compare against a fresh encoder.
	var enc3Legacy TemplateV1Encoder
	want3, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&enc3Legacy, raw)
	if err != nil {
		t.Fatalf("legacy enc3: %v", err)
	}
	if !bytes.Equal(doc3, want3) {
		t.Fatalf("enc3 hash-mode mismatch")
	}
	if enc3.shapeCache != nil {
		t.Fatalf("expected fresh enc3 to hit s.shapeCache without allocating enc3.shapeCache")
	}

	// Re-encoding with enc1 must still emit enc1's IDs.
	doc1Again, err := s.encodeDocument(raw, &enc1)
	if err != nil {
		t.Fatalf("enc1 re-encode: %v", err)
	}
	if !bytes.Equal(doc1Again, want1) {
		t.Fatalf("enc1 re-encode mismatch after shared s.shapeCache hits")
	}
}

func TestTemplateV1StreamShapeCacheStoredModeMissingID(t *testing.T) {
	raw := []byte(`{"a":{"b":1}}`)

	rootRec, err := buildTemplateV1Record([]string{"a"})
	if err != nil {
		t.Fatalf("build root record: %v", err)
	}
	nestedRec, err := buildTemplateV1Record([]string{"b"})
	if err != nil {
		t.Fatalf("build nested record: %v", err)
	}

	// Warm s.shapeCache using enc1 with both templates learned.
	s := &templateV1JSONStreamEncoder{}
	var enc1 TemplateV1Encoder
	enc1.learnTemplateV1Templates(nil, []templateV1LearnedTemplate{
		{hash: rootRec.hash, id: 1},
		{hash: nestedRec.hash, id: 2},
	})
	if _, err := s.encodeDocument(raw, &enc1); err != nil {
		t.Fatalf("warm encodeDocument: %v", err)
	}

	cases := []struct {
		name string
		ids  []templateV1LearnedTemplate
	}{
		{
			name: "missing_nested_id",
			ids:  []templateV1LearnedTemplate{{hash: rootRec.hash, id: 7}},
		},
		{
			name: "missing_root_id",
			ids:  []templateV1LearnedTemplate{{hash: nestedRec.hash, id: 9}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var enc TemplateV1Encoder
			enc.learnTemplateV1Templates(nil, tc.ids)

			// Direct storedMode must return ok=false, err=nil on s.shapeCache hit with id==0.
			if _, ok, err := s.encodeDocumentDirectStored(raw, &enc); err != nil || ok {
				t.Fatalf("encodeDocumentDirectStored = (ok=%v, err=%v), want (false, nil)", ok, err)
			}
			if enc.shapeCache != nil {
				t.Fatalf("expected s.shapeCache hit to avoid allocating enc.shapeCache")
			}

			// Full encodeDocument must fall back to hash mode matching legacy output.
			got, err := s.encodeDocument(raw, &enc)
			if err != nil {
				t.Fatalf("encodeDocument fallback: %v", err)
			}
			var encLegacy TemplateV1Encoder
			encLegacy.learnTemplateV1Templates(nil, tc.ids)
			want, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&encLegacy, raw)
			if err != nil {
				t.Fatalf("legacy fallback: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("fallback output mismatch vs legacy")
			}
			if enc.shapeCache != nil {
				t.Fatalf("expected fallback hash-mode encode to also hit s.shapeCache without allocating enc.shapeCache")
			}
		})
	}

	// Double miss in storedMode with missing nested ID must still return ok=false
	// and populate s.shapeCache for the nested shape (parsed before root) so the
	// subsequent hash-mode encode hits it.
	cold := &templateV1JSONStreamEncoder{}
	var encCold TemplateV1Encoder
	encCold.learnTemplateV1Templates(nil, []templateV1LearnedTemplate{{hash: rootRec.hash, id: 3}})
	if _, ok, err := cold.encodeDocumentDirectStored(raw, &encCold); err != nil || ok {
		t.Fatalf("cold encodeDocumentDirectStored = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
	if encCold.shapeCache == nil || encCold.shapeCache.count == 0 {
		t.Fatalf("expected double miss to populate encCold.shapeCache")
	}
	nestedFP := shapeFingerprintForFields([]string{"b"})
	if _, hit := cold.shapeCache.lookup(cold, []byte("b"), []templateV1StreamFieldEntry{{keyStart: 0, keyLen: 1}}, nestedFP); !hit {
		t.Fatalf("expected double miss in storedMode to also populate s.shapeCache for nested shape")
	}
}

func TestTemplateV1StreamShapeCacheCopiedEncoderDetachment(t *testing.T) {
	raw := []byte(`{"a":{"b":1}}`)

	rootRec, err := buildTemplateV1Record([]string{"a"})
	if err != nil {
		t.Fatalf("build root record: %v", err)
	}
	nestedRec, err := buildTemplateV1Record([]string{"b"})
	if err != nil {
		t.Fatalf("build nested record: %v", err)
	}

	// Warm enc1.shapeCache on s1.
	s1 := &templateV1JSONStreamEncoder{}
	var enc1 TemplateV1Encoder
	enc1.learnTemplateV1Templates(nil, []templateV1LearnedTemplate{
		{hash: rootRec.hash, id: 1},
		{hash: nestedRec.hash, id: 2},
	})
	doc1, err := s1.encodeDocument(raw, &enc1)
	if err != nil {
		t.Fatalf("enc1 encodeDocument: %v", err)
	}
	want1, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&enc1, raw)
	if err != nil {
		t.Fatalf("legacy enc1: %v", err)
	}
	if !bytes.Equal(doc1, want1) {
		t.Fatalf("enc1 mismatch")
	}
	origCache := enc1.shapeCache
	if origCache == nil || origCache.owner != &enc1 {
		t.Fatalf("expected enc1.shapeCache to be owned by &enc1")
	}

	// Case 1: copied encoder on a warm stream hits s1.shapeCache without mutating
	// enc1's cache or leaking enc1's learned IDs.
	encWarmCopy := enc1
	encWarmCopy.ids = map[[32]byte]uint64{
		rootRec.hash:   11,
		nestedRec.hash: 250,
	}
	docWarmCopy, err := s1.encodeDocument(raw, &encWarmCopy)
	if err != nil {
		t.Fatalf("encWarmCopy encodeDocument: %v", err)
	}
	wantWarmCopy, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&encWarmCopy, raw)
	if err != nil {
		t.Fatalf("legacy encWarmCopy: %v", err)
	}
	if !bytes.Equal(docWarmCopy, wantWarmCopy) {
		t.Fatalf("encWarmCopy mismatch: leaked enc1 IDs")
	}
	if encWarmCopy.shapeCache != origCache {
		t.Fatalf("expected warm s.shapeCache hit to avoid allocating a detached cache")
	}

	// Case 2: copied encoder on a cold stream misses both caches and detaches
	// into its own templateV1EncoderShapeCache owned by &encColdCopy.
	s2 := &templateV1JSONStreamEncoder{}
	encColdCopy := enc1
	encColdCopy.ids = map[[32]byte]uint64{
		rootRec.hash:   22,
		nestedRec.hash: 350,
	}
	docColdCopy, err := s2.encodeDocument(raw, &encColdCopy)
	if err != nil {
		t.Fatalf("encColdCopy encodeDocument: %v", err)
	}
	wantColdCopy, err := encodeTemplateV1DocumentJSONLegacyWithEncoder(&encColdCopy, raw)
	if err != nil {
		t.Fatalf("legacy encColdCopy: %v", err)
	}
	if !bytes.Equal(docColdCopy, wantColdCopy) {
		t.Fatalf("encColdCopy mismatch: leaked enc1 IDs")
	}
	if encColdCopy.shapeCache == nil || encColdCopy.shapeCache == origCache || encColdCopy.shapeCache.owner != &encColdCopy {
		t.Fatalf("expected cold copy to detach into its own shapeCache owned by &encColdCopy")
	}
	if enc1.shapeCache != origCache || origCache.owner != &enc1 {
		t.Fatalf("expected enc1.shapeCache ownership to remain unchanged")
	}

	// Re-encoding on enc1 must still match enc1's IDs.
	doc1Again, err := s2.encodeDocument(raw, &enc1)
	if err != nil {
		t.Fatalf("enc1 re-encode: %v", err)
	}
	if !bytes.Equal(doc1Again, want1) {
		t.Fatalf("enc1 re-encode corrupted by copies")
	}
}

func TestTemplateV1StreamShapeCacheCollisionAndCaps(t *testing.T) {
	// 1. Fingerprint collision must be rejected by exact field-name matching.
	raw := []byte(`{"alpha":1,"beta":2}`)
	trueFields := []string{"alpha", "beta"}
	fp := shapeFingerprintForFields(trueFields)
	decoyRec, err := buildTemplateV1Record([]string{"decoy_a", "decoy_b"})
	if err != nil {
		t.Fatalf("build decoy record: %v", err)
	}
	s := &templateV1JSONStreamEncoder{}
	s.shapeCache.insert(fp, decoyRec, []string{"decoy_a", "decoy_b"})

	var enc TemplateV1Encoder
	got, err := s.encodeDocument(raw, &enc)
	if err != nil {
		t.Fatalf("encodeDocument with colliding fingerprint: %v", err)
	}
	want, err := encodeTemplateV1DocumentJSONLegacy(raw)
	if err != nil {
		t.Fatalf("legacy encodeDocument: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("fingerprint collision returned decoy record")
	}
	if enc.shapeCache == nil || enc.shapeCache.count != 1 {
		t.Fatalf("expected collision miss to populate enc.shapeCache")
	}

	// 2. Empty and NUL-byte keys must be rejected ahead of cache lookup.
	emptyFP := shapeFingerprintForFields([]string{""})
	s.shapeCache.insert(emptyFP, decoyRec, []string{""})
	if _, err := s.encodeDocument([]byte(`{"":1}`), &enc); err == nil {
		t.Fatalf("expected empty field name to be rejected before cache lookup")
	}
	nulFP := shapeFingerprintForFields([]string{"a\x00b"})
	s.shapeCache.insert(nulFP, decoyRec, []string{"a\x00b"})
	if _, err := s.encodeDocument([]byte("{\"a\\u0000b\":1}"), &enc); err == nil {
		t.Fatalf("expected NUL field name to be rejected before cache lookup")
	}

	// 3. Records exceeding templateV1StreamMaxCachedRecordRawLen (4096B) must
	// not be retained in either s.shapeCache or enc.shapeCache.
	var bigBuf bytes.Buffer
	bigBuf.WriteByte('{')
	bigFields := make([]string, 250)
	for i := range bigFields {
		if i > 0 {
			bigBuf.WriteByte(',')
		}
		name := fmt.Sprintf("oversized_field_%04d_xx", i)
		bigFields[i] = name
		fmt.Fprintf(&bigBuf, "%q:%d", name, i)
	}
	bigBuf.WriteByte('}')
	bigRec, err := buildTemplateV1Record(bigFields)
	if err != nil {
		t.Fatalf("build big record: %v", err)
	}
	if len(bigRec.raw) <= templateV1StreamMaxCachedRecordRawLen {
		t.Fatalf("expected big record raw len > %d, got %d", templateV1StreamMaxCachedRecordRawLen, len(bigRec.raw))
	}

	sBig := &templateV1JSONStreamEncoder{}
	var encBig TemplateV1Encoder
	bigGot, err := sBig.encodeDocument(bigBuf.Bytes(), &encBig)
	if err != nil {
		t.Fatalf("encode big document: %v", err)
	}
	bigWant, err := encodeTemplateV1DocumentJSONLegacy(bigBuf.Bytes())
	if err != nil {
		t.Fatalf("legacy big document: %v", err)
	}
	if !bytes.Equal(bigGot, bigWant) {
		t.Fatalf("big document mismatch vs legacy")
	}
	if encBig.shapeCache == nil || encBig.shapeCache.count != 0 || encBig.shapeCache.retainedBytes != 0 {
		t.Fatalf("expected oversized record not to be inserted into enc.shapeCache, got %+v", encBig.shapeCache)
	}
	for setIdx := range sBig.shapeCache.sets {
		for way := range sBig.shapeCache.sets[setIdx] {
			if sBig.shapeCache.sets[setIdx][way].valid {
				t.Fatalf("expected oversized record not to be inserted into s.shapeCache (set %d way %d)", setIdx, way)
			}
		}
	}

	// 4. Records at <= 4096B raw length must be cached in s.shapeCache.
	var okBuf bytes.Buffer
	okBuf.WriteByte('{')
	okFields := make([]string, 120)
	for i := range okFields {
		if i > 0 {
			okBuf.WriteByte(',')
		}
		name := fmt.Sprintf("f_%04d", i)
		okFields[i] = name
		fmt.Fprintf(&okBuf, "%q:%d", name, i)
	}
	okBuf.WriteByte('}')
	okRec, err := buildTemplateV1Record(okFields)
	if err != nil {
		t.Fatalf("build ok record: %v", err)
	}
	if len(okRec.raw) > templateV1StreamMaxCachedRecordRawLen {
		t.Fatalf("expected ok record raw len <= %d, got %d", templateV1StreamMaxCachedRecordRawLen, len(okRec.raw))
	}
	sOK := &templateV1JSONStreamEncoder{}
	var encOK1 TemplateV1Encoder
	if _, err := sOK.encodeDocument(okBuf.Bytes(), &encOK1); err != nil {
		t.Fatalf("encode ok document 1: %v", err)
	}
	var encOK2 TemplateV1Encoder
	if _, err := sOK.encodeDocument(okBuf.Bytes(), &encOK2); err != nil {
		t.Fatalf("encode ok document 2: %v", err)
	}
	if encOK2.shapeCache != nil {
		t.Fatalf("expected <=4096B record to hit s.shapeCache for fresh encOK2")
	}
}

func TestTemplateV1StreamShapeCacheZeroAllocFreshEncoderLookup(t *testing.T) {
	doc := testBlueskyJetstreamJSON(0)
	s := &templateV1JSONStreamEncoder{}
	var warmup TemplateV1Encoder
	if _, err := s.encodeDocument(doc, &warmup); err != nil {
		t.Fatalf("warmup encodeDocument: %v", err)
	}

	allocs := testing.AllocsPerRun(100, func() {
		var enc TemplateV1Encoder
		out, err := s.encodeDocument(doc, &enc)
		if err != nil {
			t.Fatalf("encodeDocument: %v", err)
		}
		if enc.shapeCache != nil {
			t.Fatalf("expected fresh encoder to hit s.shapeCache without allocating enc.shapeCache")
		}
		templateV1StreamBenchSink = out
	})
	t.Logf("fresh-encoder warm s.shapeCache allocs/op = %.2f", allocs)
}

func BenchmarkTemplateV1StreamShapeCache(b *testing.B) {
	const corpusSize = 64
	docs := make([][]byte, corpusSize)
	for i := 0; i < corpusSize; i++ {
		docs[i] = testBlueskyJetstreamJSON(i)
	}

	b.Run("FreshEncoderPerDoc", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(docs[0])))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var enc TemplateV1Encoder
			out, err := enc.EncodeDocumentJSON(docs[i&(corpusSize-1)])
			if err != nil {
				b.Fatalf("fresh encoder encode: %v", err)
			}
			templateV1StreamBenchSink = out
		}
	})

	b.Run("FreshEncoderPerDocStoredIDs", func(b *testing.B) {
		var seedEnc TemplateV1Encoder
		seed, err := seedEnc.EncodeDocumentJSON(docs[0])
		if err != nil {
			b.Fatalf("seed encode: %v", err)
		}
		_, _, learned, _, err := prepareTemplateV1InsertDocuments([][]byte{seed}, nil, true, true)
		if err != nil {
			b.Fatalf("prepare seed: %v", err)
		}
		sharedIDs := make(map[[32]byte]uint64, len(learned))
		for _, lt := range learned {
			sharedIDs[lt.hash] = lt.id
		}

		b.ReportAllocs()
		b.SetBytes(int64(len(docs[0])))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			enc := TemplateV1Encoder{ids: sharedIDs}
			out, err := enc.EncodeDocumentJSON(docs[i&(corpusSize-1)])
			if err != nil {
				b.Fatalf("fresh encoder stored encode: %v", err)
			}
			templateV1StreamBenchSink = out
		}
	})

	b.Run("ReusedEncoderLearnedTD1D", func(b *testing.B) {
		var enc TemplateV1Encoder
		seed, err := enc.EncodeDocumentJSON(docs[0])
		if err != nil {
			b.Fatalf("seed encode: %v", err)
		}
		_, _, learned, _, err := prepareTemplateV1InsertDocuments([][]byte{seed}, nil, true, true)
		if err != nil {
			b.Fatalf("prepare seed: %v", err)
		}
		enc.learnTemplateV1Templates(nil, learned)

		b.ReportAllocs()
		b.SetBytes(int64(len(docs[0])))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err := enc.EncodeDocumentJSON(docs[i&(corpusSize-1)])
			if err != nil {
				b.Fatalf("reused encoder encode: %v", err)
			}
			templateV1StreamBenchSink = out
		}
	})
}
