package collections

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"

	treedb "treedb.dev"
)

type textCmdWALModelDoc struct {
	Title string `json:"title"`
	Body  string `json:"body"`
}

func runNativeTextCommandWALReplaySequence(t *testing.T, format DocumentFormat, profile treedb.Profile, ops []byte) {
	t.Helper()
	if len(ops) == 0 {
		return
	}
	dir := t.TempDir()
	openStoreAt := func(storeDir string, create bool) (*treedb.DB, *CollectionManager, *Collection) {
		t.Helper()
		opts := treedb.OptionsForSemantic(profile, storeDir)
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			t.Fatalf("native backend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		if create {
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "fuzz_docs",
				Options: CollectionOptions{
					DocumentFormat: format,
				},
			}); err != nil {
				_ = mgr.Close()
				_ = owner.Close()
				t.Fatalf("CreateCollection: %v", err)
			}
		}
		col, err := mgr.OpenCollection("fuzz_docs")
		if err != nil {
			_ = mgr.Close()
			_ = owner.Close()
			t.Fatalf("OpenCollection: %v", err)
		}
		return owner, mgr, col
	}
	openStore := func(create bool) (*treedb.DB, *CollectionManager, *Collection) {
		return openStoreAt(dir, create)
	}

	encodeDoc := func(doc textCmdWALModelDoc) []byte {
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if format == DocumentFormatTemplateV1 {
			encoded, err := EncodeTemplateV1DocumentJSON(raw)
			if err != nil {
				t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
			}
			return encoded
		}
		return raw
	}

	vocab := []string{"alpha", "beta", "gamma", "delta", "treedb", "storage", "engine", "query"}
	analyzers := []TextAnalyzer{TextAnalyzerSimple, TextAnalyzerCode, TextAnalyzerSplitByNonAlpha}
	indexNames := []string{"idx_a", "idx_b", "idx_c"}

	modelDocs := make(map[string]textCmdWALModelDoc)
	modelIndexes := make(map[string]TextIndexDefinition)

	expectedMatches := func(def TextIndexDefinition, term string) []string {
		var ids []string
		for id, doc := range modelDocs {
			matched := false
			for _, f := range def.Fields {
				var text string
				switch f.Field {
				case "title":
					text = doc.Title
				case "body":
					text = doc.Body
				}
				for _, tok := range strings.Fields(strings.ToLower(text)) {
					if tok == term {
						matched = true
						break
					}
				}
				if matched {
					break
				}
			}
			if matched {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
		return ids
	}

	verifyModel := func(col *Collection, phase string) {
		t.Helper()
		meta := col.Meta()
		if len(meta.TextIndexes) != len(modelIndexes) {
			t.Fatalf("%s: TextIndexes count=%d want=%d (meta=%+v)", phase, len(meta.TextIndexes), len(modelIndexes), meta.TextIndexes)
		}
		for _, def := range meta.TextIndexes {
			wantDef, ok := modelIndexes[def.Name]
			if !ok {
				t.Fatalf("%s: unexpected text index %q in meta", phase, def.Name)
			}
			normalizedWant, err := normalizeTextIndexDefinition(wantDef)
			if err != nil {
				t.Fatalf("%s: normalizeTextIndexDefinition(%s): %v", phase, def.Name, err)
			}
			if def.Analyzer != normalizedWant.Analyzer || def.StorePositions != normalizedWant.StorePositions || !reflect.DeepEqual(def.Fields, normalizedWant.Fields) {
				t.Fatalf("%s: text index %q def=%+v want=%+v", phase, def.Name, def, normalizedWant)
			}
			for _, term := range vocab[:4] {
				resp, err := col.SearchText(TextSearchOptions{IndexName: def.Name, Query: term, TopK: 64})
				if err != nil {
					t.Fatalf("%s: SearchText(%s, %q): %v", phase, def.Name, term, err)
				}
				var got []string
				for _, r := range resp.Results {
					got = append(got, string(r.DocumentID))
				}
				sort.Strings(got)
				want := expectedMatches(normalizedWant, term)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("%s: SearchText(%s, %q) got=%v want=%v", phase, def.Name, term, got, want)
				}
			}
		}
	}

	owner, mgr, col := openStore(true)
	closeCurrent := func() {
		if mgr != nil {
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			mgr = nil
		}
		if owner != nil {
			if err := owner.Close(); err != nil {
				t.Fatalf("owner.Close: %v", err)
			}
			owner = nil
		}
	}
	defer closeCurrent()

	verifyCrashReplayIfUncheckpointed := func(hasPhysicalCheckpoint bool, phase string) {
		t.Helper()
		if hasPhysicalCheckpoint {
			return
		}
		crashDir := t.TempDir()
		copyDirTreeForCrashTest(t, dir, crashDir)
		crashOwner, crashMgr, crashCol := openStoreAt(crashDir, false)
		verifyModel(crashCol, phase+"-crash-wal-replay")
		if err := crashMgr.Close(); err != nil {
			t.Fatalf("%s crashMgr.Close: %v", phase, err)
		}
		if err := crashOwner.Close(); err != nil {
			t.Fatalf("%s crashOwner.Close: %v", phase, err)
		}
	}

	hasPhysicalCheckpoint := false
	maxSteps := len(ops)
	if maxSteps > 28 {
		maxSteps = 28
	}
	for i := 0; i < maxSteps; i++ {
		b := ops[i]
		docID := fmt.Sprintf("d%d", b%6)
		switch b % 7 {
		case 0, 1: // Put/Update document
			t1 := vocab[int(b>>3)%len(vocab)]
			t2 := vocab[int((b>>1)+byte(i))%len(vocab)]
			doc := textCmdWALModelDoc{
				Title: t1 + " " + vocab[i%len(vocab)],
				Body:  t2 + " " + vocab[(int(b)+i)%len(vocab)],
			}
			if _, exists := modelDocs[docID]; exists {
				if _, _, err := col.Update([]byte(docID), func([]byte) ([]byte, bool, error) {
					return encodeDoc(doc), true, nil
				}); err != nil {
					t.Fatalf("step %d Update %s: %v", i, docID, err)
				}
			} else {
				if _, err := col.Insert([]byte(docID), encodeDoc(doc)); err != nil {
					t.Fatalf("step %d Insert %s: %v", i, docID, err)
				}
			}
			modelDocs[docID] = doc
		case 2: // Delete document
			if _, exists := modelDocs[docID]; exists {
				if err := col.Delete([]byte(docID)); err != nil {
					t.Fatalf("step %d Delete %s: %v", i, docID, err)
				}
				delete(modelDocs, docID)
			}
		case 3: // CreateTextIndex
			name := indexNames[int(b>>3)%len(indexNames)]
			if _, exists := modelIndexes[name]; exists {
				continue
			}
			fields := []TextIndexField{{Field: "title"}, {Field: "body"}}
			if (b>>5)&1 == 1 {
				fields = []TextIndexField{{Field: "title"}}
			}
			def := TextIndexDefinition{
				Name:           name,
				Version:        TextIndexVersionV2,
				Fields:         fields,
				Analyzer:       analyzers[int(b>>4)%len(analyzers)],
				StorePositions: (b>>6)&1 == 1,
			}
			if _, _, err := col.CreateTextIndex(def); err != nil {
				t.Fatalf("step %d CreateTextIndex(%s): %v", i, name, err)
			}
			modelIndexes[name] = def
		case 4: // DropTextIndex
			name := indexNames[int(b>>3)%len(indexNames)]
			if _, exists := modelIndexes[name]; !exists {
				continue
			}
			if _, err := col.DropTextIndex(name); err != nil {
				t.Fatalf("step %d DropTextIndex(%s): %v", i, name, err)
			}
			delete(modelIndexes, name)
		case 5: // Optional Checkpoint
			verifyCrashReplayIfUncheckpointed(hasPhysicalCheckpoint, fmt.Sprintf("step-%d-pre-ckpt", i))
			if err := owner.Checkpoint(); err != nil {
				t.Fatalf("step %d Checkpoint: %v", i, err)
			}
			hasPhysicalCheckpoint = true
		case 6: // Crash-snapshot WAL replay (before first physical checkpoint) + reopen
			verifyCrashReplayIfUncheckpointed(hasPhysicalCheckpoint, fmt.Sprintf("step-%d", i))
			closeCurrent()
			hasPhysicalCheckpoint = true
			owner, mgr, col = openStore(false)
			verifyModel(col, fmt.Sprintf("step-%d-reopen", i))
		}
	}

	// Final crash-snapshot WAL replay (if still uncheckpointed) + reopen verification.
	verifyCrashReplayIfUncheckpointed(hasPhysicalCheckpoint, "final")
	closeCurrent()
	owner, mgr, col = openStore(false)
	verifyModel(col, "final-reopen")
}

func TestNativeTextIndexCommandWAL_FuzzStateMachine(t *testing.T) {
	seeds := [][]byte{
		// Create on empty -> insert -> reopen -> drop -> recreate -> reopen
		{3, 0, 1, 6, 4, 3, 6},
		// Insert -> create -> update -> create 2nd -> drop 1st -> checkpoint -> insert -> reopen
		{0, 8, 3, 1, 11, 4, 5, 16, 6},
		// Multi-index churn without checkpoint
		{0, 1, 3, 11, 19, 2, 12, 6, 4, 3, 27, 6},
	}
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1} {
		for _, profile := range []treedb.Profile{treedb.ProfileCommandWALDurable, treedb.ProfileCommandWALRelaxed} {
			for idx, seed := range seeds {
				t.Run(fmt.Sprintf("%s/%s/seed_%d", format, profile, idx), func(t *testing.T) {
					runNativeTextCommandWALReplaySequence(t, format, profile, seed)
				})
			}
		}
	}
}

func FuzzNativeTextIndexCommandWALReplay(f *testing.F) {
	f.Add([]byte{3, 0, 1, 6, 4, 3, 6}, uint8(0))
	f.Add([]byte{0, 8, 3, 1, 11, 4, 5, 16, 6}, uint8(1))
	f.Add([]byte{0, 1, 3, 11, 19, 2, 12, 6, 4, 3, 27, 6}, uint8(2))
	f.Fuzz(func(t *testing.T, ops []byte, mode uint8) {
		format := DocumentFormatJSON
		if mode&1 == 1 {
			format = DocumentFormatTemplateV1
		}
		profile := treedb.ProfileCommandWALRelaxed
		if mode&2 == 2 {
			profile = treedb.ProfileCommandWALDurable
		}
		runNativeTextCommandWALReplaySequence(t, format, profile, ops)
	})
}
