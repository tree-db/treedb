package remote_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/dictdb"
	"treedb.dev/internal/valuelog"
	"treedb.dev/objstore"
	"treedb.dev/readonly"
	"treedb.dev/readonly/remote"
)

func TestAutoDictionaryReaderParity_Remote(t *testing.T) {
	modes := []struct {
		name         string
		histLen      int
		sampleCount  int
		ptrThreshold int
	}{
		{name: "inline", histLen: 1024, sampleCount: 16, ptrThreshold: 0},
		{name: "chunked", histLen: 8 << 10, sampleCount: 64, ptrThreshold: 0},
		{name: "pointed", histLen: 8 << 10, sampleCount: 64, ptrThreshold: 1},
	}

	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			samples := make([][]byte, m.sampleCount)
			var hist bytes.Buffer
			for i := range samples {
				samples[i] = []byte(fmt.Sprintf(
					`{"$type":"app.bsky.feed.post","createdAt":"2026-04-01T12:%02d:%02d.000Z","langs":["en"],"did":"did:plc:%08x","text":"remote lz4 dict parity sample %06d with repeated json schema fields"}`,
					(i/60)%60, i%60, uint32(i*2654435761), i,
				))
				if hist.Len() < m.histLen {
					hist.Write(samples[i])
				}
			}
			histBytes := hist.Bytes()
			if len(histBytes) > m.histLen {
				histBytes = histBytes[:m.histLen]
			}
			dict, err := zstd.BuildDict(zstd.BuildDictOptions{
				ID:       1,
				Contents: samples,
				History:  histBytes,
				Offsets:  [3]int{1, 4, 8},
				Level:    zstd.SpeedFastest,
			})
			if err != nil || len(dict) == 0 {
				t.Fatalf("zstd.BuildDict: %v", err)
			}

			src := t.TempDir()
			backend, err := db.Open(db.Options{Dir: src})
			if err != nil {
				t.Fatalf("db.Open: %v", err)
			}
			store := dictdb.New(backend)
			store.SetPointerThreshold(m.ptrThreshold)
			dictID, err := store.PutDictBytes(t.Context(), dict)
			if err != nil {
				_ = backend.Close()
				t.Fatalf("PutDictBytes: %v", err)
			}
			if err := store.SetCurrent(t.Context(), dictID); err != nil {
				_ = backend.Close()
				t.Fatalf("SetCurrent: %v", err)
			}
			if err := backend.Checkpoint(); err != nil {
				_ = backend.Close()
				t.Fatalf("Checkpoint(dict): %v", err)
			}
			if err := backend.Close(); err != nil {
				t.Fatalf("Close(dict): %v", err)
			}

			mainDir := src
			if _, err := os.Stat(filepath.Join(src, "maindb", "index.db")); err == nil {
				mainDir = filepath.Join(src, "maindb")
			}
			vlogDir := filepath.Join(mainDir, "value_vlog")
			if err := os.MkdirAll(vlogDir, 0o755); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			segAbs := filepath.Join(vlogDir, "value-l0-000001.log")
			fileID, err := valuelog.EncodeFileID(0, 1)
			if err != nil {
				t.Fatalf("EncodeFileID: %v", err)
			}
			w, err := valuelog.NewWriter(segAbs, fileID)
			if err != nil {
				t.Fatalf("NewWriter: %v", err)
			}
			expected := make(map[string][]byte)
			ptrs := make(map[string]page.ValuePtr)

			// Grouped LZ4 dict frame (tag 2) + ZSTD dict frame (tag 0).
			w.SetDictCodec(valuelog.BlockCodecLZ4)
			lz4Recs := []valuelog.Record{
				{RID: 1, Value: append([]byte(nil), samples[0]...)},
				{RID: 2, Value: append([]byte(nil), samples[1]...)},
			}
			lz4Ptrs, stats, err := w.AppendFrameWithStatsInto(dictID, dict, lz4Recs, make([]page.ValuePtr, len(lz4Recs)))
			if err != nil || !stats.Kept {
				_ = w.Close()
				t.Fatalf("append lz4 dict: stats=%+v err=%v", stats, err)
			}
			for i, rec := range lz4Recs {
				k := fmt.Sprintf("lz4/%d", i)
				expected[k] = rec.Value
				ptrs[k] = lz4Ptrs[i]
			}
			w.SetDictCodec(valuelog.BlockCodecNone)
			zstdRecs := []valuelog.Record{
				{RID: 3, Value: append([]byte(nil), samples[2]...)},
				{RID: 4, Value: append([]byte(nil), samples[3]...)},
			}
			zstdPtrs, zStats, err := w.AppendFrameWithStatsInto(dictID, dict, zstdRecs, make([]page.ValuePtr, len(zstdRecs)))
			if err != nil || !zStats.Kept {
				_ = w.Close()
				t.Fatalf("append zstd dict: stats=%+v err=%v", zStats, err)
			}
			for i, rec := range zstdRecs {
				k := fmt.Sprintf("zstd/%d", i)
				expected[k] = rec.Value
				ptrs[k] = zstdPtrs[i]
			}
			if err := w.Close(); err != nil {
				t.Fatalf("writer Close: %v", err)
			}

			backend2, err := db.Open(db.Options{Dir: src})
			if err != nil {
				t.Fatalf("db.Open(2): %v", err)
			}
			if err := backend2.RegisterValueLogSegment(segAbs, fileID); err != nil {
				_ = backend2.Close()
				t.Fatalf("RegisterValueLogSegment: %v", err)
			}
			if err := backend2.RefreshValueLogSet(); err != nil {
				_ = backend2.Close()
				t.Fatalf("RefreshValueLogSet: %v", err)
			}
			batch := backend2.NewBatch().(*db.Batch)
			for k, p := range ptrs {
				if err := batch.SetPointer([]byte(k), p); err != nil {
					_ = batch.Close()
					_ = backend2.Close()
					t.Fatalf("SetPointer(%q): %v", k, err)
				}
			}
			if err := batch.WriteSync(); err != nil {
				_ = batch.Close()
				_ = backend2.Close()
				t.Fatalf("WriteSync: %v", err)
			}
			_ = batch.Close()
			if err := backend2.Checkpoint(); err != nil {
				_ = backend2.Close()
				t.Fatalf("Checkpoint(2): %v", err)
			}
			if err := backend2.Close(); err != nil {
				t.Fatalf("Close(2): %v", err)
			}

			exported := filepath.Join(t.TempDir(), "exported")
			if _, err := objstore.ExportStatic(t.Context(), src, exported); err != nil {
				t.Fatalf("ExportStatic: %v", err)
			}
			readFile := func(rel string) []byte {
				data, err := os.ReadFile(filepath.Join(exported, rel))
				if err != nil {
					t.Fatalf("ReadFile(%s): %v", rel, err)
				}
				return data
			}
			var manifest map[string]any
			if err := json.Unmarshal(readFile("manifest.json"), &manifest); err != nil {
				t.Fatalf("Unmarshal manifest: %v", err)
			}
			objects := map[string][]byte{}
			for _, raw := range manifest["remote_segments"].([]any) {
				seg := raw.(map[string]any)
				data := make([]byte, 256<<10)
				copy(data, readFile(seg["object_key"].(string)))
				digest := fmt.Sprintf("%x", sha256.Sum256(data))
				key := "objects/" + digest[:2] + "/" + digest + "/" + filepath.Base(seg["path"].(string))
				seg["bytes"], seg["sha256"], seg["object_key"] = len(data), digest, key
				objects["/"+key] = data
			}
			manifestBytes, err := json.Marshal(manifest)
			if err != nil {
				t.Fatalf("Marshal manifest: %v", err)
			}
			meta := manifest["meta_file"].(string)
			objects["/manifest.json"] = manifestBytes
			objects["/"+meta] = readFile(meta)

			var rangeCalls atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, ok := objects[r.URL.Path]
				if !ok {
					http.NotFound(w, r)
					return
				}
				if r.URL.Path == "/manifest.json" || r.URL.Path == "/"+meta {
					_, _ = w.Write(data)
					return
				}
				if r.Header.Get("Range") != "" {
					rangeCalls.Add(1)
				}
				http.ServeContent(w, r, "seg", time.Time{}, bytes.NewReader(data))
			}))
			defer srv.Close()

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			sess, err := remote.OpenSession(ctx, remote.Options{
				ManifestURL: srv.URL + "/manifest.json",
				CacheDir:    t.TempDir(),
				RAMBytes:    4 << 20,
			})
			if err != nil {
				t.Fatalf("remote.OpenSession: %v", err)
			}
			defer func() { _ = sess.Close() }()

			// Cold pass across all keys.
			err = sess.Read(ctx, func(rdb *readonly.DB) error {
				for k, want := range expected {
					got, err := rdb.Get([]byte(k))
					if err != nil {
						return fmt.Errorf("cold Get(%q): %w", k, err)
					}
					if !bytes.Equal(got, want) {
						return fmt.Errorf("cold Get(%q) mismatch", k)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			afterCold := rangeCalls.Load()
			if afterCold == 0 {
				t.Fatalf("expected non-zero short range reads on cold pass")
			}

			// Warm pass must issue zero extra range reads.
			err = sess.Read(ctx, func(rdb *readonly.DB) error {
				for k, want := range expected {
					got, err := rdb.Get([]byte(k))
					if err != nil {
						return fmt.Errorf("warm Get(%q): %w", k, err)
					}
					if !bytes.Equal(got, want) {
						return fmt.Errorf("warm Get(%q) mismatch", k)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if got := rangeCalls.Load(); got != afterCold {
				t.Fatalf("warm pass issued %d extra range reads (before=%d after=%d)", got-afterCold, afterCold, got)
			}
		})
	}
}
