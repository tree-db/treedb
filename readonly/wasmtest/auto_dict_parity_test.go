package wasmtest

import (
	"bytes"
	"compress/gzip"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/readonly"
)

//go:embed testdata/auto_dict_fixture.json
var autoDictFixtureJSON []byte

type fixtureDoc struct {
	DictID      uint64            `json:"dict_id"`
	LZ4DictTag  uint8             `json:"lz4_dict_tag"`
	ZSTDDictTag uint8             `json:"zstd_dict_tag"`
	NonDictTag  uint8             `json:"non_dict_tag"`
	FormatJSON  string            `json:"format_json,omitempty"`
	IndexDBGZ   string            `json:"index_db_gz_b64"`
	SegmentPath string            `json:"segment_path"`
	SegmentData string            `json:"segment_b64"`
	Expected    map[string]string `json:"expected"`
}

func TestAutoDictionaryReaderParity(t *testing.T) {
	mountNodeTestFS(t)
	var doc fixtureDoc
	if err := json.Unmarshal(autoDictFixtureJSON, &doc); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if doc.DictID == 0 || doc.LZ4DictTag != 2 || doc.ZSTDDictTag != 0 {
		t.Fatalf("unexpected fixture tags: dictID=%d lz4Tag=%d zstdTag=%d", doc.DictID, doc.LZ4DictTag, doc.ZSTDDictTag)
	}
	idxGZ, err := base64.StdEncoding.DecodeString(doc.IndexDBGZ)
	if err != nil {
		t.Fatalf("decode index_db_gz_b64: %v", err)
	}
	gzr, err := gzip.NewReader(bytes.NewReader(idxGZ))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	idxBytes, err := io.ReadAll(gzr)
	_ = gzr.Close()
	if err != nil {
		t.Fatalf("gzip ReadAll: %v", err)
	}
	segBytes, err := base64.StdEncoding.DecodeString(doc.SegmentData)
	if err != nil {
		t.Fatalf("decode segment_b64: %v", err)
	}

	writeBase := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "index.db"), idxBytes, 0o600); err != nil {
			t.Fatalf("WriteFile(index.db): %v", err)
		}
		if doc.FormatJSON != "" {
			if err := os.WriteFile(filepath.Join(dir, "format.json"), []byte(doc.FormatJSON), 0o600); err != nil {
				t.Fatalf("WriteFile(format.json): %v", err)
			}
		}
		return dir
	}

	t.Run("local", func(t *testing.T) {
		dir := writeBase(t)
		segFull := filepath.Join(dir, filepath.FromSlash(doc.SegmentPath))
		if err := os.MkdirAll(filepath.Dir(segFull), 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(segFull, segBytes, 0o600); err != nil {
			t.Fatalf("WriteFile(segment): %v", err)
		}
		rdb, err := readonly.Open(readonly.Options{Dir: dir, VerifyChecksums: true, RequireLatestRoot: true})
		if err != nil {
			t.Fatalf("readonly.Open: %v", err)
		}
		defer func() { _ = rdb.Close() }()
		for pass := 0; pass < 2; pass++ {
			for k, want := range doc.Expected {
				got, err := rdb.Get([]byte(k))
				if err != nil {
					t.Fatalf("pass=%d Get(%q): %v", pass, k, err)
				}
				if string(got) != want {
					t.Fatalf("pass=%d Get(%q) mismatch: got len=%d want len=%d", pass, k, len(got), len(want))
				}
			}
		}
	})

	t.Run("remote_reader_at", func(t *testing.T) {
		dir := writeBase(t)
		rdb, err := readonly.Open(readonly.Options{
			Dir:               dir,
			VerifyChecksums:   true,
			RequireLatestRoot: true,
			RemoteSegments: []readonly.RemoteSegment{{
				Path:   doc.SegmentPath,
				Size:   int64(len(segBytes)),
				Reader: bytes.NewReader(segBytes),
			}},
		})
		if err != nil {
			t.Fatalf("readonly.Open(remote): %v", err)
		}
		defer func() { _ = rdb.Close() }()
		for k, want := range doc.Expected {
			got, err := rdb.Get([]byte(k))
			if err != nil {
				t.Fatalf("remote Get(%q): %v", k, err)
			}
			if string(got) != want {
				t.Fatalf("remote Get(%q) mismatch", k)
			}
		}
	})
}
