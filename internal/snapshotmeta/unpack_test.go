package snapshotmeta

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/tree-db/compress/zstd"
)

func testValidateRelPath(rel string) (string, error) {
	trimmed := strings.TrimSpace(strings.ReplaceAll(rel, "\\", "/"))
	if trimmed == "" || strings.HasPrefix(trimmed, "/") {
		return "", fmt.Errorf("unsafe relative path %q", rel)
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("unsafe relative path %q", rel)
	}
	return cleaned, nil
}

type tarSpecEntry struct {
	name     string
	typeflag byte
	body     []byte
}

func buildTarBytes(t testing.TB, entries []tarSpecEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range entries {
		tf := e.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: tf,
			Mode:     0o644,
			Size:     int64(len(e.body)),
		}
		if tf == tar.TypeDir {
			hdr.Mode = 0o755
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("tar WriteHeader(%q): %v", e.name, err)
		}
		if tf == tar.TypeReg || tf == tar.TypeRegA {
			if _, err := tw.Write(e.body); err != nil {
				t.Fatalf("tar Write(%q): %v", e.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar Close: %v", err)
	}
	return buf.Bytes()
}

func compressZstd(t testing.TB, raw []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	zw, err := zstd.NewWriter(&out, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	if _, err := zw.Write(raw); err != nil {
		_ = zw.Close()
		t.Fatalf("zstd Write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zstd Close: %v", err)
	}
	return out.Bytes()
}

func compressGzip(t testing.TB, raw []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	gw := gzip.NewWriter(&out)
	if _, err := gw.Write(raw); err != nil {
		_ = gw.Close()
		t.Fatalf("gzip Write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip Close: %v", err)
	}
	return out.Bytes()
}

func buildRealisticMetaEntries() []tarSpecEntry {
	entries := []tarSpecEntry{
		{name: "index.db", body: bytes.Repeat([]byte("TREEDB-INDEX-PAGE-HEADER-0123456789ABCDEF"), 2048)},
		{name: "MANIFEST", body: []byte(`{"version":1,"snapshot":"meta-test"}`)},
		{name: "empty.marker", body: nil},
		{name: "leaf_vlog", typeflag: tar.TypeDir},
		{name: "value_vlog", typeflag: tar.TypeDir},
		{name: "collections/docs", typeflag: tar.TypeDir},
	}
	for i := 0; i < 10; i++ {
		entries = append(entries, tarSpecEntry{
			name: fmt.Sprintf("leaf_vlog/gen-%04d.json", i),
			body: bytes.Repeat([]byte(fmt.Sprintf(`{"gen":%d,"sealed":true,"keys":4096}`+"\n", i)), 64),
		})
	}
	for i := 0; i < 8; i++ {
		entries = append(entries, tarSpecEntry{
			name: fmt.Sprintf("value_vlog/meta-%04d.json", i),
			body: bytes.Repeat([]byte(fmt.Sprintf(`{"seg":%d,"bytes":1048576,"crc":3735928559}`+"\n", i)), 48),
		})
	}
	for i := 0; i < 6; i++ {
		entries = append(entries, tarSpecEntry{
			name: fmt.Sprintf("collections/docs/part-%04d.meta", i),
			body: bytes.Repeat([]byte(fmt.Sprintf("col-meta-part-%04d-payload-", i)), 128),
		})
	}
	return entries
}

func verifyExtractedEntries(t *testing.T, dstDir string, entries []tarSpecEntry) {
	t.Helper()
	for _, e := range entries {
		target := filepath.Join(dstDir, filepath.FromSlash(e.name))
		if e.typeflag == tar.TypeDir {
			info, err := os.Stat(target)
			if err != nil {
				t.Fatalf("stat dir %q: %v", e.name, err)
			}
			if !info.IsDir() {
				t.Fatalf("expected %q to be a directory", e.name)
			}
			continue
		}
		got, err := os.ReadFile(target)
		if err != nil {
			t.Fatalf("read extracted %q: %v", e.name, err)
		}
		if !bytes.Equal(got, e.body) {
			t.Fatalf("content mismatch for %q: got %d bytes, want %d bytes", e.name, len(got), len(e.body))
		}
	}
}

func TestUnpack_ConcurrentPooledZstd(t *testing.T) {
	entries := buildRealisticMetaEntries()
	archive := compressZstd(t, buildTarBytes(t, entries))

	const (
		goroutines = 32
		iters      = 4
	)
	baseDir := t.TempDir()
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines*iters)

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				dst := filepath.Join(baseDir, fmt.Sprintf("g%02d-i%02d", gid, i))
				if err := Unpack(context.Background(), archive, dst, false, 64<<20, testValidateRelPath); err != nil {
					errCh <- fmt.Errorf("goroutine %d iter %d: %w", gid, i, err)
					return
				}
				for _, e := range entries {
					if e.typeflag == tar.TypeDir {
						continue
					}
					got, err := os.ReadFile(filepath.Join(dst, filepath.FromSlash(e.name)))
					if err != nil {
						errCh <- fmt.Errorf("goroutine %d iter %d read %q: %w", gid, i, e.name, err)
						return
					}
					if !bytes.Equal(got, e.body) {
						errCh <- fmt.Errorf("goroutine %d iter %d mismatch %q", gid, i, e.name)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestUnpack_CorruptZstdEvictsDecoderAndSubsequentUnpacksSucceed(t *testing.T) {
	entries := buildRealisticMetaEntries()
	validTar := buildTarBytes(t, entries)
	validArchive := compressZstd(t, validTar)

	// Prime the pool with valid decoders first.
	for i := 0; i < 4; i++ {
		dst := filepath.Join(t.TempDir(), fmt.Sprintf("prime-%d", i))
		if err := Unpack(context.Background(), validArchive, dst, false, 64<<20, testValidateRelPath); err != nil {
			t.Fatalf("prime Unpack %d: %v", i, err)
		}
	}

	// Corrupt zstd payloads: invalid magic, truncated frame, bit-flipped middle,
	// valid zstd wrapping corrupt tar, and unpack-limit exceeded.
	corruptedMid := append([]byte(nil), validArchive...)
	corruptedMid[len(corruptedMid)/2] ^= 0xFF
	truncated := validArchive[:len(validArchive)/3]
	corruptTarInValidZstd := compressZstd(t, []byte("not-a-valid-tar-header-payload"))

	badCases := []struct {
		name  string
		data  []byte
		limit int64
	}{
		{name: "invalid_magic", data: []byte("not-zstd-at-all"), limit: 64 << 20},
		{name: "truncated_frame", data: truncated, limit: 64 << 20},
		{name: "corrupted_mid_frame", data: corruptedMid, limit: 64 << 20},
		{name: "corrupt_tar_stream", data: corruptTarInValidZstd, limit: 64 << 20},
		{name: "unpack_limit_exceeded", data: validArchive, limit: 16},
	}

	for _, tc := range badCases {
		dst := filepath.Join(t.TempDir(), tc.name)
		if err := Unpack(context.Background(), tc.data, dst, false, tc.limit, testValidateRelPath); err == nil {
			t.Fatalf("expected error for bad case %s, got nil", tc.name)
		}
	}

	// Verify pool remains completely healthy under concurrent valid unpacks after eviction.
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	baseDir := t.TempDir()
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			dst := filepath.Join(baseDir, fmt.Sprintf("after-%02d", gid))
			if err := Unpack(context.Background(), validArchive, dst, false, 64<<20, testValidateRelPath); err != nil {
				errCh <- fmt.Errorf("post-corrupt unpack %d: %w", gid, err)
				return
			}
			got, err := os.ReadFile(filepath.Join(dst, "index.db"))
			if err != nil {
				errCh <- fmt.Errorf("post-corrupt read %d: %w", gid, err)
				return
			}
			if !bytes.Equal(got, entries[0].body) {
				errCh <- fmt.Errorf("post-corrupt mismatch %d", gid)
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestUnpack_CreatesNonExistentDstDir(t *testing.T) {
	entries := []tarSpecEntry{
		{name: "index.db", body: []byte("root-level-index-payload")},
		{name: "nested/a/b/meta.json", body: []byte(`{"ok":true}`)},
	}
	archive := compressZstd(t, buildTarBytes(t, entries))

	// Pass a dstDir that does NOT exist yet on disk (caller like readonly/remote).
	dstDir := filepath.Join(t.TempDir(), "uncreated-parent", "uncreated-dst")
	if _, err := os.Stat(dstDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected dstDir to not exist initially, stat err=%v", err)
	}
	if err := Unpack(context.Background(), archive, dstDir, false, 64<<20, testValidateRelPath); err != nil {
		t.Fatalf("Unpack into non-existent dstDir: %v", err)
	}
	verifyExtractedEntries(t, dstDir, entries)
}

func TestUnpack_SecurityLimitsAndLegacyGzipPreserved(t *testing.T) {
	entries := []tarSpecEntry{
		{name: "index.db", body: []byte("gzip-legacy-index")},
		{name: "leaf_vlog/gen.json", body: []byte(`{"legacy":true}`)},
	}
	gzipArchive := compressGzip(t, buildTarBytes(t, entries))
	dst := filepath.Join(t.TempDir(), "legacy")
	if err := Unpack(context.Background(), gzipArchive, dst, true, 64<<20, testValidateRelPath); err != nil {
		t.Fatalf("legacy gzip Unpack: %v", err)
	}
	verifyExtractedEntries(t, dst, entries)

	// Path traversal rejected.
	traversalArchive := compressZstd(t, buildTarBytes(t, []tarSpecEntry{
		{name: "../escape.txt", body: []byte("nope")},
	}))
	if err := Unpack(context.Background(), traversalArchive, t.TempDir(), false, 64<<20, testValidateRelPath); err == nil {
		t.Fatal("expected traversal member to fail")
	}

	// Non-local path rejected even if validate is permissive.
	if err := Unpack(context.Background(), traversalArchive, t.TempDir(), false, 64<<20, func(s string) (string, error) {
		return s, nil
	}); err == nil {
		t.Fatal("expected filepath.IsLocal to reject traversal path")
	}

	// Unsupported tar type (symlink) rejected.
	var symBuf bytes.Buffer
	tw := tar.NewWriter(&symBuf)
	if err := tw.WriteHeader(&tar.Header{
		Name:     "link",
		Typeflag: tar.TypeSymlink,
		Linkname: "/etc/passwd",
		Mode:     0o777,
	}); err != nil {
		t.Fatalf("WriteHeader symlink: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("Close symlink tar: %v", err)
	}
	symArchive := compressZstd(t, symBuf.Bytes())
	if err := Unpack(context.Background(), symArchive, t.TempDir(), false, 64<<20, testValidateRelPath); err == nil {
		t.Fatal("expected symlink archive member to be rejected")
	}

	// Cancelled context fails promptly.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	validArchive := compressZstd(t, buildTarBytes(t, entries))
	if err := Unpack(ctx, validArchive, t.TempDir(), false, 64<<20, testValidateRelPath); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func BenchmarkUnpackMetaTarZst(b *testing.B) {
	entries := buildRealisticMetaEntries()
	archive := compressZstd(b, buildTarBytes(b, entries))
	dstDir := b.TempDir()
	ctx := context.Background()

	// Warm one call before measuring steady-state pooled unpack.
	if err := Unpack(ctx, archive, dstDir, false, 64<<20, testValidateRelPath); err != nil {
		b.Fatalf("warmup Unpack: %v", err)
	}

	b.ReportAllocs()
	b.SetBytes(int64(len(archive)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := Unpack(ctx, archive, dstDir, false, 64<<20, testValidateRelPath); err != nil {
			b.Fatalf("Unpack: %v", err)
		}
	}
}
