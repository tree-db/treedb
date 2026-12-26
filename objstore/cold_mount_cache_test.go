package objstore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/objstore"
)

type countingLatencyBackend struct {
	objstore.Backend
	getDelay time.Duration

	mu        sync.Mutex
	getCounts map[string]int64
}

func newCountingLatencyBackend(inner objstore.Backend, getDelay time.Duration) *countingLatencyBackend {
	return &countingLatencyBackend{
		Backend:   inner,
		getDelay:  getDelay,
		getCounts: make(map[string]int64),
	}
}

func (b *countingLatencyBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.mu.Lock()
	b.getCounts[key]++
	b.mu.Unlock()
	if b.getDelay > 0 {
		timer := time.NewTimer(b.getDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	return b.Backend.Get(ctx, key)
}

func (b *countingLatencyBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	if vr, ok := b.Backend.(objstore.VerifiedRangeBackend); ok {
		return vr.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
	}
	data, err := b.Backend.GetRange(ctx, key, offset, length)
	return objstore.RangeResponse{Data: data}, err
}

func (b *countingLatencyBackend) GetCount(key string) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.getCounts[key]
}

func (b *countingLatencyBackend) TotalGets() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	var total int64
	for _, n := range b.getCounts {
		total += n
	}
	return total
}

func publishColdMountFixture(t testing.TB, includeCollection bool) (objstore.Backend, string, *objstore.SnapshotManifest, map[string][]byte, map[string]string) {
	t.Helper()
	ctx := context.Background()
	srcDir := t.TempDir()
	rwOpts := treedb.OptionsFor(treedb.ProfileDurable, srcDir)
	rwOpts.IndexOuterLeavesInValueLog = true
	rwOpts.ValueLog.PointerThreshold = 64

	wantKV := make(map[string][]byte, 64)
	wantDocs := make(map[string]string, 16)

	if includeCollection {
		rwDB, closeRW, err := treedb.OpenBackend(rwOpts)
		if err != nil {
			t.Fatalf("treedb.OpenBackend RW: %v", err)
		}
		mgr := collections.NewCollectionManager(rwDB)
		var colMeta collections.CollectionMeta
		if err := json.Unmarshal([]byte(`{"name":"items","options":{"engine":"row","document_format":"json","primary_layout":"row"}}`), &colMeta); err != nil {
			_ = closeRW()
			t.Fatalf("unmarshal collection meta: %v", err)
		}
		if _, err := mgr.CreateCollection(&colMeta); err != nil {
			_ = closeRW()
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("items")
		if err != nil {
			_ = closeRW()
			t.Fatalf("OpenCollection: %v", err)
		}
		for i := 0; i < 16; i++ {
			id := fmt.Sprintf("item-%04d", i)
			doc := fmt.Sprintf(`{"id":%q,"label":"cold-mount-item-%04d","pad":%q}`, id, i, strings.Repeat("col-payload-", 12))
			wantDocs[id] = doc
			if _, err := col.Insert([]byte(id), []byte(doc)); err != nil {
				_ = closeRW()
				t.Fatalf("Insert %s: %v", id, err)
			}
		}
		if err := closeRW(); err != nil {
			t.Fatalf("closeRW collection setup: %v", err)
		}
	}

	d, err := treedb.Open(rwOpts)
	if err != nil {
		t.Fatalf("treedb.Open RW: %v", err)
	}
	b := d.NewBatch()
	for i := 0; i < 64; i++ {
		k := fmt.Sprintf("cold-kv-%04d", i)
		v := []byte(fmt.Sprintf("cold-val-%04d-%s", i, strings.Repeat("remote-segment-data-", 12)))
		wantKV[k] = v
		if err := b.Set([]byte(k), v); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatalf("batch Set %s: %v", k, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		_ = d.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		_ = d.Close()
		t.Fatalf("batch Close: %v", err)
	}

	backend := objstore.NewMemoryBackend()
	prefix := "coldmount/test"
	manifest, err := objstore.PublishSnapshot(ctx, d, srcDir, backend, prefix, objstore.PublishOptions{
		SnapshotID: "snap-cold-1",
		BlockSize:  16 << 10,
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close RW: %v", err)
	}
	return backend, prefix, manifest, wantKV, wantDocs
}

func TestMetaCacheDir_PathOverlapFailsClosed(t *testing.T) {
	ctx := context.Background()
	rawBackend, prefix, _, _, _ := publishColdMountFixture(t, false)
	counting := newCountingLatencyBackend(rawBackend, 0)

	root := t.TempDir()
	localDir := filepath.Join(root, "mount", "index")
	nestedCache := filepath.Join(localDir, "sub", "cache")
	ancestorCache := filepath.Join(root, "mount")
	symlinkCache := filepath.Join(root, "symlink-to-local")
	archivesSymlinkCache := filepath.Join(root, "archives-symlink-cache")
	if err := os.MkdirAll(nestedCache, 0o755); err != nil {
		t.Fatalf("MkdirAll nestedCache: %v", err)
	}
	if err := os.MkdirAll(archivesSymlinkCache, 0o700); err != nil {
		t.Fatalf("MkdirAll archivesSymlinkCache: %v", err)
	}
	if err := os.Symlink(localDir, symlinkCache); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if err := os.Symlink(localDir, filepath.Join(archivesSymlinkCache, "archives")); err != nil {
		t.Fatalf("Symlink archives -> localDir: %v", err)
	}

	localSentinel := filepath.Join(localDir, "local.sentinel")
	nestedSentinel := filepath.Join(nestedCache, "nested.sentinel")
	ancestorSentinel := filepath.Join(ancestorCache, "ancestor.sentinel")
	for _, p := range []string{localSentinel, nestedSentinel, ancestorSentinel} {
		if err := os.WriteFile(p, []byte("keep-me"), 0o644); err != nil {
			t.Fatalf("WriteFile %s: %v", p, err)
		}
	}

	cases := []struct {
		name         string
		metaCacheDir string
	}{
		{name: "equal", metaCacheDir: localDir},
		{name: "ancestor", metaCacheDir: ancestorCache},
		{name: "nested_child", metaCacheDir: nestedCache},
		{name: "symlink_alias", metaCacheDir: symlinkCache},
		{name: "archives_symlink_into_local", metaCacheDir: archivesSymlinkCache},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := objstore.OpenRemoteSnapshot(ctx, localDir, counting, prefix, objstore.OpenOptions{
				MetaCacheDir: tc.metaCacheDir,
			}); err == nil {
				t.Fatalf("OpenRemoteSnapshot(%s): expected overlap error, got nil", tc.name)
			}
			if _, err := objstore.OpenHybridSnapshot(ctx, localDir, counting, prefix, objstore.OpenOptions{
				MetaCacheDir: tc.metaCacheDir,
			}); err == nil {
				t.Fatalf("OpenHybridSnapshot(%s): expected overlap error, got nil", tc.name)
			}
			if _, err := objstore.OpenRemoteBackend(ctx, localDir, counting, prefix, objstore.OpenOptions{
				MetaCacheDir: tc.metaCacheDir,
			}); err == nil {
				t.Fatalf("OpenRemoteBackend(%s): expected overlap error, got nil", tc.name)
			}
		})
	}

	// Also reject dangling <MetaCacheDir>/archives symlink pointing to an uncreated localIndexDir.
	uncreatedLocal := filepath.Join(root, "future-mount")
	danglingArchivesCache := filepath.Join(root, "dangling-archives-cache")
	if err := os.MkdirAll(danglingArchivesCache, 0o700); err != nil {
		t.Fatalf("MkdirAll danglingArchivesCache: %v", err)
	}
	if err := os.Symlink(uncreatedLocal, filepath.Join(danglingArchivesCache, "archives")); err != nil {
		t.Fatalf("Symlink dangling archives -> uncreatedLocal: %v", err)
	}
	if _, err := objstore.OpenRemoteSnapshot(ctx, uncreatedLocal, counting, prefix, objstore.OpenOptions{
		MetaCacheDir: danglingArchivesCache,
	}); err == nil {
		t.Fatal("OpenRemoteSnapshot(dangling archives symlink): expected overlap error, got nil")
	}

	// Must fail closed before touching disk or hitting backend.
	if got := counting.TotalGets(); got != 0 {
		t.Fatalf("expected 0 backend GETs on overlap rejection, got %d", got)
	}
	for _, p := range []string{localSentinel, nestedSentinel, ancestorSentinel} {
		got, err := os.ReadFile(p)
		if err != nil || string(got) != "keep-me" {
			t.Fatalf("sentinel %s was altered or deleted: data=%q err=%v", p, string(got), err)
		}
	}

	// Sibling path with shared string prefix must NOT be treated as overlapping.
	siblingLocal := filepath.Join(root, "sibling")
	siblingCache := filepath.Join(root, "sibling-cache")
	h, err := objstore.OpenRemoteSnapshot(ctx, siblingLocal, counting, prefix, objstore.OpenOptions{
		MetaCacheDir: siblingCache,
	})
	if err != nil {
		t.Fatalf("non-overlapping sibling prefix failed: %v", err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("close sibling handle: %v", err)
	}

	// On case-insensitive filesystems (e.g. default macOS APFS / Windows NTFS),
	// mixed-case aliases such as Mount vs mount/cache must also be rejected.
	caseRoot := filepath.Join(root, "CaseProbe")
	if err := os.MkdirAll(caseRoot, 0o700); err != nil {
		t.Fatalf("MkdirAll CaseProbe: %v", err)
	}
	infoUpper, err := os.Stat(caseRoot)
	if err != nil {
		t.Fatalf("Stat CaseProbe: %v", err)
	}
	infoLower, lowerErr := os.Stat(filepath.Join(root, "caseprobe"))
	if lowerErr == nil && os.SameFile(infoUpper, infoLower) {
		// Existing mount dir + mixed-case nested cache dir.
		mountUpper := filepath.Join(caseRoot, "Mount")
		if err := os.MkdirAll(mountUpper, 0o700); err != nil {
			t.Fatalf("MkdirAll Mount: %v", err)
		}
		if _, err := objstore.OpenRemoteSnapshot(ctx, mountUpper, counting, prefix, objstore.OpenOptions{
			MetaCacheDir: filepath.Join(caseRoot, "mount", "cache"),
		}); err == nil {
			t.Fatal("expected case-insensitive overlap (Mount vs mount/cache) to fail closed")
		}
		// Uncreated mount dir + mixed-case nested cache dir.
		if _, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(caseRoot, "FutureMount"), counting, prefix, objstore.OpenOptions{
			MetaCacheDir: filepath.Join(caseRoot, "futuremount", "cache"),
		}); err == nil {
			t.Fatal("expected case-insensitive overlap (FutureMount vs futuremount/cache) to fail closed")
		}
	}
}

func TestMetaCacheDir_RejectsUnsupportedArchiveMetaBytes(t *testing.T) {
	ctx := context.Background()
	rawBackend, prefix, manifest, _, _ := publishColdMountFixture(t, false)
	counting := newCountingLatencyBackend(rawBackend, 0)
	metaKey := prefix + "/" + manifest.MetaFile

	hugeManifest := *manifest
	hugeManifest.MetaBytes = math.MaxInt64
	hugeRaw, err := json.Marshal(&hugeManifest)
	if err != nil {
		t.Fatalf("marshal huge manifest: %v", err)
	}
	const hugeKey = "huge-manifest.json"
	if err := rawBackend.Put(ctx, prefix+"/"+hugeKey, hugeRaw, "application/json"); err != nil {
		t.Fatalf("Put huge manifest: %v", err)
	}

	if _, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "idx"), counting, prefix, objstore.OpenOptions{
		ManifestKey:  hugeKey,
		MetaCacheDir: filepath.Join(t.TempDir(), "cache"),
	}); err == nil {
		t.Fatal("expected huge MetaBytes manifest to fail closed before fetching meta archive")
	}
	if got := counting.GetCount(metaKey); got != 0 {
		t.Fatalf("expected 0 meta archive GETs for unsupported MetaBytes, got %d", got)
	}
}

func TestMetaCacheDir_MissHitAndModesIsolation(t *testing.T) {
	ctx := context.Background()
	rawBackend, prefix, manifest, wantKV, wantDocs := publishColdMountFixture(t, true)
	counting := newCountingLatencyBackend(rawBackend, 0)
	metaKey := prefix + "/" + manifest.MetaFile
	cacheDir := filepath.Join(t.TempDir(), "meta-cache")

	// 1. Cold miss via OpenRemoteSnapshot populates <MetaCacheDir>/archives/<sha>.tar.zst (private 0o700/0o600).
	roDir1 := filepath.Join(t.TempDir(), "ro-1")
	h1, err := objstore.OpenRemoteSnapshot(ctx, roDir1, counting, prefix, objstore.OpenOptions{
		MetaCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot miss: %v", err)
	}
	if got := counting.GetCount(metaKey); got != 1 {
		_ = h1.Close()
		t.Fatalf("expected GetCount(%s) == 1 on cold miss, got %d", metaKey, got)
	}
	archivesDir := filepath.Join(cacheDir, "archives")
	cacheFile := filepath.Join(archivesDir, strings.ToLower(manifest.MetaSHA256)+".tar.zst")
	info, err := os.Stat(cacheFile)
	if err != nil {
		_ = h1.Close()
		t.Fatalf("expected cached archive at %s: %v", cacheFile, err)
	}
	if runtime.GOOS != "windows" {
		if cacheDirInfo, statErr := os.Stat(cacheDir); statErr != nil {
			_ = h1.Close()
			t.Fatalf("stat cacheDir: %v", statErr)
		} else if cacheDirInfo.Mode().Perm() != 0o700 {
			_ = h1.Close()
			t.Fatalf("expected cacheDir mode 0700, got %04o", cacheDirInfo.Mode().Perm())
		}
		if archivesInfo, statErr := os.Stat(archivesDir); statErr != nil {
			_ = h1.Close()
			t.Fatalf("stat archivesDir: %v", statErr)
		} else if archivesInfo.Mode().Perm() != 0o700 {
			_ = h1.Close()
			t.Fatalf("expected archivesDir mode 0700, got %04o", archivesInfo.Mode().Perm())
		}
		if info.Mode().Perm() != 0o600 {
			_ = h1.Close()
			t.Fatalf("expected cached archive mode 0600, got %04o", info.Mode().Perm())
		}
	}
	if info.Size() != manifest.MetaBytes {
		_ = h1.Close()
		t.Fatalf("expected cached archive size %d, got %d", manifest.MetaBytes, info.Size())
	}
	for k, wantV := range wantKV {
		got, err := h1.DB.Get([]byte(k))
		if err != nil || !bytes.Equal(got, wantV) {
			_ = h1.Close()
			t.Fatalf("h1 Get(%s): err=%v match=%v", k, err, bytes.Equal(got, wantV))
		}
	}
	if err := h1.Close(); err != nil {
		t.Fatalf("h1 Close: %v", err)
	}

	// 2. Second cold mount into a brand-new localIndexDir hits MetaCacheDir (0 extra meta GETs).
	roDir2 := filepath.Join(t.TempDir(), "ro-2")
	h2, err := objstore.OpenRemoteSnapshot(ctx, roDir2, counting, prefix, objstore.OpenOptions{
		MetaCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot hit: %v", err)
	}
	if got := counting.GetCount(metaKey); got != 1 {
		_ = h2.Close()
		t.Fatalf("expected GetCount(%s) to stay 1 on cache hit, got %d", metaKey, got)
	}
	for k, wantV := range wantKV {
		got, err := h2.DB.Get([]byte(k))
		if err != nil || !bytes.Equal(got, wantV) {
			_ = h2.Close()
			t.Fatalf("h2 Get(%s): err=%v match=%v", k, err, bytes.Equal(got, wantV))
		}
	}
	idxInfo1, err := os.Stat(filepath.Join(roDir1, "index.db"))
	if err != nil {
		_ = h2.Close()
		t.Fatalf("stat roDir1/index.db: %v", err)
	}
	idxInfo2, err := os.Stat(filepath.Join(roDir2, "index.db"))
	if err != nil {
		_ = h2.Close()
		t.Fatalf("stat roDir2/index.db: %v", err)
	}
	if os.SameFile(idxInfo1, idxInfo2) {
		_ = h2.Close()
		t.Fatal("roDir1 and roDir2 must not share index.db inode")
	}
	if err := h2.Close(); err != nil {
		t.Fatalf("h2 Close: %v", err)
	}

	// 3. Cold mount via OpenRemoteBackend hits MetaCacheDir and reads collection rows identically.
	beDir := filepath.Join(t.TempDir(), "backend-ro")
	bh, err := objstore.OpenRemoteBackend(ctx, beDir, counting, prefix, objstore.OpenOptions{
		MetaCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("OpenRemoteBackend hit: %v", err)
	}
	if got := counting.GetCount(metaKey); got != 1 {
		_ = bh.Close()
		t.Fatalf("expected GetCount(%s) to stay 1 after OpenRemoteBackend hit, got %d", metaKey, got)
	}
	mgr := collections.NewCollectionManager(bh.Backend)
	col, err := mgr.OpenCollection("items")
	if err != nil {
		_ = bh.Close()
		t.Fatalf("OpenCollection on remote backend: %v", err)
	}
	for id, wantDoc := range wantDocs {
		got, err := col.Get([]byte(id))
		if err != nil {
			_ = bh.Close()
			t.Fatalf("col.Get(%s): %v", id, err)
		}
		if string(got) != wantDoc {
			_ = bh.Close()
			t.Fatalf("col.Get(%s) mismatch: got %q want %q", id, string(got), wantDoc)
		}
	}
	if err := bh.Close(); err != nil {
		t.Fatalf("bh Close: %v", err)
	}

	// 4. Two OpenHybridSnapshot mounts sharing MetaCacheDir stay 100% physically isolated.
	hybridDirA := filepath.Join(t.TempDir(), "hybrid-a")
	hybridDirB := filepath.Join(t.TempDir(), "hybrid-b")
	ha, err := objstore.OpenHybridSnapshot(ctx, hybridDirA, counting, prefix, objstore.OpenOptions{
		MetaCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("OpenHybridSnapshot A: %v", err)
	}
	defer func() { _ = ha.Close() }()
	hb, err := objstore.OpenHybridSnapshot(ctx, hybridDirB, counting, prefix, objstore.OpenOptions{
		MetaCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("OpenHybridSnapshot B: %v", err)
	}
	defer func() { _ = hb.Close() }()
	if got := counting.GetCount(metaKey); got != 1 {
		t.Fatalf("expected GetCount(%s) to stay 1 after hybrid hits, got %d", metaKey, got)
	}
	hybInfoA, err := os.Stat(filepath.Join(hybridDirA, "index.db"))
	if err != nil {
		t.Fatalf("stat hybridDirA/index.db: %v", err)
	}
	hybInfoB, err := os.Stat(filepath.Join(hybridDirB, "index.db"))
	if err != nil {
		t.Fatalf("stat hybridDirB/index.db: %v", err)
	}
	if os.SameFile(hybInfoA, hybInfoB) {
		t.Fatal("hybridDirA and hybridDirB must not share index.db inode")
	}

	// Mutate mount A: insert hot key, overwrite cold-kv-0000, delete cold-kv-0001.
	batchA := ha.DB.NewBatch()
	if err := batchA.Set([]byte("hot-only-a"), []byte("mutated-in-a")); err != nil {
		t.Fatalf("batchA Set hot: %v", err)
	}
	if err := batchA.Set([]byte("cold-kv-0000"), []byte("overwritten-in-a")); err != nil {
		t.Fatalf("batchA overwrite cold-kv-0000: %v", err)
	}
	if err := batchA.Delete([]byte("cold-kv-0001")); err != nil {
		t.Fatalf("batchA delete cold-kv-0001: %v", err)
	}
	if err := batchA.WriteSync(); err != nil {
		t.Fatalf("batchA WriteSync: %v", err)
	}
	_ = batchA.Close()
	if err := ha.DB.Checkpoint(); err != nil {
		t.Fatalf("ha Checkpoint: %v", err)
	}

	// Verify mount B is completely unaffected by mount A's writes.
	if got, err := hb.DB.Get([]byte("hot-only-a")); err != nil || got != nil {
		t.Fatalf("hybrid B unexpectedly saw mount A hot key: got=%q err=%v", string(got), err)
	}
	if got, err := hb.DB.Get([]byte("cold-kv-0000")); err != nil || !bytes.Equal(got, wantKV["cold-kv-0000"]) {
		t.Fatalf("hybrid B saw mutated cold-kv-0000: got=%q err=%v", string(got), err)
	}
	if got, err := hb.DB.Get([]byte("cold-kv-0001")); err != nil || !bytes.Equal(got, wantKV["cold-kv-0001"]) {
		t.Fatalf("hybrid B lost cold-kv-0001: got=%q err=%v", string(got), err)
	}
}

func TestMetaCacheDir_CorruptCacheSelfHeals(t *testing.T) {
	ctx := context.Background()
	rawBackend, prefix, manifest, wantKV, _ := publishColdMountFixture(t, false)
	counting := newCountingLatencyBackend(rawBackend, 0)
	metaKey := prefix + "/" + manifest.MetaFile
	cacheDir := filepath.Join(t.TempDir(), "meta-cache")
	cacheFile := filepath.Join(cacheDir, "archives", strings.ToLower(manifest.MetaSHA256)+".tar.zst")

	// Initial miss populates cache.
	h1, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "m1"), counting, prefix, objstore.OpenOptions{
		MetaCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("initial mount: %v", err)
	}
	_ = h1.Close()
	if got := counting.GetCount(metaKey); got != 1 {
		t.Fatalf("expected GetCount == 1, got %d", got)
	}

	// Case 1: Same-length bit flip (SHA-256 mismatch).
	origBytes, err := os.ReadFile(cacheFile)
	if err != nil {
		t.Fatalf("ReadFile cacheFile: %v", err)
	}
	flipped := append([]byte(nil), origBytes...)
	flipped[len(flipped)/2] ^= 0xFF
	if err := os.WriteFile(cacheFile, flipped, 0o600); err != nil {
		t.Fatalf("corrupt cacheFile: %v", err)
	}

	h2, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "m2"), counting, prefix, objstore.OpenOptions{
		MetaCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("mount after bit-flip corruption: %v", err)
	}
	if got := counting.GetCount(metaKey); got != 2 {
		_ = h2.Close()
		t.Fatalf("expected GetCount == 2 after SHA-256 self-heal, got %d", got)
	}
	if got, err := h2.DB.Get([]byte("cold-kv-0000")); err != nil || !bytes.Equal(got, wantKV["cold-kv-0000"]) {
		_ = h2.Close()
		t.Fatalf("h2 Get mismatch: err=%v", err)
	}
	_ = h2.Close()

	repaired, err := os.ReadFile(cacheFile)
	if err != nil {
		t.Fatalf("ReadFile repaired cacheFile: %v", err)
	}
	if !bytes.Equal(repaired, origBytes) {
		t.Fatal("expected cacheFile to be atomically repaired to original bytes")
	}

	// Case 2: Truncated file (MetaBytes mismatch).
	if err := os.WriteFile(cacheFile, origBytes[:len(origBytes)/2], 0o600); err != nil {
		t.Fatalf("truncate cacheFile: %v", err)
	}
	h3, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "m3"), counting, prefix, objstore.OpenOptions{
		MetaCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("mount after truncation corruption: %v", err)
	}
	_ = h3.Close()
	if got := counting.GetCount(metaKey); got != 3 {
		t.Fatalf("expected GetCount == 3 after truncation self-heal, got %d", got)
	}

	// Case 3: Oversized corrupt file (rejected via f.Stat() before unbounded read, atomically replaced).
	oversized := make([]byte, len(origBytes)+(1<<20))
	copy(oversized, origBytes)
	if err := os.WriteFile(cacheFile, oversized, 0o600); err != nil {
		t.Fatalf("write oversized cacheFile: %v", err)
	}
	h4, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "m4"), counting, prefix, objstore.OpenOptions{
		MetaCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("mount after oversized corruption: %v", err)
	}
	_ = h4.Close()
	if got := counting.GetCount(metaKey); got != 4 {
		t.Fatalf("expected GetCount == 4 after oversized self-heal, got %d", got)
	}
	repairedAfterOversized, err := os.ReadFile(cacheFile)
	if err != nil || !bytes.Equal(repairedAfterOversized, origBytes) {
		t.Fatalf("expected oversized cacheFile to be atomically repaired: err=%v len=%d", err, len(repairedAfterOversized))
	}

	// Case 4: A bogus manifest with mismatched MetaBytes must NOT delete the valid cached file.
	bogusManifest := *manifest
	bogusManifest.MetaBytes = manifest.MetaBytes + 123
	bogusRaw, err := json.Marshal(&bogusManifest)
	if err != nil {
		t.Fatalf("marshal bogus manifest: %v", err)
	}
	const bogusManifestKey = "bogus-manifest.json"
	if err := rawBackend.Put(ctx, prefix+"/"+bogusManifestKey, bogusRaw, "application/json"); err != nil {
		t.Fatalf("Put bogus manifest: %v", err)
	}
	if _, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "m-bogus"), counting, prefix, objstore.OpenOptions{
		ManifestKey:  bogusManifestKey,
		MetaCacheDir: cacheDir,
	}); err == nil {
		t.Fatal("expected bogus manifest with wrong MetaBytes to fail")
	}
	if stillValid, err := os.ReadFile(cacheFile); err != nil || !bytes.Equal(stillValid, origBytes) {
		t.Fatalf("valid cacheFile must not be unlinked on failed bogus-manifest mount: err=%v", err)
	}

	// Subsequent valid mount must hit the preserved cache cleanly without refetching.
	getsBeforeHit := counting.GetCount(metaKey)
	h5, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "m5"), counting, prefix, objstore.OpenOptions{
		MetaCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("mount after repair: %v", err)
	}
	_ = h5.Close()
	if got := counting.GetCount(metaKey); got != getsBeforeHit {
		t.Fatalf("expected GetCount to remain %d after repair hit, got %d", getsBeforeHit, got)
	}
}

func TestMetaCacheDir_ConcurrentColdMountsAndFailClosedPopulate(t *testing.T) {
	ctx := context.Background()
	rawBackend, prefix, manifest, wantKV, _ := publishColdMountFixture(t, false)
	counting := newCountingLatencyBackend(rawBackend, 0)
	cacheDir := filepath.Join(t.TempDir(), "concurrent-cache")

	const workers = 12
	baseDir := t.TempDir()
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			h, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(baseDir, fmt.Sprintf("w-%02d", id)), counting, prefix, objstore.OpenOptions{
				MetaCacheDir: cacheDir,
			})
			if err != nil {
				errCh <- fmt.Errorf("worker %d open: %w", id, err)
				return
			}
			defer func() { _ = h.Close() }()
			got, err := h.DB.Get([]byte("cold-kv-0005"))
			if err != nil || !bytes.Equal(got, wantKV["cold-kv-0005"]) {
				errCh <- fmt.Errorf("worker %d get mismatch: err=%v", id, err)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Ensure no leftover .meta-stage-* temp files remain in archivesDir.
	entries, err := os.ReadDir(filepath.Join(cacheDir, "archives"))
	if err != nil {
		t.Fatalf("ReadDir archives: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != strings.ToLower(manifest.MetaSHA256)+".tar.zst" {
		t.Fatalf("unexpected entries in archives dir: %v", entries)
	}

	// Fail closed when cachePath is obstructed by a non-empty directory (portable even as root).
	blockedCache := filepath.Join(t.TempDir(), "blocked-cache")
	obstructDir := filepath.Join(blockedCache, "archives", strings.ToLower(manifest.MetaSHA256)+".tar.zst")
	if err := os.MkdirAll(obstructDir, 0o755); err != nil {
		t.Fatalf("MkdirAll obstructDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(obstructDir, "blocker"), []byte("x"), 0o644); err != nil {
		t.Fatalf("WriteFile blocker: %v", err)
	}
	if _, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "blocked-mount"), counting, prefix, objstore.OpenOptions{
		MetaCacheDir: blockedCache,
	}); err == nil {
		t.Fatal("expected fail-closed error when cachePath cannot be atomically installed")
	}
}

func BenchmarkColdMountHydration(b *testing.B) {
	ctx := context.Background()
	rawBackend, prefix, _, _, _ := publishColdMountFixture(b, false)

	// Pre-warm a MetaCacheDir once so cached subbenchmarks measure warm cache hits
	// into fresh localIndexDirs.
	warmCacheDir := filepath.Join(b.TempDir(), "meta-cache")
	if h, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(b.TempDir(), "warmup"), rawBackend, prefix, objstore.OpenOptions{
		MetaCacheDir: warmCacheDir,
	}); err != nil {
		b.Fatalf("warmup OpenRemoteSnapshot: %v", err)
	} else if err := h.Close(); err != nil {
		b.Fatalf("warmup Close: %v", err)
	}

	modes := []struct {
		name         string
		getDelay     time.Duration
		metaCacheDir string
	}{
		{name: "NoCache_15msRTT", getDelay: 15 * time.Millisecond, metaCacheDir: ""},
		{name: "MetaCacheDir_15msRTT", getDelay: 15 * time.Millisecond, metaCacheDir: warmCacheDir},
		{name: "NoCache_0msRTT", getDelay: 0, metaCacheDir: ""},
		{name: "MetaCacheDir_0msRTT", getDelay: 0, metaCacheDir: warmCacheDir},
	}

	for _, mode := range modes {
		b.Run(mode.name, func(b *testing.B) {
			backend := newCountingLatencyBackend(rawBackend, mode.getDelay)
			mountRoot := b.TempDir()
			opts := objstore.OpenOptions{
				MetaCacheDir: mode.metaCacheDir,
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				localDir := filepath.Join(mountRoot, fmt.Sprintf("m-%d", i))
				h, err := objstore.OpenRemoteSnapshot(ctx, localDir, backend, prefix, opts)
				if err != nil {
					b.Fatalf("OpenRemoteSnapshot: %v", err)
				}
				b.StopTimer()
				if err := h.Close(); err != nil {
					b.Fatalf("Close: %v", err)
				}
				_ = os.RemoveAll(localDir)
				b.StartTimer()
			}
		})
	}
}
