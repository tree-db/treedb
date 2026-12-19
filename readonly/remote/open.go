package remote

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"treedb.dev/internal/rangehttp"
	"treedb.dev/internal/remotereader"
	"treedb.dev/internal/snapshotmeta"
	"treedb.dev/readonly"
)

// Options configures an HTTP snapshot. CacheDir must be a trusted private
// directory. Leave it empty for temporary staging without persistent blocks.
type Options struct {
	ManifestURL, PublishRoot, CacheDir string
	// RAMBytes bounds retained blocks. Zero selects the 64 MiB default.
	RAMBytes int64
	// Transport must return streaming responses and must not follow redirects.
	Transport http.RoundTripper
}

// Handle pins a single immutable generation. Finish reads and close iterators
// before closing the handle. The handle owns DB and all associated readers.
type Handle struct {
	DB         *readonly.DB
	SnapshotID string
	// MetadataCached reports whether Open reused the verified compressed archive.
	MetadataCached bool
	// MetadataBytes is the compressed size of that archive.
	MetadataBytes int64
	dir           string
	manifest      Manifest
	disk          *remotereader.DiskRangeBlockCache
	ram           *remotereader.RAMCache
	readers       []*remotereader.Reader
	once          sync.Once
	err           error
}

// Stats measures segment reads, excluding manifest and metadata.
type Stats = remotereader.Stats

func (h *Handle) Stats() (s Stats) {
	for _, r := range h.readers {
		a := r.Stats()
		s.RangeCalls += a.RangeCalls
		s.RAMHits += a.RAMHits
		s.DiskHits += a.DiskHits
		s.BytesRead += a.BytesRead
		s.OriginBytesRead += a.OriginBytesRead
	}
	return
}

// Close releases the local index and removes only this handle's staging tree.
func (h *Handle) Close() error {
	h.once.Do(func() {
		if h.DB != nil {
			h.err = h.DB.Close()
		}
		for _, r := range h.readers {
			h.err = errors.Join(h.err, r.Close())
		}
		h.err = errors.Join(h.err, os.RemoveAll(h.dir))
	})
	return h.err
}

func (o Options) request(ctx context.Context, location, span string, fresh bool) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept-Encoding", "identity")
	if span != "" {
		req.Header.Set("Range", span)
	}
	if fresh {
		req.Header.Set("Cache-Control", "no-cache")
	}
	return o.Transport.RoundTrip(req)
}

func (o Options) download(ctx context.Context, location string, limit int64) ([]byte, error) {
	res, err := o.request(ctx, location, "", true)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK || res.ContentLength > limit {
		return nil, fmt.Errorf("snapshot HTTP %d, declared size %d, limit %d", res.StatusCode, res.ContentLength, limit)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errors.New("snapshot response exceeds limit")
	}
	return data, nil
}

func metadataPath(name string) (string, error) {
	name = strings.TrimSuffix(strings.TrimPrefix(name, "./"), "/")
	if !fs.ValidPath(name) || name == "." || strings.ContainsAny(name, "\\:\x00") {
		return "", fmt.Errorf("unsafe metadata path %q", name)
	}
	return name, nil
}

func (o Options) segment(ctx context.Context, s Object, size int64, ram *remotereader.RAMCache, disk remotereader.DiskCache) *remotereader.Reader {
	return remotereader.New(s.URL, s.SHA256, s.Bytes, remotereader.Options{Context: ctx, BlockSize: size, RAMCache: ram, DiskCache: disk, StaleError: rangehttp.ErrStale,
		ReadRange: func(ctx context.Context, off, n int64) ([]byte, error) {
			result, err := rangehttp.Read(ctx, off, n, s.Bytes, s.ETag, func(ctx context.Context, span string, fresh bool) (*http.Response, error) {
				return o.request(ctx, s.URL, span, fresh)
			})
			if err == nil && off == 0 && n == s.Bytes && !verified(result.Data, s) {
				return nil, fmt.Errorf("%w: segment digest mismatch for %q", rangehttp.ErrStale, s.Path)
			}
			return result.Data, err
		}})
}

func verified(data []byte, obj Object) bool {
	return int64(len(data)) == obj.Bytes && fmt.Sprintf("%x", sha256.Sum256(data)) == obj.SHA256
}

// Keep immutable compressed metadata only. Every open verifies the archive
// and extracts a private tree so handles never share mutable pager state.
func (o Options) metadata(ctx context.Context, meta Object) ([]byte, bool, error) {
	if o.CacheDir != "" {
		f, err := os.Open(filepath.Join(o.CacheDir, "meta-"+meta.SHA256))
		if err == nil {
			data, err := io.ReadAll(io.LimitReader(f, meta.Bytes+1))
			_ = f.Close()
			if err == nil && verified(data, meta) {
				return data, true, nil
			}
		}
	}
	data, err := o.download(ctx, meta.URL, meta.Bytes)
	return data, false, err
}

func cacheArchive(dir string, meta Object, data []byte) {
	f, err := os.CreateTemp(dir, ".archive-*")
	if err != nil {
		return
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if f.Close() == nil && err == nil {
		_ = os.Rename(f.Name(), filepath.Join(dir, "meta-"+meta.SHA256))
	}
}

// Open fetches and verifies metadata and binds lazy, checksum-checked segment
// readers. ctx governs the lifetime of network reads, including after Open.
// The origin must serve immutable segment URLs. Ranges cannot authenticate a
// whole-object SHA-256, which serves as the persistent cache identity.
func Open(ctx context.Context, o Options) (*Handle, error) {
	return openWithContexts(ctx, ctx, o)
}

func (o *Options) resolveCacheDir() error {
	if o.CacheDir == "" {
		return nil
	}
	dir, err := filepath.Abs(o.CacheDir)
	if err != nil {
		return err
	}
	o.CacheDir = dir
	return nil
}

func openWithContexts(ctx, readCtx context.Context, o Options) (*Handle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := o.resolveCacheDir(); err != nil {
		return nil, err
	}
	u, err := url.Parse(o.ManifestURL)
	if err != nil || u.User != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || o.RAMBytes < 0 {
		return nil, errors.New("invalid snapshot location or cache budget")
	}
	if o.Transport == nil {
		o.Transport = http.DefaultTransport
	}
	raw, err := o.download(ctx, o.ManifestURL, 8<<20)
	if err != nil {
		return nil, fmt.Errorf("manifest: %w", err)
	}
	m, err := ParseManifestAt(o.ManifestURL, o.PublishRoot, raw)
	if err != nil {
		return nil, err
	}
	meta := m.Metadata
	if meta.Bytes > 64<<20 {
		return nil, errors.New("compressed metadata exceeds 64 MiB")
	}
	data, hit, err := o.metadata(ctx, meta)
	if err != nil {
		return nil, fmt.Errorf("metadata: %w", err)
	}
	if !hit && !verified(data, meta) {
		return nil, errors.New("metadata size or digest mismatch")
	}
	var disk *remotereader.DiskRangeBlockCache
	if o.CacheDir != "" {
		disk, err = remotereader.NewDiskRangeBlockCache(filepath.Join(o.CacheDir, "blocks"))
		if err != nil {
			return nil, err
		}
	}
	base := o.CacheDir
	if base == "" {
		base, err = filepath.Abs(os.TempDir())
		if err != nil {
			return nil, err
		}
	}
	dir, err := os.MkdirTemp(base, "snapshot-*")
	if err != nil {
		return nil, err
	}
	h := &Handle{SnapshotID: m.SnapshotID, MetadataCached: hit, MetadataBytes: meta.Bytes, dir: dir, manifest: m, disk: disk}
	success := false
	defer func() {
		if !success {
			_ = h.Close()
		}
	}()
	if err := snapshotmeta.Unpack(ctx, data, dir, m.SnapshotID == "", 512<<20, metadataPath); err != nil {
		return nil, err
	}
	opts := readonly.Options{Dir: dir, VerifyChecksums: true, RequireLatestRoot: true}
	ram := remotereader.NewRAMCache(o.RAMBytes)
	h.ram = ram
	for _, s := range m.Segments {
		r := o.segment(readCtx, s, m.BlockSize, ram, disk)
		h.readers = append(h.readers, r)
		// The decoder recognizes compact leaves by their immediate parent.
		// Keep nested storage paths in the manifest and the HTTP reader.
		namespace, _, _ := strings.Cut(s.Path, "/")
		logical := namespace + "/" + filepath.Base(s.Path)
		opts.RemoteSegments = append(opts.RemoteSegments, readonly.RemoteSegment{Path: logical, Size: s.Bytes, Reader: r, Closer: r})
	}
	h.DB, err = readonly.Open(opts)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Only a successfully opened snapshot may seed the metadata cache.
	if !hit && o.CacheDir != "" {
		cacheArchive(o.CacheDir, meta, data)
	}
	success = true
	return h, nil
}
