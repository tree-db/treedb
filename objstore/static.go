package objstore

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"treedb.dev/readonly"
)

// ExportStatic publishes a closed, checkpointed, standalone KV database to
// a dedicated static directory. Keep the input quiescent and exclude GC and
// external mutations in the destination throughout the export. Older versions
// are retained. Serve manifest.json with revalidation and never cache errors.
func ExportStatic(ctx context.Context, source, output string) (*SnapshotManifest, error) {
	return ExportStaticWithOptions(ctx, source, output, StaticOptions{})
}

// StaticOptions controls deployment of exported files.
type StaticOptions struct {
	// Inventory binds the export to a previously prepared local snapshot.
	Inventory *SnapshotInventory
	// PublicFiles opts into mode 0644 on newly published files. The caller
	// manages directory traversal and permissions on any preexisting files.
	PublicFiles bool
	// TempDir overrides the scratch directory used for immutable staging temp
	// files (defaults to os.TempDir() when empty).
	TempDir string
}

// ExportStaticWithOptions is ExportStatic with explicit serving permissions.
func ExportStaticWithOptions(ctx context.Context, source, output string, opts StaticOptions) (*SnapshotManifest, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if source == "" || output == "" {
		return nil, errors.New("static export requires source and output")
	}
	src, err := filepath.EvalSymlinks(source)
	if err != nil {
		return nil, err
	}
	src, err = filepath.Abs(src)
	if err != nil {
		return nil, err
	}
	// The publisher walks the entire directory. Reject nested engine roots
	// rather than silently packing their segments into the metadata archive.
	if _, err := os.Stat(filepath.Join(src, "maindb", "index.db")); err == nil || !errors.Is(err, os.ErrNotExist) {
		return nil, errors.New("static export requires a standalone index directory")
	}
	// StageSnapshot omits special files. Never publish an incomplete tree
	// when the local reader could follow a link the archive walk would skip.
	checkTree := func(root string) error {
		return filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if !d.IsDir() && !d.Type().IsRegular() {
				return fmt.Errorf("static export requires regular files: %s", p)
			}
			return nil
		})
	}
	if err := checkTree(src); err != nil {
		return nil, err
	}
	db, err := readonly.Open(readonly.Options{Dir: src})
	if err != nil {
		return nil, err
	}
	defer db.Close()
	dst, err := filepath.Abs(output)
	if err != nil {
		return nil, err
	}
	// Resolve the existing ancestor without creating anything in the source.
	ancestor := dst
	for {
		_, err := os.Lstat(ancestor)
		if err == nil {
			break
		}
		if !errors.Is(err, os.ErrNotExist) || filepath.Dir(ancestor) == ancestor {
			return nil, err
		}
		ancestor = filepath.Dir(ancestor)
	}
	resolved, err := filepath.EvalSymlinks(ancestor)
	if err != nil {
		return nil, err
	}
	suffix, err := filepath.Rel(ancestor, dst)
	if err != nil {
		return nil, err
	}
	dst = filepath.Join(resolved, suffix)
	for _, pair := range [][2]string{{src, dst}, {dst, src}} {
		rel, err := filepath.Rel(pair[0], pair[1])
		if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return nil, errors.New("static export requires disjoint directories")
		}
	}
	if err := os.MkdirAll(dst, 0755); err != nil {
		return nil, err
	}
	// An existing objects/ or snapshots/ symlink could redirect backend writes.
	if err := checkTree(dst); err != nil {
		return nil, err
	}
	fs, err := NewFSBackend(dst)
	if err != nil {
		return nil, err
	}
	fs.publicFiles = opts.PublicFiles
	_, etag, err := fs.GetWithETag(ctx, DefaultManifestFileName)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	m, err := StageSnapshot(ctx, nil, src, fs, "", PublishOptions{SnapshotID: rand.Text(), Inventory: opts.Inventory, TempDir: opts.TempDir})
	if err != nil {
		return nil, err
	}
	if len(m.RemoteColumnAssets) > 0 {
		return nil, errors.New("static readonly snapshots do not support column assets")
	}
	// Use an independent backend to rehash even reused objects with cached ETags.
	verifier, err := NewFSBackend(dst)
	if err != nil {
		return nil, err
	}
	verify := func(key, digest string, n int64) error {
		if opts.PublicFiles {
			info, err := os.Stat(filepath.Join(dst, filepath.FromSlash(key)))
			if err != nil {
				return err
			}
			if info.Mode().Perm()&0044 != 0044 {
				return fmt.Errorf("existing object %q is private, use a fresh public directory", key)
			}
		}
		meta, err := verifier.Stat(ctx, key)
		if err != nil {
			return err
		}
		if meta.Size != n || meta.ETag != "\""+digest+"\"" {
			return fmt.Errorf("static export verification failed for %q", key)
		}
		return nil
	}
	if err := verify(m.MetaFile, m.MetaSHA256, m.MetaBytes); err != nil {
		return nil, err
	}
	for i, ref := range m.RemoteSegments {
		if err := verify(ref.ObjectKey, ref.SHA256, ref.Bytes); err != nil {
			return nil, err
		}
		// Filesystem validators do not identify HTTP representations.
		m.RemoteSegments[i].ETag = ""
	}
	if _, err := PublishManifestConditional(ctx, fs, "", m, etag); err != nil {
		return nil, err
	}
	return m, nil
}
