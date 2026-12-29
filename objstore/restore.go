package objstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"treedb.dev/engine/db"
)

func ensureRestoreTargetEmpty(cleanDstDir string) error {
	info, err := os.Lstat(cleanDstDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("objstore: stat restore target %q: %w", cleanDstDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("objstore: restore target %q must not be a symlink", cleanDstDir)
	}
	if !info.IsDir() {
		return fmt.Errorf("objstore: restore target %q already exists and is not a directory", cleanDstDir)
	}
	entries, err := os.ReadDir(cleanDstDir)
	if err != nil {
		return fmt.Errorf("objstore: read restore target %q: %w", cleanDstDir, err)
	}
	if len(entries) > 0 {
		return fmt.Errorf("objstore: restore target %q already exists and is not empty", cleanDstDir)
	}
	return nil
}

// RestoreOptions configures optional validation callbacks for
// RestoreSnapshotWithOptions.
type RestoreOptions struct {
	// ValidateManifest, when non-nil, is called immediately after decoding and
	// validating <prefix>/manifest.json and BEFORE downloading objects,
	// creating a staging directory, or modifying dstDir.
	ValidateManifest func(*SnapshotManifest) error
	// ValidateStagedDir, when non-nil, is called AFTER unpacking, SHA-256
	// verifying all objects, and rebinding durable-root layout inside the
	// temporary staging directory, and BEFORE atomically installing dstDir.
	ValidateStagedDir func(stagedDir string, manifest *SnapshotManifest) error
}

// RestoreSnapshot fetches <prefix>/manifest.json (atomically with its ETag
// via GetWithETagBackend when available; failing closed if backend implements
// ConditionalBackend without GetWithETagBackend), validates the manifest,
// downloads and SHA-256 verifies meta.tar.zst plus all RemoteSegments and
// RemoteColumnAssets into a temporary staging directory, rebinds durable-root
// snapshot identities for standalone local read-write ownership, and atomically
// installs the restored database directory at dstDir.
//
// RestoreSnapshot fails cleanly without modifying dstDir if dstDir already
// exists and is non-empty (or is not a directory), and removes the temporary
// staging directory on any error.
func RestoreSnapshot(ctx context.Context, backend Backend, prefix string, dstDir string) (*SnapshotManifest, string, error) {
	return RestoreSnapshotWithOptions(ctx, backend, prefix, dstDir, RestoreOptions{})
}

// RestoreSnapshotWithValidator behaves like RestoreSnapshot, except that when
// validate is non-nil it invokes validate(manifest) immediately after decoding
// and validating the manifest and BEFORE staging, downloading objects, or
// modifying dstDir.
func RestoreSnapshotWithValidator(
	ctx context.Context,
	backend Backend,
	prefix string,
	dstDir string,
	validate func(*SnapshotManifest) error,
) (*SnapshotManifest, string, error) {
	return RestoreSnapshotWithOptions(ctx, backend, prefix, dstDir, RestoreOptions{
		ValidateManifest: validate,
	})
}

// RestoreSnapshotWithOptions behaves like RestoreSnapshot with optional
// pre-stage manifest validation and post-stage (pre-install) directory validation.
func RestoreSnapshotWithOptions(
	ctx context.Context,
	backend Backend,
	prefix string,
	dstDir string,
	opts RestoreOptions,
) (*SnapshotManifest, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if backend == nil {
		return nil, "", errors.New("objstore: backend is nil")
	}
	if strings.TrimSpace(dstDir) == "" {
		return nil, "", errors.New("objstore: dstDir is empty")
	}

	cleanDstDir := filepath.Clean(dstDir)
	if err := ensureRestoreTargetEmpty(cleanDstDir); err != nil {
		return nil, "", err
	}

	authBackend, err := unwrapAuthoritativeBackend(backend)
	if err != nil {
		return nil, "", err
	}
	manifestFullKey := joinPrefixKey(prefix, DefaultManifestFileName)
	var (
		manifestRaw []byte
		etag        string
	)
	if canReadAuthoritativeWithETag(authBackend) {
		manifestRaw, etag, err = readAuthoritativeBytesWithETag(ctx, authBackend, nil, manifestFullKey, -1)
		if errors.Is(err, errors.ErrUnsupported) {
			if _, authIsCond := authBackend.(ConditionalBackend); authIsCond {
				return nil, "", errors.New("objstore: ConditionalBackend must implement GetWithETagBackend for atomic manifest+ETag restore")
			}
			manifestRaw, err = backend.Get(ctx, manifestFullKey)
			etag = ""
		}
		if err != nil {
			return nil, "", fmt.Errorf("objstore: fetch manifest %q: %w", manifestFullKey, err)
		}
		etag = normalizeETag(etag)
	} else {
		if _, authIsCond := authBackend.(ConditionalBackend); authIsCond {
			return nil, "", errors.New("objstore: ConditionalBackend must implement GetWithETagBackend for atomic manifest+ETag restore")
		}
		manifestRaw, err = backend.Get(ctx, manifestFullKey)
		if err != nil {
			return nil, "", fmt.Errorf("objstore: fetch manifest %q: %w", manifestFullKey, err)
		}
		etag = ""
	}

	var manifest SnapshotManifest
	if err := json.Unmarshal(manifestRaw, &manifest); err != nil {
		return nil, "", fmt.Errorf("objstore: parse manifest %q: %w", manifestFullKey, err)
	}
	if err := validateManifest(&manifest); err != nil {
		return nil, "", err
	}
	if opts.ValidateManifest != nil {
		if err := opts.ValidateManifest(&manifest); err != nil {
			return nil, "", err
		}
	}

	metaFullKey := joinPrefixKey(prefix, manifest.MetaFile)
	metaRaw, err := backend.Get(ctx, metaFullKey)
	if err != nil {
		return nil, "", fmt.Errorf("objstore: fetch metadata archive %q: %w", metaFullKey, err)
	}
	if int64(len(metaRaw)) != manifest.MetaBytes {
		return nil, "", fmt.Errorf("objstore: metadata archive size mismatch: got %d want %d", len(metaRaw), manifest.MetaBytes)
	}
	wantMetaSHA := strings.ToLower(strings.TrimSpace(manifest.MetaSHA256))
	if gotMetaSHA := sha256HexBytes(metaRaw); gotMetaSHA != wantMetaSHA {
		return nil, "", fmt.Errorf("objstore: metadata archive sha256 mismatch: got %s want %s", gotMetaSHA, wantMetaSHA)
	}

	parentDir := filepath.Dir(cleanDstDir)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return nil, "", fmt.Errorf("objstore: ensure restore parent dir %q: %w", parentDir, err)
	}
	stageDir, err := os.MkdirTemp(parentDir, ".objstore-restore-*")
	if err != nil {
		return nil, "", fmt.Errorf("objstore: create restore staging dir: %w", err)
	}
	cleanupStage := true
	defer func() {
		if cleanupStage {
			_ = os.RemoveAll(stageDir)
		}
	}()

	if err := unpackMetaTarZst(metaRaw, stageDir); err != nil {
		return nil, "", err
	}

	restoreObject := func(kind string, ref RemoteObjectRef) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		cleanRel, err := validateSafeRelPath(ref.Path)
		if err != nil {
			return fmt.Errorf("objstore: invalid %s path %q: %w", kind, ref.Path, err)
		}
		objFullKey := joinPrefixKey(prefix, ref.ObjectKey)
		raw, err := backend.Get(ctx, objFullKey)
		if err != nil {
			return fmt.Errorf("objstore: fetch %s %q (%q): %w", kind, cleanRel, objFullKey, err)
		}
		if int64(len(raw)) != ref.Bytes {
			return fmt.Errorf("objstore: %s %q size mismatch: got %d want %d", kind, cleanRel, len(raw), ref.Bytes)
		}
		wantSHA := strings.ToLower(strings.TrimSpace(ref.SHA256))
		if gotSHA := sha256HexBytes(raw); gotSHA != wantSHA {
			return fmt.Errorf("objstore: %s %q sha256 mismatch: got %s want %s", kind, cleanRel, gotSHA, wantSHA)
		}
		targetPath := filepath.Join(stageDir, filepath.FromSlash(cleanRel))
		if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
			return fmt.Errorf("objstore: create dir for %s %q: %w", kind, cleanRel, err)
		}
		f, err := os.OpenFile(targetPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return fmt.Errorf("objstore: create %s %q: %w", kind, cleanRel, err)
		}
		_, writeErr := f.Write(raw)
		syncErr := f.Sync()
		closeErr := f.Close()
		if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
			return fmt.Errorf("objstore: write %s %q: %w", kind, cleanRel, err)
		}
		return nil
	}

	for _, seg := range manifest.RemoteSegments {
		if err := restoreObject("remote segment", seg); err != nil {
			return nil, "", err
		}
	}
	for _, asset := range manifest.RemoteColumnAssets {
		if err := restoreObject("remote column asset", asset); err != nil {
			return nil, "", err
		}
	}

	if err := db.RebindDurableRootSnapshotLayoutWithContextV1(ctx, stageDir, ""); err != nil {
		return nil, "", fmt.Errorf("objstore: rebind durable-root snapshot layout: %w", err)
	}
	if opts.ValidateStagedDir != nil {
		if err := opts.ValidateStagedDir(stageDir, &manifest); err != nil {
			return nil, "", err
		}
	}

	if err := ensureRestoreTargetEmpty(cleanDstDir); err != nil {
		return nil, "", err
	}
	if err := os.Remove(cleanDstDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, "", fmt.Errorf("objstore: prepare empty restore target %q: %w", cleanDstDir, err)
	}
	if err := os.Rename(stageDir, cleanDstDir); err != nil {
		return nil, "", fmt.Errorf("objstore: install restored snapshot dir %q: %w", cleanDstDir, err)
	}
	cleanupStage = false

	if parent, openErr := os.Open(parentDir); openErr == nil {
		_ = parent.Sync()
		_ = parent.Close()
	}
	return &manifest, etag, nil
}
