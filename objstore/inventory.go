package objstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// SnapshotFile describes bytes relative to the database root, independent
// of destination object keys, archive prefixes and release asset names.
type SnapshotFile struct {
	Path   string
	Bytes  int64
	SHA256 string
}

// SnapshotInventory binds multiple packers to the same verified cut.
type SnapshotInventory struct {
	SchemaVersion int
	Files         []SnapshotFile
}

// CheckLimits validates the inventory. Zero limits mean unrestricted.
func (i SnapshotInventory) CheckLimits(maxFiles int, maxFileBytes int64) error {
	if maxFiles < 0 || maxFileBytes < 0 || i.SchemaVersion != SnapshotManifestSchemaVersion || maxFiles > 0 && len(i.Files) > maxFiles {
		return errors.New("objstore: invalid snapshot inventory version or limits")
	}
	seen := make(map[string]bool, len(i.Files))
	for _, f := range i.Files {
		clean, err := validateSafeRelPath(f.Path)
		if err != nil || clean != f.Path || strings.ContainsAny(clean, ":\x00") || seen[clean] || skipSnapshotPath(clean) || !isValidSHA256Hex(f.SHA256) || f.Bytes < 0 || maxFileBytes > 0 && f.Bytes > maxFileBytes {
			return fmt.Errorf("objstore: invalid, duplicate or oversized snapshot file %q", f.Path)
		}
		seen[clean] = true
	}
	if !seen["index.db"] {
		return errors.New("objstore: snapshot inventory missing index.db")
	}
	return nil
}

func isReservedLeafPackCopyRelPath(relSlash string) bool {
	rest, ok := strings.CutPrefix(relSlash, "leaf_vlog/")
	if !ok {
		return false
	}
	first, _, _ := strings.Cut(rest, "/")
	return strings.HasPrefix(first, ".leaf-pack-copy-")
}

func skipSnapshotPath(rel string) bool {
	if isReservedLeafPackCopyRelPath(rel) {
		return true
	}
	for _, part := range strings.Split(rel, "/") {
		lower := strings.ToLower(part)
		if part == "wal" || part == "LOCK" || part == validityMarkerFileName || strings.HasSuffix(lower, ".tmp") || strings.HasSuffix(lower, ".lock") {
			return true
		}
	}
	return false
}

// CaptureSnapshotInventory reads a private, closed snapshot during
// SnapshotPolicy.Stage. Keep the source unchanged through both exports.
func CaptureSnapshotInventory(ctx context.Context, dir string) (SnapshotInventory, error) {
	var out SnapshotInventory
	if dir == "" {
		return out, errors.New("objstore: missing snapshot directory")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	out.SchemaVersion = SnapshotManifestSchemaVersion
	buf := make([]byte, 256<<10)
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if skipSnapshotPath(rel) {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("objstore: nonregular snapshot file %q", rel)
		}
		if skipSnapshotPath(rel) {
			return nil
		}
		file, err := os.Open(p)
		if err != nil {
			return err
		}
		h := sha256.New()
		var size int64
		for {
			if err := ctx.Err(); err != nil {
				file.Close()
				return err
			}
			n, readErr := file.Read(buf)
			h.Write(buf[:n])
			size += int64(n)
			if readErr == io.EOF {
				break
			}
			if readErr != nil {
				file.Close()
				return readErr
			}
		}
		if err := file.Close(); err != nil {
			return err
		}
		out.Files = append(out.Files, SnapshotFile{Path: rel, Bytes: size, SHA256: hex.EncodeToString(h.Sum(nil))})
		return nil
	})
	if err == nil {
		err = out.CheckLimits(0, 0)
	}
	if err != nil {
		return SnapshotInventory{}, err
	}
	return out, nil
}

type inventoryCheck map[string]SnapshotFile

func (c inventoryCheck) check(rel string, n int64, sha string) error {
	if c == nil {
		return nil
	}
	expected, ok := c[rel]
	if !ok || expected.Bytes != n || !strings.EqualFold(expected.SHA256, sha) {
		return fmt.Errorf("objstore: snapshot file changed or unexpected %q", rel)
	}
	delete(c, rel)
	return nil
}
