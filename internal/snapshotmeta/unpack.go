// Package snapshotmeta stages bounded metadata archives in private directories.
package snapshotmeta

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/tree-db/compress/zstd"
)

// Unpack extracts regular files and directories under a caller-owned fresh root.
func Unpack(ctx context.Context, data []byte, dir string, legacy bool, limit int64, validate func(string) (string, error)) error {
	var r io.Reader
	if legacy {
		z, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return err
		}
		defer z.Close()
		r = z
	} else {
		z, err := zstd.NewReader(bytes.NewReader(data), zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(128<<20))
		if err != nil {
			return err
		}
		defer z.Close()
		r = z
	}
	input := &io.LimitedReader{R: r, N: limit + (64 << 20) + 1}
	if err := extract(ctx, input, dir, limit, validate); err != nil {
		return err
	}
	if _, err := io.Copy(io.Discard, input); err != nil {
		return err
	}
	if input.N == 0 {
		return errors.New("metadata archive exceeds stream limit")
	}
	return nil
}

func extract(ctx context.Context, input io.Reader, dstDir string, limit int64, validate func(string) (string, error)) error {
	tr := tar.NewReader(input)
	var totalUnpacked int64
	for count := 0; ; count++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("objstore: read metadata tar: %w", err)
		}
		if count >= 65536 {
			return errors.New("too many metadata files")
		}
		cleanRel, err := validate(hdr.Name)
		if err != nil {
			return fmt.Errorf("objstore: unsafe archive member %q: %w", hdr.Name, err)
		}
		if !filepath.IsLocal(filepath.FromSlash(cleanRel)) {
			return errors.New("invalid metadata path")
		}
		target := filepath.Join(dstDir, filepath.FromSlash(cleanRel))
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if hdr.Size < 0 || hdr.Size > limit-totalUnpacked {
				return fmt.Errorf("objstore: archive member %q exceeds unpack limit", cleanRel)
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
			if err != nil {
				return err
			}
			n, copyErr := io.Copy(f, io.LimitReader(tr, hdr.Size+1))
			closeErr := f.Close()
			if copyErr != nil || closeErr != nil {
				return fmt.Errorf("objstore: extract %q: %w", cleanRel, errors.Join(copyErr, closeErr))
			}
			if n != hdr.Size {
				return fmt.Errorf("objstore: extracted size mismatch for %q: got %d want %d", cleanRel, n, hdr.Size)
			}
			totalUnpacked += n
		default:
			return fmt.Errorf("objstore: unsupported archive member type %d for %q", hdr.Typeflag, cleanRel)
		}
	}
	return nil
}
