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
	"sync"

	"github.com/tree-db/compress/zstd"
)

var zstdDecoderPool sync.Pool

var copyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 32<<10)
		return &b
	},
}

type writerOnly struct {
	io.Writer
}

func borrowZstdDecoder(r io.Reader) (*zstd.Decoder, error) {
	if v := zstdDecoderPool.Get(); v != nil {
		dec := v.(*zstd.Decoder)
		if err := dec.Reset(r); err == nil {
			return dec, nil
		}
		dec.Close()
	}
	return zstd.NewReader(r, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(128<<20))
}

// Unpack extracts regular files and directories under a caller-owned fresh root.
func Unpack(ctx context.Context, data []byte, dir string, legacy bool, limit int64, validate func(string) (string, error)) error {
	var (
		r       io.Reader
		zstdDec *zstd.Decoder
		pooled  bool
	)
	if legacy {
		z, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return err
		}
		defer z.Close()
		r = z
	} else {
		var err error
		zstdDec, err = borrowZstdDecoder(bytes.NewReader(data))
		if err != nil {
			return err
		}
		defer func() {
			if !pooled {
				zstdDec.Close()
			}
		}()
		r = zstdDec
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
	if zstdDec != nil {
		if err := zstdDec.Reset(nil); err == nil {
			zstdDecoderPool.Put(zstdDec)
			pooled = true
		}
	}
	return nil
}

func extract(ctx context.Context, input io.Reader, dstDir string, limit int64, validate func(string) (string, error)) error {
	tr := tar.NewReader(input)
	cleanDstDir := filepath.Clean(dstDir)
	createdDirs := make(map[string]struct{}, 8)
	ensureDir := func(dirPath string) error {
		if _, ok := createdDirs[dirPath]; ok {
			return nil
		}
		if err := os.MkdirAll(dirPath, 0o755); err != nil {
			return err
		}
		for cur := dirPath; ; {
			if _, ok := createdDirs[cur]; ok {
				break
			}
			createdDirs[cur] = struct{}{}
			if cur == cleanDstDir {
				break
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			cur = parent
		}
		return nil
	}

	var copyBufPtr *[]byte
	defer func() {
		if copyBufPtr != nil {
			copyBufPool.Put(copyBufPtr)
		}
	}()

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
			if err := ensureDir(target); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if hdr.Size < 0 || hdr.Size > limit-totalUnpacked {
				return fmt.Errorf("objstore: archive member %q exceeds unpack limit", cleanRel)
			}
			if err := ensureDir(filepath.Dir(target)); err != nil {
				return err
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
			if err != nil {
				return err
			}
			if copyBufPtr == nil {
				copyBufPtr = copyBufPool.Get().(*[]byte)
			}
			n, copyErr := io.CopyBuffer(writerOnly{f}, io.LimitReader(tr, hdr.Size+1), *copyBufPtr)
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
