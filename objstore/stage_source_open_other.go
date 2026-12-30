//go:build !unix

package objstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"sort"
	"strings"
)

func openSourceRegularInRootNoFollow(srcRoot *os.Root, relSlash string) (*os.File, os.FileInfo, error) {
	if srcRoot == nil {
		return nil, nil, errors.New("objstore: nil source root handle")
	}
	if relSlash == "" || strings.HasPrefix(relSlash, "/") || strings.Contains(relSlash, "\\") {
		return nil, nil, fmt.Errorf("objstore: invalid snapshot relative path %q", relSlash)
	}
	parts := strings.Split(relSlash, "/")
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return nil, nil, fmt.Errorf("objstore: invalid snapshot relative path %q", relSlash)
		}
	}
	curRoot := srcRoot
	closeCurRoot := func() {
		if curRoot != nil && curRoot != srcRoot {
			_ = curRoot.Close()
			curRoot = nil
		}
	}
	for _, part := range parts[:len(parts)-1] {
		linfo, err := curRoot.Lstat(part)
		if err != nil {
			closeCurRoot()
			if errors.Is(err, os.ErrNotExist) {
				return nil, nil, fmt.Errorf("%w: %w", errSnapshotSourceChanged, err)
			}
			return nil, nil, err
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			closeCurRoot()
			return nil, nil, fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
		}
		if !linfo.IsDir() {
			closeCurRoot()
			return nil, nil, fmt.Errorf("%w: snapshot source parent %q is not a directory", errSnapshotSourceChanged, part)
		}
		nextRoot, err := curRoot.OpenRoot(part)
		if err != nil {
			closeCurRoot()
			if errors.Is(err, os.ErrNotExist) {
				return nil, nil, fmt.Errorf("%w: %w", errSnapshotSourceChanged, err)
			}
			return nil, nil, err
		}
		nextInfo, statErr := nextRoot.Stat(".")
		if statErr != nil {
			_ = nextRoot.Close()
			closeCurRoot()
			return nil, nil, statErr
		}
		if !nextInfo.IsDir() || !os.SameFile(linfo, nextInfo) {
			_ = nextRoot.Close()
			closeCurRoot()
			return nil, nil, fmt.Errorf("%w: snapshot source %q changed during open", errSnapshotSourceChanged, relSlash)
		}
		closeCurRoot()
		curRoot = nextRoot
	}
	defer closeCurRoot()

	leaf := parts[len(parts)-1]
	linfo, err := curRoot.Lstat(leaf)
	if err != nil {
		return nil, nil, err
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		return nil, nil, fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
	}
	if !linfo.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("objstore: snapshot source %q is not a regular file", relSlash)
	}
	f, err := curRoot.Open(leaf)
	if err != nil {
		return nil, nil, err
	}
	finfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		_ = f.Close()
		return nil, nil, fmt.Errorf("%w: snapshot source %q changed during open", errSnapshotSourceChanged, relSlash)
	}
	return f, finfo, nil
}

func openSourceRegularNoFollow(srcRoot, relSlash string) (*os.File, os.FileInfo, error) {
	root, err := os.OpenRoot(srcRoot)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	return openSourceRegularInRootNoFollow(root, relSlash)
}

func openOptionalRegularFileInRoot(root *os.Root, name string) (*os.File, bool, error) {
	if root == nil {
		return nil, false, errors.New("objstore: nil root handle")
	}
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\") {
		return nil, false, fmt.Errorf("objstore: invalid in-root file name %q", name)
	}
	linfo, err := root.Lstat(name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !linfo.Mode().IsRegular() {
		return nil, false, fmt.Errorf("objstore: %q is not a regular file", name)
	}
	f, err := root.Open(name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	finfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, false, err
	}
	if !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		_ = f.Close()
		return nil, false, fmt.Errorf("objstore: %q changed during read", name)
	}
	return f, true, nil
}

func openOptionalRegularFile(path string) (*os.File, bool, error) {
	linfo, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !linfo.Mode().IsRegular() {
		return nil, false, fmt.Errorf("objstore: %q is not a regular file", path)
	}
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	finfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, false, err
	}
	if !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		_ = f.Close()
		return nil, false, fmt.Errorf("objstore: %q changed during read", path)
	}
	return f, true, nil
}

func readOptionalRegularFile(path string, maxBytes int64) ([]byte, bool, error) {
	f, exists, err := openOptionalRegularFile(path)
	if err != nil || !exists {
		return nil, exists, err
	}
	defer f.Close()
	if maxBytes > 0 {
		if info, statErr := f.Stat(); statErr == nil && info.Size() > maxBytes {
			return nil, false, fmt.Errorf("objstore: %q exceeds maximum size %d bytes", path, maxBytes)
		}
		data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
		if err != nil {
			return nil, false, err
		}
		if int64(len(data)) > maxBytes {
			return nil, false, fmt.Errorf("objstore: %q exceeds maximum size %d bytes", path, maxBytes)
		}
		return data, true, nil
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

func walkRootEntries(ctx context.Context, root *os.Root, startRel string, fn func(relSlash string, entry fs.DirEntry) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if root == nil {
		return errors.New("objstore: nil root handle")
	}
	curRoot := root
	closeCurRoot := func() {
		if curRoot != nil && curRoot != root {
			_ = curRoot.Close()
			curRoot = nil
		}
	}
	defer closeCurRoot()

	if startRel != "" {
		if strings.HasPrefix(startRel, "/") || strings.Contains(startRel, "\\") {
			return fmt.Errorf("objstore: invalid walk start path %q", startRel)
		}
		parts := strings.Split(startRel, "/")
		for _, part := range parts {
			if part == "" || part == "." || part == ".." {
				return fmt.Errorf("objstore: invalid walk start path %q", startRel)
			}
			linfo, err := curRoot.Lstat(part)
			if err != nil {
				return err
			}
			if linfo.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: %q", errSnapshotSymlink, startRel)
			}
			if !linfo.IsDir() {
				return fmt.Errorf("objstore: %q is not a directory", startRel)
			}
			nextRoot, err := curRoot.OpenRoot(part)
			if err != nil {
				return err
			}
			nextInfo, statErr := nextRoot.Stat(".")
			if statErr != nil {
				_ = nextRoot.Close()
				return statErr
			}
			if !nextInfo.IsDir() || !os.SameFile(linfo, nextInfo) {
				_ = nextRoot.Close()
				return fmt.Errorf("%w: snapshot source %q changed during walk", errSnapshotSourceChanged, startRel)
			}
			closeCurRoot()
			curRoot = nextRoot
		}
	}

	err := walkRootEntriesOtherRec(ctx, curRoot, startRel, fn)
	if errors.Is(err, fs.SkipAll) {
		return nil
	}
	return err
}

func readRootDirEntries(root *os.Root) ([]fs.DirEntry, error) {
	if root == nil {
		return nil, errors.New("objstore: nil root handle")
	}
	dirFile, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	entries, readErr := dirFile.ReadDir(-1)
	closeErr := dirFile.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return nil, err
	}
	return entries, nil
}

func walkRootEntriesOtherRec(ctx context.Context, curRoot *os.Root, relDirSlash string, fn func(relSlash string, entry fs.DirEntry) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dirFile, err := curRoot.Open(".")
	if err != nil {
		if relDirSlash != "" && errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %w", errSnapshotSourceChanged, err)
		}
		return err
	}
	entries, readErr := dirFile.ReadDir(-1)
	closeErr := dirFile.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		if relDirSlash != "" && errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %w", errSnapshotSourceChanged, err)
		}
		return err
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := entry.Name()
		relSlash := name
		if relDirSlash != "" {
			relSlash = relDirSlash + "/" + name
		}
		cbErr := fn(relSlash, entry)
		if cbErr != nil {
			if errors.Is(cbErr, fs.SkipDir) {
				continue
			}
			if errors.Is(cbErr, fs.SkipAll) {
				return fs.SkipAll
			}
			return cbErr
		}
		if entry.Type().IsDir() {
			linfo, statErr := curRoot.Lstat(name)
			if statErr != nil {
				if errors.Is(statErr, os.ErrNotExist) {
					return fmt.Errorf("%w: %w", errSnapshotSourceChanged, statErr)
				}
				return statErr
			}
			if linfo.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
			}
			if !linfo.IsDir() {
				return fmt.Errorf("%w: %q is no longer a directory", errSnapshotSourceChanged, relSlash)
			}
			childRoot, openErr := curRoot.OpenRoot(name)
			if openErr != nil {
				if errors.Is(openErr, os.ErrNotExist) {
					return fmt.Errorf("%w: %w", errSnapshotSourceChanged, openErr)
				}
				return openErr
			}
			childInfo, childStatErr := childRoot.Stat(".")
			if childStatErr != nil {
				_ = childRoot.Close()
				return childStatErr
			}
			if !childInfo.IsDir() || !os.SameFile(linfo, childInfo) {
				_ = childRoot.Close()
				return fmt.Errorf("%w: %q changed during walk", errSnapshotSourceChanged, relSlash)
			}
			subErr := walkRootEntriesOtherRec(ctx, childRoot, relSlash, fn)
			_ = childRoot.Close()
			if subErr != nil {
				if errors.Is(subErr, fs.SkipAll) {
					return fs.SkipAll
				}
				return subErr
			}
		}
	}
	return nil
}
