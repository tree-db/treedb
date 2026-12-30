package collectionwal

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const (
	segmentPrefix = "collection-l"
	segmentSuffix = ".log"
)

// IsSegmentName reports whether name is a canonical collection WAL segment
// name. The v1 cleanup scanner treats any such segment as dirty until the full
// segment classifier and cleanup-manifest reader are available.
func IsSegmentName(name string) bool {
	if !strings.HasPrefix(name, segmentPrefix) || !strings.HasSuffix(name, segmentSuffix) {
		return false
	}
	rest := strings.TrimSuffix(strings.TrimPrefix(name, segmentPrefix), segmentSuffix)
	parts := strings.SplitN(rest, "-", 2)
	if len(parts) != 2 {
		return false
	}
	lane, err := strconv.ParseUint(parts[0], 10, 32)
	if err != nil || lane > uint64(^uint32(0)) {
		return false
	}
	_, err = strconv.ParseUint(parts[1], 10, 64)
	return err == nil
}

// DirtySegments returns collection WAL segments in dbDir/wal. It intentionally
// does not consult cleanup metadata yet; until that reader exists, every
// collection WAL segment is treated as requiring read-write recovery.
func DirtySegments(dbDir string) ([]string, error) {
	return DirtySegmentsContext(context.Background(), dbDir)
}

// DirtySegmentsContext is like DirtySegments but honors ctx cancellation at
// entry and between directory read batches.
func DirtySegmentsContext(ctx context.Context, dbDir string) ([]string, error) {
	return DirtySegmentsInRootContext(ctx, nil, dbDir)
}

// DirtySegmentsInRootContext scans dbDir/wal through root (or an opened
// *os.Root bound to dbDir when root is nil), refusing symlinks and non-dir
// entries (including FIFOs) while honoring ctx cancellation between directory
// read batches.
func DirtySegmentsInRootContext(ctx context.Context, root *os.Root, dbDir string) ([]string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if root == nil {
		opened, err := os.OpenRoot(dbDir)
		if err != nil {
			if os.IsNotExist(err) {
				return nil, nil
			}
			return nil, err
		}
		defer opened.Close()
		root = opened
	}
	f, err := openWALDirInRoot(root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	walDir := filepath.Join(dbDir, "wal")
	const dirBatchSize = 256
	var dirty []string
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entries, readErr := f.ReadDir(dirBatchSize)
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			if IsSegmentName(name) {
				dirty = append(dirty, filepath.Join(walDir, name))
			}
		}
		if readErr != nil {
			if errorsIsEOF(readErr) {
				break
			}
			return nil, readErr
		}
	}
	sort.Strings(dirty)
	return dirty, nil
}

func errorsIsEOF(err error) bool {
	return err == io.EOF
}

func RequireCleanForReadOnlyOpen(dbDir string) error {
	return requireNoDirtySegmentsInRootContext(context.Background(), nil, dbDir, "read-only open")
}

func RequireCleanForOfflineMaintenance(dbDir string) error {
	return requireNoDirtySegmentsInRootContext(context.Background(), nil, dbDir, "offline maintenance")
}

// RequireCleanForOfflineMaintenanceContext is like
// RequireCleanForOfflineMaintenance but honors ctx cancellation.
func RequireCleanForOfflineMaintenanceContext(ctx context.Context, dbDir string) error {
	return requireNoDirtySegmentsInRootContext(ctx, nil, dbDir, "offline maintenance")
}

// RequireCleanForOfflineMaintenanceInRootContext is like
// RequireCleanForOfflineMaintenanceContext but reads wal/ strictly through the
// caller-bound *os.Root handle when non-nil.
func RequireCleanForOfflineMaintenanceInRootContext(ctx context.Context, root *os.Root, dbDir string) error {
	return requireNoDirtySegmentsInRootContext(ctx, root, dbDir, "offline maintenance")
}

func requireNoDirtySegmentsInRootContext(ctx context.Context, root *os.Root, dbDir, operation string) error {
	dirty, err := DirtySegmentsInRootContext(ctx, root, dbDir)
	if err != nil {
		return err
	}
	if len(dirty) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s found collection WAL segment %s", ErrCollectionWALRecoveryRequired, operation, filepath.Base(dirty[0]))
}
