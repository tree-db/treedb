package rootpublication

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

type stableIdentityOverride struct {
	identity StableIdentity
	owner    uint64
	recycled *recycledIdentity
}

type recycledIdentity struct {
	imageDir string
	bound    atomic.Bool
}

// matches binds a recycled physical ID on first use inside the image. The
// original object may still be live outside it. Retained-parent handles can
// have synthetic diagnostic names, so verify the open object itself. Once
// bound, the mapping follows the handle even across renames and unlinks.
func (r *recycledIdentity) matches(file *os.File) (bool, error) {
	if r.bound.Load() {
		return true, nil
	}
	info, err := file.Stat()
	if err != nil {
		return false, err
	}
	// Only a complete scan can rule out membership. Returning the native
	// ID on an inspection error would let one handle change identities.
	err = walkIdentityImage(r.imageDir, func(_ string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		candidate, err := d.Info()
		if err != nil {
			return err
		}
		if os.SameFile(info, candidate) {
			r.bound.Store(true)
			return filepath.SkipAll
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return r.bound.Load(), nil
}

// Temporary metadata can disappear between ReadDir and DirEntry.Info.
// Restart at the image root rather than skipping a vanished entry: a rename
// may have moved the object into a directory we already visited. Persistent
// churn and all other inspection errors still fail closed.
func walkIdentityImage(root string, visit fs.WalkDirFunc) error {
	const maxAttempts = 4
	for attempt := 1; ; attempt++ {
		err := filepath.WalkDir(root, visit)
		if attempt == maxAttempts || !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
}

var stableIdentityOverrides struct {
	sync.RWMutex
	nextOwner uint64
	byNative  map[StableIdentity]stableIdentityOverride
}

func stableIdentityFromFile(file *os.File) (StableIdentity, error) {
	if file == nil {
		return StableIdentity{}, os.ErrInvalid
	}
	native, err := platformStableIdentityFromFile(file)
	if err != nil {
		return StableIdentity{}, err
	}
	return testingStableIdentityOverride(native, file)
}

func testingStableIdentityOverride(native StableIdentity, file *os.File) (StableIdentity, error) {
	stableIdentityOverrides.RLock()
	defer stableIdentityOverrides.RUnlock()
	if len(stableIdentityOverrides.byNative) == 0 {
		return native, nil
	}
	key := native
	key.Generation = 0
	entry, ok := stableIdentityOverrides.byNative[key]
	if !ok {
		return native, nil
	}
	if entry.recycled != nil {
		match, err := entry.recycled.matches(file)
		if err != nil {
			return StableIdentity{}, fmt.Errorf("inspect recycled identity in test image: %w", err)
		}
		if !match {
			return native, nil
		}
	}
	return entry.identity, nil
}

// InstallStableIdentityOverridesForTesting installs a scoped physical-identity
// view for deterministic power-loss images. Materializing an oracle image must
// recreate its files, which changes host inode/file IDs even though a real
// crash preserves them. The oracle uses this hook to carry the captured
// physical identities across that test-only materialization boundary.
//
// Production callers must never use this function. It is internal to TreeDB,
// defaults to disabled, rejects overlapping scopes, and does not weaken the
// normal handle-based identity checks.
func InstallStableIdentityOverridesForTesting(imageDir string, overrides map[string]StableIdentity) (func(), error) {
	if len(overrides) == 0 {
		return func() {}, nil
	}
	if !filepath.IsAbs(imageDir) {
		return nil, fmt.Errorf("stable identity test image path is not absolute: %q", imageDir)
	}
	rebased := make(map[StableIdentity]stableIdentityOverride, len(overrides))
	for path, identity := range overrides {
		rel, err := filepath.Rel(imageDir, path)
		if err != nil || !filepath.IsLocal(rel) {
			return nil, fmt.Errorf("stable identity test override path outside image: %q", path)
		}
		identity.Generation = 0
		if !identity.valid() {
			return nil, fmt.Errorf("stable identity test override for %q is invalid", path)
		}
		file, err := os.Open(filepath.Clean(path))
		if err != nil {
			return nil, fmt.Errorf("open stable identity test override %q: %w", path, err)
		}
		native, nativeErr := platformStableIdentityFromFile(file)
		closeErr := file.Close()
		if nativeErr != nil {
			return nil, fmt.Errorf("capture native identity for test override %q: %w", path, nativeErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("close stable identity test override %q: %w", path, closeErr)
		}
		native.Generation = 0
		if !native.valid() {
			return nil, fmt.Errorf("native stable identity test override for %q is invalid", path)
		}
		if previous, exists := rebased[native]; exists && previous.identity != identity {
			return nil, fmt.Errorf("stable identity test override aliases conflicting native identity for %q", path)
		}
		rebased[native] = stableIdentityOverride{identity: identity}
	}

	// A fresh file in the reopened image can receive a native ID that
	// the host has recycled since capture. Leaving that ID unchanged
	// would alias the restored file that already claims it (e.g. two WAL
	// lanes trying to lease the same physical identity for deletion).
	// Close each open chain A -> B -> C with C -> A. A is displaced by
	// the override and is not itself a captured ID. Existing cycles need
	// no change. Walk backwards from sinks only, so even modeled aliases
	// cannot lead the walk into a cycle.
	predecessor := make(map[StableIdentity]StableIdentity, len(rebased))
	for native, captured := range rebased {
		predecessor[captured.identity] = native
	}
	for captured, displaced := range predecessor {
		if _, mapped := rebased[captured]; mapped {
			continue
		}
		for {
			previous, ok := predecessor[displaced]
			if !ok {
				break
			}
			displaced = previous
		}
		rebased[captured] = stableIdentityOverride{identity: displaced, recycled: &recycledIdentity{imageDir: imageDir}}
	}

	stableIdentityOverrides.Lock()
	defer stableIdentityOverrides.Unlock()
	if stableIdentityOverrides.byNative == nil {
		stableIdentityOverrides.byNative = make(map[StableIdentity]stableIdentityOverride)
	}
	for native := range rebased {
		if _, exists := stableIdentityOverrides.byNative[native]; exists {
			return nil, fmt.Errorf("stable identity test override already installed for native identity %+v", native)
		}
	}
	stableIdentityOverrides.nextOwner++
	owner := stableIdentityOverrides.nextOwner
	for native, entry := range rebased {
		entry.owner = owner
		stableIdentityOverrides.byNative[native] = entry
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			stableIdentityOverrides.Lock()
			defer stableIdentityOverrides.Unlock()
			for native := range rebased {
				if entry, exists := stableIdentityOverrides.byNative[native]; exists && entry.owner == owner {
					delete(stableIdentityOverrides.byNative, native)
				}
			}
		})
	}, nil
}
