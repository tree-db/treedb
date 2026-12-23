package db

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/stableio"
)

// The segment phase can publish new manifests. Its old recovery capture is
// deliberately not reused: pin both durable slots and all publication resources
// again before admitting any immutable revision deletion.
func (db *DB) gcLeafManifestRevisions(ctx context.Context, opts LeafGenerationGCOptions, stats *LeafGenerationGCStats) error {
	db.teardownMu.RLock()
	defer db.teardownMu.RUnlock()
	if db.closing.Load() {
		return ErrClosed
	}
	if err := db.admitLeafGenerationMaintenance(ctx, opts.MaintenanceLimits); err != nil {
		return err
	}
	// Compatibility stores cannot mint immutable revision authority. Preserve
	// the lawful segment phase without requiring a stable revision capture.
	store := db.leafGenerationManifestStore
	if store == nil {
		return rootpublication.ErrUnresolvedResource
	}
	if store.mode == leafGenerationManifestCompatibility {
		stats.ManifestRevisionGCUnsupported = true
		return nil
	}
	var roots *RecoverableRootSet
	var err error
	if opts.DryRun {
		roots, err = db.captureRecoverableRootSetForInspectionWithMaintenanceLockHeld(ctx)
	} else {
		roots, err = db.captureRecoverableRootSetWithMaintenanceLockHeld(ctx)
	}
	if err != nil {
		return err
	}
	defer roots.Release()
	// Snapshot the protected active, visible, and stale-view manifest revisions
	// under writeMu and rootReuseMu, then release both before scanning the
	// directory, renaming/unlinking, or calling stableio.SyncDirectory (fsync).
	//
	// Lock order: teardownMu.RLock -> [maintenanceMu] -> writeMu ->
	// (rootReuseMu -> db.mu / leafGenerationPins.mu, released) -> store.mu.
	// Holding store.mu across the release of writeMu guarantees no newer
	// revision (nor any reused abandoned revision number) can be minted until
	// gcRevisionsWithHeldViewsLocked returns, while readers calling
	// rootReuseMu.RLock() never touch store.mu and stay non-blocking.
	var activeRevision, visibleRevision, maxKnownRevision uint64
	var heldPins leafGenerationHeldPins
	func() {
		db.writeMu.Lock()
		defer db.writeMu.Unlock()
		err = roots.Revalidate()
		if err != nil {
			return
		}
		db.rootReuseMu.Lock()
		db.mu.RLock()
		if db.leafGenerationManifest != nil {
			activeRevision = db.leafGenerationManifest.ManifestRevision
		}
		db.mu.RUnlock()
		if view := db.snapshotViewRO.Load(); view != nil && view.state != nil && view.state.LeafGenerations != nil && view.state.LeafGenerations.sourceManifest != nil {
			visibleRevision = view.state.LeafGenerations.sourceManifest.ManifestRevision
		}
		heldPins = db.leafGenerationPins.snapshotHeldPins()
		db.rootReuseMu.Unlock()
		store.mu.Lock()
		maxKnownRevision = store.lastRevision
		if store.currentRevision > maxKnownRevision {
			maxKnownRevision = store.currentRevision
		}
	}()
	if err != nil {
		return err
	}
	defer store.mu.Unlock()
	return store.gcRevisionsWithHeldViewsLocked(ctx, opts, stats, func(m *leafGenerationManifest) bool {
		if maxKnownRevision != 0 && m.ManifestRevision > maxKnownRevision {
			return true
		}
		if activeRevision != 0 && m.ManifestRevision == activeRevision {
			return true
		}
		if visibleRevision != 0 && m.ManifestRevision == visibleRevision {
			return true
		}
		return heldPins.protects(m)
	})
}

// Each selected handle remains live through unlink: Unix numeric identities
// alone cannot authorize reopening an earlier capture after inode reuse.
const leafManifestRevisionGCBatchSize = 16

type leafManifestRevisionGCFile struct {
	name     string
	file     *os.File
	identity rootpublication.StableIdentity
	size     int64
	manifest *leafGenerationManifest
	lease    *rootpublication.IdentityDeleteLease
}

func (s *leafGenerationManifestStore) gcRevisions(ctx context.Context, opts LeafGenerationGCOptions, stats *LeafGenerationGCStats) error {
	return s.gcRevisionsWithHeldViews(ctx, opts, stats, nil)
}

func (s *leafGenerationManifestStore) gcRevisionsWithHeldViews(ctx context.Context, opts LeafGenerationGCOptions, stats *LeafGenerationGCStats, held func(*leafGenerationManifest) bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gcRevisionsWithHeldViewsLocked(ctx, opts, stats, held)
}

func (s *leafGenerationManifestStore) gcRevisionsWithHeldViewsLocked(ctx context.Context, opts LeafGenerationGCOptions, stats *LeafGenerationGCStats, held func(*leafGenerationManifest) bool) error {
	if s.closed {
		return ErrClosed
	}
	if s.poisoned {
		return ErrRecoveryRequired
	}
	if s.mode != leafGenerationManifestStable || s.parent == nil || s.registry == nil || s.stableCapability == nil || !s.stableCapability() {
		return rootpublication.ErrNamespacePersistenceUnsupported
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	parentID, err := rootpublication.StableIdentityFromFile(s.parent)
	if err != nil {
		return err
	}
	maxDiskRev, _, err := s.highestDurableManifestRevisionBoundedLocked(ctx, opts.MaintenanceLimits)
	if err != nil {
		return err
	}
	currentRev := maxDiskRev
	if s.currentRevision > currentRev {
		currentRev = s.currentRevision
	}
	if currentRev == 0 {
		return rootpublication.ErrUnresolvedResource
	}
	currentName := leafGenerationDurableManifestFileName(currentRev)
	// Saved names/digests control scheduling and detect inventory changes, never
	// deletion authority. Every batch captures fresh exact handles and validates
	// the entire directory before unlinking. This bounds descriptors independently
	// of revision churn, at O(N²/batch-size) worst-case maintenance scan cost.
	inventory := make(map[string][32]byte)
	pending := make(map[string]bool)
	first := true
	sawIdentityPinned := false
	for {
		entries, scannedBytes := 0, int64(0)
		files, census, batchIdentityPinned, err := s.scanRevisionGCBatch(ctx, opts, held, parentID, currentName, first, inventory, pending, &entries, &scannedBytes)
		if err != nil {
			return err
		}
		if batchIdentityPinned {
			sawIdentityPinned = true
		}
		if first {
			stats.ManifestRevisionsTotal += census.ManifestRevisionsTotal
			stats.ManifestRevisionsProtected += census.ManifestRevisionsProtected
			stats.ManifestRevisionsEligible += census.ManifestRevisionsEligible
			stats.ManifestRevisionBytesEligible += census.ManifestRevisionBytesEligible
			first = false
		}
		// All selected handles and leases survive validation and deletion. Close and
		// abort every remaining capture on partial failure, including cancellation.
		err = func() error {
			defer closeRevisionGCBatch(files)
			if opts.DryRun {
				return nil
			}
			for _, f := range files {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := s.deleteRevisionLocked(f, f.lease); err != nil {
					return err
				}
				stats.ManifestRevisionsDeleted++
				stats.ManifestRevisionBytesDeleted += f.size
				delete(pending, f.name)
				delete(inventory, f.name)
			}
			return nil
		}()
		if err != nil {
			return err
		}
		if opts.DryRun || len(pending) == 0 {
			if !opts.DryRun {
				if stats.ManifestRevisionsTotal-stats.ManifestRevisionsDeleted <= 1 {
					s.obsoleteRevisionsPossible = false
					s.obsoleteRevisionsUncheckedOrPinned = false
				} else {
					// Keep revision cleanup eligible only when an external
					// stable-resource identity pin blocked deletion (invisible
					// to the commitSeq/stateVersion/manifestRevision/pinnedCount
					// clean-scan memo). Memo-tracked active/visible/heldPins
					// protections must not bypass the quiet window or loop.
					s.obsoleteRevisionsUncheckedOrPinned = sawIdentityPinned
				}
			}
			return nil
		}
	}
}

func closeRevisionGCBatch(files []leafManifestRevisionGCFile) {
	for _, f := range files {
		f.lease.Abort()
		_ = f.file.Close()
	}
}

// Footprint limits are checked independently for each complete inventory, as
// required by MaintenanceLimits; they are not cumulative I/O quotas. Each scan
// rechecks current/held/registry protection from fresh captures.
func (s *leafGenerationManifestStore) scanRevisionGCBatch(ctx context.Context, opts LeafGenerationGCOptions, held func(*leafGenerationManifest) bool, parentID rootpublication.StableIdentity, currentName string, first bool, inventory map[string][32]byte, pending map[string]bool, entries *int, scannedBytes *int64) (files []leafManifestRevisionGCFile, census LeafGenerationGCStats, sawIdentityPinned bool, resultErr error) {
	defer func() {
		if resultErr != nil {
			closeRevisionGCBatch(files)
			files = nil
		}
	}()
	if _, err := s.parent.Seek(0, io.SeekStart); err != nil {
		return nil, census, false, err
	}
	currentFound := false
	seenPending := make(map[string]bool)
	for {
		if err := ctx.Err(); err != nil {
			return files, census, sawIdentityPinned, err
		}
		batch, readErr := s.parent.ReadDir(64)
		for _, entry := range batch {
			*entries++
			if opts.MaintenanceLimits.enabled() && *entries > opts.MaintenanceLimits.NativeEntries {
				return files, census, sawIdentityPinned, ErrLeafGenerationMaintenanceLimit
			}
			name := entry.Name()
			if strings.HasPrefix(name, "manifest.gc.") {
				return files, census, sawIdentityPinned, ErrRecoveryRequired
			}
			if !strings.HasPrefix(name, "manifest.durable.") {
				continue
			}
			// An unselected capture is closed immediately. Selected exact handles are
			// moved into files and kept open until the whole scan and deletion finish.
			err := func() error {
				file, err := rootpublication.OpenStableChildFile(s.parent, name, os.O_RDONLY, 0)
				if err != nil {
					return err
				}
				retained := false
				defer func() {
					if !retained {
						_ = file.Close()
					}
				}()
				info, err := file.Stat()
				if err != nil {
					return err
				}
				if !info.Mode().IsRegular() || info.Size() < 0 {
					return rootpublication.ErrResourceConflict
				}
				*scannedBytes += info.Size()
				if opts.MaintenanceLimits.enabled() && *scannedBytes > opts.MaintenanceLimits.NativeBytes {
					return ErrLeafGenerationMaintenanceLimit
				}
				identity, err := rootpublication.StableIdentityFromFile(file)
				if err != nil {
					return err
				}
				data, err := io.ReadAll(file)
				if err != nil {
					return err
				}
				if name == currentName {
					currentFound = true
				}
				manifest, err := decodeLeafGenerationManifest(data, name)
				if err != nil {
					return err
				}
				if name != leafGenerationDurableManifestFileName(manifest.ManifestRevision) {
					return rootpublication.ErrResourceConflict
				}
				if err := rootpublication.ValidateStableChildLink(s.parent, file, name); err != nil {
					return err
				}
				digest := sha256.Sum256(data)
				if first {
					inventory[name] = digest
				} else if expected, ok := inventory[name]; !ok || expected != digest {
					return rootpublication.ErrResourceConflict
				}
				if pending[name] {
					seenPending[name] = true
				}
				if first {
					census.ManifestRevisionsTotal++
				}
				if name == currentName || (held != nil && held(manifest)) {
					if first {
						census.ManifestRevisionsProtected++
					}
					delete(pending, name)
					return nil
				}
				if !first && !pending[name] {
					return nil
				}
				namespace := fmt.Sprintf("%s:%d:%x/%s", parentID.Platform, parentID.VolumeID, parentID.ObjectID, name)
				lease, err := s.registry.BeginDeleteAt(identity, namespace)
				if errors.Is(err, rootpublication.ErrResourcePinned) {
					sawIdentityPinned = true
					if first {
						census.ManifestRevisionsProtected++
					}
					delete(pending, name)
					return nil
				}
				if err != nil {
					return err
				}
				if first {
					census.ManifestRevisionsEligible++
					census.ManifestRevisionBytesEligible += info.Size()
					pending[name] = true
				}
				if opts.DryRun || len(files) == leafManifestRevisionGCBatchSize {
					lease.Abort()
					return nil
				}
				files = append(files, leafManifestRevisionGCFile{name: name, file: file, identity: identity, size: info.Size(), manifest: manifest, lease: lease})
				retained = true
				return nil
			}()
			if err != nil {
				return files, census, sawIdentityPinned, err
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return files, census, sawIdentityPinned, readErr
		}
	}
	if !currentFound {
		return files, census, sawIdentityPinned, rootpublication.ErrUnresolvedResource
	}
	if !first {
		for name := range pending {
			if !seenPending[name] {
				return files, census, sawIdentityPinned, rootpublication.ErrResourceConflict
			}
		}
	}
	return files, census, sawIdentityPinned, nil
}

func (s *leafGenerationManifestStore) deleteRevisionLocked(f leafManifestRevisionGCFile, lease *rootpublication.IdentityDeleteLease) error {
	defer lease.Abort()
	if err := rootpublication.ValidateStableChildLink(s.parent, f.file, f.name); err != nil {
		return err
	}
	// A private same-parent name separates identity validation from deletion of
	// the canonical name. Rebinding the canonical name after this rename cannot
	// cause its replacement to be unlinked.
	s.tempSeq++
	quarantine := fmt.Sprintf("manifest.gc.%016x.tmp", s.tempSeq)
	placeholder, err := rootpublication.OpenStableChildFile(s.parent, quarantine, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer placeholder.Close()
	cleanupQuarantine := func(primary error) error {
		// Keep the placeholder incarnation alive and never unlink a foreign child
		// rebound under its private name. A failed cleanup retains ambiguity evidence.
		if cleanupErr := rootpublication.ValidateStableChildLink(s.parent, placeholder, quarantine); cleanupErr != nil {
			return s.ambiguous(errors.Join(primary, fmt.Errorf("validate revision quarantine %q: %w", quarantine, cleanupErr)))
		}
		if cleanupErr := rootpublication.RemoveStableChildFile(s.parent, quarantine); cleanupErr != nil {
			return s.ambiguous(errors.Join(primary, fmt.Errorf("remove revision quarantine %q: %w", quarantine, cleanupErr)))
		}
		return primary
	}
	if s.hooks.BeforeRename != nil {
		if err := s.hooks.BeforeRename(); err != nil {
			return cleanupQuarantine(err)
		}
	}
	// A successful hook may still have rebound the private destination. Validate
	// its retained incarnation before the rename can overwrite anything there.
	if err := rootpublication.ValidateStableChildLink(s.parent, placeholder, quarantine); err != nil {
		return cleanupQuarantine(err)
	}
	if err := rootpublication.RenameStableChildFile(s.parent, f.name, quarantine); err != nil {
		return cleanupQuarantine(err)
	}
	if err := rootpublication.ValidateStableChildLink(s.parent, f.file, quarantine); err != nil {
		// Restore without overwriting any new canonical child. An unresolved
		// collision preserves both pieces of evidence and poisons maintenance.
		restoreErr := rootpublication.LinkStableChildFileNoReplace(s.parent, quarantine, f.name)
		if restoreErr == nil {
			restoreErr = rootpublication.RemoveStableChildFile(s.parent, quarantine)
		}
		return s.ambiguous(errors.Join(err, restoreErr))
	}
	if err := observeStableNamespaceMutation(durabilitycut.NamespaceRename, durabilitycut.ResourceOuterLeaf, s.leafDir, filepath.Join(s.leafDir, f.name), filepath.Join(s.leafDir, quarantine), s.parent, f.file, f.name, quarantine); err != nil {
		return s.ambiguous(err)
	}
	if err := rootpublication.RemoveStableChildFile(s.parent, quarantine); err != nil {
		return s.ambiguous(err)
	}
	if err := observeStableNamespaceMutation(durabilitycut.NamespaceUnlink, durabilitycut.ResourceOuterLeaf, s.leafDir, filepath.Join(s.leafDir, quarantine), "", s.parent, f.file, quarantine, ""); err != nil {
		return s.ambiguous(err)
	}
	if err := durabilitycut.EmitPath(durabilitycut.BeforeDeletionDirectorySync, durabilitycut.ResourceOuterLeaf, s.leafDir, s.leafDir); err != nil {
		return s.ambiguous(err)
	}
	if err := stableio.SyncDirectory(s.parent); err != nil {
		return s.ambiguous(err)
	}
	if err := durabilitycut.EmitPath(durabilitycut.AfterDeletionDirectorySync, durabilitycut.ResourceOuterLeaf, s.leafDir, s.leafDir); err != nil {
		return s.ambiguous(err)
	}
	s.durabilityCounters.NamespaceSyncs.Add(1)
	lease.CommitDeleted()
	return nil
}
