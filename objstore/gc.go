package objstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

const defaultGCKeepRecentSnapshots = 2

// GCOptions configures GarbageCollectRemote.
type GCOptions struct {
	// ManifestKey optionally overrides the live pointer manifest key relative
	// to prefix (defaults to "manifest.json").
	ManifestKey string
	// KeepRecentSnapshots retains the N newest valid snapshots in addition to
	// the live manifest and any pinned/retention-age snapshots. Defaults to 2
	// when <= 0.
	KeepRecentSnapshots int
	// MinRetentionAge retains any valid snapshot whose CreatedAtUTC is younger
	// than MinRetentionAge relative to Now. Must be >= 0; 0 disables
	// snapshot-age retention (only live, pinned, and KeepRecentSnapshots apply).
	MinRetentionAge time.Duration
	// MinObjectAge skips deleting any candidate object whose LastModified is
	// younger than MinObjectAge relative to Now (protecting concurrent in-flight
	// uploads). Must be >= 0; 0 disables object-age skipping (no implicit grace
	// window).
	MinObjectAge time.Duration
	// PinnedSnapshotIDs lists snapshot IDs that must always be retained.
	PinnedSnapshotIDs []string
	// DryRun reports what would be deleted in GCStats without invoking Delete.
	DryRun bool
	// MaxDeletes caps the total number of deletions (expired manifests plus
	// unreferenced objects) performed in a single GC pass when > 0. Must be >= 0.
	MaxDeletes int
	// Now optionally overrides the wall clock (UTC). Defaults to time.Now.
	Now func() time.Time
}

// GCStats summarizes objects scanned, retained, skipped, and deleted by
// GarbageCollectRemote.
type GCStats struct {
	ObjectsScanned             int
	SnapshotsScanned           int
	SnapshotsRetained          int
	ExpiredManifestsDeleted    int
	UnreferencedObjectsDeleted int
	BytesReclaimed             int64
	SkippedTooNew              int
}

func listAllObjects(ctx context.Context, lb ListBackend, prefix string) ([]ObjectEntry, error) {
	var (
		all    []ObjectEntry
		cursor string
	)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		page, err := lb.List(ctx, prefix, cursor, 0)
		if err != nil {
			return nil, err
		}
		all = append(all, page.Objects...)
		if !page.Truncated {
			return all, nil
		}
		if page.NextCursor == "" || page.NextCursor == cursor {
			return nil, fmt.Errorf("objstore: gc list %q stalled on cursor %q", prefix, page.NextCursor)
		}
		cursor = page.NextCursor
	}
}

func parseSnapshotManifestKey(snapshotsPrefix, key string) (snapID string, ok bool) {
	if !strings.HasPrefix(key, snapshotsPrefix) {
		return "", false
	}
	rest := strings.TrimPrefix(key, snapshotsPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] != DefaultManifestFileName {
		return "", false
	}
	return parts[0], true
}

func parseManifestCreatedAt(raw string, fallback time.Time) time.Time {
	trimmed := strings.TrimSpace(raw)
	if trimmed != "" {
		if ts, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
			return ts.UTC()
		}
		if ts, err := time.Parse(time.RFC3339, trimmed); err == nil {
			return ts.UTC()
		}
	}
	if !fallback.IsZero() {
		return fallback.UTC()
	}
	return time.Time{}
}

func isObjectTooNew(now time.Time, lastModified time.Time, minAge time.Duration) bool {
	if minAge <= 0 {
		return false
	}
	if lastModified.IsZero() {
		// Fail safe when an object timestamp is absent under an active MinObjectAge.
		return true
	}
	return now.Sub(lastModified.UTC()) < minAge
}

// GarbageCollectRemote performs fail-closed reachability-based garbage
// collection under prefix.
//
// Safety invariants:
//  1. Fails closed with 0 deletions if backend does not support both
//     ListBackend and DeleteBackend.
//  2. Fetches, parses, and validates live <prefix>/manifest.json FIRST; aborts
//     with 0 deletions on any fetch, parse, or validation error.
//  3. Retains the live manifest's SnapshotID, all PinnedSnapshotIDs, the
//     KeepRecentSnapshots newest valid snapshots, and any valid snapshot with
//     CreatedAtUTC within MinRetentionAge.
//  4. Protects every object referenced by any retained snapshot manifest
//     (RemoteSegments, RemoteColumnAssets, MetaFile), all retained versioned
//     manifest keys, and live <prefix>/manifest.json.
//  5. Skips any candidate object whose LastModified is within MinObjectAge of
//     Now (and retains references of any expired valid manifest skipped as too
//     new so no remaining manifest can ever dangle).
//  6. Deletes expired snapshot manifests BEFORE deleting unreferenced
//     segment/asset/meta objects so an interrupted GC pass never leaves a
//     dangling manifest.
func GarbageCollectRemote(ctx context.Context, backend Backend, prefix string, opts GCOptions) (GCStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return GCStats{}, err
	}
	if backend == nil {
		return GCStats{}, errors.New("objstore: backend is nil")
	}

	lb, okList := backend.(ListBackend)
	db, okDel := backend.(DeleteBackend)
	if fb, isFailover := backend.(*FailoverBackend); isFailover {
		okList = fb.supportsList()
		okDel = fb.supportsDelete()
	}
	if !okList || !okDel {
		return GCStats{}, errors.New("objstore: GarbageCollectRemote requires a backend implementing both ListBackend and DeleteBackend")
	}

	if opts.MinRetentionAge < 0 {
		return GCStats{}, fmt.Errorf("objstore: gc MinRetentionAge must be >= 0 (got %s)", opts.MinRetentionAge)
	}
	if opts.MinObjectAge < 0 {
		return GCStats{}, fmt.Errorf("objstore: gc MinObjectAge must be >= 0 (got %s)", opts.MinObjectAge)
	}
	if opts.MaxDeletes < 0 {
		return GCStats{}, fmt.Errorf("objstore: gc MaxDeletes must be >= 0 (got %d)", opts.MaxDeletes)
	}

	now := time.Now().UTC()
	if opts.Now != nil {
		now = opts.Now().UTC()
	}
	keepRecent := opts.KeepRecentSnapshots
	if keepRecent <= 0 {
		keepRecent = defaultGCKeepRecentSnapshots
	}

	// Step 1: Fail-closed fetch & validate live pointer manifest FIRST.
	manifestRelKey := strings.TrimSpace(opts.ManifestKey)
	if manifestRelKey == "" {
		manifestRelKey = DefaultManifestFileName
	}
	if _, err := validateSafeRelPath(manifestRelKey); err != nil {
		return GCStats{}, fmt.Errorf("objstore: gc invalid ManifestKey %q: %w", opts.ManifestKey, err)
	}
	liveManifestKey := joinPrefixKey(prefix, manifestRelKey)
	rawLive, err := backend.Get(ctx, liveManifestKey)
	if err != nil {
		return GCStats{}, fmt.Errorf("objstore: gc fetch live manifest %q: %w", liveManifestKey, err)
	}
	var liveManifest SnapshotManifest
	if err := json.Unmarshal(rawLive, &liveManifest); err != nil {
		return GCStats{}, fmt.Errorf("objstore: gc parse live manifest %q: %w", liveManifestKey, err)
	}
	if err := validateManifest(&liveManifest); err != nil {
		return GCStats{}, fmt.Errorf("objstore: gc validate live manifest %q: %w", liveManifestKey, err)
	}

	basePrefix := strings.Trim(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	var listRootPrefix, snapshotsPrefix string
	if basePrefix != "" {
		listRootPrefix = basePrefix + "/"
		snapshotsPrefix = basePrefix + "/snapshots/"
	} else {
		listRootPrefix = ""
		snapshotsPrefix = "snapshots/"
	}

	// Step 2: List <prefix>/snapshots/ and <prefix>/.
	snapEntries, err := listAllObjects(ctx, lb, snapshotsPrefix)
	if err != nil {
		return GCStats{}, fmt.Errorf("objstore: gc list snapshots %q: %w", snapshotsPrefix, err)
	}
	allEntries, err := listAllObjects(ctx, lb, listRootPrefix)
	if err != nil {
		return GCStats{}, fmt.Errorf("objstore: gc list prefix %q: %w", listRootPrefix, err)
	}

	objectsByKey := make(map[string]ObjectEntry, len(allEntries)+len(snapEntries))
	for _, entry := range allEntries {
		objectsByKey[entry.Key] = entry
	}
	for _, entry := range snapEntries {
		if existing, ok := objectsByKey[entry.Key]; !ok || entry.LastModified.After(existing.LastModified) {
			objectsByKey[entry.Key] = entry
		}
	}

	var stats GCStats
	stats.ObjectsScanned = len(objectsByKey)

	pinnedSet := make(map[string]struct{}, len(opts.PinnedSnapshotIDs))
	for _, id := range opts.PinnedSnapshotIDs {
		trimmed := strings.TrimSpace(id)
		if trimmed != "" {
			pinnedSet[trimmed] = struct{}{}
		}
	}

	// Step 3: Parse snapshot manifests discovered under <prefix>/snapshots/.
	type snapshotRecord struct {
		snapID       string
		manifestKey  string
		entry        ObjectEntry
		manifest     *SnapshotManifest
		createdAt    time.Time
		lastModified time.Time
	}

	manifestKeys := make([]string, 0)
	for key := range objectsByKey {
		if _, ok := parseSnapshotManifestKey(snapshotsPrefix, key); ok {
			manifestKeys = append(manifestKeys, key)
		}
	}
	sort.Strings(manifestKeys)

	validSnaps := make([]snapshotRecord, 0, len(manifestKeys))
	validSnapByKey := make(map[string]snapshotRecord, len(manifestKeys))
	sawLiveInSnapshots := false

	for _, mKey := range manifestKeys {
		snapID, _ := parseSnapshotManifestKey(snapshotsPrefix, mKey)
		entry := objectsByKey[mKey]
		stats.SnapshotsScanned++

		raw, getErr := backend.Get(ctx, mKey)
		if getErr != nil {
			if errors.Is(getErr, ErrNotFound) {
				continue
			}
			return GCStats{}, fmt.Errorf("objstore: gc fetch snapshot manifest %q: %w", mKey, getErr)
		}

		var m SnapshotManifest
		if err := json.Unmarshal(raw, &m); err != nil {
			return GCStats{}, fmt.Errorf("objstore: gc parse snapshot manifest %q: %w", mKey, err)
		}
		if err := validateManifest(&m); err != nil {
			return GCStats{}, fmt.Errorf("objstore: gc validate snapshot manifest %q: %w", mKey, err)
		}
		if m.SnapshotID != snapID {
			return GCStats{}, fmt.Errorf("objstore: gc snapshot manifest %q snapshot_id %q does not match directory %q", mKey, m.SnapshotID, snapID)
		}

		effectiveID := m.SnapshotID
		if effectiveID == liveManifest.SnapshotID || snapID == liveManifest.SnapshotID {
			sawLiveInSnapshots = true
		}
		rec := snapshotRecord{
			snapID:       effectiveID,
			manifestKey:  mKey,
			entry:        entry,
			manifest:     &m,
			createdAt:    parseManifestCreatedAt(m.CreatedAtUTC, entry.LastModified),
			lastModified: entry.LastModified.UTC(),
		}
		validSnaps = append(validSnaps, rec)
		validSnapByKey[mKey] = rec
	}

	// Step 4: Sort valid snapshots newest-first and determine retention set.
	sort.Slice(validSnaps, func(i, j int) bool {
		if !validSnaps[i].createdAt.Equal(validSnaps[j].createdAt) {
			return validSnaps[i].createdAt.After(validSnaps[j].createdAt)
		}
		if !validSnaps[i].lastModified.Equal(validSnaps[j].lastModified) {
			return validSnaps[i].lastModified.After(validSnaps[j].lastModified)
		}
		return validSnaps[i].snapID > validSnaps[j].snapID
	})

	retainedIDs := make(map[string]struct{}, keepRecent+len(pinnedSet)+1)
	retainedIDs[liveManifest.SnapshotID] = struct{}{}
	for id := range pinnedSet {
		retainedIDs[id] = struct{}{}
	}
	for i := 0; i < len(validSnaps) && i < keepRecent; i++ {
		retainedIDs[validSnaps[i].snapID] = struct{}{}
	}
	if opts.MinRetentionAge > 0 {
		for _, snap := range validSnaps {
			if snap.createdAt.IsZero() || now.Sub(snap.createdAt) < opts.MinRetentionAge {
				retainedIDs[snap.snapID] = struct{}{}
			}
		}
	}

	// Step 5: Build exact live key set.
	liveKeys := make(map[string]struct{})
	liveKeys[liveManifestKey] = struct{}{}

	markManifestLive := func(m *SnapshotManifest, manifestKey string) {
		if manifestKey != "" {
			liveKeys[manifestKey] = struct{}{}
		}
		if m == nil {
			return
		}
		liveKeys[joinPrefixKey(prefix, "snapshots", m.SnapshotID, DefaultManifestFileName)] = struct{}{}
		liveKeys[joinPrefixKey(prefix, m.MetaFile)] = struct{}{}
		for _, seg := range m.RemoteSegments {
			liveKeys[joinPrefixKey(prefix, seg.ObjectKey)] = struct{}{}
		}
		for _, asset := range m.RemoteColumnAssets {
			liveKeys[joinPrefixKey(prefix, asset.ObjectKey)] = struct{}{}
		}
	}

	markManifestLive(&liveManifest, "")
	for id := range pinnedSet {
		liveKeys[joinPrefixKey(prefix, "snapshots", id, DefaultManifestFileName)] = struct{}{}
	}

	retainedValidCount := 0
	for _, snap := range validSnaps {
		if _, keep := retainedIDs[snap.snapID]; keep {
			markManifestLive(snap.manifest, snap.manifestKey)
			retainedValidCount++
		}
	}
	stats.SnapshotsRetained = retainedValidCount
	if !sawLiveInSnapshots {
		stats.SnapshotsRetained++
	}

	// Step 6: Partition deletion candidates: expired manifests FIRST, then
	// unreferenced objects. Any expired valid manifest skipped due to
	// MinObjectAge keeps its referenced objects live so it never dangles.
	var expiredManifestCandidates []ObjectEntry
	for _, mKey := range manifestKeys {
		if _, live := liveKeys[mKey]; live {
			continue
		}
		entry := objectsByKey[mKey]
		if isObjectTooNew(now, entry.LastModified, opts.MinObjectAge) {
			stats.SkippedTooNew++
			if rec, ok := validSnapByKey[mKey]; ok {
				markManifestLive(rec.manifest, rec.manifestKey)
			} else {
				liveKeys[mKey] = struct{}{}
			}
			continue
		}
		expiredManifestCandidates = append(expiredManifestCandidates, entry)
	}

	// Delete expired manifests first. If MaxDeletes stops before all expired
	// manifests are removed, we stop before unreferenced objects so no remaining
	// manifest can dangle.
	totalDeleted := 0
	for _, entry := range expiredManifestCandidates {
		if opts.MaxDeletes > 0 && totalDeleted >= opts.MaxDeletes {
			return stats, nil
		}
		if !opts.DryRun {
			if err := db.Delete(ctx, entry.Key); err != nil {
				return stats, fmt.Errorf("objstore: gc delete expired manifest %q: %w", entry.Key, err)
			}
		}
		totalDeleted++
		stats.ExpiredManifestsDeleted++
		stats.BytesReclaimed += entry.Size
	}

	// Now collect unreferenced segment/asset/meta/other objects not in liveKeys.
	unreferencedKeys := make([]string, 0)
	for key := range objectsByKey {
		if _, live := liveKeys[key]; live {
			continue
		}
		if _, isManifest := parseSnapshotManifestKey(snapshotsPrefix, key); isManifest {
			continue
		}
		unreferencedKeys = append(unreferencedKeys, key)
	}
	sort.Strings(unreferencedKeys)

	for _, key := range unreferencedKeys {
		if opts.MaxDeletes > 0 && totalDeleted >= opts.MaxDeletes {
			return stats, nil
		}
		entry := objectsByKey[key]
		if isObjectTooNew(now, entry.LastModified, opts.MinObjectAge) {
			stats.SkippedTooNew++
			continue
		}
		if !opts.DryRun {
			if err := db.Delete(ctx, entry.Key); err != nil {
				return stats, fmt.Errorf("objstore: gc delete unreferenced object %q: %w", entry.Key, err)
			}
		}
		totalDeleted++
		stats.UnreferencedObjectsDeleted++
		stats.BytesReclaimed += entry.Size
	}

	return stats, nil
}
