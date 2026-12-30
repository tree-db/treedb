package objstore

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"path"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/prince776/go-dst-kit/dst"
)

const (
	defaultGCKeepRecentSnapshots = 2
	defaultGCLeaseTTL            = 5 * time.Minute
)

// GCOptions configures GarbageCollectRemote.
type GCOptions struct {
	// ManifestKey optionally overrides the live pointer manifest key relative
	// to prefix (defaults to "manifest.json").
	ManifestKey string
	// RollbackPointerKey optionally names a rollback pointer JSON key relative
	// to prefix (e.g. "previous_snapshot.json"). When set and present, its
	// snapshot_id is parsed (accepting explicit {"snapshot_id": null} as no
	// rollback target; failing closed on malformed JSON, non-object JSON,
	// duplicate snapshot_id keys, invalid/empty non-null snapshot_id, or
	// missing referenced snapshot manifest) and that snapshot plus all
	// referenced objects are retained.
	//
	// Writers that update RollbackPointerKey must either share the GC
	// lease/fencing protocol or be externally serialized with
	// GarbageCollectRemote. As defense in depth, GarbageCollectRemote re-reads
	// the rollback pointer immediately before deleting any object and fails
	// closed with ErrPreconditionFailed if it changed or appeared since the
	// initial read.
	RollbackPointerKey string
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
	// window). Because plain S3 DELETE carries no server-side fencing token,
	// production deployments should set MinObjectAge well above LeaseTTL and
	// maximum collector pause duration (and serialize legacy unconditional
	// PublishSnapshot callers externally).
	MinObjectAge time.Duration
	// PinnedSnapshotIDs lists snapshot IDs that must always be retained.
	PinnedSnapshotIDs []string
	// DryRun reports what would be deleted in GCStats without invoking Delete.
	DryRun bool
	// MaxDeletes caps the total number of deletions (expired manifests plus
	// unreferenced objects) performed in a single GC pass when > 0. Must be >= 0.
	MaxDeletes int
	// LeaseTTL controls how long GarbageCollectRemote fences the pointer
	// manifest with an active GC lease before sweeping expired manifests and
	// unreferenced objects. Defaults to 5m when <= 0; must be >= 0.
	LeaseTTL time.Duration
	// AllowUnfenced permits GarbageCollectRemote to sweep a backend that does
	// not implement ConditionalBackend when the caller serializes publishers
	// externally. When false (default), GC fails closed if the authoritative
	// backend cannot CAS-fence the pointer manifest.
	AllowUnfenced bool
	// Now optionally overrides the wall clock (UTC). Defaults to time.Now.
	Now func() time.Time
	// World optionally supplies a go-dst-kit simulation World for default wall
	// clock, lease-ID randomness, and lease-release timeout. Nil defaults to
	// dst.Or(nil) (standard library in production, active simulated World
	// under dsttest).
	World *dst.World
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
	BytesRetained              int64
	SkippedTooNew              int
	SkippedTooNewBytes         int64
}

func listAllObjects(ctx context.Context, lb ListBackend, prefix string) ([]ObjectEntry, error) {
	var (
		all    []ObjectEntry
		cursor string
	)
	seen := make(map[string]struct{})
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
		if _, dup := seen[page.NextCursor]; dup {
			return nil, fmt.Errorf("objstore: gc list %q encountered cursor cycle %q", prefix, page.NextCursor)
		}
		seen[page.NextCursor] = struct{}{}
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

const maxBackendUnwrapDepth = 16

type transparentBackendUnwrapper interface {
	UnwrapTransparentBackend() Backend
}

func unwrapAuthoritativeBackend(b Backend) (Backend, error) {
	if b == nil {
		return nil, errors.New("objstore: backend is nil")
	}
	cur := b
	lastPrimary := b
	sawFailover := false
	var seenFailover map[*FailoverBackend]struct{}
	transparentDepth := 0
	for {
		if fb, ok := cur.(*FailoverBackend); ok {
			if fb == nil || fb.primary == nil {
				return nil, errors.New("objstore: failover primary backend is nil")
			}
			if seenFailover == nil {
				seenFailover = make(map[*FailoverBackend]struct{})
			}
			if _, dup := seenFailover[fb]; dup {
				return nil, errors.New("objstore: failover backend cycle detected")
			}
			seenFailover[fb] = struct{}{}
			lastPrimary = fb.primary
			cur = fb.primary
			sawFailover = true
			// Distinct failover links are guarded by seenFailover rather than
			// charged against the transparent-wrapper depth limit.
			transparentDepth = 0
			continue
		}
		if uw, ok := cur.(transparentBackendUnwrapper); ok {
			if transparentDepth >= maxBackendUnwrapDepth {
				return nil, errors.New("objstore: backend unwrap depth exceeded")
			}
			inner := uw.UnwrapTransparentBackend()
			if inner == nil {
				return nil, errors.New("objstore: backend is nil")
			}
			transparentDepth++
			cur = inner
			continue
		}
		break
	}
	if cur == nil {
		return nil, errors.New("objstore: backend is nil")
	}
	if !sawFailover {
		// Preserve outermost wrapper (e.g. meter.MeteredBackend) when no
		// FailoverBackend is present so metering remains active during staging.
		return b, nil
	}
	// When a FailoverBackend was found inside a transparent wrapper, return its
	// primary so staging never deduplicates against fallback. Callers wanting
	// metered failover should meter primary and fallback separately and keep
	// FailoverBackend outermost.
	return lastPrimary, nil
}

func unwrapAuthoritativeLeaf(b Backend) (Backend, error) {
	if b == nil {
		return nil, errors.New("objstore: backend is nil")
	}
	cur := b
	var seenFailover map[*FailoverBackend]struct{}
	transparentDepth := 0
	for {
		if fb, ok := cur.(*FailoverBackend); ok {
			if fb == nil || fb.primary == nil {
				return nil, errors.New("objstore: failover primary backend is nil")
			}
			if seenFailover == nil {
				seenFailover = make(map[*FailoverBackend]struct{})
			}
			if _, dup := seenFailover[fb]; dup {
				return nil, errors.New("objstore: failover backend cycle detected")
			}
			seenFailover[fb] = struct{}{}
			cur = fb.primary
			transparentDepth = 0
			continue
		}
		if uw, ok := cur.(transparentBackendUnwrapper); ok {
			if transparentDepth >= maxBackendUnwrapDepth {
				return nil, errors.New("objstore: backend unwrap depth exceeded")
			}
			inner := uw.UnwrapTransparentBackend()
			if inner == nil {
				return nil, errors.New("objstore: backend is nil")
			}
			transparentDepth++
			cur = inner
			continue
		}
		break
	}
	if cur == nil {
		return nil, errors.New("objstore: backend is nil")
	}
	return cur, nil
}

// SupportsConditional reports whether backend's authoritative write target
// implements ConditionalBackend (unwrapping FailoverBackend wrappers).
func SupportsConditional(backend Backend) bool {
	auth, err := unwrapAuthoritativeBackend(backend)
	if err != nil {
		return false
	}
	_, ok := auth.(ConditionalBackend)
	return ok
}

// SupportsConditionalThroughTransparent reports whether backend's underlying
// authoritative leaf (unwrapping both transparent wrappers and FailoverBackend
// primaries) implements ConditionalBackend.
func SupportsConditionalThroughTransparent(backend Backend) bool {
	leaf, err := unwrapAuthoritativeLeaf(backend)
	if err != nil {
		return false
	}
	_, ok := leaf.(ConditionalBackend)
	return ok
}

// SupportsAuthoritativeETagReads reports whether backend's authoritative
// backend (the exact backend used by ReadAuthoritativeWithETag) exposes a
// routing-safe ETag read capability.
func SupportsAuthoritativeETagReads(backend Backend) bool {
	auth, err := unwrapAuthoritativeBackend(backend)
	if err != nil {
		return false
	}
	return canReadAuthoritativeWithETag(auth)
}

// SupportsFencedGC reports whether backend supports CAS-fenced
// GarbageCollectRemote (ListBackend, DeleteBackend, ConditionalBackend, and
// routing-safe ETag reads on the authoritative backend).
func SupportsFencedGC(backend Backend) bool {
	auth, err := unwrapAuthoritativeBackend(backend)
	if err != nil {
		return false
	}
	if _, ok := auth.(ListBackend); !ok {
		return false
	}
	if _, ok := auth.(DeleteBackend); !ok {
		return false
	}
	if _, ok := auth.(ConditionalBackend); !ok {
		return false
	}
	return canReadAuthoritativeWithETag(auth)
}

// ReadAuthoritativeWithETag reads key and its ETag from backend's authoritative
// primary (never falling over to a FailoverBackend mirror and never invoking a
// promoted unrouted GetWithETag method on an opaque wrapper).
func ReadAuthoritativeWithETag(ctx context.Context, backend Backend, key string) ([]byte, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	auth, err := unwrapAuthoritativeBackend(backend)
	if err != nil {
		return nil, "", err
	}
	return readAuthoritativeBytesWithETag(ctx, auth, nil, key, -1)
}

// DeleteAbandonedSnapshotManifest removes an unpublished versioned snapshot
// manifest (snapshots/<snapshotID>/manifest.json and meta.tar.zst) after a
// failed final pointer CAS so abandoned retries do not consume GC retention
// slots. It acquires a short fenced GC lease on the authoritative pointer
// manifest, confirms snapshotID is not referenced by the live pointer, deletes
// only snapshot-scoped metadata (never shared objects/), and releases the
// lease. If snapshotID actually became the live pointer snapshot, it performs
// no deletion and returns becameLive=true, err=nil.
func DeleteAbandonedSnapshotManifest(ctx context.Context, backend Backend, prefix, snapshotID string) (becameLive bool, retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if backend == nil {
		return false, errors.New("objstore: backend is nil")
	}
	if err := validateSnapshotID(snapshotID); err != nil {
		return false, err
	}
	canonicalPrefix, err := canonicalizeGCPrefix(prefix)
	if err != nil {
		return false, err
	}
	authBackend, err := unwrapAuthoritativeBackend(backend)
	if err != nil {
		return false, err
	}
	db, okDel := authBackend.(DeleteBackend)
	cb, okCond := authBackend.(ConditionalBackend)
	if !okDel || !okCond || !canReadAuthoritativeWithETag(authBackend) {
		return false, errors.ErrUnsupported
	}
	gwe, _ := authBackend.(GetWithETagBackend)
	if !canUseUnroutedFallbackGetter(gwe) {
		gwe = nil
	}

	liveManifestKey := joinPrefixKey(canonicalPrefix, DefaultManifestFileName)
	rawLive, liveETag, err := readAuthoritativeManifestWithETag(ctx, authBackend, liveManifestKey, true)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return false, nil
		}
		return false, fmt.Errorf("objstore: cleanup abandoned snapshot %q fetch live manifest %q: %w", snapshotID, liveManifestKey, err)
	}
	var liveManifest SnapshotManifest
	if err := json.Unmarshal(rawLive, &liveManifest); err != nil {
		return false, fmt.Errorf("objstore: cleanup abandoned snapshot %q parse live manifest %q: %w", snapshotID, liveManifestKey, err)
	}
	if err := validateManifest(&liveManifest); err != nil {
		return false, fmt.Errorf("objstore: cleanup abandoned snapshot %q validate live manifest %q: %w", snapshotID, liveManifestKey, err)
	}
	if liveManifest.SnapshotID == snapshotID {
		return true, nil
	}
	now := time.Now().UTC()
	if leaseErr := checkActiveGCLease(&liveManifest, now); leaseErr != nil {
		return false, leaseErr
	}
	if liveManifest.GCGeneration == math.MaxUint64 {
		return false, errors.New("objstore: cleanup abandoned snapshot live manifest gc_generation overflow")
	}

	world := dst.Or(nil)
	leaseID := newGCLeaseID(world, now)
	leaseExpires := now.Add(defaultPublishLeaseTTL)
	nextGen := liveManifest.GCGeneration + 1

	fencedManifest := liveManifest
	fencedManifest.GCGeneration = nextGen
	fencedManifest.GCLeaseID = leaseID
	fencedManifest.GCLeaseExpiresAtUTC = leaseExpires.UTC().Format(time.RFC3339Nano)
	fencedJSON, err := marshalManifestJSON(&fencedManifest)
	if err != nil {
		return false, err
	}
	unfencedManifest := liveManifest
	unfencedManifest.GCGeneration = nextGen
	unfencedManifest.GCLeaseID = ""
	unfencedManifest.GCLeaseExpiresAtUTC = ""
	unfencedJSON, err := marshalManifestJSON(&unfencedManifest)
	if err != nil {
		return false, err
	}

	fencedETag, fenceErr := cb.PutIfMatch(ctx, liveManifestKey, fencedJSON, "application/json", liveETag)
	if errors.Is(fenceErr, ErrConditionalPutMissingETag) {
		fencedETag, fenceErr = recoverCommittedPointerETagWithGetter(ctx, authBackend, gwe, liveManifestKey, fencedJSON)
		if fenceErr != nil {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			cleanupCommittedLease(cleanupCtx, cb, authBackend, gwe, liveManifestKey, fencedJSON, unfencedJSON)
			cancel()
		}
	}
	if fenceErr != nil {
		return false, fmt.Errorf("objstore: cleanup abandoned snapshot %q acquire lease on %q: %w", snapshotID, liveManifestKey, fenceErr)
	}
	fencedETag = normalizeETag(fencedETag)
	if fencedETag == "" {
		return false, fmt.Errorf("objstore: cleanup abandoned snapshot %q acquire lease on %q returned empty ETag", snapshotID, liveManifestKey)
	}
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if _, relErr := cb.PutIfMatch(releaseCtx, liveManifestKey, unfencedJSON, "application/json", fencedETag); relErr != nil && !errors.Is(relErr, ErrConditionalPutMissingETag) && retErr == nil {
			retErr = fmt.Errorf("objstore: cleanup abandoned snapshot %q release lease on %q: %w", snapshotID, liveManifestKey, relErr)
		}
	}()

	delCtx := withPrimaryOnlyReads(ctx)
	versionedManifestKey := joinPrefixKey(canonicalPrefix, "snapshots", snapshotID, DefaultManifestFileName)
	if err := db.Delete(delCtx, versionedManifestKey); err != nil && !errors.Is(err, ErrNotFound) {
		return false, fmt.Errorf("objstore: delete abandoned snapshot manifest %q: %w", versionedManifestKey, err)
	}
	metaKey := joinPrefixKey(canonicalPrefix, "snapshots", snapshotID, "meta.tar.zst")
	if err := db.Delete(delCtx, metaKey); err != nil && !errors.Is(err, ErrNotFound) {
		return false, fmt.Errorf("objstore: delete abandoned snapshot metadata %q: %w", metaKey, err)
	}
	return false, nil
}

func canonicalizeGCPrefix(prefix string) (string, error) {
	trimmed := strings.TrimSpace(strings.ReplaceAll(prefix, "\\", "/"))
	trimmed = strings.TrimPrefix(trimmed, "/")
	if trimmed == "" {
		return "", nil
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == ".." {
			return "", fmt.Errorf("objstore: invalid gc prefix %q", prefix)
		}
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." {
		return "", nil
	}
	return cleanObjectKey(cleaned)
}

func validateListedGCKey(key, requiredPrefix string) error {
	if key == "" {
		return errors.New("objstore: gc listed empty object key")
	}
	if strings.ContainsRune(key, '\\') || strings.TrimSpace(key) != key {
		return fmt.Errorf("objstore: gc listed noncanonical object key %q", key)
	}
	if strings.HasPrefix(key, "/") || strings.HasSuffix(key, "/") {
		return fmt.Errorf("objstore: gc listed noncanonical object key %q", key)
	}
	for _, seg := range strings.Split(key, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("objstore: gc listed noncanonical object key %q", key)
		}
	}
	cleaned, err := cleanObjectKey(key)
	if err != nil || cleaned != key {
		return fmt.Errorf("objstore: gc listed noncanonical object key %q", key)
	}
	if requiredPrefix != "" && !strings.HasPrefix(key, requiredPrefix) {
		return fmt.Errorf("objstore: gc listed key %q outside prefix %q", key, requiredPrefix)
	}
	return nil
}

func newLeaseID(prefix string, now time.Time) string {
	return newLeaseIDWithWorld(nil, prefix, now)
}

func newLeaseIDWithWorld(w *dst.World, prefix string, now time.Time) string {
	var rnd [8]byte
	_, _ = io.ReadFull(dst.CryptoReader(dst.Or(w)), rnd[:])
	return fmt.Sprintf("%s-%d-%s", prefix, now.UTC().UnixNano(), hex.EncodeToString(rnd[:]))
}

func newGCLeaseID(w *dst.World, now time.Time) string {
	return newLeaseIDWithWorld(w, "gc", now)
}

func newPublishLeaseID(now time.Time) string {
	return newLeaseID("pub", now)
}

func readAuthoritativeManifestWithETag(ctx context.Context, authBackend Backend, key string, needETag bool) ([]byte, string, error) {
	ctx = withPrimaryOnlyReads(ctx)
	if !needETag {
		raw, err := authBackend.Get(ctx, key)
		return raw, "", err
	}
	raw, etag, err := readAuthoritativeBytesWithETag(ctx, authBackend, nil, key, -1)
	if err != nil {
		if errors.Is(err, errors.ErrUnsupported) {
			return nil, "", fmt.Errorf("objstore: gc authoritative backend does not implement route-safe GetWithETagBackend: %w", errors.ErrUnsupported)
		}
		return nil, "", err
	}
	etag = normalizeETag(etag)
	if etag == "" {
		return nil, "", fmt.Errorf("objstore: gc authoritative backend returned empty ETag for %q", key)
	}
	return raw, etag, nil
}

// isTreeDBManagedGCKey reports whether key (already validated as canonical)
// resides strictly inside TreeDB's owned snapshot or content-addressed object
// namespaces directly under canonicalPrefix:
//   - <prefix>/snapshots/<snapID>/<file>        (versioned manifests & meta archives)
//   - <prefix>/objects/<2-hex>/<64-hex>/<file>  (content-addressed segments & assets)
//
// Unrelated application objects, custom pointer manifests, and nested child-DB
// prefixes (including <prefix>/child/... or <prefix>/objects/child/...) are
// never managed or deleted by GarbageCollectRemote.
func isTreeDBManagedGCKey(key, snapshotsPrefix, objectsPrefix string) bool {
	if strings.HasPrefix(key, objectsPrefix) {
		rest := strings.TrimPrefix(key, objectsPrefix)
		parts := strings.Split(rest, "/")
		return len(parts) == 3 && len(parts[0]) == 2 && isValidSHA256Hex(parts[1]) && parts[0] == parts[1][:2] && parts[2] != ""
	}
	if strings.HasPrefix(key, snapshotsPrefix) {
		rest := strings.TrimPrefix(key, snapshotsPrefix)
		parts := strings.Split(rest, "/")
		return len(parts) == 2 && parts[0] != "" && parts[1] != ""
	}
	return false
}

func parseRollbackPointerSnapshotID(raw []byte) (string, error) {
	if !utf8.Valid(raw) {
		return "", errors.New("rollback pointer is not valid UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return "", fmt.Errorf("parse json: %w", err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return "", errors.New("rollback pointer must be a JSON object")
	}
	var (
		sawSnapshotID bool
		rawID         json.RawMessage
	)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return "", fmt.Errorf("parse object key: %w", err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return "", errors.New("rollback pointer object key must be a string")
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return "", fmt.Errorf("parse object value for %q: %w", key, err)
		}
		if key == "snapshot_id" {
			if sawSnapshotID {
				return "", errors.New("duplicate snapshot_id field")
			}
			sawSnapshotID = true
			rawID = val
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return "", fmt.Errorf("parse object end: %w", err)
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
		return "", errors.New("expected end of JSON object")
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return "", errors.New("unexpected trailing JSON content")
		}
		return "", fmt.Errorf("parse trailing json: %w", err)
	}
	if !sawSnapshotID {
		return "", errors.New("missing snapshot_id field")
	}
	if strings.TrimSpace(string(rawID)) == "null" {
		return "", nil
	}
	var snapID string
	if err := json.Unmarshal(rawID, &snapID); err != nil {
		return "", fmt.Errorf("snapshot_id must be a string or null: %w", err)
	}
	if snapID == "" || strings.TrimSpace(snapID) != snapID {
		return "", fmt.Errorf("invalid snapshot_id %q", snapID)
	}
	if _, err := validateSafeRelPath(snapID); err != nil || strings.Contains(snapID, "/") {
		return "", fmt.Errorf("invalid snapshot_id %q", snapID)
	}
	return snapID, nil
}

func remoteObjectRefsEqual(a, b []RemoteObjectRef) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Path != b[i].Path ||
			a[i].ObjectKey != b[i].ObjectKey ||
			a[i].Bytes != b[i].Bytes ||
			a[i].SHA256 != b[i].SHA256 ||
			a[i].ETag != b[i].ETag ||
			a[i].ModTimeUnixNano != b[i].ModTimeUnixNano {
			return false
		}
	}
	return true
}

func verifyLiveMatchesSnapshotManifest(live, snap *SnapshotManifest) error {
	if live == nil || snap == nil {
		return errors.New("nil manifest")
	}
	if live.SnapshotID != snap.SnapshotID {
		return fmt.Errorf("snapshot_id mismatch: live=%q snapshot=%q", live.SnapshotID, snap.SnapshotID)
	}
	if live.MetaFile != snap.MetaFile {
		return fmt.Errorf("meta_file mismatch: live=%q snapshot=%q", live.MetaFile, snap.MetaFile)
	}
	if live.MetaSHA256 != snap.MetaSHA256 {
		return fmt.Errorf("meta_sha256 mismatch: live=%q snapshot=%q", live.MetaSHA256, snap.MetaSHA256)
	}
	if live.MetaBytes != snap.MetaBytes {
		return fmt.Errorf("meta_bytes mismatch: live=%d snapshot=%d", live.MetaBytes, snap.MetaBytes)
	}
	if !remoteObjectRefsEqual(live.RemoteSegments, snap.RemoteSegments) {
		return errors.New("remote_segments mismatch between live pointer and snapshot manifest")
	}
	if !remoteObjectRefsEqual(live.RemoteColumnAssets, snap.RemoteColumnAssets) {
		return errors.New("remote_column_assets mismatch between live pointer and snapshot manifest")
	}
	return nil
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
// collection strictly within TreeDB-owned snapshot and object namespaces under
// prefix (<prefix>/snapshots/<snapID>/<file> and <prefix>/objects/...).
//
// Safety invariants:
//  1. Unwraps FailoverBackend recursively to the authoritative primary and
//     fails closed with 0 deletions if it does not support ListBackend,
//     DeleteBackend, and (unless AllowUnfenced is set) ConditionalBackend and
//     GetWithETagBackend.
//  2. Fetches, parses, and validates the live pointer manifest FIRST (using a
//     coherent bytes+ETag read), aborting with 0 deletions on any fetch, parse,
//     or validation error.
//  3. When !DryRun and fenced, acquires a CAS lease on the pointer manifest
//     (bumping monotonic GCGeneration so pre-GC ETags are permanently
//     invalidated) BEFORE listing snapshots/objects or computing reachability,
//     stops immediately if the lease expires mid-sweep, and clears the lease on
//     exit preserving the bumped GCGeneration. Legacy unconditional
//     PublishSnapshot callers must still be serialized externally, and because
//     plain S3 DELETE carries no server-side fencing token, callers should
//     configure MinObjectAge well above LeaseTTL and maximum collector pause
//     duration.
//  4. Fails closed if any listed key is noncanonical/out-of-prefix, any listed
//     versioned manifest fails fetch/parse/validation, or any PinnedSnapshotID
//     cannot be resolved.
//  5. Deletes expired snapshot manifests BEFORE deleting unreferenced objects
//     so an interrupted GC pass never leaves a dangling manifest.
func GarbageCollectRemote(ctx context.Context, backend Backend, prefix string, opts GCOptions) (stats GCStats, retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return GCStats{}, err
	}
	if backend == nil {
		return GCStats{}, errors.New("objstore: backend is nil")
	}

	authBackend, err := unwrapAuthoritativeBackend(backend)
	if err != nil {
		return GCStats{}, err
	}

	lb, okList := authBackend.(ListBackend)
	db, okDel := authBackend.(DeleteBackend)
	if !okList || !okDel {
		return GCStats{}, errors.New("objstore: GarbageCollectRemote requires a backend implementing both ListBackend and DeleteBackend")
	}
	cb, okCond := authBackend.(ConditionalBackend)
	okGetWithETag := canReadAuthoritativeWithETag(authBackend)
	gwe, _ := authBackend.(GetWithETagBackend)
	if !canUseUnroutedFallbackGetter(gwe) {
		gwe = nil
	}
	if !opts.DryRun && !opts.AllowUnfenced {
		if !okCond {
			return GCStats{}, errors.New("objstore: GarbageCollectRemote requires ConditionalBackend for CAS manifest fencing (or set GCOptions.AllowUnfenced=true when publishers are serialized externally)")
		}
		if !okGetWithETag {
			return GCStats{}, fmt.Errorf("objstore: GarbageCollectRemote requires GetWithETagBackend for coherent CAS manifest fencing (or set GCOptions.AllowUnfenced=true when publishers are serialized externally): %w", errors.ErrUnsupported)
		}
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
	if opts.LeaseTTL < 0 {
		return GCStats{}, fmt.Errorf("objstore: gc LeaseTTL must be >= 0 (got %s)", opts.LeaseTTL)
	}

	canonicalPrefix, err := canonicalizeGCPrefix(prefix)
	if err != nil {
		return GCStats{}, err
	}

	world := dst.Or(opts.World)
	nowFn := func() time.Time {
		if opts.Now != nil {
			return opts.Now().UTC()
		}
		return world.Now().UTC()
	}
	now := nowFn()
	keepRecent := opts.KeepRecentSnapshots
	if keepRecent <= 0 {
		keepRecent = defaultGCKeepRecentSnapshots
	}
	leaseTTL := opts.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = defaultGCLeaseTTL
	}

	// Step 1: Fail-closed fetch & validate live pointer manifest FIRST from the
	// authoritative backend (never from a FailoverBackend fallback).
	manifestRelKey := strings.TrimSpace(opts.ManifestKey)
	if manifestRelKey == "" {
		manifestRelKey = DefaultManifestFileName
	}
	cleanManifestRel, err := validateSafeRelPath(manifestRelKey)
	if err != nil {
		return GCStats{}, fmt.Errorf("objstore: gc invalid ManifestKey %q: %w", opts.ManifestKey, err)
	}
	var rollbackKey string
	if rawRollbackRel := strings.TrimSpace(opts.RollbackPointerKey); rawRollbackRel != "" {
		cleanRollbackRel, err := validateSafeRelPath(rawRollbackRel)
		if err != nil {
			return GCStats{}, fmt.Errorf("objstore: gc invalid RollbackPointerKey %q: %w", opts.RollbackPointerKey, err)
		}
		rollbackKey = joinPrefixKey(canonicalPrefix, cleanRollbackRel)
	}
	liveManifestKey := joinPrefixKey(canonicalPrefix, cleanManifestRel)
	needFence := !opts.DryRun && okCond && okGetWithETag
	rawLive, liveETag, err := readAuthoritativeManifestWithETag(ctx, authBackend, liveManifestKey, needFence)
	if err != nil && needFence && opts.AllowUnfenced && errors.Is(err, errors.ErrUnsupported) {
		needFence = false
		rawLive, liveETag, err = readAuthoritativeManifestWithETag(ctx, authBackend, liveManifestKey, false)
	}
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

	// Step 2: When fenced (!DryRun), acquire the CAS GC lease on the
	// authoritative pointer manifest BEFORE listing snapshots/objects and
	// computing reachability so no concurrent conditional publish can
	// interleave with listing, reachability, or deletion. Bumping monotonic
	// GCGeneration and preserving it on lease release ensures a strictly new
	// pointer ETag (eClean != eA && eClean != eFence), permanently blocking
	// stale pre-GC ETag ABA reuse.
	var (
		leaseID      string
		leaseExpires time.Time
		fenced       bool
	)
	if needFence {
		leaseNow := nowFn()
		if leaseErr := checkActiveGCLease(&liveManifest, leaseNow); leaseErr != nil {
			return GCStats{}, leaseErr
		}
		if liveManifest.GCGeneration == math.MaxUint64 {
			return GCStats{}, errors.New("objstore: gc live manifest gc_generation overflow")
		}
		leaseID = newGCLeaseID(world, leaseNow)
		leaseExpires = leaseNow.Add(leaseTTL)
		nextGCGen := liveManifest.GCGeneration + 1

		fencedManifest := liveManifest
		fencedManifest.GCGeneration = nextGCGen
		fencedManifest.GCLeaseID = leaseID
		fencedManifest.GCLeaseExpiresAtUTC = leaseExpires.UTC().Format(time.RFC3339Nano)
		fencedJSON, marshalErr := marshalManifestJSON(&fencedManifest)
		if marshalErr != nil {
			return GCStats{}, marshalErr
		}

		unfencedManifest := liveManifest
		unfencedManifest.GCGeneration = nextGCGen
		unfencedManifest.GCLeaseID = ""
		unfencedManifest.GCLeaseExpiresAtUTC = ""
		unfencedJSON, marshalErr := marshalManifestJSON(&unfencedManifest)
		if marshalErr != nil {
			return GCStats{}, marshalErr
		}

		fencedETag, fenceErr := cb.PutIfMatch(ctx, liveManifestKey, fencedJSON, "application/json", liveETag)
		if errors.Is(fenceErr, ErrConditionalPutMissingETag) {
			fencedETag, fenceErr = recoverCommittedPointerETagWithGetter(ctx, authBackend, gwe, liveManifestKey, fencedJSON)
			if fenceErr != nil {
				cleanupCtx, cancel := dst.WithTimeout(world, context.WithoutCancel(ctx), 10*time.Second)
				cleanupCommittedLease(cleanupCtx, cb, authBackend, gwe, liveManifestKey, fencedJSON, unfencedJSON)
				cancel()
			}
		}
		if fenceErr != nil {
			return GCStats{}, fmt.Errorf("objstore: gc acquire lease on %q: %w", liveManifestKey, fenceErr)
		}
		fencedETag = normalizeETag(fencedETag)
		if fencedETag == "" {
			return GCStats{}, fmt.Errorf("objstore: gc acquire lease on %q returned empty ETag", liveManifestKey)
		}
		fenced = true
		defer func() {
			if !fenced {
				return
			}
			releaseCtx, cancel := dst.WithTimeout(world, context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if _, relErr := cb.PutIfMatch(releaseCtx, liveManifestKey, unfencedJSON, "application/json", fencedETag); relErr != nil && !errors.Is(relErr, ErrConditionalPutMissingETag) && retErr == nil {
				retErr = fmt.Errorf("objstore: gc release lease on %q: %w", liveManifestKey, relErr)
			}
		}()
	}

	var (
		rollbackSnapID  string
		rollbackPresent bool
		rollbackRaw     []byte
	)
	if rollbackKey != "" {
		rawRollback, getErr := authBackend.Get(withPrimaryOnlyReads(ctx), rollbackKey)
		if getErr != nil && !errors.Is(getErr, ErrNotFound) {
			return GCStats{}, fmt.Errorf("objstore: gc fetch rollback pointer %q: %w", rollbackKey, getErr)
		}
		if getErr == nil {
			parsedID, parseErr := parseRollbackPointerSnapshotID(rawRollback)
			if parseErr != nil {
				return GCStats{}, fmt.Errorf("objstore: gc parse rollback pointer %q: %w", rollbackKey, parseErr)
			}
			rollbackPresent = true
			rollbackRaw = rawRollback
			rollbackSnapID = parsedID
		}
	}

	var snapshotsPrefix, objectsPrefix string
	if canonicalPrefix != "" {
		snapshotsPrefix = canonicalPrefix + "/snapshots/"
		objectsPrefix = canonicalPrefix + "/objects/"
	} else {
		snapshotsPrefix = "snapshots/"
		objectsPrefix = "objects/"
	}

	// Step 2: List ONLY TreeDB's owned snapshot and object namespaces under
	// canonicalPrefix (<prefix>/snapshots/ and <prefix>/objects/), failing
	// closed on any noncanonical or out-of-prefix listed key BEFORE any deletion.
	snapEntries, err := listAllObjects(ctx, lb, snapshotsPrefix)
	if err != nil {
		return GCStats{}, fmt.Errorf("objstore: gc list snapshots %q: %w", snapshotsPrefix, err)
	}
	for _, entry := range snapEntries {
		if err := validateListedGCKey(entry.Key, snapshotsPrefix); err != nil {
			return GCStats{}, err
		}
	}
	objEntries, err := listAllObjects(ctx, lb, objectsPrefix)
	if err != nil {
		return GCStats{}, fmt.Errorf("objstore: gc list objects %q: %w", objectsPrefix, err)
	}
	for _, entry := range objEntries {
		if err := validateListedGCKey(entry.Key, objectsPrefix); err != nil {
			return GCStats{}, err
		}
	}

	objectsByKey := make(map[string]ObjectEntry, len(objEntries)+len(snapEntries))
	for _, entry := range objEntries {
		objectsByKey[entry.Key] = entry
	}
	for _, entry := range snapEntries {
		if existing, ok := objectsByKey[entry.Key]; !ok || entry.LastModified.After(existing.LastModified) {
			objectsByKey[entry.Key] = entry
		}
	}

	stats.ObjectsScanned = len(objectsByKey)

	pinnedSet := make(map[string]struct{}, len(opts.PinnedSnapshotIDs))
	pinnedIDsSorted := make([]string, 0, len(opts.PinnedSnapshotIDs))
	for _, id := range opts.PinnedSnapshotIDs {
		trimmed := strings.TrimSpace(id)
		if trimmed != "" {
			if _, dup := pinnedSet[trimmed]; !dup {
				pinnedSet[trimmed] = struct{}{}
				pinnedIDsSorted = append(pinnedIDsSorted, trimmed)
			}
		}
	}
	sort.Strings(pinnedIDsSorted)

	// Step 3: Parse snapshot manifests discovered under <canonicalPrefix>/snapshots/.
	// Fail closed if ANY listed snapshot manifest cannot be fetched (including
	// ErrNotFound) or parsed/validated.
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
	fetchedSnapIDs := make(map[string]struct{}, len(manifestKeys))
	sawLiveInSnapshots := false

	primaryCtx := withPrimaryOnlyReads(ctx)
	for _, mKey := range manifestKeys {
		snapID, _ := parseSnapshotManifestKey(snapshotsPrefix, mKey)
		entry := objectsByKey[mKey]
		stats.SnapshotsScanned++

		raw, getErr := authBackend.Get(primaryCtx, mKey)
		if getErr != nil {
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
		fetchedSnapIDs[effectiveID] = struct{}{}
		if effectiveID == liveManifest.SnapshotID || snapID == liveManifest.SnapshotID {
			sawLiveInSnapshots = true
			if err := verifyLiveMatchesSnapshotManifest(&liveManifest, &m); err != nil {
				return GCStats{}, fmt.Errorf("objstore: gc live manifest %q drifted from snapshot manifest %q: %w", liveManifestKey, mKey, err)
			}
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

	// Verify rollback pointer target (if present and non-null) resolved to a fetched manifest.
	if rollbackSnapID != "" {
		if _, ok := fetchedSnapIDs[rollbackSnapID]; !ok {
			return GCStats{}, fmt.Errorf("objstore: gc rollback pointer %q snapshot %q manifest not found under %q", rollbackKey, rollbackSnapID, snapshotsPrefix)
		}
	}

	// Verify every pinned snapshot ID resolved to a fetched manifest before sweeping.
	for _, pinnedID := range pinnedIDsSorted {
		if _, ok := fetchedSnapIDs[pinnedID]; !ok {
			return GCStats{}, fmt.Errorf("objstore: gc pinned snapshot %q manifest not found under %q", pinnedID, snapshotsPrefix)
		}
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

	retainedIDs := make(map[string]struct{}, keepRecent+len(pinnedSet)+2)
	retainedIDs[liveManifest.SnapshotID] = struct{}{}
	if rollbackSnapID != "" {
		retainedIDs[rollbackSnapID] = struct{}{}
	}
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

	// Step 5: Build exact live key set using canonicalPrefix.
	liveKeys := make(map[string]struct{})
	liveKeys[liveManifestKey] = struct{}{}
	if rollbackKey != "" {
		liveKeys[rollbackKey] = struct{}{}
	}

	markManifestLive := func(m *SnapshotManifest, manifestKey string) {
		if manifestKey != "" {
			liveKeys[manifestKey] = struct{}{}
		}
		if m == nil {
			return
		}
		liveKeys[joinPrefixKey(canonicalPrefix, "snapshots", m.SnapshotID, DefaultManifestFileName)] = struct{}{}
		liveKeys[joinPrefixKey(canonicalPrefix, m.MetaFile)] = struct{}{}
		for _, seg := range m.RemoteSegments {
			liveKeys[joinPrefixKey(canonicalPrefix, seg.ObjectKey)] = struct{}{}
		}
		for _, asset := range m.RemoteColumnAssets {
			liveKeys[joinPrefixKey(canonicalPrefix, asset.ObjectKey)] = struct{}{}
		}
	}

	markManifestLive(&liveManifest, "")
	for id := range pinnedSet {
		liveKeys[joinPrefixKey(canonicalPrefix, "snapshots", id, DefaultManifestFileName)] = struct{}{}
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
	skippedManifestKeys := make(map[string]struct{})
	for _, mKey := range manifestKeys {
		if _, live := liveKeys[mKey]; live {
			continue
		}
		entry := objectsByKey[mKey]
		if isObjectTooNew(now, entry.LastModified, opts.MinObjectAge) {
			stats.SkippedTooNew++
			stats.SkippedTooNewBytes += entry.Size
			skippedManifestKeys[mKey] = struct{}{}
			if rec, ok := validSnapByKey[mKey]; ok {
				markManifestLive(rec.manifest, rec.manifestKey)
			} else {
				liveKeys[mKey] = struct{}{}
			}
			continue
		}
		expiredManifestCandidates = append(expiredManifestCandidates, entry)
	}

	for key, entry := range objectsByKey {
		if _, live := liveKeys[key]; live {
			if _, skipped := skippedManifestKeys[key]; !skipped {
				stats.BytesRetained += entry.Size
			}
		}
	}

	// Collect eligible unreferenced candidates strictly within TreeDB-managed
	// namespaces (<prefix>/snapshots/<snapID>/<file> and <prefix>/objects/...)
	// so unrelated application files, custom manifests, and nested child DBs
	// are never deleted.
	unreferencedKeys := make([]string, 0)
	for key := range objectsByKey {
		if _, live := liveKeys[key]; live {
			continue
		}
		if _, isManifest := parseSnapshotManifestKey(snapshotsPrefix, key); isManifest {
			continue
		}
		if !isTreeDBManagedGCKey(key, snapshotsPrefix, objectsPrefix) {
			continue
		}
		unreferencedKeys = append(unreferencedKeys, key)
	}
	sort.Strings(unreferencedKeys)

	// Defense in depth: re-read the rollback pointer immediately before any
	// deletion and fail closed if it appeared, disappeared, or changed since
	// the initial read.
	if rollbackKey != "" && (len(expiredManifestCandidates) > 0 || len(unreferencedKeys) > 0) {
		recheckRaw, recheckErr := authBackend.Get(withPrimaryOnlyReads(ctx), rollbackKey)
		if !rollbackPresent {
			if recheckErr == nil {
				return GCStats{}, fmt.Errorf("objstore: gc rollback pointer %q appeared during sweep: %w", rollbackKey, ErrPreconditionFailed)
			}
			if !errors.Is(recheckErr, ErrNotFound) {
				return GCStats{}, fmt.Errorf("objstore: gc re-verify rollback pointer %q: %w", rollbackKey, recheckErr)
			}
		} else {
			if recheckErr != nil {
				if errors.Is(recheckErr, ErrNotFound) {
					return GCStats{}, fmt.Errorf("objstore: gc rollback pointer %q removed during sweep: %w", rollbackKey, ErrPreconditionFailed)
				}
				return GCStats{}, fmt.Errorf("objstore: gc re-verify rollback pointer %q: %w", rollbackKey, recheckErr)
			}
			if !bytes.Equal(recheckRaw, rollbackRaw) {
				return GCStats{}, fmt.Errorf("objstore: gc rollback pointer %q changed during sweep: %w", rollbackKey, ErrPreconditionFailed)
			}
		}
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
			if fenced && !nowFn().Before(leaseExpires) {
				return stats, fmt.Errorf("objstore: gc lease %q expired at %s during sweep: %w", leaseID, leaseExpires.Format(time.RFC3339Nano), ErrPreconditionFailed)
			}
			if err := db.Delete(ctx, entry.Key); err != nil {
				return stats, fmt.Errorf("objstore: gc delete expired manifest %q: %w", entry.Key, err)
			}
		}
		totalDeleted++
		stats.ExpiredManifestsDeleted++
		stats.BytesReclaimed += entry.Size
	}

	for _, key := range unreferencedKeys {
		if opts.MaxDeletes > 0 && totalDeleted >= opts.MaxDeletes {
			return stats, nil
		}
		entry := objectsByKey[key]
		if isObjectTooNew(now, entry.LastModified, opts.MinObjectAge) {
			stats.SkippedTooNew++
			stats.SkippedTooNewBytes += entry.Size
			continue
		}
		if !opts.DryRun {
			if fenced && !nowFn().Before(leaseExpires) {
				return stats, fmt.Errorf("objstore: gc lease %q expired at %s during sweep: %w", leaseID, leaseExpires.Format(time.RFC3339Nano), ErrPreconditionFailed)
			}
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
