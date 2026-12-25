package replication

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	treedb "treedb.dev"
)

const (
	defaultKeyPrefix             = "__treedb_repl/"
	defaultMaxIdempotencyEntries = 4096

	watermarkMetaMagic = "TWM1"
	watermarkMetaBytes = 4 + 8*5 // magic + epoch + term + index + idemHead + idemTail = 44
)

// ApplyFunc executes the deterministic state transition for env.Payload inside
// the same atomic treedb.Batch that persists the Watermark and idempotency entry.
// StateApplier serializes Apply per partition so read-modify-write ApplyFuncs
// (e.g. CAS or Elle list-append) reading from db are strictly linearizable.
// ApplyFunc must not call Write, WriteSync, or Close on batch.
type ApplyFunc func(batch treedb.Batch, env CommandEnvelope) (resp []byte, err error)

// ApplyResult reports the deterministic outcome of applying a CommandEnvelope.
type ApplyResult struct {
	Applied   bool      // true if state transition executed; false if already applied / duplicate
	Duplicate bool      // true if deduplicated by IdempotencyKey or <= applied Index
	Watermark Watermark // persisted partition watermark after the call
	Response  []byte    // cached deterministic response bytes (if recorded)
}

// Applier is the narrow storage-engine seam consumed by treedb-distributed Loglets.
type Applier interface {
	Apply(ctx context.Context, env CommandEnvelope, fn ApplyFunc) (ApplyResult, error)
	AppliedWatermark(partitionID string) (Watermark, error)
	LookupIdempotency(partitionID, key string) (found bool, resp []byte, err error)
}

// BatchApplier is an optional extension to Applier that atomically applies a
// strictly ordered run of blind-write CommandEnvelopes for a single partition
// in one treedb.Batch commit.
//
// Callers must only pass blind-write envelopes whose ApplyFunc does not read
// mutations written by earlier envelopes in the same batch; no read-your-writes
// overlay is provided for read-modify-write callbacks (such as CAS or TxnAppend).
type BatchApplier interface {
	ApplyBatch(ctx context.Context, envs []CommandEnvelope, fn ApplyFunc) ([]ApplyResult, error)
}

// Options configures the TreeDB-backed StateApplier.
type Options struct {
	// KeyPrefix isolates replication metadata keys (watermarks + idempotency ring)
	// inside a shared key-prefixed TreeDB instance. Defaults to "__treedb_repl/".
	// Must not contain NUL ('\x00') bytes when UseSystemRangeNamespace is false.
	KeyPrefix string
	// MaxIdempotencyEntries bounds retained idempotency entries per partition
	// (FIFO eviction inside the atomic apply batch). Defaults to 4096.
	MaxIdempotencyEntries int
	// Sync commits batches synchronously when true (false when Loglet WAL already
	// provides quorum/S3 durability and TreeDB acts as a recoverable materialized view).
	Sync bool
	// Bounds, when non-nil, fences all ApplyFunc mutations in Apply and
	// ApplyBatch strictly inside [StartKey, EndKey) (plus range-local
	// \x00sys/intent/ and \x00sys/txn/ keys) while blocking direct writes into
	// reserved namespaces such as \x00TDBMVCC\x01 and \x00sys/range/.
	Bounds *RangeBounds
	// UseSystemRangeNamespace stores per-partition watermarks and idempotency
	// rings under "\x00sys/range/<PartitionID>/..." (strictly disjoint from
	// mvcc.Store's "\x00TDBMVCC\x01" physical namespace). When false (default),
	// KeyPrefix retains legacy NUL-byte rejection.
	UseSystemRangeNamespace bool
}

// StateApplier implements Applier over *treedb.DB using single-batch atomic
// writes of (user mutation + Watermark + bounded idempotency window), serialized
// per (db, KeyPrefix, partitionID) via a shared context-aware lock registry.
type StateApplier struct {
	db          *treedb.DB
	keyPrefix   string
	useSysRange bool
	hasBounds   bool
	bounds      RangeBounds
	maxIdem     int
	sync        bool
}

var (
	_ Applier      = (*StateApplier)(nil)
	_ BatchApplier = (*StateApplier)(nil)
)

type partitionLockKey struct {
	db          *treedb.DB
	keyPrefix   string
	partitionID string
}

type partitionLockEntry struct {
	ch   chan struct{}
	refs int
}

var (
	globalPartitionLocksMu sync.Mutex
	globalPartitionLocks   = make(map[partitionLockKey]*partitionLockEntry)
)

func acquirePartitionLock(ctx context.Context, db *treedb.DB, keyPrefix, partitionID string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := partitionLockKey{
		db:          db,
		keyPrefix:   keyPrefix,
		partitionID: partitionID,
	}

	globalPartitionLocksMu.Lock()
	entry, ok := globalPartitionLocks[key]
	if !ok {
		entry = &partitionLockEntry{
			ch: make(chan struct{}, 1),
		}
		globalPartitionLocks[key] = entry
	}
	entry.refs++
	globalPartitionLocksMu.Unlock()

	releaseRef := func() {
		globalPartitionLocksMu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(globalPartitionLocks, key)
		}
		globalPartitionLocksMu.Unlock()
	}

	select {
	case entry.ch <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-entry.ch
			releaseRef()
			return nil, err
		}
	case <-ctx.Done():
		releaseRef()
		return nil, ctx.Err()
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			<-entry.ch
			releaseRef()
		})
	}, nil
}

func normalizeAndValidateKeyPrefix(prefix string) (string, error) {
	if prefix == "" {
		return defaultKeyPrefix, nil
	}
	if strings.IndexByte(prefix, 0) >= 0 {
		return "", errors.New("replication: KeyPrefix must not contain NUL byte")
	}
	return prefix, nil
}

// NewStateApplier constructs a StateApplier backed by db.
func NewStateApplier(db *treedb.DB, opts Options) (*StateApplier, error) {
	if db == nil {
		return nil, errors.New("replication: db is nil")
	}
	if opts.MaxIdempotencyEntries < 0 {
		return nil, fmt.Errorf("replication: MaxIdempotencyEntries must be >= 0 (got %d)", opts.MaxIdempotencyEntries)
	}
	var prefix string
	if opts.UseSystemRangeNamespace {
		if opts.KeyPrefix != "" && opts.KeyPrefix != SystemRangePrefix {
			return nil, fmt.Errorf("replication: custom KeyPrefix %q cannot be combined with UseSystemRangeNamespace", opts.KeyPrefix)
		}
		prefix = SystemRangePrefix
	} else {
		var err error
		prefix, err = normalizeAndValidateKeyPrefix(opts.KeyPrefix)
		if err != nil {
			return nil, err
		}
	}
	var (
		hasBounds bool
		bounds    RangeBounds
	)
	if opts.Bounds != nil {
		if err := opts.Bounds.Validate(); err != nil {
			return nil, err
		}
		hasBounds = true
		bounds = opts.Bounds.Clone()
	}
	maxIdem := opts.MaxIdempotencyEntries
	if maxIdem == 0 {
		maxIdem = defaultMaxIdempotencyEntries
	}
	return &StateApplier{
		db:          db,
		keyPrefix:   prefix,
		useSysRange: opts.UseSystemRangeNamespace,
		hasBounds:   hasBounds,
		bounds:      bounds,
		maxIdem:     maxIdem,
		sync:        opts.Sync,
	}, nil
}

// Bounds returns a defensive copy of the configured RangeBounds and whether
// range-bound fencing is active on a.
func (a *StateApplier) Bounds() (RangeBounds, bool) {
	if a == nil || !a.hasBounds {
		return RangeBounds{}, false
	}
	return a.bounds.Clone(), true
}

// UsesSystemRangeNamespace reports whether a stores replication metadata under
// "\x00sys/range/<PartitionID>/...".
func (a *StateApplier) UsesSystemRangeNamespace() bool {
	return a != nil && a.useSysRange
}

type innerApplyBatch interface {
	treedb.Batch
}

type guardedApplyBatch struct {
	innerApplyBatch
	hasBounds   bool
	bounds      RangeBounds
	forbade     atomic.Bool
	outOfBounds atomic.Bool
}

func (b *guardedApplyBatch) Set(key, value []byte) error {
	if b.hasBounds && !b.bounds.AllowsBatchKey(key) {
		b.outOfBounds.Store(true)
		return ErrOutOfRangeBounds
	}
	return b.innerApplyBatch.Set(key, value)
}

func (b *guardedApplyBatch) Delete(key []byte) error {
	if b.hasBounds && !b.bounds.AllowsBatchKey(key) {
		b.outOfBounds.Store(true)
		return ErrOutOfRangeBounds
	}
	return b.innerApplyBatch.Delete(key)
}

func (b *guardedApplyBatch) DeleteRange(start, end []byte) error {
	if b.hasBounds && !b.bounds.AllowsDeleteRange(start, end) {
		b.outOfBounds.Store(true)
		return ErrOutOfRangeBounds
	}
	return b.innerApplyBatch.DeleteRange(start, end)
}

func (b *guardedApplyBatch) Write() error {
	b.forbade.Store(true)
	return ErrBatchCommitForbidden
}

func (b *guardedApplyBatch) WriteSync() error {
	b.forbade.Store(true)
	return ErrBatchCommitForbidden
}

func (b *guardedApplyBatch) Close() error {
	b.forbade.Store(true)
	return ErrBatchCommitForbidden
}

func (b *guardedApplyBatch) SetView(key, value []byte) error {
	if b.hasBounds && !b.bounds.AllowsBatchKey(key) {
		b.outOfBounds.Store(true)
		return ErrOutOfRangeBounds
	}
	if v, ok := b.innerApplyBatch.(interface{ SetView(key, value []byte) error }); ok {
		return v.SetView(key, value)
	}
	return b.innerApplyBatch.Set(key, value)
}

func (b *guardedApplyBatch) DeleteView(key []byte) error {
	if b.hasBounds && !b.bounds.AllowsBatchKey(key) {
		b.outOfBounds.Store(true)
		return ErrOutOfRangeBounds
	}
	if v, ok := b.innerApplyBatch.(interface{ DeleteView(key []byte) error }); ok {
		return v.DeleteView(key)
	}
	return b.innerApplyBatch.Delete(key)
}

type watermarkMeta struct {
	epoch    uint64
	term     uint64
	index    uint64
	idemHead uint64
	idemTail uint64
}

func encodeWatermarkMeta(m watermarkMeta) []byte {
	buf := make([]byte, watermarkMetaBytes)
	copy(buf[0:4], watermarkMetaMagic)
	binary.BigEndian.PutUint64(buf[4:12], m.epoch)
	binary.BigEndian.PutUint64(buf[12:20], m.term)
	binary.BigEndian.PutUint64(buf[20:28], m.index)
	binary.BigEndian.PutUint64(buf[28:36], m.idemHead)
	binary.BigEndian.PutUint64(buf[36:44], m.idemTail)
	return buf
}

func decodeWatermarkMeta(raw []byte) (watermarkMeta, error) {
	if len(raw) != watermarkMetaBytes || string(raw[0:4]) != watermarkMetaMagic {
		return watermarkMeta{}, fmt.Errorf("%w: corrupt persisted watermark metadata (%d bytes)", ErrCorruptEnvelope, len(raw))
	}
	return watermarkMeta{
		epoch:    binary.BigEndian.Uint64(raw[4:12]),
		term:     binary.BigEndian.Uint64(raw[12:20]),
		index:    binary.BigEndian.Uint64(raw[20:28]),
		idemHead: binary.BigEndian.Uint64(raw[28:36]),
		idemTail: binary.BigEndian.Uint64(raw[36:44]),
	}, nil
}

// systemRangeMetaPrefix returns "\x00sys/range/<PartitionID>/\x00". Because
// validatePartitionID forbids NUL bytes in partitionID, distinct partition IDs
// (including IDs containing '/') can never collide under this prefix.
func systemRangeMetaPrefix(partitionID string) []byte {
	key := make([]byte, 0, len(SystemRangePrefix)+len(partitionID)+2)
	key = append(key, SystemRangePrefix...)
	key = append(key, partitionID...)
	key = append(key, '/', 0)
	return key
}

// watermarkKey separates keyPrefix (which cannot contain '\x00') from metadata
// sub-keys with a NUL delimiter so prefixes and partition IDs can never collide.
func watermarkKey(prefix, partitionID string) []byte {
	return watermarkKeyFor(false, prefix, partitionID)
}

func watermarkKeyFor(useSysRange bool, prefix, partitionID string) []byte {
	if useSysRange {
		key := make([]byte, 0, len(SystemRangePrefix)+len(partitionID)+4)
		key = append(key, SystemRangePrefix...)
		key = append(key, partitionID...)
		key = append(key, '/', 0, 'w', 'm')
		return key
	}
	key := make([]byte, 0, len(prefix)+4+len(partitionID))
	key = append(key, prefix...)
	key = append(key, 0)
	key = append(key, "wm/"...)
	key = append(key, partitionID...)
	return key
}

// idempotencyKey separates keyPrefix with '\x00' and length-prefixes partitionID
// so arbitrary key prefixes, partition IDs (including '/'), and idempotency keys
// can never collide.
func idempotencyKey(prefix, partitionID, idemKey string) []byte {
	return idempotencyKeyFor(false, prefix, partitionID, idemKey)
}

func idempotencyKeyFor(useSysRange bool, prefix, partitionID, idemKey string) []byte {
	if useSysRange {
		key := make([]byte, 0, len(SystemRangePrefix)+len(partitionID)+7+len(idemKey))
		key = append(key, SystemRangePrefix...)
		key = append(key, partitionID...)
		key = append(key, '/', 0)
		key = append(key, "idem/"...)
		key = append(key, idemKey...)
		return key
	}
	partLen := strconv.Itoa(len(partitionID))
	key := make([]byte, 0, len(prefix)+6+len(partLen)+1+len(partitionID)+1+len(idemKey))
	key = append(key, prefix...)
	key = append(key, 0)
	key = append(key, "idem/"...)
	key = append(key, partLen...)
	key = append(key, ':')
	key = append(key, partitionID...)
	key = append(key, '/')
	key = append(key, idemKey...)
	return key
}

func idempotencyRingKey(prefix, partitionID string, seq uint64) []byte {
	return idempotencyRingKeyFor(false, prefix, partitionID, seq)
}

func idempotencyRingKeyFor(useSysRange bool, prefix, partitionID string, seq uint64) []byte {
	if useSysRange {
		key := make([]byte, 0, len(SystemRangePrefix)+len(partitionID)+7+8)
		key = append(key, SystemRangePrefix...)
		key = append(key, partitionID...)
		key = append(key, '/', 0)
		key = append(key, "ring/"...)
		var seqBuf [8]byte
		binary.BigEndian.PutUint64(seqBuf[:], seq)
		key = append(key, seqBuf[:]...)
		return key
	}
	partLen := strconv.Itoa(len(partitionID))
	key := make([]byte, 0, len(prefix)+6+len(partLen)+1+len(partitionID)+1+8)
	key = append(key, prefix...)
	key = append(key, 0)
	key = append(key, "ring/"...)
	key = append(key, partLen...)
	key = append(key, ':')
	key = append(key, partitionID...)
	key = append(key, '/')
	var seqBuf [8]byte
	binary.BigEndian.PutUint64(seqBuf[:], seq)
	key = append(key, seqBuf[:]...)
	return key
}

func encodeIdempotencyValue(seq uint64, resp []byte) []byte {
	buf := make([]byte, 8+len(resp))
	binary.BigEndian.PutUint64(buf[:8], seq)
	copy(buf[8:], resp)
	return buf
}

func decodeIdempotencyValue(raw []byte) (seq uint64, resp []byte, err error) {
	if len(raw) < 8 {
		return 0, nil, fmt.Errorf("%w: corrupt persisted idempotency record (%d bytes)", ErrCorruptEnvelope, len(raw))
	}
	seq = binary.BigEndian.Uint64(raw[:8])
	if len(raw) > 8 {
		resp = make([]byte, len(raw)-8)
		copy(resp, raw[8:])
	}
	return seq, resp, nil
}

func cloneResp(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

func readPersistedWatermark(db *treedb.DB, keyPrefix, partitionID string) (watermarkMeta, bool, error) {
	return readPersistedWatermarkFor(db, false, keyPrefix, partitionID)
}

func readPersistedWatermarkFor(db *treedb.DB, useSysRange bool, keyPrefix, partitionID string) (watermarkMeta, bool, error) {
	raw, err := db.Get(watermarkKeyFor(useSysRange, keyPrefix, partitionID))
	if err != nil {
		if errors.Is(err, treedb.ErrKeyNotFound) {
			return watermarkMeta{}, false, nil
		}
		return watermarkMeta{}, false, err
	}
	if len(raw) == 0 {
		return watermarkMeta{}, false, nil
	}
	meta, err := decodeWatermarkMeta(raw)
	if err != nil {
		return watermarkMeta{}, false, err
	}
	return meta, true, nil
}

func readPersistedIdempotencyFor(db *treedb.DB, useSysRange bool, keyPrefix, partitionID, key string) (found bool, seq uint64, resp []byte, err error) {
	raw, err := db.Get(idempotencyKeyFor(useSysRange, keyPrefix, partitionID, key))
	if err != nil {
		if errors.Is(err, treedb.ErrKeyNotFound) {
			return false, 0, nil, nil
		}
		return false, 0, nil, err
	}
	if len(raw) == 0 {
		return false, 0, nil, nil
	}
	seq, resp, err = decodeIdempotencyValue(raw)
	if err != nil {
		return false, 0, nil, err
	}
	return true, seq, resp, nil
}

func (a *StateApplier) commitBatch(batch treedb.Batch) error {
	if a.sync {
		return batch.WriteSync()
	}
	return batch.Write()
}

// Apply executes fn and persists the updated Watermark and bounded FIFO
// idempotency window inside a single atomic treedb.Batch serialized per partition.
func (a *StateApplier) Apply(ctx context.Context, env CommandEnvelope, fn ApplyFunc) (ApplyResult, error) {
	if a == nil || a.db == nil {
		return ApplyResult{}, errors.New("replication: StateApplier is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ApplyResult{}, err
	}
	if fn == nil {
		return ApplyResult{}, errors.New("replication: apply func is nil")
	}
	if env.Version == 0 {
		env.Version = EnvelopeVersionV1
	} else if env.Version != EnvelopeVersionV1 {
		return ApplyResult{}, fmt.Errorf("%w: unsupported envelope version %d", ErrCorruptEnvelope, env.Version)
	}
	if err := validateWatermark(env.Watermark); err != nil {
		return ApplyResult{}, err
	}
	if err := validateIdempotencyKey(env.IdempotencyKey, false); err != nil {
		return ApplyResult{}, err
	}

	partID := env.Watermark.PartitionID
	unlock, err := acquirePartitionLock(ctx, a.db, a.keyPrefix, partID)
	if err != nil {
		return ApplyResult{}, err
	}
	defer unlock()

	if err := ctx.Err(); err != nil {
		return ApplyResult{}, err
	}

	curMeta, hasCur, err := readPersistedWatermarkFor(a.db, a.useSysRange, a.keyPrefix, partID)
	if err != nil {
		return ApplyResult{}, err
	}

	if hasCur {
		curWM := Watermark{
			PartitionID: partID,
			Epoch:       curMeta.epoch,
			Term:        curMeta.term,
			Index:       curMeta.index,
		}
		if env.Watermark.Epoch < curWM.Epoch {
			return ApplyResult{}, fmt.Errorf("%w: partition %q epoch %d < applied epoch %d", ErrEpochMismatch, partID, env.Watermark.Epoch, curWM.Epoch)
		}
		if env.Watermark.Epoch == curWM.Epoch {
			if env.Watermark.Term < curWM.Term {
				return ApplyResult{}, fmt.Errorf("%w: partition %q term %d < applied term %d (epoch %d)", ErrWatermarkRegression, partID, env.Watermark.Term, curWM.Term, curWM.Epoch)
			}
			if env.Watermark.Index <= curWM.Index {
				var cachedResp []byte
				if env.IdempotencyKey != "" {
					found, _, resp, lookupErr := readPersistedIdempotencyFor(a.db, a.useSysRange, a.keyPrefix, partID, env.IdempotencyKey)
					if lookupErr != nil {
						return ApplyResult{}, lookupErr
					}
					if found {
						cachedResp = resp
					}
				}
				return ApplyResult{
					Applied:   false,
					Duplicate: true,
					Watermark: curWM,
					Response:  cachedResp,
				}, nil
			}
		}
		// When env.Watermark.Epoch > curWM.Epoch, Term and Index are allowed
		// to reset (Index >= 1 already validated above).
		// When env.Watermark.Epoch == curWM.Epoch && env.Watermark.Index > curWM.Index,
		// non-contiguous indices (gaps from leader no-ops / conf changes) are allowed.
	}

	// Check for duplicate IdempotencyKey at a new Index > cur.Index (or higher Epoch).
	if env.IdempotencyKey != "" {
		found, _, cachedResp, lookupErr := readPersistedIdempotencyFor(a.db, a.useSysRange, a.keyPrefix, partID, env.IdempotencyKey)
		if lookupErr != nil {
			return ApplyResult{}, lookupErr
		}
		if found {
			batch := a.db.NewBatch()
			if batch == nil {
				return ApplyResult{}, treedb.ErrClosed
			}
			defer func() { _ = batch.Close() }()

			nextMeta := curMeta
			nextMeta.epoch = env.Watermark.Epoch
			nextMeta.term = env.Watermark.Term
			nextMeta.index = env.Watermark.Index
			if err := batch.Set(watermarkKeyFor(a.useSysRange, a.keyPrefix, partID), encodeWatermarkMeta(nextMeta)); err != nil {
				return ApplyResult{}, err
			}
			if err := a.commitBatch(batch); err != nil {
				return ApplyResult{}, err
			}
			return ApplyResult{
				Applied:   false,
				Duplicate: true,
				Watermark: env.Watermark,
				Response:  cachedResp,
			}, nil
		}
	}

	batch := a.db.NewBatch()
	if batch == nil {
		return ApplyResult{}, treedb.ErrClosed
	}
	defer func() { _ = batch.Close() }()

	guarded := &guardedApplyBatch{
		innerApplyBatch: batch,
		hasBounds:       a.hasBounds,
		bounds:          a.bounds,
	}
	resp, err := fn(guarded, env)
	if err != nil {
		return ApplyResult{}, err
	}
	if guarded.forbade.Load() {
		return ApplyResult{}, ErrBatchCommitForbidden
	}
	if guarded.outOfBounds.Load() {
		return ApplyResult{}, ErrOutOfRangeBounds
	}

	nextMeta := curMeta
	nextMeta.epoch = env.Watermark.Epoch
	nextMeta.term = env.Watermark.Term
	nextMeta.index = env.Watermark.Index

	if env.IdempotencyKey != "" {
		seq := nextMeta.idemTail
		nextMeta.idemTail++

		if err := batch.Set(idempotencyKeyFor(a.useSysRange, a.keyPrefix, partID, env.IdempotencyKey), encodeIdempotencyValue(seq, resp)); err != nil {
			return ApplyResult{}, err
		}
		if err := batch.Set(idempotencyRingKeyFor(a.useSysRange, a.keyPrefix, partID, seq), []byte(env.IdempotencyKey)); err != nil {
			return ApplyResult{}, err
		}

		for nextMeta.idemTail-nextMeta.idemHead > uint64(a.maxIdem) {
			evictRingKey := idempotencyRingKeyFor(a.useSysRange, a.keyPrefix, partID, nextMeta.idemHead)
			evictIdemKeyBytes, getErr := a.db.Get(evictRingKey)
			if getErr != nil && !errors.Is(getErr, treedb.ErrKeyNotFound) {
				return ApplyResult{}, getErr
			}
			if err := batch.Delete(evictRingKey); err != nil {
				return ApplyResult{}, err
			}
			if len(evictIdemKeyBytes) > 0 {
				evictKey := string(evictIdemKeyBytes)
				if evictKey != env.IdempotencyKey {
					found, storedSeq, _, lookupErr := readPersistedIdempotencyFor(a.db, a.useSysRange, a.keyPrefix, partID, evictKey)
					if lookupErr != nil {
						return ApplyResult{}, lookupErr
					}
					if found && storedSeq == nextMeta.idemHead {
						if err := batch.Delete(idempotencyKeyFor(a.useSysRange, a.keyPrefix, partID, evictKey)); err != nil {
							return ApplyResult{}, err
						}
					}
				}
			}
			nextMeta.idemHead++
		}
	}

	if err := batch.Set(watermarkKeyFor(a.useSysRange, a.keyPrefix, partID), encodeWatermarkMeta(nextMeta)); err != nil {
		return ApplyResult{}, err
	}
	if err := a.commitBatch(batch); err != nil {
		return ApplyResult{}, err
	}
	return ApplyResult{
		Applied:   true,
		Duplicate: false,
		Watermark: env.Watermark,
		Response:  cloneResp(resp),
	}, nil
}

type inBatchIdemEntry struct {
	present bool
	seq     uint64
	resp    []byte
}

// ApplyBatch atomically applies envs for a single partition inside one
// treedb.Batch commit, serialized per partition via the same partition lock as
// Apply.
//
// Callers must only pass blind-write envelopes whose ApplyFunc does not read
// mutations written by earlier envelopes in the same batch; for read-modify-write
// commands (such as CAS or TxnAppend), use Apply instead.
func (a *StateApplier) ApplyBatch(ctx context.Context, envs []CommandEnvelope, fn ApplyFunc) ([]ApplyResult, error) {
	if a == nil || a.db == nil {
		return nil, errors.New("replication: StateApplier is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if fn == nil {
		return nil, errors.New("replication: apply func is nil")
	}
	if len(envs) == 0 {
		return nil, nil
	}

	// Validate every envelope upfront on local copies without mutating envs.
	partID := ""
	for i := range envs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		env := envs[i]
		if env.Version == 0 {
			env.Version = EnvelopeVersionV1
		} else if env.Version != EnvelopeVersionV1 {
			return nil, fmt.Errorf("%w: unsupported envelope version %d", ErrCorruptEnvelope, env.Version)
		}
		if err := validateWatermark(env.Watermark); err != nil {
			return nil, err
		}
		if err := validateIdempotencyKey(env.IdempotencyKey, false); err != nil {
			return nil, err
		}
		if i == 0 {
			partID = env.Watermark.PartitionID
		} else if env.Watermark.PartitionID != partID {
			return nil, fmt.Errorf("%w: mixed partition IDs in ApplyBatch (%q != %q)", ErrInvalidWatermark, env.Watermark.PartitionID, partID)
		}
	}

	unlock, err := acquirePartitionLock(ctx, a.db, a.keyPrefix, partID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	curMeta, hasCur, err := readPersistedWatermarkFor(a.db, a.useSysRange, a.keyPrefix, partID)
	if err != nil {
		return nil, err
	}

	batch := a.db.NewBatch()
	if batch == nil {
		return nil, treedb.ErrClosed
	}
	defer func() { _ = batch.Close() }()
	guarded := &guardedApplyBatch{
		innerApplyBatch: batch,
		hasBounds:       a.hasBounds,
		bounds:          a.bounds,
	}

	// Single unified in-batch idempotency overlay consulted by both
	// Index <= cur.Index replays, higher-index/epoch duplicate checks, and FIFO
	// eviction so mutations/evictions/re-insertions within the batch match
	// sequential Apply exactly.
	var inBatchIdem map[string]inBatchIdemEntry
	var inBatchRing map[uint64]string

	lookupIdem := func(key string) (found bool, seq uint64, resp []byte, err error) {
		if entry, ok := inBatchIdem[key]; ok {
			if !entry.present {
				return false, 0, nil, nil
			}
			return true, entry.seq, entry.resp, nil
		}
		return readPersistedIdempotencyFor(a.db, a.useSysRange, a.keyPrefix, partID, key)
	}

	lookupRing := func(seq uint64, ringKey []byte) (string, error) {
		if key, ok := inBatchRing[seq]; ok {
			return key, nil
		}
		raw, getErr := a.db.Get(ringKey)
		if getErr != nil {
			if errors.Is(getErr, treedb.ErrKeyNotFound) {
				return "", nil
			}
			return "", getErr
		}
		return string(raw), nil
	}

	results := make([]ApplyResult, 0, len(envs))
	dirty := false

	for i := range envs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		env := envs[i]
		if env.Version == 0 {
			env.Version = EnvelopeVersionV1
		}

		if hasCur {
			curWM := Watermark{
				PartitionID: partID,
				Epoch:       curMeta.epoch,
				Term:        curMeta.term,
				Index:       curMeta.index,
			}
			if env.Watermark.Epoch < curWM.Epoch {
				return nil, fmt.Errorf("%w: partition %q epoch %d < applied epoch %d", ErrEpochMismatch, partID, env.Watermark.Epoch, curWM.Epoch)
			}
			if env.Watermark.Epoch == curWM.Epoch {
				if env.Watermark.Term < curWM.Term {
					return nil, fmt.Errorf("%w: partition %q term %d < applied term %d (epoch %d)", ErrWatermarkRegression, partID, env.Watermark.Term, curWM.Term, curWM.Epoch)
				}
				if env.Watermark.Index <= curWM.Index {
					var cachedResp []byte
					if env.IdempotencyKey != "" {
						found, _, resp, lookupErr := lookupIdem(env.IdempotencyKey)
						if lookupErr != nil {
							return nil, lookupErr
						}
						if found {
							cachedResp = resp
						}
					}
					results = append(results, ApplyResult{
						Applied:   false,
						Duplicate: true,
						Watermark: curWM,
						Response:  cloneResp(cachedResp),
					})
					continue
				}
			}
		}

		// Check for duplicate IdempotencyKey at a new Index > cur.Index (or higher Epoch).
		if env.IdempotencyKey != "" {
			found, _, cachedResp, lookupErr := lookupIdem(env.IdempotencyKey)
			if lookupErr != nil {
				return nil, lookupErr
			}
			if found {
				curMeta.epoch = env.Watermark.Epoch
				curMeta.term = env.Watermark.Term
				curMeta.index = env.Watermark.Index
				hasCur = true
				dirty = true
				results = append(results, ApplyResult{
					Applied:   false,
					Duplicate: true,
					Watermark: env.Watermark,
					Response:  cloneResp(cachedResp),
				})
				continue
			}
		}

		resp, err := fn(guarded, env)
		if err != nil {
			return nil, err
		}
		if guarded.forbade.Load() {
			return nil, ErrBatchCommitForbidden
		}
		if guarded.outOfBounds.Load() {
			return nil, ErrOutOfRangeBounds
		}

		nextMeta := curMeta
		nextMeta.epoch = env.Watermark.Epoch
		nextMeta.term = env.Watermark.Term
		nextMeta.index = env.Watermark.Index

		if env.IdempotencyKey != "" {
			if inBatchIdem == nil {
				inBatchIdem = make(map[string]inBatchIdemEntry)
				inBatchRing = make(map[uint64]string)
			}
			seq := nextMeta.idemTail
			nextMeta.idemTail++

			if err := batch.Set(idempotencyKeyFor(a.useSysRange, a.keyPrefix, partID, env.IdempotencyKey), encodeIdempotencyValue(seq, resp)); err != nil {
				return nil, err
			}
			if err := batch.Set(idempotencyRingKeyFor(a.useSysRange, a.keyPrefix, partID, seq), []byte(env.IdempotencyKey)); err != nil {
				return nil, err
			}
			inBatchIdem[env.IdempotencyKey] = inBatchIdemEntry{
				present: true,
				seq:     seq,
				resp:    cloneResp(resp),
			}
			inBatchRing[seq] = env.IdempotencyKey

			for nextMeta.idemTail-nextMeta.idemHead > uint64(a.maxIdem) {
				evictSeq := nextMeta.idemHead
				evictRingKey := idempotencyRingKeyFor(a.useSysRange, a.keyPrefix, partID, evictSeq)
				evictKey, ringErr := lookupRing(evictSeq, evictRingKey)
				if ringErr != nil {
					return nil, ringErr
				}
				if err := batch.Delete(evictRingKey); err != nil {
					return nil, err
				}
				delete(inBatchRing, evictSeq)
				if evictKey != "" && evictKey != env.IdempotencyKey {
					found, storedSeq, _, lookupErr := lookupIdem(evictKey)
					if lookupErr != nil {
						return nil, lookupErr
					}
					if found && storedSeq == evictSeq {
						if err := batch.Delete(idempotencyKeyFor(a.useSysRange, a.keyPrefix, partID, evictKey)); err != nil {
							return nil, err
						}
						inBatchIdem[evictKey] = inBatchIdemEntry{present: false}
					}
				}
				nextMeta.idemHead++
			}
		}

		curMeta = nextMeta
		hasCur = true
		dirty = true
		results = append(results, ApplyResult{
			Applied:   true,
			Duplicate: false,
			Watermark: env.Watermark,
			Response:  cloneResp(resp),
		})
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if dirty {
		if err := batch.Set(watermarkKeyFor(a.useSysRange, a.keyPrefix, partID), encodeWatermarkMeta(curMeta)); err != nil {
			return nil, err
		}
		if err := a.commitBatch(batch); err != nil {
			return nil, err
		}
	}
	return results, nil
}

// AppliedWatermark returns the last applied Watermark for partitionID, or the
// zero Watermark if no command has been applied to partitionID yet. It performs
// a direct point read of committed DB state without acquiring the per-partition
// apply lock so it is safe to call from inside an ApplyFunc callback.
func (a *StateApplier) AppliedWatermark(partitionID string) (Watermark, error) {
	if a == nil || a.db == nil {
		return Watermark{}, errors.New("replication: StateApplier is nil")
	}
	if err := validatePartitionID(partitionID); err != nil {
		return Watermark{}, err
	}

	meta, ok, err := readPersistedWatermarkFor(a.db, a.useSysRange, a.keyPrefix, partitionID)
	if err != nil {
		return Watermark{}, err
	}
	if !ok {
		return Watermark{}, nil
	}
	return Watermark{
		PartitionID: partitionID,
		Epoch:       meta.epoch,
		Term:        meta.term,
		Index:       meta.index,
	}, nil
}

// LookupIdempotency returns whether key is retained in partitionID's bounded
// idempotency window together with its cached deterministic response bytes. It
// performs a direct point read of committed DB state without acquiring the
// per-partition apply lock so it is safe to call from inside an ApplyFunc callback.
func (a *StateApplier) LookupIdempotency(partitionID, key string) (bool, []byte, error) {
	if a == nil || a.db == nil {
		return false, nil, errors.New("replication: StateApplier is nil")
	}
	if err := validatePartitionID(partitionID); err != nil {
		return false, nil, err
	}
	if err := validateIdempotencyKey(key, true); err != nil {
		return false, nil, err
	}

	found, _, resp, err := readPersistedIdempotencyFor(a.db, a.useSysRange, a.keyPrefix, partitionID, key)
	if err != nil {
		return false, nil, err
	}
	return found, resp, nil
}
