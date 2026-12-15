package replication

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"sync"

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
type ApplyFunc func(batch treedb.Batch, env CommandEnvelope) (resp []byte, err error)

// ApplyResult reports the deterministic outcome of applying a CommandEnvelope.
type ApplyResult struct {
	Applied   bool      // true if state transition executed; false if already applied / duplicate
	Duplicate bool      // true if deduplicated by IdempotencyKey or <= applied Index
	Watermark Watermark // persisted partition watermark after the call
	Response  []byte    // cached deterministic response bytes (if recorded)
}

// Applier is the narrow storage-engine seam consumed by treedb-cluster Loglets.
type Applier interface {
	Apply(ctx context.Context, env CommandEnvelope, fn ApplyFunc) (ApplyResult, error)
	AppliedWatermark(partitionID string) (Watermark, error)
	LookupIdempotency(partitionID, key string) (found bool, resp []byte, err error)
}

// Options configures the TreeDB-backed StateApplier.
type Options struct {
	// KeyPrefix isolates replication metadata keys (watermarks + idempotency ring)
	// inside a shared key-prefixed TreeDB instance. Defaults to "__treedb_repl/".
	KeyPrefix string
	// MaxIdempotencyEntries bounds retained idempotency entries per partition
	// (FIFO eviction inside the atomic apply batch). Defaults to 4096.
	MaxIdempotencyEntries int
	// Sync commits batches synchronously when true (false when Loglet WAL already
	// provides quorum/S3 durability and TreeDB acts as a recoverable materialized view).
	Sync bool
}

// StateApplier implements Applier over *treedb.DB using single-batch atomic
// writes of (user mutation + Watermark + bounded idempotency window), serialized
// per partition via mutex.
type StateApplier struct {
	db        *treedb.DB
	keyPrefix string
	maxIdem   int
	sync      bool

	partMu sync.Mutex
	locks  map[string]*sync.Mutex
}

var _ Applier = (*StateApplier)(nil)

// NewStateApplier constructs a StateApplier backed by db.
func NewStateApplier(db *treedb.DB, opts Options) (*StateApplier, error) {
	if db == nil {
		return nil, errors.New("replication: db is nil")
	}
	if opts.MaxIdempotencyEntries < 0 {
		return nil, fmt.Errorf("replication: MaxIdempotencyEntries must be >= 0 (got %d)", opts.MaxIdempotencyEntries)
	}
	prefix := opts.KeyPrefix
	if prefix == "" {
		prefix = defaultKeyPrefix
	}
	maxIdem := opts.MaxIdempotencyEntries
	if maxIdem == 0 {
		maxIdem = defaultMaxIdempotencyEntries
	}
	return &StateApplier{
		db:        db,
		keyPrefix: prefix,
		maxIdem:   maxIdem,
		sync:      opts.Sync,
		locks:     make(map[string]*sync.Mutex),
	}, nil
}

func (a *StateApplier) partitionMutex(partitionID string) *sync.Mutex {
	a.partMu.Lock()
	mu, ok := a.locks[partitionID]
	if !ok {
		mu = &sync.Mutex{}
		a.locks[partitionID] = mu
	}
	a.partMu.Unlock()
	return mu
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

func watermarkKey(prefix, partitionID string) []byte {
	key := make([]byte, 0, len(prefix)+3+len(partitionID))
	key = append(key, prefix...)
	key = append(key, "wm/"...)
	key = append(key, partitionID...)
	return key
}

// idempotencyKey uses an unambiguous length-prefixed partition encoding so
// arbitrary partition IDs (including '/' or NUL bytes) can never collide.
func idempotencyKey(prefix, partitionID, idemKey string) []byte {
	partLen := strconv.Itoa(len(partitionID))
	key := make([]byte, 0, len(prefix)+5+len(partLen)+1+len(partitionID)+1+len(idemKey))
	key = append(key, prefix...)
	key = append(key, "idem/"...)
	key = append(key, partLen...)
	key = append(key, ':')
	key = append(key, partitionID...)
	key = append(key, '/')
	key = append(key, idemKey...)
	return key
}

func idempotencyRingKey(prefix, partitionID string, seq uint64) []byte {
	partLen := strconv.Itoa(len(partitionID))
	key := make([]byte, 0, len(prefix)+5+len(partLen)+1+len(partitionID)+1+8)
	key = append(key, prefix...)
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
	raw, err := db.Get(watermarkKey(keyPrefix, partitionID))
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

func readPersistedIdempotency(db *treedb.DB, keyPrefix, partitionID, key string) (found bool, seq uint64, resp []byte, err error) {
	raw, err := db.Get(idempotencyKey(keyPrefix, partitionID, key))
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
	mu := a.partitionMutex(partID)
	mu.Lock()
	defer mu.Unlock()

	if err := ctx.Err(); err != nil {
		return ApplyResult{}, err
	}

	curMeta, hasCur, err := readPersistedWatermark(a.db, a.keyPrefix, partID)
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
					found, _, resp, lookupErr := readPersistedIdempotency(a.db, a.keyPrefix, partID, env.IdempotencyKey)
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
		found, _, cachedResp, lookupErr := readPersistedIdempotency(a.db, a.keyPrefix, partID, env.IdempotencyKey)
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
			if err := batch.Set(watermarkKey(a.keyPrefix, partID), encodeWatermarkMeta(nextMeta)); err != nil {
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

	resp, err := fn(batch, env)
	if err != nil {
		return ApplyResult{}, err
	}

	nextMeta := curMeta
	nextMeta.epoch = env.Watermark.Epoch
	nextMeta.term = env.Watermark.Term
	nextMeta.index = env.Watermark.Index

	if env.IdempotencyKey != "" {
		seq := nextMeta.idemTail
		nextMeta.idemTail++

		if err := batch.Set(idempotencyKey(a.keyPrefix, partID, env.IdempotencyKey), encodeIdempotencyValue(seq, resp)); err != nil {
			return ApplyResult{}, err
		}
		if err := batch.Set(idempotencyRingKey(a.keyPrefix, partID, seq), []byte(env.IdempotencyKey)); err != nil {
			return ApplyResult{}, err
		}

		for nextMeta.idemTail-nextMeta.idemHead > uint64(a.maxIdem) {
			evictRingKey := idempotencyRingKey(a.keyPrefix, partID, nextMeta.idemHead)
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
					found, storedSeq, _, lookupErr := readPersistedIdempotency(a.db, a.keyPrefix, partID, evictKey)
					if lookupErr != nil {
						return ApplyResult{}, lookupErr
					}
					if found && storedSeq == nextMeta.idemHead {
						if err := batch.Delete(idempotencyKey(a.keyPrefix, partID, evictKey)); err != nil {
							return ApplyResult{}, err
						}
					}
				}
			}
			nextMeta.idemHead++
		}
	}

	if err := batch.Set(watermarkKey(a.keyPrefix, partID), encodeWatermarkMeta(nextMeta)); err != nil {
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

// AppliedWatermark returns the last applied Watermark for partitionID, or the
// zero Watermark if no command has been applied to partitionID yet.
func (a *StateApplier) AppliedWatermark(partitionID string) (Watermark, error) {
	if a == nil || a.db == nil {
		return Watermark{}, errors.New("replication: StateApplier is nil")
	}
	if partitionID == "" {
		return Watermark{}, fmt.Errorf("%w: partition_id is empty", ErrInvalidWatermark)
	}
	if len(partitionID) > maxPartitionIDBytes {
		return Watermark{}, fmt.Errorf("%w: partition_id length %d exceeds %d", ErrInvalidWatermark, len(partitionID), maxPartitionIDBytes)
	}

	mu := a.partitionMutex(partitionID)
	mu.Lock()
	defer mu.Unlock()

	meta, ok, err := readPersistedWatermark(a.db, a.keyPrefix, partitionID)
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
// idempotency window together with its cached deterministic response bytes.
func (a *StateApplier) LookupIdempotency(partitionID, key string) (bool, []byte, error) {
	if a == nil || a.db == nil {
		return false, nil, errors.New("replication: StateApplier is nil")
	}
	if partitionID == "" {
		return false, nil, fmt.Errorf("%w: partition_id is empty", ErrInvalidWatermark)
	}
	if len(partitionID) > maxPartitionIDBytes {
		return false, nil, fmt.Errorf("%w: partition_id length %d exceeds %d", ErrInvalidWatermark, len(partitionID), maxPartitionIDBytes)
	}
	if err := validateIdempotencyKey(key, true); err != nil {
		return false, nil, err
	}

	mu := a.partitionMutex(partitionID)
	mu.Lock()
	defer mu.Unlock()

	found, _, resp, err := readPersistedIdempotency(a.db, a.keyPrefix, partitionID, key)
	if err != nil {
		return false, nil, err
	}
	return found, resp, nil
}
