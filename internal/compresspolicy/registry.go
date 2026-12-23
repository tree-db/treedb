package compresspolicy

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/tree-db/minlz"
	"treedb.dev/internal/valuelog"
)

// MaxRegisteredCodecs is the maximum number of descriptors held in a
// CodecRegistry snapshot (slots 0..63). Built-in codecs occupy slots 0..9;
// custom/test codecs may use slots 10..63 (or auto-assign).
const MaxRegisteredCodecs = 64

// LargeBlockThresholdBytes separates SmallBlock (< 64 KiB) and LargeBlock
// (>= 64 KiB) throughput prior / EWMA calibration buckets (matching MinLZ's
// SIMD pivco crossover).
const LargeBlockThresholdBytes int64 = 64 << 10

// StreamMask is a bitmask of StreamClass values on which a codec is legal.
type StreamMask uint16

const (
	StreamMaskValueVLog StreamMask = 1 << StreamValueVLog
	StreamMaskLeafVLog  StreamMask = 1 << StreamLeafVLog
	StreamMaskWAL       StreamMask = 1 << StreamWAL
	StreamMaskColumn    StreamMask = 1 << StreamColumn
	StreamMaskAll       StreamMask = StreamMaskValueVLog | StreamMaskLeafVLog | StreamMaskWAL | StreamMaskColumn
)

// Allows reports whether stream s is permitted by m.
func (m StreamMask) Allows(s StreamClass) bool {
	if s > StreamColumn {
		return false
	}
	return (m & (1 << s)) != 0
}

// StreamCapabilities describes runtime/structural capabilities for a stream.
type StreamCapabilities struct {
	DictAvailable     bool
	DisableCOWDictLZ4 bool
	DisableByteSplit4 bool
}

// SizeBucket classifies a raw payload size for throughput priors and EWMA calibration.
type SizeBucket uint8

const (
	SizeBucketSmall SizeBucket = 0 // < 64 KiB
	SizeBucketLarge SizeBucket = 1 // >= 64 KiB
)

// SizeBucketForBytes maps rawBytes to SizeBucketSmall or SizeBucketLarge.
func SizeBucketForBytes(rawBytes int64) SizeBucket {
	if rawBytes >= LargeBlockThresholdBytes {
		return SizeBucketLarge
	}
	return SizeBucketSmall
}

// SizeBucketPriors holds static calibrated encode/decode throughput priors in
// nanoseconds per KiB (1024 raw bytes).
type SizeBucketPriors struct {
	PriorEncodeNsPerKiB float64
	PriorDecodeNsPerKiB float64
}

// CodecDescriptor is a self-describing, value-copyable specification for one
// built-in or pluggable compression codec candidate.
type CodecDescriptor struct {
	ID                        CandidateID
	Name                      string
	OrderRank                 uint16
	LegalStreams              StreamMask
	RequiresCOWDictLZ4Support bool
	AlignmentBytes            uint8
	MinBlockBytes             int
	MaxBlockBytes             int
	EncoderStateBytes         int64
	DecoderStateBytes         int64
	SmallBlock                SizeBucketPriors
	LargeBlock                SizeBucketPriors
	SupportsDict              bool
	IsRaw                     bool
}

// PriorsForBytes returns the static size-bucketed throughput priors for rawBytes.
func (d CodecDescriptor) PriorsForBytes(rawBytes int64) SizeBucketPriors {
	if SizeBucketForBytes(rawBytes) == SizeBucketLarge {
		return d.LargeBlock
	}
	return d.SmallBlock
}

// IsEligible reports whether d is structurally legal for stream, rawBytes, and caps.
func (d CodecDescriptor) IsEligible(stream StreamClass, rawBytes int64, caps StreamCapabilities) CandidateExclusionReason {
	if !d.LegalStreams.Allows(stream) {
		return CandidateExcludeStreamIllegal
	}
	if d.RequiresCOWDictLZ4Support && caps.DisableCOWDictLZ4 {
		return CandidateExcludeUnsupported
	}
	if d.SupportsDict && !caps.DictAvailable {
		return CandidateExcludeDictUnavailable
	}
	if d.ID.Codec == valuelog.BlockCodecZSTDByteSplit4 && caps.DisableByteSplit4 {
		return CandidateExcludeUnsupported
	}
	if d.AlignmentBytes > 1 && rawBytes > 0 {
		if rawBytes < int64(d.AlignmentBytes) || rawBytes%int64(d.AlignmentBytes) != 0 {
			return CandidateExcludeAlignment
		}
	}
	if d.MinBlockBytes > 0 && rawBytes > 0 && rawBytes < int64(d.MinBlockBytes) {
		return CandidateExcludeAlignment
	}
	if d.MaxBlockBytes > 0 && rawBytes > int64(d.MaxBlockBytes) {
		return CandidateExcludeUnsupported
	}
	return CandidateExcludeNone
}

// Built-in canonical codec slot indices. Slot 0 is raw; slots 1..9 are built-ins.
const (
	builtinSlotRaw uint16 = iota
	builtinSlotSnappy
	builtinSlotLZ4
	builtinSlotMinLZ
	builtinSlotZSTDFastest
	builtinSlotZSTDDefault
	builtinSlotZSTDBetter
	builtinSlotZSTDByteSplit4
	builtinSlotDictLZ4
	builtinSlotDictZSTD
	builtinSlotCount
)

func builtinSlotForCandidateID(id CandidateID) (uint16, bool) {
	if id.CodecSlot != 0 {
		if int(id.CodecSlot) < MaxRegisteredCodecs {
			return id.CodecSlot, true
		}
		return 0, false
	}
	if id.IsRaw() {
		return builtinSlotRaw, true
	}
	if id.IsDict {
		switch id.Codec {
		case valuelog.BlockCodecLZ4:
			return builtinSlotDictLZ4, true
		case valuelog.BlockCodecNone, valuelog.BlockCodecZSTD:
			return builtinSlotDictZSTD, true
		default:
			return 0, false
		}
	}
	switch id.Codec {
	case valuelog.BlockCodecSnappy:
		return builtinSlotSnappy, true
	case valuelog.BlockCodecLZ4:
		return builtinSlotLZ4, true
	case valuelog.BlockCodecMinLZ:
		return builtinSlotMinLZ, true
	case valuelog.BlockCodecZSTD:
		switch id.ZSTDLevel {
		case ZSTDLevelDefault:
			return builtinSlotZSTDDefault, true
		case ZSTDLevelBetter:
			return builtinSlotZSTDBetter, true
		default:
			return builtinSlotZSTDFastest, true
		}
	case valuelog.BlockCodecZSTDByteSplit4:
		return builtinSlotZSTDByteSplit4, true
	default:
		return 0, false
	}
}

// builtinCodecDescriptors contains the built-in descriptors with static
// throughput priors calibrated from measured host111/host171 benchmarks (#1110, #1131):
//   - Outer-leaf 4-16 KiB decode: LZ4 ~723-2,534 ns (~250 ns/KiB), MinLZ ~4,780 ns
//     (~1,200 ns/KiB), ZSTD ~13,974 ns (~3,400 ns/KiB).
//   - Large >= 64 KiB block: MinLZ SIMD pivco (~650 enc / 260 dec ns/KiB),
//     ZSTD-Fastest (~2,400 enc / 900 dec ns/KiB), ZSTD-Default (~7,500 enc / 1,050 dec ns/KiB),
//     ZSTD-Better (~22,000 enc / 1,200 dec ns/KiB).
var builtinCodecDescriptors = [builtinSlotCount]CodecDescriptor{
	builtinSlotRaw: {
		ID:                CandidateID{Codec: valuelog.BlockCodecNone},
		Name:              "raw",
		OrderRank:         0,
		LegalStreams:      StreamMaskAll,
		EncoderStateBytes: 0,
		DecoderStateBytes: 0,
		SmallBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 15, PriorDecodeNsPerKiB: 15},
		LargeBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 10, PriorDecodeNsPerKiB: 10},
		IsRaw:             true,
	},
	builtinSlotSnappy: {
		ID:                CandidateID{Codec: valuelog.BlockCodecSnappy},
		Name:              "snappy",
		OrderRank:         1,
		LegalStreams:      StreamMaskValueVLog | StreamMaskLeafVLog,
		EncoderStateBytes: 64 << 10,
		DecoderStateBytes: 64 << 10,
		SmallBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 1200, PriorDecodeNsPerKiB: 450},
		LargeBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 900, PriorDecodeNsPerKiB: 300},
	},
	builtinSlotLZ4: {
		ID:                CandidateID{Codec: valuelog.BlockCodecLZ4},
		Name:              "lz4",
		OrderRank:         2,
		LegalStreams:      StreamMaskValueVLog | StreamMaskLeafVLog,
		EncoderStateBytes: 64 << 10,
		DecoderStateBytes: 64 << 10,
		SmallBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 950, PriorDecodeNsPerKiB: 250},
		LargeBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 850, PriorDecodeNsPerKiB: 200},
	},
	builtinSlotMinLZ: {
		ID:                CandidateID{Codec: valuelog.BlockCodecMinLZ},
		Name:              "minlz",
		OrderRank:         3,
		LegalStreams:      StreamMaskAll,
		MaxBlockBytes:     minlz.MaxBlockSize,
		EncoderStateBytes: 64 << 10,
		DecoderStateBytes: 64 << 10,
		SmallBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 1600, PriorDecodeNsPerKiB: 1200},
		LargeBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 650, PriorDecodeNsPerKiB: 260},
	},
	builtinSlotZSTDFastest: {
		ID:                CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest},
		Name:              "zstd_fastest",
		OrderRank:         4,
		LegalStreams:      StreamMaskAll,
		MaxBlockBytes:     1 << 20,
		EncoderStateBytes: 2 << 20,
		DecoderStateBytes: 1 << 20,
		SmallBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 6000, PriorDecodeNsPerKiB: 3400},
		LargeBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 2400, PriorDecodeNsPerKiB: 900},
	},
	builtinSlotZSTDDefault: {
		ID:                CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault},
		Name:              "zstd_default",
		OrderRank:         5,
		LegalStreams:      StreamMaskAll,
		MaxBlockBytes:     1 << 20,
		EncoderStateBytes: 16 << 20,
		DecoderStateBytes: 1 << 20,
		SmallBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 16000, PriorDecodeNsPerKiB: 3600},
		LargeBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 7500, PriorDecodeNsPerKiB: 1050},
	},
	builtinSlotZSTDBetter: {
		ID:                CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelBetter},
		Name:              "zstd_better",
		OrderRank:         6,
		LegalStreams:      StreamMaskAll,
		MaxBlockBytes:     1 << 20,
		EncoderStateBytes: 32 << 20,
		DecoderStateBytes: 1 << 20,
		SmallBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 42000, PriorDecodeNsPerKiB: 4000},
		LargeBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 22000, PriorDecodeNsPerKiB: 1200},
	},
	builtinSlotZSTDByteSplit4: {
		ID:                CandidateID{Codec: valuelog.BlockCodecZSTDByteSplit4},
		Name:              "zstd_bytesplit4",
		OrderRank:         7,
		LegalStreams:      StreamMaskValueVLog | StreamMaskLeafVLog,
		AlignmentBytes:    4,
		MinBlockBytes:     4,
		MaxBlockBytes:     1 << 20,
		EncoderStateBytes: 16 << 20,
		DecoderStateBytes: 1 << 20,
		SmallBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 16500, PriorDecodeNsPerKiB: 3800},
		LargeBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 7800, PriorDecodeNsPerKiB: 1150},
	},
	builtinSlotDictLZ4: {
		ID:                        CandidateID{Codec: valuelog.BlockCodecLZ4, IsDict: true},
		Name:                      "dict_lz4",
		OrderRank:                 8,
		LegalStreams:              StreamMaskValueVLog | StreamMaskLeafVLog,
		RequiresCOWDictLZ4Support: true,
		EncoderStateBytes:         128 << 10,
		DecoderStateBytes:         128 << 10,
		SmallBlock:                SizeBucketPriors{PriorEncodeNsPerKiB: 1100, PriorDecodeNsPerKiB: 350},
		LargeBlock:                SizeBucketPriors{PriorEncodeNsPerKiB: 950, PriorDecodeNsPerKiB: 280},
		SupportsDict:              true,
	},
	builtinSlotDictZSTD: {
		ID:                CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true},
		Name:              "dict_zstd",
		OrderRank:         9,
		LegalStreams:      StreamMaskValueVLog | StreamMaskLeafVLog,
		MaxBlockBytes:     1 << 20,
		EncoderStateBytes: 16 << 20,
		DecoderStateBytes: 1 << 20,
		SmallBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 18000, PriorDecodeNsPerKiB: 4200},
		LargeBlock:        SizeBucketPriors{PriorEncodeNsPerKiB: 8200, PriorDecodeNsPerKiB: 1200},
		SupportsDict:      true,
	},
}

type codecRegistrySnapshot struct {
	descs [MaxRegisteredCodecs]CodecDescriptor
	used  [MaxRegisteredCodecs]bool
	count int
}

// CodecRegistry is a thread-safe, lock-free-read registry of CodecDescriptors.
// Reads (Lookup, EligibleForStream) perform zero heap allocations.
type CodecRegistry struct {
	mu   sync.Mutex
	snap atomic.Pointer[codecRegistrySnapshot]
}

var (
	defaultCodecRegistry = NewCodecRegistry()
	activeCodecRegistry  atomic.Pointer[CodecRegistry]
	scopedRegistryMu     sync.Mutex
)

func init() {
	activeCodecRegistry.Store(defaultCodecRegistry)
}

func currentCodecRegistry(override *CodecRegistry) *CodecRegistry {
	if override != nil {
		return override
	}
	if r := activeCodecRegistry.Load(); r != nil {
		return r
	}
	return defaultCodecRegistry
}

// NewCodecRegistry constructs a CodecRegistry seeded with all built-in codecs.
func NewCodecRegistry() *CodecRegistry {
	snap := &codecRegistrySnapshot{}
	for i := range builtinCodecDescriptors {
		snap.descs[i] = builtinCodecDescriptors[i]
		snap.used[i] = true
	}
	snap.count = int(builtinSlotCount)
	r := &CodecRegistry{}
	r.snap.Store(snap)
	return r
}

// DefaultCodecRegistry returns the global built-in/default CodecRegistry.
func DefaultCodecRegistry() *CodecRegistry {
	return defaultCodecRegistry
}

var (
	errRegistryFull     = errors.New("compresspolicy: codec registry is full")
	errInvalidCodecDesc = errors.New("compresspolicy: invalid codec descriptor")
	errDuplicateCodec   = errors.New("compresspolicy: codec descriptor already registered")
)

// Register adds or registers a custom CodecDescriptor into r, returning the
// assigned CandidateID (with CodecSlot populated when auto-assigned).
func (r *CodecRegistry) Register(desc CodecDescriptor) (CandidateID, error) {
	if r == nil {
		return CandidateID{}, errInvalidCodecDesc
	}
	if desc.Name == "" {
		return CandidateID{}, errInvalidCodecDesc
	}
	if desc.ID.CodecSlot != 0 && int(desc.ID.CodecSlot) >= MaxRegisteredCodecs {
		return CandidateID{}, errInvalidCodecDesc
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	oldSnap := r.snap.Load()
	next := *oldSnap

	slot := int(desc.ID.CodecSlot)
	if slot == 0 {
		// Assign the first free slot beyond built-ins.
		slot = -1
		for i := int(builtinSlotCount); i < MaxRegisteredCodecs; i++ {
			if !next.used[i] {
				slot = i
				break
			}
		}
		if slot < 0 {
			return CandidateID{}, errRegistryFull
		}
		desc.ID.CodecSlot = uint16(slot)
	} else if next.used[slot] {
		return CandidateID{}, errDuplicateCodec
	}
	next.descs[slot] = desc
	next.used[slot] = true
	next.count++
	r.snap.Store(&next)
	return desc.ID, nil
}

// Lookup returns the registered CodecDescriptor for id with zero allocations.
func (r *CodecRegistry) Lookup(id CandidateID) (CodecDescriptor, bool) {
	if r == nil {
		return CodecDescriptor{}, false
	}
	snap := r.snap.Load()
	if snap == nil {
		return CodecDescriptor{}, false
	}
	if slot, ok := builtinSlotForCandidateID(id); ok && snap.used[slot] {
		d := snap.descs[slot]
		if id.CodecSlot == 0 || d.ID.CodecSlot == id.CodecSlot {
			return d, true
		}
	}
	return CodecDescriptor{}, false
}

// SlotFor returns the registry slot index for id, or (0, false) if unregistered.
func (r *CodecRegistry) SlotFor(id CandidateID) (uint16, bool) {
	if r == nil {
		return 0, false
	}
	snap := r.snap.Load()
	if snap == nil {
		return 0, false
	}
	slot, ok := builtinSlotForCandidateID(id)
	if !ok || !snap.used[slot] {
		return 0, false
	}
	return slot, true
}

// EligibleForStream writes structurally legal CodecDescriptors for stream,
// rawBytes, and caps into out, returning the number written (capped at len(out)).
// Allocates zero heap bytes.
func (r *CodecRegistry) EligibleForStream(stream StreamClass, rawBytes int64, caps StreamCapabilities, out []CodecDescriptor) int {
	if r == nil || len(out) == 0 {
		return 0
	}
	snap := r.snap.Load()
	if snap == nil {
		return 0
	}
	n := 0
	for i := 0; i < MaxRegisteredCodecs && n < len(out); i++ {
		if !snap.used[i] {
			continue
		}
		d := snap.descs[i]
		if d.IsEligible(stream, rawBytes, caps) == CandidateExcludeNone {
			out[n] = d
			n++
		}
	}
	return n
}

// RegisterCodecDescriptor registers desc in the global default CodecRegistry
// and returns the assigned CandidateID.
func RegisterCodecDescriptor(desc CodecDescriptor) (CandidateID, error) {
	return defaultCodecRegistry.Register(desc)
}

// LookupCodecDescriptor returns the descriptor for id from the active registry
// with zero heap allocations.
func LookupCodecDescriptor(id CandidateID) (CodecDescriptor, bool) {
	return currentCodecRegistry(nil).Lookup(id)
}

// EligibleCodecsForStream writes structurally legal descriptors from the active
// registry into out with zero heap allocations.
func EligibleCodecsForStream(stream StreamClass, rawBytes int64, caps StreamCapabilities, out []CodecDescriptor) int {
	return currentCodecRegistry(nil).EligibleForStream(stream, rawBytes, caps, out)
}

// WithScopedCodecRegistry temporarily installs reg as the active global codec
// registry for the duration of fn. Calls are serialized so parallel tests never
// mutate global state racily.
func WithScopedCodecRegistry(reg *CodecRegistry, fn func()) {
	if fn == nil {
		return
	}
	scopedRegistryMu.Lock()
	prev := activeCodecRegistry.Load()
	if reg != nil {
		activeCodecRegistry.Store(reg)
	} else {
		activeCodecRegistry.Store(defaultCodecRegistry)
	}
	defer func() {
		activeCodecRegistry.Store(prev)
		scopedRegistryMu.Unlock()
	}()
	fn()
}
