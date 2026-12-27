package db

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/valuelog"
)

const leafGenerationPackDefaultMinReclaimPerByteCopiedPPM = 10000
const leafGenerationPackDefaultLeafFrameK = 32
const leafPackFastAutoMaxFrameK = 8
const leafPackFastAutoProbeMaxFrames = 64
const leafGenerationPackDirectIntentPrefix = ".leaf-pack-direct-"
const defaultLeafGenerationPackMaxSegmentBytes int64 = 128 << 20
const leafPackAutoColdCommitAge uint64 = 64

var leafGenerationPackMaxSegmentBytesOverrides sync.Map // map[*DB]int64

func setLeafGenerationPackMaxSegmentBytesForTest(db *DB, maxBytes int64) func() {
	if db == nil {
		return func() {}
	}
	if maxBytes <= 0 {
		leafGenerationPackMaxSegmentBytesOverrides.Delete(db)
		return func() {}
	}
	prev, hadPrev := leafGenerationPackMaxSegmentBytesOverrides.Swap(db, maxBytes)
	return func() {
		if hadPrev {
			leafGenerationPackMaxSegmentBytesOverrides.Store(db, prev)
		} else {
			leafGenerationPackMaxSegmentBytesOverrides.Delete(db)
		}
	}
}

func (db *DB) effectiveLeafGenerationPackMaxSegmentBytes() int64 {
	if db != nil {
		if v, ok := leafGenerationPackMaxSegmentBytesOverrides.Load(db); ok {
			if override, ok := v.(int64); ok && override > 0 {
				return override
			}
		}
	}
	return defaultLeafGenerationPackMaxSegmentBytes
}

type leafPackEncodingProfile struct {
	blockCompression      bool
	codec                 valuelog.BlockCodec
	zstdLevel             compresspolicy.ZSTDLevelHint
	allowDict             bool
	forbidZSTD            bool
	disableDictFastDecode bool
}

func leafPackIntentForbidsZSTD(packIntent compresspolicy.Intent) bool {
	return compresspolicy.IsCandidateLegalForStream(
		packIntent,
		compresspolicy.StreamLeafVLog,
		compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD},
		page.PageSize,
		false,
	) != compresspolicy.CandidateExcludeNone
}

func leafPackDictCodec(packIntent compresspolicy.Intent, blockCodec valuelog.BlockCodec) valuelog.BlockCodec {
	// Resolve the outer-leaf ZSTD dictionary encoder independently of the
	// non-dict fallback block codec (e.g. unset->Snappy, ModeDict+LZ4, or
	// PromotionKeepMinLZ under unpinned Auto/Balanced/StorageDense), while
	// still honoring explicit non-ModeDict GoalAuto block codec pins.
	if packIntent.Goal != compresspolicy.GoalAuto ||
		(packIntent.Override.HasMode && packIntent.Override.Mode == compresspolicy.ModeDict) ||
		!packIntent.Override.HasBlockCodec ||
		packIntent.Override.BlockCodec == valuelog.BlockCodecNone ||
		compresspolicy.IsZSTDCodec(packIntent.Override.BlockCodec) ||
		compresspolicy.IsZSTDCodec(blockCodec) {
		return valuelog.BlockCodecZSTD
	}
	return blockCodec
}

func leafPackDictCandidateLegal(packIntent compresspolicy.Intent, codec valuelog.BlockCodec, level compresspolicy.ZSTDLevelHint) bool {
	if !allowRewriteDictForIntent(packIntent) {
		return false
	}
	if packIntent.Tier == compresspolicy.TierGen0HotLeaf && !packIntent.Override.AllowOuterLeafZSTD && packIntent.Goal != compresspolicy.GoalStorageDense {
		return false
	}
	// Preserve legacy GoalAuto+ModeBlock outer-leaf dict reuse expected by
	// existing leaf-pack tests (e.g. ValueLogCompressionBlock+LZ4) while still
	// rejecting codecs without on-disk dictionary formats. For all Auto and
	// semantic intents, enforce full IsCandidateLegalForStream(IsDict: true)
	// AND require the actual outer-leaf dict encoder codec (ZSTD) so an
	// explicit LZ4 Auto pin cannot emit ZSTD dict frames labeled as lz4.
	if packIntent.Goal == compresspolicy.GoalAuto && packIntent.Override.HasMode && packIntent.Override.Mode == compresspolicy.ModeBlock {
		// Unset/inherited BlockCodec (e.g. ProfileNoWALFast+Compression=Block+
		// BlockCodec=LZ4 matching the profile seed) falls back to Snappy at the
		// policy layer; keep outer-leaf ZSTD dict reuse allowed unless the
		// caller explicitly pinned a non-dict codec (e.g. Snappy or MinLZ).
		if !packIntent.Override.HasBlockCodec || packIntent.Override.BlockCodec == valuelog.BlockCodecNone {
			return true
		}
		return codec == valuelog.BlockCodecZSTD || codec == valuelog.BlockCodecLZ4
	}
	dictCodec := leafPackDictCodec(packIntent, codec)
	if dictCodec != valuelog.BlockCodecZSTD {
		return false
	}
	return compresspolicy.IsCandidateLegalForStream(
		packIntent,
		compresspolicy.StreamLeafVLog,
		compresspolicy.CandidateID{Codec: dictCodec, ZSTDLevel: level, IsDict: true},
		page.PageSize,
		true,
	) == compresspolicy.CandidateExcludeNone
}

func baseLeafPackEncodingProfile(packIntent compresspolicy.Intent, packDec compresspolicy.Decision, leafCodec valuelog.BlockCodec) leafPackEncodingProfile {
	if !packDec.Enabled || packIntent.Goal == compresspolicy.GoalOff {
		return leafPackEncodingProfile{
			blockCompression: false,
			codec:            valuelog.BlockCodecNone,
			zstdLevel:        compresspolicy.ZSTDLevelFastest,
			allowDict:        false,
			forbidZSTD:       true,
		}
	}
	forbidZSTD := leafPackIntentForbidsZSTD(packIntent)
	if isLeafPackFastAutoIntent(packIntent) && packDec.Codec == valuelog.BlockCodecMinLZ {
		return leafPackEncodingProfile{
			blockCompression: true,
			codec:            valuelog.BlockCodecMinLZ,
			zstdLevel:        compresspolicy.ZSTDLevelFastest,
			allowDict:        false,
			forbidZSTD:       forbidZSTD,
		}
	}
	// Match allowRewriteDictForIntent (vlog_rewrite.go): reuse pre-admitted
	// outer_leaf dictionaries whenever AllowsDict permits them (excluding
	// GoalOff/GoalReadLatency/GoalWriteSpeed/ModeOff and non-opt-in hot leaves
	// outside GoalStorageDense).
	dictLegal := allowRewriteDictForIntent(packIntent) &&
		!(packIntent.Tier == compresspolicy.TierGen0HotLeaf && !packIntent.Override.AllowOuterLeafZSTD && packIntent.Goal != compresspolicy.GoalStorageDense)
	codec := leafCodec
	blockEnabled := packDec.Enabled
	if compresspolicy.IsCandidateLegalForStream(
		packIntent,
		compresspolicy.StreamLeafVLog,
		compresspolicy.CandidateID{Codec: codec},
		page.PageSize,
		dictLegal,
	) != compresspolicy.CandidateExcludeNone {
		switch {
		case packDec.Codec != valuelog.BlockCodecNone && compresspolicy.IsCandidateLegalForStream(
			packIntent,
			compresspolicy.StreamLeafVLog,
			compresspolicy.CandidateID{Codec: packDec.Codec},
			page.PageSize,
			dictLegal,
		) == compresspolicy.CandidateExcludeNone:
			codec = packDec.Codec
		case compresspolicy.IsCandidateLegalForStream(
			packIntent,
			compresspolicy.StreamLeafVLog,
			compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ},
			page.PageSize,
			dictLegal,
		) == compresspolicy.CandidateExcludeNone:
			codec = valuelog.BlockCodecMinLZ
		default:
			codec = valuelog.BlockCodecNone
			blockEnabled = false
			dictLegal = false
		}
	}
	if dictLegal && blockEnabled {
		dictLegal = leafPackDictCandidateLegal(packIntent, codec, packDec.ZSTDLevel)
	}
	base := leafPackEncodingProfile{
		blockCompression:      blockEnabled,
		codec:                 codec,
		zstdLevel:             packDec.ZSTDLevel,
		allowDict:             dictLegal && blockEnabled,
		forbidZSTD:            forbidZSTD,
		disableDictFastDecode: effectiveLeafPackGoal(packIntent) == compresspolicy.GoalStorageDense && packIntent.Tier == compresspolicy.TierColdCompact,
	}
	// Align GoalAuto/legacy ZSTD base level with PromotionTarget so an
	// already-ZSTD or unprobed generation matches a PromotionUpgrade generation
	// rather than tripping spurious per-file heterogeneity.
	if base.blockCompression {
		if promoEnabled, promoCodec, promoLevel, _ := compresspolicy.PromotionTarget(packIntent); promoEnabled &&
			compresspolicy.IsZSTDCodec(base.codec) &&
			compresspolicy.IsZSTDCodec(promoCodec) &&
			promoLevel > base.zstdLevel {
			base.zstdLevel = promoLevel
		}
	}
	return base
}

func resolveLeafPackEncodingProfile(base leafPackEncodingProfile, promo compresspolicy.PromotionDecision, probed bool) leafPackEncodingProfile {
	if !probed {
		return base
	}
	switch promo.Action {
	case compresspolicy.PromotionUpgrade:
		if base.forbidZSTD && compresspolicy.IsZSTDCodec(promo.TargetCodec) {
			return base
		}
		return leafPackEncodingProfile{
			blockCompression:      true,
			codec:                 promo.TargetCodec,
			zstdLevel:             promo.TargetZSTDLevel,
			allowDict:             base.allowDict,
			forbidZSTD:            base.forbidZSTD,
			disableDictFastDecode: base.disableDictFastDecode,
		}
	case compresspolicy.PromotionKeepMinLZ:
		return leafPackEncodingProfile{
			blockCompression: true,
			codec:            valuelog.BlockCodecMinLZ,
			zstdLevel:        compresspolicy.ZSTDLevelFastest,
			// Keep base.allowDict: KeepMinLZ only rejects no-dict ZSTD vs MinLZ;
			// an admitted (or legacy pinned) outer_leaf dictionary is already
			// holdout-checked against BestNoDictBytes = min(MinLZ, ZSTD).
			allowDict:             base.allowDict,
			forbidZSTD:            base.forbidZSTD,
			disableDictFastDecode: base.disableDictFastDecode,
		}
	case compresspolicy.PromotionEmitRaw:
		return leafPackEncodingProfile{
			blockCompression: false,
			codec:            valuelog.BlockCodecNone,
			zstdLevel:        compresspolicy.ZSTDLevelFastest,
			allowDict:        false,
			forbidZSTD:       base.forbidZSTD,
		}
	case compresspolicy.PromotionKeepCurrent:
		out := base
		if promo.SkipReason == compresspolicy.PromotionSkipAlreadyOptimal ||
			promo.SkipReason == compresspolicy.PromotionSkipParetoOptimal {
			if compresspolicy.IsZSTDCodec(promo.TargetCodec) {
				if promo.SkipReason == compresspolicy.PromotionSkipAlreadyOptimal && !base.forbidZSTD {
					out.blockCompression = true
					out.codec = promo.TargetCodec
					if promo.TargetZSTDLevel > out.zstdLevel {
						out.zstdLevel = promo.TargetZSTDLevel
					}
				}
			} else if promo.TargetCodec != valuelog.BlockCodecNone {
				out.blockCompression = true
				out.codec = promo.TargetCodec
				out.zstdLevel = compresspolicy.ZSTDLevelFastest
			}
		}
		return out
	default:
		return base
	}
}

func resolveLeafPackEncodingProfileForIntent(packIntent compresspolicy.Intent, base leafPackEncodingProfile, promo compresspolicy.PromotionDecision, probed bool) (leafPackEncodingProfile, compresspolicy.BoundedDecisionCounters) {
	prof := resolveLeafPackEncodingProfile(base, promo, probed)
	skipReason := "none"
	if !probed {
		skipReason = "unprobed_default"
	} else if promo.SkipReason != compresspolicy.PromotionSkipNone {
		skipReason = promo.SkipReason.String()
	}
	if prof.blockCompression &&
		!(isLeafPackFastAutoIntent(packIntent) && base.blockCompression && base.codec == valuelog.BlockCodecMinLZ && prof.codec == valuelog.BlockCodecMinLZ) &&
		compresspolicy.IsCandidateLegalForStream(
			packIntent,
			compresspolicy.StreamLeafVLog,
			compresspolicy.CandidateID{Codec: prof.codec},
			page.PageSize,
			prof.allowDict,
		) != compresspolicy.CandidateExcludeNone {
		prof = base
		skipReason = "policy_disallows"
	}
	if !prof.blockCompression || !compresspolicy.AllowsDict(packIntent) {
		prof.allowDict = false
	} else if prof.allowDict && !leafPackDictCandidateLegal(packIntent, prof.codec, prof.zstdLevel) {
		prof.allowDict = false
	}
	winnerCodec := "raw"
	if prof.blockCompression {
		winnerCodec = compresspolicy.CandidateID{Codec: prof.codec, ZSTDLevel: prof.zstdLevel}.Name()
	}
	if !prof.blockCompression && skipReason == "none" {
		skipReason = "emit_raw"
	}
	effIntent := compresspolicy.ResolveEffectiveIntentLabel(packIntent, compresspolicy.StreamLeafVLog, compresspolicy.ObjectiveAuto)
	counters := compresspolicy.BoundedDecisionCounters{
		RequestedIntent: packIntent.Goal.String(),
		EffectiveIntent: effIntent,
		WinnerCodec:     winnerCodec,
		SkipReason:      skipReason,
		HoldoffActive:   promo.Incompressible,
	}
	return prof, counters
}

func aggregateLeafPackCounters(
	packIntent compresspolicy.Intent,
	baseLeafProfile leafPackEncodingProfile,
	rawSourceIDs []uint32,
	perFilePromo map[uint32]compresspolicy.PromotionDecision,
	fallbackCounters compresspolicy.BoundedDecisionCounters,
) (defaultProf leafPackEncodingProfile, sourceProfiles map[uint32]leafPackEncodingProfile, distinctCount int, counters compresspolicy.BoundedDecisionCounters, anyAllowsDict bool) {
	defaultProf = baseLeafProfile
	counters = fallbackCounters
	anyAllowsDict = baseLeafProfile.allowDict && baseLeafProfile.blockCompression
	if len(perFilePromo) == 0 {
		return defaultProf, nil, 1, counters, anyAllowsDict
	}
	distinctProfiles := make(map[leafPackEncodingProfile]struct{}, 4)
	profiles := make(map[uint32]leafPackEncodingProfile, len(rawSourceIDs))
	var firstProfile leafPackEncodingProfile
	firstSet := false
	heterogeneous := false
	anyHoldoff := false
	anyAllowsDict = false
	for _, rawID := range rawSourceIDs {
		vFileID := page.ValueLogFileID(rawID)
		promo, ok := perFilePromo[vFileID]
		prof, fileCounters := resolveLeafPackEncodingProfileForIntent(packIntent, baseLeafProfile, promo, ok)
		profiles[vFileID] = prof
		distinctProfiles[prof] = struct{}{}
		if prof.allowDict && prof.blockCompression {
			anyAllowsDict = true
		}
		if fileCounters.HoldoffActive {
			anyHoldoff = true
		}
		if !firstSet {
			firstProfile = prof
			counters = fileCounters
			firstSet = true
		} else if prof != firstProfile {
			heterogeneous = true
		}
	}
	counters.HoldoffActive = anyHoldoff
	if heterogeneous {
		sourceProfiles = profiles
		// Preserve baseLeafProfile as the fallback default for unprobed
		// files and systemZipper updates so an EmitRaw/KeepMinLZ source
		// never overrides unrelated fallback writes.
		defaultProf = baseLeafProfile
		counters.WinnerCodec = "mixed"
		counters.SkipReason = "heterogeneous_sources"
	} else if firstSet {
		defaultProf = firstProfile
	}
	distinctCount = len(distinctProfiles)
	if distinctCount == 0 {
		distinctCount = 1
	}
	return defaultProf, sourceProfiles, distinctCount, counters, anyAllowsDict
}

func leafPackSourceLivePages(selectedPlan LeafGenerationPlan) int {
	total := 0
	for _, g := range selectedPlan.Candidates {
		if g.LivePages > 0 {
			total += g.LivePages
		}
	}
	if total <= 0 {
		for _, g := range selectedPlan.Generations {
			if g.LivePages > 0 {
				total += g.LivePages
			}
		}
	}
	if total <= 0 && selectedPlan.CandidateLivePages > 0 {
		total = selectedPlan.CandidateLivePages
	}
	return total
}

func leafPackActualWinnerName(prof leafPackEncodingProfile, hasLeafDict bool) string {
	if !prof.blockCompression {
		return "raw"
	}
	if hasLeafDict && prof.allowDict {
		return compresspolicy.CandidateID{
			Codec:     valuelog.BlockCodecZSTD,
			ZSTDLevel: prof.zstdLevel,
			IsDict:    true,
		}.Name()
	}
	return compresspolicy.CandidateID{
		Codec:     prof.codec,
		ZSTDLevel: prof.zstdLevel,
	}.Name()
}

func reconcileLeafPackWinnerCounters(
	rawSourceIDs []uint32,
	sourceProfiles map[uint32]leafPackEncodingProfile,
	defaultProf leafPackEncodingProfile,
	hasLeafDict bool,
	counters compresspolicy.BoundedDecisionCounters,
) compresspolicy.BoundedDecisionCounters {
	if len(sourceProfiles) == 0 || len(rawSourceIDs) == 0 {
		counters.WinnerCodec = leafPackActualWinnerName(defaultProf, hasLeafDict)
		return counters
	}
	var first string
	for i, rawID := range rawSourceIDs {
		vFileID := page.ValueLogFileID(rawID)
		prof, ok := sourceProfiles[vFileID]
		if !ok {
			prof = defaultProf
		}
		name := leafPackActualWinnerName(prof, hasLeafDict)
		if i == 0 {
			first = name
		} else if name != first {
			counters.WinnerCodec = "mixed"
			return counters
		}
	}
	counters.WinnerCodec = first
	return counters
}

func isLeafPackFastAutoIntent(packIntent compresspolicy.Intent) bool {
	return packIntent.Stream == compresspolicy.StreamLeafVLog &&
		effectiveLeafPackGoal(packIntent) == compresspolicy.GoalAuto &&
		!packIntent.Override.AllowOuterLeafZSTD &&
		!(packIntent.Override.HasBlockCodec && compresspolicy.IsZSTDCodec(packIntent.Override.BlockCodec)) &&
		!(packIntent.Override.HasMode && (packIntent.Override.Mode == compresspolicy.ModeDict || packIntent.Override.Mode == compresspolicy.ModeBlock))
}

type leafPackFastAutoSourceHint struct {
	hasMinLZ        bool
	maxMinLZSourceK int
}

// inspectLeafPackFastAutoSourceHint runs a bounded header-only scan of the
// selected source leaf_vlog segments to detect incumbent MinLZ compression and
// grouped frame size K without decompressing payloads.
func (db *DB) inspectLeafPackFastAutoSourceHint(ctx context.Context, set *valuelog.Set, rawSourceIDs []uint32) leafPackFastAutoSourceHint {
	if db == nil {
		return leafPackFastAutoSourceHint{}
	}
	if db.hotLeafBlockCodecMinLZ {
		return leafPackFastAutoSourceHint{
			hasMinLZ:        true,
			maxMinLZSourceK: leafPackFastAutoMaxFrameK,
		}
	}
	if len(rawSourceIDs) == 0 {
		return leafPackFastAutoSourceHint{}
	}
	var hint leafPackFastAutoSourceHint
	for _, rawFileID := range rawSourceIDs {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		if rawFileID == 0 {
			continue
		}
		var (
			r      io.ReaderAt
			size   int64
			closeF *os.File
		)
		if set != nil {
			if f := set.Files[page.ValueLogFileID(rawFileID)]; f != nil {
				if f.IsRemote() {
					continue
				}
				if f.File != nil {
					if info, err := f.File.Stat(); err == nil {
						r = f.File
						size = info.Size()
					}
				}
			}
		}
		if r == nil {
			path := leafGenerationFallbackPath(db.dir, rawFileID)
			if path == "" {
				continue
			}
			f, err := os.Open(path)
			if err != nil {
				continue
			}
			info, statErr := f.Stat()
			if statErr != nil {
				_ = f.Close()
				continue
			}
			r = f
			size = info.Size()
			closeF = f
		}
		scanLeafSegmentFastAutoFrameHeaders(ctx, r, size, &hint)
		if closeF != nil {
			_ = closeF.Close()
		}
		if hint.hasMinLZ && hint.maxMinLZSourceK >= leafPackFastAutoMaxFrameK {
			break
		}
	}
	return hint
}

func scanLeafSegmentFastAutoFrameHeaders(ctx context.Context, r io.ReaderAt, size int64, hint *leafPackFastAutoSourceHint) {
	const (
		recordFlagGrouped  byte = 1 << 0
		headerAndFrameSize      = valuelog.HeaderSize + valuelog.FrameHeaderSize
	)
	if r == nil || hint == nil || size < int64(headerAndFrameSize) {
		return
	}
	var hdr [headerAndFrameSize]byte
	var off int64
	for scanned := 0; scanned < leafPackFastAutoProbeMaxFrames && size-off >= int64(headerAndFrameSize); scanned++ {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		if _, err := r.ReadAt(hdr[:], off); err != nil {
			return
		}
		if hdr[4] != valuelog.Version {
			return
		}
		bodyLen := int64(binary.LittleEndian.Uint32(hdr[16:20]))
		if bodyLen < 0 || bodyLen > size-off-int64(valuelog.HeaderSize) {
			return
		}
		if hdr[5]&recordFlagGrouped != 0 && bodyLen >= int64(valuelog.FrameHeaderSize) {
			fh := hdr[valuelog.HeaderSize:]
			if fh[0] == valuelog.FrameVersion && fh[2] > 0 {
				flags := fh[1]
				if flags&valuelog.FrameFlagCompressed != 0 {
					dictID := binary.LittleEndian.Uint64(fh[4:12])
					if dictID == 0 && valuelog.BlockCodec(fh[3]) == valuelog.BlockCodecMinLZ {
						hint.hasMinLZ = true
						k := int(fh[2])
						if k > hint.maxMinLZSourceK {
							hint.maxMinLZSourceK = k
						}
						if hint.maxMinLZSourceK >= leafPackFastAutoMaxFrameK {
							return
						}
					}
				}
			}
		}
		off += int64(valuelog.HeaderSize) + bodyLen
	}
}

func applyLeafPackFastAutoDecision(packIntent compresspolicy.Intent, packDec compresspolicy.Decision, hotLeafMinLZ bool, hint leafPackFastAutoSourceHint) (compresspolicy.Decision, bool) {
	if !isLeafPackFastAutoIntent(packIntent) {
		return packDec, false
	}
	// Honor an explicit non-MinLZ caller codec pin (for example ValueLogBlockLZ4).
	if packIntent.Override.HasBlockCodec &&
		packIntent.Override.BlockCodec != valuelog.BlockCodecNone &&
		packIntent.Override.BlockCodec != valuelog.BlockCodecMinLZ {
		return packDec, false
	}
	useMinLZ := hotLeafMinLZ || hint.hasMinLZ
	if !useMinLZ || !packDec.Enabled {
		// Keep the K=4 / 16 KiB fast-auto read-amplification cap whenever the
		// resolved output codec remains LZ4 (or compression is disabled).
		return packDec, false
	}
	packDec.Codec = valuelog.BlockCodecMinLZ
	targetMaxK := packDec.MaxFrameK
	if hotLeafMinLZ && targetMaxK < leafPackFastAutoMaxFrameK {
		targetMaxK = leafPackFastAutoMaxFrameK
	}
	if hint.maxMinLZSourceK > 0 {
		sourceCap := hint.maxMinLZSourceK
		if sourceCap > leafPackFastAutoMaxFrameK {
			sourceCap = leafPackFastAutoMaxFrameK
		}
		if sourceCap > targetMaxK {
			targetMaxK = sourceCap
		}
	}
	if targetMaxK > packDec.MaxFrameK {
		packDec.MaxFrameK = targetMaxK
		targetBytes := targetMaxK * page.PageSize
		if targetBytes > packDec.TargetFrameBytes {
			packDec.TargetFrameBytes = targetBytes
		}
	}
	return packDec, true
}

func applyFastAutoMinLZToLeafProfiles(
	defaultProf leafPackEncodingProfile,
	sourceProfiles map[uint32]leafPackEncodingProfile,
	distinctCount int,
	counters compresspolicy.BoundedDecisionCounters,
) (leafPackEncodingProfile, map[uint32]leafPackEncodingProfile, int, compresspolicy.BoundedDecisionCounters) {
	if defaultProf.blockCompression {
		defaultProf.codec = valuelog.BlockCodecMinLZ
		defaultProf.zstdLevel = compresspolicy.ZSTDLevelFastest
	}
	if len(sourceProfiles) == 0 {
		return defaultProf, sourceProfiles, distinctCount, counters
	}
	distinct := make(map[leafPackEncodingProfile]struct{}, len(sourceProfiles))
	var first leafPackEncodingProfile
	firstSet := false
	heterogeneous := false
	for fid, prof := range sourceProfiles {
		if prof.blockCompression {
			prof.codec = valuelog.BlockCodecMinLZ
			prof.zstdLevel = compresspolicy.ZSTDLevelFastest
			sourceProfiles[fid] = prof
		}
		distinct[prof] = struct{}{}
		if !firstSet {
			first = prof
			firstSet = true
		} else if prof != first {
			heterogeneous = true
		}
	}
	if !heterogeneous && firstSet {
		defaultProf = first
		sourceProfiles = nil
		if counters.SkipReason == "heterogeneous_sources" {
			counters.SkipReason = "none"
		}
	}
	distinctCount = len(distinct)
	if distinctCount == 0 {
		distinctCount = 1
	}
	return defaultProf, sourceProfiles, distinctCount, counters
}

// effectiveLeafPackGoal matches compresspolicy.effectiveGoal so BalanceProfile
// overrides (e.g., BalanceReadLatency) govern leaf-pack frame caps consistently
// with Resolve.
func effectiveLeafPackGoal(intent compresspolicy.Intent) compresspolicy.CompressionGoal {
	if intent.Goal == compresspolicy.GoalOff || intent.BalanceProfile == compresspolicy.BalanceOff ||
		(intent.Goal == compresspolicy.GoalAuto && intent.Override.HasMode && intent.Override.Mode == compresspolicy.ModeOff) {
		return compresspolicy.GoalOff
	}
	if intent.BalanceProfile != compresspolicy.BalanceAuto && intent.BalanceProfile.Valid() {
		return compresspolicy.GoalForBalanceProfile(intent.BalanceProfile)
	}
	return intent.Goal
}

func chooseLeafPackFrameK(packIntent compresspolicy.Intent, packDec compresspolicy.Decision, requestedK int, defaultProf leafPackEncodingProfile, livePages int, sourceBytesLive int64) int {
	effGoal := effectiveLeafPackGoal(packIntent)
	enforceLeafCap := isLeafPackFastAutoIntent(packIntent)
	if requestedK > 0 {
		k := normalizeLeafGenerationPackLeafFrameK(requestedK)
		if (effGoal == compresspolicy.GoalReadLatency || enforceLeafCap) && packDec.MaxFrameK > 0 && k > packDec.MaxFrameK {
			k = packDec.MaxFrameK
		}
		return k
	}
	if !defaultProf.blockCompression || defaultProf.codec == valuelog.BlockCodecNone {
		return 1
	}
	records := livePages
	if records <= 0 {
		records = int(sourceBytesLive / int64(page.PageSize))
	}
	if records <= 0 {
		if packDec.MaxFrameK > 0 {
			return packDec.MaxFrameK
		}
		return normalizeLeafGenerationPackLeafFrameK(0)
	}
	rawBytes := records * page.PageSize
	maxDecodedBytes := packDec.TargetFrameBytes
	incumbentK := leafGenerationPackDefaultLeafFrameK
	if packDec.MaxFrameK > 0 && incumbentK > packDec.MaxFrameK {
		incumbentK = packDec.MaxFrameK
	}
	if incumbentK < 1 {
		incumbentK = 1
	}
	// ObservedRatio uses a neutral unprobed fallback default (0.70) until the
	// caller passes a measured segment ratio so ChooseFrameGeometry does not
	// treat unknown (0 -> 1.0) as incompressible K=1.
	// packDec.MaxFrameK and packDec.TargetFrameBytes already enforce the
	// policy's read-amplification cap, so only explicit AccessPointRead traces
	// apply per-record point-read scoring penalties.
	geom := valuelog.ChooseFrameGeometry(valuelog.FrameGeometryBudget{
		Records:               records,
		RawPayloadBytes:       rawBytes,
		TargetCompressedBytes: valuelog.NormalizeBlockTargetCompressedBytes(packDec.TargetFrameBytes),
		ObservedRatio:         0.70,
		Codec:                 defaultProf.codec,
		PointReadTrace:        packIntent.Access == compresspolicy.AccessPointRead,
		MaxDecodedBytes:       maxDecodedBytes,
		IncumbentK:            incumbentK,
	})
	k := geom.K
	if k <= 0 {
		k = leafGenerationPackDefaultLeafFrameK
	}
	if k > valuelog.MaxFrameK {
		k = valuelog.MaxFrameK
	}
	if packDec.TargetFrameBytes > 0 && (enforceLeafCap || effGoal == compresspolicy.GoalReadLatency) {
		if rawCap := packDec.TargetFrameBytes / page.PageSize; rawCap >= 1 && k > rawCap {
			k = rawCap
		}
	}
	if packDec.MaxFrameK > 0 && k > packDec.MaxFrameK {
		k = packDec.MaxFrameK
	}
	return k
}

func leafGenerationPackDirectIntentName(segName string) string {
	return leafGenerationPackDirectIntentPrefix + segName
}

// cleanupLeafGenerationPackDirectIntentMarkers removes crash-left Mode B
// direct-in-destination intent markers and any corresponding segment files
// that were never committed to the durable leaf-generation manifest. Published
// segments present in manifest are always preserved and only their stale
// markers are removed.
func cleanupLeafGenerationPackDirectIntentMarkers(leafDir string, manifest *leafGenerationManifest) error {
	if leafDir == "" || manifest == nil {
		return nil
	}
	leafParent, err := os.Open(leafDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer leafParent.Close()
	entries, err := leafParent.ReadDir(-1)
	if err != nil {
		return err
	}
	knownRaw := make(map[uint32]struct{}, len(manifest.Generations))
	for _, gen := range manifest.Generations {
		for _, rawID := range gen.FileIDs {
			if rawID != 0 {
				knownRaw[rawID] = struct{}{}
			}
		}
	}
	removed := false
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, leafGenerationPackDirectIntentPrefix) {
			continue
		}
		if entry.IsDir() {
			return fmt.Errorf("leaf generation pack: reserved direct intent name %q is a directory", name)
		}
		segName := strings.TrimPrefix(name, leafGenerationPackDirectIntentPrefix)
		if lane, seq, ok := parseLeafGenerationBootstrapFileName(segName); ok && lane == rewriteLeafLogLaneID {
			if rawID, encErr := valuelog.EncodeSegmentID(lane, seq); encErr == nil {
				if _, published := knownRaw[rawID]; !published {
					if err := rootpublication.RemoveStableChildFile(leafParent, segName); err != nil {
						return fmt.Errorf("leaf generation pack: remove unpublished direct segment %q: %w", segName, err)
					}
					removed = true
				}
			}
		}
		if err := rootpublication.RemoveStableChildFile(leafParent, name); err != nil {
			return fmt.Errorf("leaf generation pack: remove direct intent marker %q: %w", name, err)
		}
		removed = true
	}
	if removed {
		return syncDeletionNamespaceDirectory(leafDir, durabilitycut.ResourceOuterLeaf)
	}
	return nil
}

var leafGenerationPackRIDStartScanner = nextRewriteRIDStartFromSet
var beforeLeafGenerationPackAttemptFn func() error
var makeLeafGenerationPackStagingDirFn = os.MkdirTemp
var removeLeafGenerationPackStagingDirFn = func(path string) error {
	return removePersistentTree(filepath.Dir(path), path, durabilitycut.ResourceOuterLeaf)
}

func cleanupLeafGenerationPackStagingDirs(leafDir string) error {
	leafParent, err := os.Open(leafDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer leafParent.Close()
	entries, err := leafParent.ReadDir(-1)
	if err != nil {
		return err
	}
	removed := false
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), rootpublication.StableChildFileInstallProbePrefix) {
			if entry.IsDir() {
				return fmt.Errorf("leaf generation pack: reserved install probe name %q is a directory", entry.Name())
			}
			if err := rootpublication.RemoveStableChildFile(leafParent, entry.Name()); err != nil {
				return fmt.Errorf("leaf generation pack: remove orphan install probe %q: %w", entry.Name(), err)
			}
			removed = true
			continue
		}
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), ".leaf-pack-copy-") {
			continue
		}
		if err := removeLeafGenerationPackStagingDirFn(filepath.Join(leafDir, entry.Name())); err != nil {
			return fmt.Errorf("leaf generation pack: remove orphan staging directory %q: %w", entry.Name(), err)
		}
		removed = true
	}
	if removed {
		return syncDeletionNamespaceDirectory(leafDir, durabilitycut.ResourceOuterLeaf)
	}
	return nil
}

type LeafGenerationPackOptions struct {
	// Set only by the named private-COW operation, never by an application callback.
	privateCOWOwner *transactionowner.Owner
	// Set by CompactStorage, which manages leaf-page-log handoff and sequence
	// advancement explicitly around the full compaction sequence.
	skipLeafPageLogAdvance bool
	// compressionTier selects the compresspolicy lifecycle tier for leaf
	// packing. Zero defaults to TierGen1WarmRewrite; CompactStorage sets
	// TierColdCompact.
	compressionTier compresspolicy.LifecycleTier
	// maxCopyAttempts overrides the default optimistic copy attempt budget (2)
	// for callers such as CompactStorage operating under continuous writers.
	maxCopyAttempts int
	// shrinkBatchOnConflict allows CompactStorage to adaptively halve a
	// multi-generation pack batch down to a single generation on pure publish
	// conflict so smaller copy windows can land between continuous commits.
	shrinkBatchOnConflict bool
	MaintenanceLimits     LeafGenerationMaintenanceLimits
	GenerationIDs         []uint64
	// Sync is retained for API compatibility. Leaf-generation pack publication
	// is always durable: copied records/pages, the promoted-directory entry, and
	// the alternate meta page are synchronized before source generations can
	// become reclaimable. Setting Sync to false does not weaken that contract.
	Sync                       bool
	MinPublishedAgeCommits     uint64
	MinExpectedReclaimBytes    int64
	MinExpectedReclaimRatioPPM int
	MinReclaimPerByteCopiedPPM int
	ReserveRIDs                func(count int) (start uint64, err error)
	Force                      bool
	LeafFrameK                 int
	ProtectedRootIDs           []uint64
	ProtectedSystemRootIDs     []uint64
	OnAfterDictPrepare         func() error
}

// LeafGenerationPackApplyStageStats attributes copy and publication wall time.
// DirectorySyncTimeNanos is diagnostic operation wall and may overlap page
// relocation/sync; DirectorySyncWaitTimeNanos is the non-overlapping portion
// charged to the exclusive publication path.
type LeafGenerationPackApplyStageStats struct {
	SetupTimeNanos             int64
	TreeRewriteTimeNanos       int64
	LeafSyncTimeNanos          int64
	CopyCloseTimeNanos         int64
	RevalidateTimeNanos        int64
	PromotionTimeNanos         int64
	RelocationTimeNanos        int64
	PageSyncTimeNanos          int64
	DirectorySyncTimeNanos     int64
	DirectorySyncWaitTimeNanos int64
	RegistrationTimeNanos      int64
	CollectionPublishTimeNanos int64
	FinalizeTimeNanos          int64
	PostWorkTimeNanos          int64
	CleanupTimeNanos           int64
}

func (s *LeafGenerationPackApplyStageStats) add(other LeafGenerationPackApplyStageStats) {
	if s == nil {
		return
	}
	s.SetupTimeNanos += other.SetupTimeNanos
	s.TreeRewriteTimeNanos += other.TreeRewriteTimeNanos
	s.LeafSyncTimeNanos += other.LeafSyncTimeNanos
	s.CopyCloseTimeNanos += other.CopyCloseTimeNanos
	s.RevalidateTimeNanos += other.RevalidateTimeNanos
	s.PromotionTimeNanos += other.PromotionTimeNanos
	s.RelocationTimeNanos += other.RelocationTimeNanos
	s.PageSyncTimeNanos += other.PageSyncTimeNanos
	s.DirectorySyncTimeNanos += other.DirectorySyncTimeNanos
	s.DirectorySyncWaitTimeNanos += other.DirectorySyncWaitTimeNanos
	s.RegistrationTimeNanos += other.RegistrationTimeNanos
	s.CollectionPublishTimeNanos += other.CollectionPublishTimeNanos
	s.FinalizeTimeNanos += other.FinalizeTimeNanos
	s.PostWorkTimeNanos += other.PostWorkTimeNanos
	s.CleanupTimeNanos += other.CleanupTimeNanos
}

type LeafGenerationPackStats struct {
	transition                      LeafGenerationPackTransition
	GenerationsRequested            int
	GenerationsMatched              int
	SourceGenerationIDs             []uint64
	SourceFilesRequested            int
	SourceFileIDs                   []uint32
	SourceBytesTotal                int64
	SourceBytesLive                 int64
	SourceBytesDead                 int64
	SourceBytesToCopy               int64
	ExpectedReclaimBytes            int64
	ExpectedReclaimRatioPPM         int
	ExpectedReclaimPerByteCopiedPPM int
	LeafPagesCopied                 int
	BytesCopied                     int64
	LeafFramesWritten               int
	MaxLeafFrameK                   int
	LeafFrameKChosen                int
	LeafProfileClasses              int
	CompressionCounters             compresspolicy.BoundedDecisionCounters
	InternalPagesVisited            int
	SubtreesPruned                  int
	CreatedFileIDs                  []uint32
	ByteGuardRejected               bool
	CopyAttempts                    int
	CopyAborts                      int
	RetryCopyTimeNanos              int64
	CopyTimeNanos                   int64
	PublishWaitNanos                int64
	PublishHoldNanos                int64
	PrivatePagesAllocated           int
	PrivatePagesDiscarded           int
	ApplyStages                     LeafGenerationPackApplyStageStats
	RetryApplyStages                LeafGenerationPackApplyStageStats
	WallTimeNanos                   int64
}

type leafGenerationPackCarryResult struct {
	sourceStateKey                         treeReachabilityCacheKey
	publishedState                         *DBState
	trackSourceLiveMoved                   bool
	protectedRootsOverlapSourceMaintenance bool
	sourceLiveMovedByGeneration            map[uint64]leafGenerationLiveTotals
}

// LeafGenerationPack rewrites live leaf-log pages from sealed source generations
// into a fresh leaf-log output so the old generations can later be reclaimed by
// ordinary generation GC.
func (db *DB) LeafGenerationPack(ctx context.Context, opts LeafGenerationPackOptions) (stats LeafGenerationPackStats, err error) {
	if db == nil {
		return stats, fmt.Errorf("missing db")
	}
	if db.readOnly {
		return stats, ErrReadOnly
	}
	if err := db.CheckStorageMaintenanceReady(); err != nil {
		return stats, err
	}
	if !db.indexOuterLeavesInValueLog {
		return stats, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	started := time.Now()
	defer func() {
		stats.WallTimeNanos = time.Since(started).Nanoseconds()
	}()
	stats.GenerationsRequested = len(opts.GenerationIDs)
	opts = normalizeLeafGenerationPackOptions(opts)

	if err := db.lockMaintenanceContext(ctx); err != nil {
		return stats, err
	}
	defer db.maintenanceMu.Unlock()
	if err := db.CheckStorageMaintenanceReady(); err != nil {
		return stats, err
	}
	if err := db.admitLeafGenerationMaintenance(ctx, opts.MaintenanceLimits); err != nil {
		return stats, err
	}
	db.mu.RLock()
	manifestErr := opts.MaintenanceLimits.admitManifest(db.leafGenerationManifest)
	db.mu.RUnlock()
	if manifestErr != nil {
		return stats, manifestErr
	}
	selectedPlan, err := db.validateLeafGenerationPackSelection(ctx, opts)
	if err != nil {
		stats.SourceGenerationIDs = append(stats.SourceGenerationIDs, selectedPlan.CandidateGenerationIDs...)
		stats.SourceBytesTotal = selectedPlan.CandidateBytesTotal
		stats.SourceBytesLive = selectedPlan.CandidateBytesLive
		stats.SourceBytesDead = selectedPlan.CandidateBytesDead
		stats.SourceBytesToCopy = selectedPlan.CandidateBytesToCopy
		stats.ExpectedReclaimBytes = selectedPlan.ExpectedReclaimBytes
		stats.ExpectedReclaimRatioPPM = selectedPlan.ExpectedReclaimRatioPPM
		stats.ExpectedReclaimPerByteCopiedPPM = selectedPlan.ExpectedReclaimPerByteCopiedPPM
		return stats, err
	}
	if len(opts.GenerationIDs) == 0 && len(selectedPlan.CandidateGenerationIDs) == 0 {
		return stats, nil
	}
	hasDirty, dirtyErr := db.hasAnyDirtyTwigFast()
	if dirtyErr != nil {
		return stats, dirtyErr
	}
	if hasDirty {
		if err := db.drainAllTwigDeltasLocked(ctx); err != nil {
			return stats, err
		}
		selectedPlan, err = db.validateLeafGenerationPackSelection(ctx, opts)
		if err != nil {
			stats.SourceGenerationIDs = append(stats.SourceGenerationIDs, selectedPlan.CandidateGenerationIDs...)
			stats.SourceBytesTotal = selectedPlan.CandidateBytesTotal
			stats.SourceBytesLive = selectedPlan.CandidateBytesLive
			stats.SourceBytesDead = selectedPlan.CandidateBytesDead
			stats.SourceBytesToCopy = selectedPlan.CandidateBytesToCopy
			stats.ExpectedReclaimBytes = selectedPlan.ExpectedReclaimBytes
			stats.ExpectedReclaimRatioPPM = selectedPlan.ExpectedReclaimRatioPPM
			stats.ExpectedReclaimPerByteCopiedPPM = selectedPlan.ExpectedReclaimPerByteCopiedPPM
			return stats, err
		}
	}
	stats.SourceGenerationIDs = append(stats.SourceGenerationIDs, selectedPlan.CandidateGenerationIDs...)
	stats.SourceBytesTotal = selectedPlan.CandidateBytesTotal
	stats.SourceBytesLive = selectedPlan.CandidateBytesLive
	stats.SourceBytesDead = selectedPlan.CandidateBytesDead
	stats.SourceBytesToCopy = selectedPlan.CandidateBytesToCopy
	stats.ExpectedReclaimBytes = selectedPlan.ExpectedReclaimBytes
	stats.ExpectedReclaimRatioPPM = selectedPlan.ExpectedReclaimRatioPPM
	stats.ExpectedReclaimPerByteCopiedPPM = selectedPlan.ExpectedReclaimPerByteCopiedPPM
	return db.leafGenerationPackLocked(ctx, opts, selectedPlan, stats, nil)
}

func (db *DB) leafGenerationPackSelected(ctx context.Context, opts LeafGenerationPackOptions, selectedPlan LeafGenerationPlan, lockMaintenance bool) (stats LeafGenerationPackStats, err error) {
	return db.leafGenerationPackSelectedWithCarry(ctx, opts, selectedPlan, lockMaintenance, nil)
}

func (db *DB) leafGenerationPackSelectedWithCarry(ctx context.Context, opts LeafGenerationPackOptions, selectedPlan LeafGenerationPlan, lockMaintenance bool, carry *leafGenerationPackCarryResult) (stats LeafGenerationPackStats, err error) {
	if db == nil {
		return stats, fmt.Errorf("missing db")
	}
	if db.readOnly {
		return stats, ErrReadOnly
	}
	if err := db.CheckStorageMaintenanceReady(); err != nil {
		return stats, err
	}
	if !db.indexOuterLeavesInValueLog {
		return stats, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	started := time.Now()
	defer func() {
		stats.WallTimeNanos = time.Since(started).Nanoseconds()
	}()
	stats.GenerationsRequested = len(opts.GenerationIDs)
	opts = normalizeLeafGenerationPackOptions(opts)

	if lockMaintenance {
		if err := db.lockMaintenanceContext(ctx); err != nil {
			return stats, err
		}
		defer db.maintenanceMu.Unlock()
	}
	if err := db.CheckStorageMaintenanceReady(); err != nil {
		return stats, err
	}
	if !opts.shrinkBatchOnConflict || opts.privateCOWOwner != nil || len(opts.GenerationIDs) <= 1 {
		stats.SourceGenerationIDs = append(stats.SourceGenerationIDs, selectedPlan.CandidateGenerationIDs...)
		stats.SourceBytesTotal = selectedPlan.CandidateBytesTotal
		stats.SourceBytesLive = selectedPlan.CandidateBytesLive
		stats.SourceBytesDead = selectedPlan.CandidateBytesDead
		stats.SourceBytesToCopy = selectedPlan.CandidateBytesToCopy
		stats.ExpectedReclaimBytes = selectedPlan.ExpectedReclaimBytes
		stats.ExpectedReclaimRatioPPM = selectedPlan.ExpectedReclaimRatioPPM
		stats.ExpectedReclaimPerByteCopiedPPM = selectedPlan.ExpectedReclaimPerByteCopiedPPM
		return db.leafGenerationPackLocked(ctx, opts, selectedPlan, stats, carry)
	}

	curIDs := append([]uint64(nil), opts.GenerationIDs...)
	curPlan := selectedPlan
	var totalAttempts, totalAborts int
	var totalRetryCopyNanos int64
	var totalPrivatePagesDiscarded int
	var totalRetryApplyStages LeafGenerationPackApplyStageStats
	for {
		attemptOpts := opts
		attemptOpts.GenerationIDs = curIDs
		// Fail fast on multi-generation contention so we quickly shrink to a
		// smaller copy window; reserve the full retry budget for single-gen packs.
		if len(curIDs) > 1 && attemptOpts.maxCopyAttempts > 2 {
			attemptOpts.maxCopyAttempts = 2
		}
		attemptStats := LeafGenerationPackStats{
			GenerationsRequested:            len(curIDs),
			SourceGenerationIDs:             append([]uint64(nil), curPlan.CandidateGenerationIDs...),
			SourceBytesTotal:                curPlan.CandidateBytesTotal,
			SourceBytesLive:                 curPlan.CandidateBytesLive,
			SourceBytesDead:                 curPlan.CandidateBytesDead,
			SourceBytesToCopy:               curPlan.CandidateBytesToCopy,
			ExpectedReclaimBytes:            curPlan.ExpectedReclaimBytes,
			ExpectedReclaimRatioPPM:         curPlan.ExpectedReclaimRatioPPM,
			ExpectedReclaimPerByteCopiedPPM: curPlan.ExpectedReclaimPerByteCopiedPPM,
		}
		resStats, packErr := db.leafGenerationPackLocked(ctx, attemptOpts, curPlan, attemptStats, carry)
		totalAttempts += resStats.CopyAttempts
		totalAborts += resStats.CopyAborts
		totalRetryCopyNanos += resStats.RetryCopyTimeNanos
		totalPrivatePagesDiscarded += resStats.PrivatePagesDiscarded
		totalRetryApplyStages.add(resStats.RetryApplyStages)
		resStats.CopyAttempts = totalAttempts
		resStats.CopyAborts = totalAborts
		resStats.RetryCopyTimeNanos = totalRetryCopyNanos
		resStats.PrivatePagesDiscarded = totalPrivatePagesDiscarded
		resStats.RetryApplyStages = totalRetryApplyStages
		if (packErr == nil && !resStats.ByteGuardRejected) ||
			(packErr != nil && !compactStorageOnlyLeafPackPublishConflict(packErr)) ||
			len(curIDs) <= 1 {
			return resStats, packErr
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return resStats, ctxErr
		}
		nextLen := len(curIDs) / 2
		if nextLen < 1 {
			nextLen = 1
		}
		curIDs = curIDs[:nextLen]
		curPlan = shrinkLeafGenerationPackSelectedPlan(curPlan, curIDs)
	}
}

func (db *DB) leafGenerationPackLocked(ctx context.Context, opts LeafGenerationPackOptions, selectedPlan LeafGenerationPlan, stats LeafGenerationPackStats, carry *leafGenerationPackCarryResult) (LeafGenerationPackStats, error) {
	if err := db.admitLeafGenerationMaintenance(ctx, opts.MaintenanceLimits); err != nil {
		return stats, err
	}
	db.mu.RLock()
	manifestErr := opts.MaintenanceLimits.admitManifest(db.leafGenerationManifest)
	db.mu.RUnlock()
	if manifestErr != nil {
		return stats, manifestErr
	}
	if err := db.flushDeferredLeafGenerationManifest(); err != nil {
		return stats, err
	}
	if !db.readOnly && !opts.MaintenanceLimits.enabled() {
		db.flushDeferredLeafGenerationRecordLengthIndexesWithContext(ctx)
	}
	rawSourceIDs, matchedGenerations, allAged, err := db.resolveLeafGenerationPackSourceFileIDsWithAge(opts.GenerationIDs)
	if err != nil {
		return stats, err
	}
	stats.GenerationsMatched = matchedGenerations
	stats.SourceFileIDs = append(stats.SourceFileIDs, rawSourceIDs...)
	stats.SourceFilesRequested = len(rawSourceIDs)
	if len(rawSourceIDs) == 0 {
		return stats, nil
	}
	layout := resolveStorageLayout(db.dir)
	// Stable packed publication requires exact relative namespace primitives.
	// Exercise the real target filesystem install before publishing a value-log
	// set or creating a staging directory, writer, or private pager. A true
	// no-op needs no namespace capability.
	if err := db.leafGenerationPackPromotionTargetPreflight(layout.leafVLogDir); err != nil {
		return stats, err
	}
	if err := db.publishValueLogSetNoRefresh(); err != nil {
		return stats, err
	}
	set := db.valueLogManager.CurrentSetNoRefresh()
	if set == nil || len(set.Files) == 0 {
		if set != nil {
			_ = db.valueLogManager.Release(set)
		}
		if err := db.valueLogManager.Refresh(); err != nil {
			return stats, err
		}
		set = db.valueLogManager.CurrentSetNoRefresh()
	}
	if set == nil {
		return stats, fmt.Errorf("leaf generation pack: value-log set unavailable")
	}
	// The exact handles witnessed by the append owner remain retained through
	// the entire copy/publication attempt, including source handoff failures.
	defer db.valueLogManager.Release(set)
	leafStartSeq := maxRewriteLaneSeqFromSet(set, rewriteLeafLogLaneID)
	nextRID := uint64(0)
	if opts.ReserveRIDs == nil {
		nextRID, err = leafGenerationPackRIDStartScanner(set)
	}
	if err != nil {
		return stats, err
	}

	// Locks held: maintenanceMu only (db.mu and db.writeMu are not held during
	// per-file promotion evaluation or candidate scoring).
	packTierInput := opts.compressionTier
	if packTierInput == 0 && allAged {
		packTierInput = compresspolicy.TierColdCompact
	}
	packTier := effectiveRewriteTier(packTierInput)
	packIntent := db.compressPolicyIntent(packTier)
	packIntent.Stream = compresspolicy.StreamLeafVLog
	packDec := compresspolicy.Resolve(packIntent, compresspolicy.StreamObservation{})
	blockCodec := db.valueLogBlockCodecForTier(packTier)
	baseLeafCodec := db.leafPageBlockCodecForTier(packTier)
	fastAutoUseMinLZ := false
	if isLeafPackFastAutoIntent(packIntent) {
		fastHint := db.inspectLeafPackFastAutoSourceHint(ctx, set, rawSourceIDs)
		packDec, fastAutoUseMinLZ = applyLeafPackFastAutoDecision(packIntent, packDec, db.hotLeafBlockCodecMinLZ, fastHint)
		if fastAutoUseMinLZ && packDec.Enabled {
			baseLeafCodec = valuelog.BlockCodecMinLZ
		}
	}
	baseLeafProfile := baseLeafPackEncodingProfile(packIntent, packDec, baseLeafCodec)
	perFilePromo, packPromo, packPromoProbed, promoErr := db.evaluateLeafGenerationPromotionPerFile(ctx, set, rawSourceIDs, packIntent)
	if promoErr != nil {
		return stats, promoErr
	}
	defaultLeafProfile, packCounters := resolveLeafPackEncodingProfileForIntent(packIntent, baseLeafProfile, packPromo, packPromoProbed)
	defaultLeafProfile, sourceLeafProfiles, distinctCount, packCounters, anyProfileAllowsDict := aggregateLeafPackCounters(packIntent, baseLeafProfile, rawSourceIDs, perFilePromo, packCounters)
	if fastAutoUseMinLZ {
		defaultLeafProfile, sourceLeafProfiles, distinctCount, packCounters = applyFastAutoMinLZToLeafProfiles(defaultLeafProfile, sourceLeafProfiles, distinctCount, packCounters)
	}
	stats.LeafProfileClasses = distinctCount
	blockCompression := defaultLeafProfile.blockCompression
	leafBlockCodec := defaultLeafProfile.codec
	blockZSTDLevel := zstdEncoderLevelFromPolicy(defaultLeafProfile.zstdLevel)

	var leafDictID uint64
	var leafDictBytes []byte
	var leafDictUseRawPages bool
	if anyProfileAllowsDict && compresspolicy.AllowsDict(packIntent) {
		var preSeq uint64
		if st := db.State(); st != nil {
			preSeq = st.CommitSeq
		}
		leafDictID, leafDictBytes, leafDictUseRawPages, err = db.prepareCurrentRewriteLeafDictForIntent(packIntent)
		if err != nil {
			return stats, err
		}
		if opts.OnAfterDictPrepare != nil {
			if st := db.State(); st != nil && st.CommitSeq != preSeq {
				if err := opts.OnAfterDictPrepare(); err != nil {
					return stats, err
				}
			}
		}
	}
	hasLeafDict := leafDictID != 0 && len(leafDictBytes) > 0
	stats.CompressionCounters = reconcileLeafPackWinnerCounters(rawSourceIDs, sourceLeafProfiles, defaultLeafProfile, hasLeafDict, packCounters)

	sourceValueIDs := make(map[uint32]struct{}, len(rawSourceIDs))
	for _, rawID := range rawSourceIDs {
		sourceValueIDs[page.ValueLogFileID(rawID)] = struct{}{}
	}

	seqAlloc, ridAlloc, err := db.leafGenerationPackAllocators(leafStartSeq, nextRID, opts.ReserveRIDs)
	if err != nil {
		return stats, err
	}
	var handoffTransition leafGenerationPackHandoffTransition
	if opts.privateCOWOwner != nil {
		handoffTransition, err = db.handoffPrivateCOWLeafPackSources(ctx, opts.privateCOWOwner, set, rawSourceIDs)
		if err != nil {
			return stats, err
		}
	}
	maxCopyAttempts := opts.maxCopyAttempts
	if maxCopyAttempts <= 0 {
		maxCopyAttempts = 2
	}
	directDest := leafGenerationPackUsesDirectDestination()
	lastConflictErr := errLeafGenerationPackPublishConflict
	for attempt := 1; attempt <= maxCopyAttempts; attempt++ {
		stats.CopyAttempts++
		attemptStarted := time.Now()
		if beforeLeafGenerationPackAttemptFn != nil {
			if err := beforeLeafGenerationPackAttemptFn(); err != nil {
				return stats, err
			}
		}
		var stagingDir string
		writer := newRewriteWriter(layout.valueVLogDir, 0, 0, db.effectiveLeafGenerationPackMaxSegmentBytes(), db.valueLogIdentityPins)
		writer.cipher = db.frameCipher
		if directDest {
			writer.ConfigureLeafLog(layout.leafVLogDir, rewriteLeafLogLaneID, leafStartSeq)
			writer.configureLeafDirectDestination()
		} else {
			stagingDir, err = makeLeafGenerationPackStagingDirFn(layout.leafVLogDir, ".leaf-pack-copy-")
			if err != nil {
				return stats, err
			}
			privateLeafDir := filepath.Join(stagingDir, filepath.Base(layout.leafVLogDir))
			if err := os.MkdirAll(privateLeafDir, 0o700); err != nil {
				_ = removeLeafGenerationPackStagingDirFn(stagingDir)
				return stats, err
			}
			writer.ConfigureLeafLog(privateLeafDir, rewriteLeafLogLaneID, leafStartSeq)
			writer.configureLeafStaging(stagingDir)
		}
		writer.setLeafPageLogSeqAllocator(seqAlloc)
		writer.seqRecycler = db.valueLogSeqRecycler
		writer.onRecycledLeaf = db.noteRecycledLeafRawFileID
		writer.onAbortedLeaf = db.forgetRecycledLeafRawFileID
		writer.setLeafPageLogRIDAllocator(ridAlloc)
		writer.blockCompression = blockCompression
		writer.setLeafBlockCompression(blockCompression)
		writer.blockCodec = blockCodec
		writer.leafBlockCodec = leafBlockCodec
		writer.blockZSTDLevel = blockZSTDLevel
		writer.leafBlockZSTDLevel = blockZSTDLevel
		writer.leafDictDisableFastDecode = defaultLeafProfile.disableDictFastDecode
		if effectiveLeafPackGoal(packIntent) == compresspolicy.GoalReadLatency || isLeafPackFastAutoIntent(packIntent) || opts.LeafFrameK <= 0 {
			writer.blockBatchMaxKLimit = packDec.MaxFrameK
			writer.blockBatchMaxRawCap = packDec.TargetFrameBytes
		}
		if leafDictID != 0 && len(leafDictBytes) > 0 {
			writer.SetLeafDictMode(leafDictID, leafDictBytes, leafDictUseRawPages)
		}

		rewriteStats := leafRefRewriteRunStats{
			maintenanceLimits:       opts.MaintenanceLimits,
			privateCOWOwner:         opts.privateCOWOwner,
			handoffTransition:       handoffTransition,
			trackCarry:              carry != nil,
			trackSourceLiveMoved:    carry != nil && (len(opts.ProtectedRootIDs) > 0 || len(opts.ProtectedSystemRootIDs) > 0),
			protectedRootIDs:        opts.ProtectedRootIDs,
			protectedSystemRootIDs:  opts.ProtectedSystemRootIDs,
			sourceLeafProfileByFile: sourceLeafProfiles,
			defaultLeafProfile:      defaultLeafProfile,
			autoRawSinglePage:       opts.LeafFrameK <= 0,
		}
		if !opts.Force && isLeafPackFastAutoIntent(packIntent) && stats.SourceBytesTotal > 0 {
			rewriteStats.maxPublishedPhysicalBytes = leafPackFastAutoMaxPublishedPhysicalBytes(selectedPlan, stats.SourceBytesTotal)
		}
		leafFrameK := chooseLeafPackFrameK(packIntent, packDec, opts.LeafFrameK, defaultLeafProfile, leafPackSourceLivePages(selectedPlan), stats.SourceBytesLive)
		stats.LeafFrameKChosen = leafFrameK
		rewriteStarted := time.Now()
		copied, copiedBytes, rewriteErr := db.rewriteLeafRefsOnline(ctx, writer, ridAlloc, sourceValueIDs, nil, 0, 0, false, 0, opts.Sync, leafFrameK, attempt, &rewriteStats)
		rewriteStats.ApplyStages.SetupTimeNanos += rewriteStarted.Sub(attemptStarted).Nanoseconds()
		cleanupStarted := time.Now()
		closeErr := writer.Close()
		var removeErr error
		if stagingDir != "" && !errors.Is(rewriteErr, ErrRecoveryRequired) {
			removeErr = removeLeafGenerationPackStagingDirFn(stagingDir)
			if removeErr == nil && (rewriteErr != nil || rewriteStats.abortedNonReclaiming) {
				db.forgetRecycledLeafIfAbsent(layout.leafVLogDir, writer.createdSegments)
			}
		} else if rewriteStats.abortedNonReclaiming && !errors.Is(rewriteErr, ErrRecoveryRequired) {
			db.forgetRecycledLeafIfAbsent(layout.leafVLogDir, writer.createdSegments)
		}
		rewriteStats.ApplyStages.CleanupTimeNanos += time.Since(cleanupStarted).Nanoseconds()
		stats.CopyTimeNanos += rewriteStats.CopyTimeNanos
		stats.PublishWaitNanos += rewriteStats.PublishWaitNanos
		stats.PublishHoldNanos += rewriteStats.PublishHoldNanos
		stats.PrivatePagesAllocated += rewriteStats.PrivatePages
		stats.ApplyStages.add(rewriteStats.ApplyStages)
		stats.transition = rewriteStats.transition
		if carry != nil {
			carry.sourceStateKey = rewriteStats.sourceStateKey
			carry.publishedState = rewriteStats.publishedState
			if rewriteStats.absorbedCrossGen && !rewriteStats.trackSourceLiveMoved {
				// Cross-gen coalescing moved leaves out of sealed sibling
				// generations outside SourceGenerationIDs; invalidate carry so
				// the next plan rescans exact per-generation totals.
				carry.publishedState = nil
			}
			carry.trackSourceLiveMoved = rewriteStats.trackSourceLiveMoved
			carry.protectedRootsOverlapSourceMaintenance = rewriteStats.protectedRootsOverlapSourceMaintenance
			carry.sourceLiveMovedByGeneration = cloneLeafGenerationLiveTotalsMap(rewriteStats.sourceLiveMovedByGeneration)
		}
		if compactStorageOnlyLeafPackPublishConflict(rewriteErr) || compactStorageOnlyLeafPackRelocationPinned(rewriteErr) {
			lastConflictErr = rewriteErr
			stats.CopyAborts++
			stats.RetryCopyTimeNanos += rewriteStats.CopyTimeNanos
			stats.PrivatePagesDiscarded += rewriteStats.PrivatePages
			stats.RetryApplyStages.add(rewriteStats.ApplyStages)
			if closeErr != nil || removeErr != nil {
				return stats, errors.Join(rewriteErr, closeErr, removeErr)
			}
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			runtime.Gosched()
			continue
		}
		if rewriteErr != nil {
			return stats, fmt.Errorf("leaf generation pack: rewrite leaf refs: %w", errors.Join(rewriteErr, closeErr, removeErr))
		}
		if rewriteStats.abortedNonReclaiming {
			if cleanupErr := errors.Join(closeErr, removeErr); cleanupErr != nil {
				return stats, fmt.Errorf("leaf generation pack: cleanup aborted non-reclaiming pack: %w", cleanupErr)
			}
			stats.ByteGuardRejected = true
			stats.InternalPagesVisited = rewriteStats.InternalPagesVisited
			stats.SubtreesPruned = rewriteStats.SubtreesPruned
			return stats, nil
		}
		if cleanupErr := errors.Join(closeErr, removeErr); cleanupErr != nil && db.notifyError != nil {
			db.notifyError(fmt.Errorf("leaf generation pack: post-publication cleanup: %w", cleanupErr))
		}

		stats.LeafPagesCopied = copied
		stats.BytesCopied = copiedBytes
		stats.InternalPagesVisited = rewriteStats.InternalPagesVisited
		stats.SubtreesPruned = rewriteStats.SubtreesPruned
		stats.LeafFramesWritten = rewriteStats.LeafFramesWritten
		stats.MaxLeafFrameK = rewriteStats.MaxLeafFrameK
		if actual := writer.emittedLeafWinnerCodec(defaultLeafProfile.zstdLevel); actual != "" {
			stats.CompressionCounters.WinnerCodec = actual
		}
		if copied > 0 {
			createdIDs, err := writer.createdFileIDs()
			if err != nil {
				return stats, err
			}
			stats.CreatedFileIDs = filterLeafGenerationRawFileIDs(createdIDs)
		}
		if opts.privateCOWOwner == nil && !opts.skipLeafPageLogAdvance {
			if err := db.advanceLeafPageLogPastPackedSources(rawSourceIDs, stats.CreatedFileIDs); err != nil {
				return stats, fmt.Errorf("leaf generation pack: advance leaf page log past packed sources: %w", err)
			}
		}
		return stats, nil
	}
	return stats, lastConflictErr
}

// advanceLeafPageLogPastPackedSources rotates any active multi-lane leaf-page
// log writer still parked on a packed source generation past the newly created
// packed segment sequence so subsequent LeafGenerationGC can reclaim those
// packed sources instead of treating them as live current writers.
func (db *DB) advanceLeafPageLogPastPackedSources(rawSourceIDs, createdRawFileIDs []uint32) error {
	if db == nil || len(rawSourceIDs) == 0 || len(createdRawFileIDs) == 0 {
		return nil
	}
	db.writeMu.RLock()
	log := db.leafPageLog
	db.writeMu.RUnlock()
	if log == nil || !compactStorageLeafPageLogHandoffCapable(log) {
		return nil
	}
	currentRawIDs, err := db.currentLeafPageLogRawFileIDSet()
	if err != nil || len(currentRawIDs) == 0 {
		return err
	}
	intersects := false
	for _, rawID := range rawSourceIDs {
		if _, ok := currentRawIDs[rawID]; ok {
			intersects = true
			break
		}
	}
	if !intersects {
		return nil
	}
	maxSeq := maxLeafGenerationFileSeq(createdRawFileIDs)
	if maxSeq == 0 {
		return nil
	}
	return compactStorageAdvanceLeafPageLogSeqAtLeast(log, maxSeq)
}

func (db *DB) leafGenerationPackAllocators(leafStartSeq uint32, nextRID uint64, reserveRIDs func(int) (uint64, error)) (LeafPageLogSequenceReserver, *rewriteRIDAllocator, error) {
	var seqAlloc LeafPageLogSequenceReserver = newLeafLogSeqAllocatorWithRecycler(leafStartSeq, db.ValueLogSeqRecycler(), db.noteRecycledLeafRawFileID, db.forgetRecycledLeafRawFileID)
	sharedRIDReserve := reserveRIDs
	if db != nil && sharedRIDReserve == nil {
		if reserver := db.currentValueLogRIDReserver(); reserver != nil {
			sharedRIDReserve = reserver.ReserveRIDs
		}
	}
	ridAlloc := newRewriteRIDAllocator(nextRID, sharedRIDReserve)
	if db == nil {
		return seqAlloc, ridAlloc, nil
	}
	db.writeMu.RLock()
	owner := db.leafPageLog
	reserver, hasReserver := leafPageLogSequenceReserver(owner)
	if hasReserver {
		seqAlloc = reserver
	}
	if group, ok := owner.(*leafPageLogLaneGroup); ok && group != nil {
		if sharedRIDReserve == nil && group.ridAlloc != nil {
			ridAlloc = group.ridAlloc
		}
	}
	if !hasReserver {
		concurrent, isConcurrent := owner.(LeafPageConcurrentAppendLog)
		if !isConcurrent || !concurrent.ConcurrentLeafPageAppends() {
			db.writeMu.RUnlock()
			db.leafPackFallbackSeqMu.Lock()
			if db.leafPackFallbackSeq == nil {
				db.leafPackFallbackSeq = newLeafLogSeqAllocatorWithRecycler(leafStartSeq, db.valueLogSeqRecycler, db.noteRecycledLeafRawFileID, db.forgetRecycledLeafRawFileID)
			} else {
				db.leafPackFallbackSeq.AdvanceAtLeast(leafStartSeq)
			}
			fallback := db.leafPackFallbackSeq
			db.leafPackFallbackSeqMu.Unlock()
			return fallback, ridAlloc, nil
		}
		db.writeMu.RUnlock()
		return nil, nil, fmt.Errorf("leaf generation pack: concurrent leaf-page-log owner %T does not support sequence reservation", owner)
	}
	db.writeMu.RUnlock()
	return seqAlloc, ridAlloc, nil
}

func leafPackConsolidationBytes(plan LeafGenerationPlan) int64 {
	var total int64
	for _, g := range plan.Candidates {
		if g.ConsolidationEligible && g.BytesTotal > 0 {
			total += g.BytesTotal
		}
	}
	return total
}

func leafPackFastAutoMaxPublishedPhysicalBytes(selectedPlan LeafGenerationPlan, sourceBytesTotal int64) int64 {
	if sourceBytesTotal <= 0 {
		return 0
	}
	maxPhysical := sourceBytesTotal
	if len(selectedPlan.CandidateGenerationIDs) > 1 {
		if consolidationBytes := leafPackConsolidationBytes(selectedPlan); consolidationBytes > 0 {
			// Multi-generation small-file consolidation intentionally merges
			// mostly-live generations to reduce file/generation debt where
			// equal-codec/raw output can match SourceBytesTotal; allow a
			// small frame-rounding slack scoped strictly to consolidation-only
			// bytes while still blocking codec bloat on reclaim candidates.
			slack := consolidationBytes / 20
			if slack < int64(page.PageSize) {
				slack = int64(page.PageSize)
			}
			maxPhysical += slack
		}
	}
	return maxPhysical
}

func selectedLeafGenerationPackPlan(selection LeafGenerationPackSelection) LeafGenerationPlan {
	consolidationCandidates := 0
	codecUpgradeCandidates := 0
	for _, g := range selection.Generations {
		if g.ConsolidationEligible {
			consolidationCandidates++
		}
		if g.CodecUpgradeEligible {
			codecUpgradeCandidates++
		}
	}
	return LeafGenerationPlan{
		Admission:                       leafGenerationPlanAdmissionEligible,
		Generations:                     append([]LeafGenerationPlanGeneration(nil), selection.Generations...),
		Candidates:                      append([]LeafGenerationPlanGeneration(nil), selection.Generations...),
		CandidateGenerationIDs:          append([]uint64(nil), selection.GenerationIDs...),
		CandidateBytesTotal:             selection.BytesTotal,
		CandidateBytesLive:              selection.BytesLive,
		CandidateBytesDead:              selection.BytesDead,
		CandidateBytesToCopy:            selection.BytesToCopy,
		CandidateLivePages:              selection.LivePages,
		ConsolidationCandidates:         consolidationCandidates,
		CodecUpgradeCandidates:          codecUpgradeCandidates,
		ExpectedReclaimBytes:            selection.ExpectedReclaimBytes,
		ExpectedReclaimRatioPPM:         selection.ExpectedReclaimRatioPPM,
		ExpectedReclaimPerByteCopiedPPM: selection.ExpectedReclaimPerByteCopiedPPM,
	}
}

func normalizeLeafGenerationPackOptions(opts LeafGenerationPackOptions) LeafGenerationPackOptions {
	// Preserve nonpositive LeafFrameK as the automatic-geometry sentinel until
	// chooseLeafPackFrameK runs with the resolved profile and live byte count.
	if opts.LeafFrameK > valuelog.MaxFrameK {
		opts.LeafFrameK = valuelog.MaxFrameK
	}
	if opts.Force {
		return opts
	}
	if opts.MinExpectedReclaimBytes == 0 && opts.MinExpectedReclaimRatioPPM == 0 && opts.MinReclaimPerByteCopiedPPM == 0 {
		opts.MinReclaimPerByteCopiedPPM = leafGenerationPackDefaultMinReclaimPerByteCopiedPPM
	}
	return opts
}

func clampPositiveLeafGenerationPackLeafFrameK(k int) int {
	if k > valuelog.MaxFrameK {
		return valuelog.MaxFrameK
	}
	return k
}

func normalizeLeafGenerationPackLeafFrameK(k int) int {
	if k <= 0 {
		return leafGenerationPackDefaultLeafFrameK
	}
	if k > valuelog.MaxFrameK {
		return valuelog.MaxFrameK
	}
	return k
}

func leafGenerationPackPlanOptions(opts LeafGenerationPackOptions) LeafGenerationPlanOptions {
	return LeafGenerationPlanOptions{
		MaintenanceLimits:          opts.MaintenanceLimits,
		MinPublishedAgeCommits:     opts.MinPublishedAgeCommits,
		MinExpectedReclaimBytes:    opts.MinExpectedReclaimBytes,
		MinExpectedReclaimRatioPPM: opts.MinExpectedReclaimRatioPPM,
		MinReclaimPerByteCopiedPPM: opts.MinReclaimPerByteCopiedPPM,
		Force:                      opts.Force,
		ProtectedRootIDs:           opts.ProtectedRootIDs,
		ProtectedSystemRootIDs:     opts.ProtectedSystemRootIDs,
	}
}

func (db *DB) validateLeafGenerationPackSelection(ctx context.Context, opts LeafGenerationPackOptions) (LeafGenerationPlan, error) {
	var selected LeafGenerationPlan
	if len(opts.GenerationIDs) == 0 {
		return selected, nil
	}
	plan, err := db.leafGenerationPlan(ctx, leafGenerationPackPlanOptions(opts), opts.privateCOWOwner)
	if err != nil {
		return selected, err
	}
	byGenerationID := make(map[uint64]LeafGenerationPlanGeneration, len(plan.Generations))
	for _, gen := range plan.Generations {
		byGenerationID[gen.GenerationID] = gen
	}
	seen := make(map[uint64]struct{}, len(opts.GenerationIDs))
	selected = LeafGenerationPlan{Candidates: make([]LeafGenerationPlanGeneration, 0, len(opts.GenerationIDs))}
	for _, generationID := range opts.GenerationIDs {
		if generationID == 0 {
			continue
		}
		if _, ok := seen[generationID]; ok {
			continue
		}
		seen[generationID] = struct{}{}
		gen, ok := byGenerationID[generationID]
		if !ok {
			return selected, fmt.Errorf("leaf generation pack: generation %d not found", generationID)
		}
		if gen.WholeGenerationGCEligible {
			return selected, fmt.Errorf("leaf generation pack: generation %d is a whole-generation GC candidate; use leafgen-gc", generationID)
		}
		if !gen.Eligible {
			return selected, fmt.Errorf("leaf generation pack: generation %d ineligible: %s", generationID, gen.SkipReason)
		}
		selected.Candidates = append(selected.Candidates, gen)
		selected.CandidateGenerationIDs = append(selected.CandidateGenerationIDs, generationID)
		selected.CandidateBytesTotal += gen.BytesTotal
		selected.CandidateBytesLive += gen.BytesLive
		selected.CandidateBytesDead += gen.BytesDead
		selected.CandidateBytesToCopy += gen.BytesToCopy
		selected.CandidateLivePages += gen.LivePages
	}
	selected.ExpectedReclaimBytes = selected.CandidateBytesDead
	selected.ExpectedReclaimRatioPPM = ratioPPM(selected.CandidateBytesDead, selected.CandidateBytesTotal)
	selected.ExpectedReclaimPerByteCopiedPPM = ratioPPM(selected.CandidateBytesDead, selected.CandidateBytesToCopy)
	selected.Admission = leafGenerationPlanAdmission(leafGenerationPackPlanOptions(opts), selected)
	if selected.Admission != leafGenerationPlanAdmissionEligible {
		return selected, fmt.Errorf("leaf generation pack: selection admission=%s", selected.Admission)
	}
	return selected, nil
}

func (db *DB) resolveLeafGenerationPackSourceFileIDs(generationIDs []uint64) ([]uint32, int, error) {
	fileIDs, matched, _, err := db.resolveLeafGenerationPackSourceFileIDsWithAge(generationIDs)
	return fileIDs, matched, err
}

func (db *DB) resolveLeafGenerationPackSourceFileIDsWithAge(generationIDs []uint64) ([]uint32, int, bool, error) {
	if len(generationIDs) == 0 {
		return nil, 0, false, nil
	}
	db.writeMu.RLock()
	db.mu.RLock()
	manifest := db.leafGenerationManifest.clone()
	var curCommitSeq uint64
	if st := db.state.Load(); st != nil {
		curCommitSeq = st.CommitSeq
	}
	db.mu.RUnlock()
	db.writeMu.RUnlock()
	if manifest == nil {
		return nil, 0, false, fmt.Errorf("leaf generation pack: manifest unavailable")
	}

	generationByID := make(map[uint64]leafGenerationRecord, len(manifest.Generations))
	for _, gen := range manifest.Generations {
		generationByID[gen.GenerationID] = gen
	}
	seenGenerations := make(map[uint64]struct{}, len(generationIDs))
	seenFiles := make(map[uint32]struct{}, len(generationIDs))
	out := make([]uint32, 0, len(generationIDs))
	matched := 0
	allAged := true
	for _, generationID := range generationIDs {
		if generationID == 0 {
			continue
		}
		if _, seen := seenGenerations[generationID]; seen {
			continue
		}
		seenGenerations[generationID] = struct{}{}
		gen, ok := generationByID[generationID]
		if !ok {
			return nil, 0, false, fmt.Errorf("leaf generation pack: generation %d not found", generationID)
		}
		if gen.State != leafGenerationStateSealed {
			return nil, 0, false, fmt.Errorf("leaf generation pack: generation %d state=%q, want %q", generationID, gen.State, leafGenerationStateSealed)
		}
		matched++
		if gen.SealedCommitSeq == 0 || curCommitSeq < gen.SealedCommitSeq || curCommitSeq-gen.SealedCommitSeq < leafPackAutoColdCommitAge {
			allAged = false
		}
		for _, rawID := range gen.FileIDs {
			if rawID == 0 {
				continue
			}
			if _, seen := seenFiles[rawID]; seen {
				continue
			}
			seenFiles[rawID] = struct{}{}
			out = append(out, rawID)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i] < out[j]
	})
	return out, matched, allAged && matched >= 2, nil
}

func noteCreatedLeafGenerationFileIDsInManifest(manifest *leafGenerationManifest, commitSeq uint64, fileIDs []uint32) ([]uint32, bool, error) {
	if manifest == nil || commitSeq == 0 || len(fileIDs) == 0 {
		return nil, false, nil
	}
	changed := false
	rawFileIDs := make([]uint32, 0, len(fileIDs))
	for _, fileID := range fileIDs {
		if !page.IsValueLogFileID(fileID) {
			continue
		}
		lane, _ := valuelog.DecodeFileID(fileID)
		if lane != rewriteLeafLogLaneID {
			continue
		}
		rawFileID := page.ValueLogSegmentID(fileID)
		registered, err := manifest.registerCurrentGenerationFileID(rawFileID, commitSeq)
		if err != nil {
			return nil, false, err
		}
		if registered {
			changed = true
			rawFileIDs = append(rawFileIDs, rawFileID)
		}
	}
	if !changed {
		return nil, false, nil
	}
	return rawFileIDs, true, nil
}

func (db *DB) persistLeafGenerationManifestAndRecordLengthIndexes(manifest *leafGenerationManifest, rawFileIDs []uint32) error {
	if db == nil || manifest == nil {
		return nil
	}
	rawFileIDs = dedupeLeafGenerationRawFileIDs(rawFileIDs)
	if err := db.replaceLeafGenerationManifest(manifest); err != nil {
		return err
	}
	db.persistLeafGenerationRecordLengthIndexes(rawFileIDs)
	return nil
}

func (db *DB) persistLeafGenerationRecordLengthIndexes(rawFileIDs []uint32) {
	db.persistLeafGenerationRecordLengthIndexesWithMode(context.Background(), rawFileIDs, false)
}

func (db *DB) persistLeafGenerationRecordLengthIndexesWithMode(ctx context.Context, rawFileIDs []uint32, teardown bool) {
	if db == nil {
		return
	}
	rawFileIDs = dedupeLeafGenerationRawFileIDs(rawFileIDs)
	if len(rawFileIDs) == 0 {
		return
	}
	var reports []error
	var firstSourceErr error
	recordResult := func(rawFileID uint32, sourceErr, indexErr error) {
		switch {
		case sourceErr != nil:
			err := fmt.Errorf("read leaf generation record lengths for raw file %d: %w", rawFileID, sourceErr)
			reports = append(reports, err)
			if firstSourceErr == nil {
				firstSourceErr = err
			}
		case indexErr != nil:
			reports = append(reports, fmt.Errorf("persist leaf generation record-length index for raw file %d: %w", rawFileID, indexErr))
		}
	}
	if len(rawFileIDs) > 1 && !durabilitycut.Enabled() {
		sourceErrs := make([]error, len(rawFileIDs))
		indexErrs := make([]error, len(rawFileIDs))
		var wg sync.WaitGroup
		wg.Add(len(rawFileIDs))
		for i, rawFileID := range rawFileIDs {
			go func(idx int, fid uint32) {
				defer wg.Done()
				sourceErrs[idx], indexErrs[idx] = db.persistLeafGenerationRecordLengthIndexWithMode(ctx, fid, teardown)
			}(i, rawFileID)
		}
		wg.Wait()
		for i, rawFileID := range rawFileIDs {
			recordResult(rawFileID, sourceErrs[i], indexErrs[i])
		}
	} else {
		for _, rawFileID := range rawFileIDs {
			sourceErr, indexErr := db.persistLeafGenerationRecordLengthIndexWithMode(ctx, rawFileID, teardown)
			recordResult(rawFileID, sourceErr, indexErr)
		}
	}
	// Retain the authoritative source failure before calling user code. Only
	// failures writing the reconstructible index are purely advisory.
	if firstSourceErr != nil {
		db.retainOriginalCleanupError(firstSourceErr)
	}
	if len(reports) > 0 && db.notifyError != nil {
		db.notifyError(errors.Join(reports...))
	}
}

func (db *DB) noteCreatedLeafGenerationFileIDs(commitSeq uint64, fileIDs []uint32) error {
	if db == nil || commitSeq == 0 || len(fileIDs) == 0 {
		return nil
	}
	db.mu.RLock()
	baseManifest := db.leafGenerationManifest
	db.mu.RUnlock()
	if baseManifest == nil {
		return nil
	}
	nextManifest := baseManifest.clone()
	rawFileIDs, changed, err := noteCreatedLeafGenerationFileIDsInManifest(nextManifest, commitSeq, fileIDs)
	if err != nil {
		return err
	}
	if !changed {
		return nil
	}
	if err := db.persistLeafGenerationManifestAndRecordLengthIndexes(nextManifest, rawFileIDs); err != nil {
		return err
	}
	db.mu.Lock()
	db.setLeafGenerationManifestLocked(nextManifest)
	db.mu.Unlock()
	return db.publishLeafGenerationState(false)
}

func dedupeLeafGenerationRawFileIDs(rawFileIDs []uint32) []uint32 {
	if len(rawFileIDs) == 0 {
		return nil
	}
	out := make([]uint32, 0, len(rawFileIDs))
	seen := make(map[uint32]struct{}, len(rawFileIDs))
	for _, rawID := range rawFileIDs {
		if rawID == 0 {
			continue
		}
		if _, ok := seen[rawID]; ok {
			continue
		}
		seen[rawID] = struct{}{}
		out = append(out, rawID)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i] < out[j]
	})
	return out
}

func filterLeafGenerationRawFileIDs(fileIDs []uint32) []uint32 {
	if len(fileIDs) == 0 {
		return nil
	}
	out := make([]uint32, 0, len(fileIDs))
	seen := make(map[uint32]struct{}, len(fileIDs))
	for _, fileID := range fileIDs {
		if !page.IsValueLogFileID(fileID) {
			continue
		}
		lane, _ := valuelog.DecodeFileID(fileID)
		if lane != rewriteLeafLogLaneID {
			continue
		}
		rawID := page.ValueLogSegmentID(fileID)
		if rawID == 0 {
			continue
		}
		if _, ok := seen[rawID]; ok {
			continue
		}
		seen[rawID] = struct{}{}
		out = append(out, rawID)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i] < out[j]
	})
	return out
}

// leafGenerationPackRelocationPinnedError tags a non-blocking
// prepareCollectionRelocation refusal (rootpublication.ErrResourcePinned) at
// leaf-generation-pack cutover so retry and CompactStorage deferral classify
// only cutover admission contention—never segment-deletion or cleanup pin
// failures—as transient contention.
type leafGenerationPackRelocationPinnedError struct {
	err error
}

func (e leafGenerationPackRelocationPinnedError) Error() string {
	if e.err == nil {
		return rootpublication.ErrResourcePinned.Error()
	}
	return e.err.Error()
}

func (e leafGenerationPackRelocationPinnedError) Unwrap() error {
	return e.err
}

// compactStorageOnlyLeafPackRelocationPinned reports whether err consists
// strictly of transient leaf-generation-pack collection-relocation admission
// refusals. Any joined cleanup, I/O, segment-pin, or recovery error causes
// this check to return false so real failures are never masked as contention.
func compactStorageOnlyLeafPackRelocationPinned(err error) bool {
	if _, ok := err.(leafGenerationPackRelocationPinnedError); ok {
		return true
	}
	switch cause := err.(type) {
	case interface{ Unwrap() []error }:
		causes := cause.Unwrap()
		if len(causes) == 0 {
			return false
		}
		for _, child := range causes {
			if !compactStorageOnlyLeafPackRelocationPinned(child) {
				return false
			}
		}
		return true
	case interface{ Unwrap() error }:
		return compactStorageOnlyLeafPackRelocationPinned(cause.Unwrap())
	default:
		return false
	}
}

// compactStorageOnlyLeafPackPublishConflict reports whether err consists
// strictly of transient leaf-generation-pack publish-basis conflicts. Any
// joined cleanup, I/O, or recovery error causes this check to return false so
// real failures are never masked as contention.
func compactStorageOnlyLeafPackPublishConflict(err error) bool {
	if err == errLeafGenerationPackPublishConflict {
		return true
	}
	switch cause := err.(type) {
	case interface{ Unwrap() []error }:
		causes := cause.Unwrap()
		if len(causes) == 0 {
			return false
		}
		for _, child := range causes {
			if !compactStorageOnlyLeafPackPublishConflict(child) {
				return false
			}
		}
		return true
	case interface{ Unwrap() error }:
		return compactStorageOnlyLeafPackPublishConflict(cause.Unwrap())
	default:
		return false
	}
}

func shrinkLeafGenerationPackSelectedPlan(plan LeafGenerationPlan, keepIDs []uint64) LeafGenerationPlan {
	keep := make(map[uint64]struct{}, len(keepIDs))
	for _, id := range keepIDs {
		keep[id] = struct{}{}
	}
	out := plan
	out.Candidates = nil
	out.CandidateGenerationIDs = nil
	out.CandidateBytesTotal = 0
	out.CandidateBytesLive = 0
	out.CandidateBytesDead = 0
	out.CandidateBytesToCopy = 0
	out.ExpectedReclaimBytes = 0
	out.ExpectedReclaimRatioPPM = 0
	out.ExpectedReclaimPerByteCopiedPPM = 0

	for _, cand := range plan.Candidates {
		if _, ok := keep[cand.GenerationID]; !ok {
			continue
		}
		out.Candidates = append(out.Candidates, cand)
		out.CandidateGenerationIDs = append(out.CandidateGenerationIDs, cand.GenerationID)
		out.CandidateBytesTotal += cand.BytesTotal
		out.CandidateBytesLive += cand.BytesLive
		out.CandidateBytesDead += cand.BytesDead
		out.CandidateBytesToCopy += cand.BytesToCopy
	}
	if len(out.CandidateGenerationIDs) == 0 {
		out.CandidateGenerationIDs = append([]uint64(nil), keepIDs...)
	}
	out.ExpectedReclaimBytes = out.CandidateBytesDead
	if out.CandidateBytesTotal > 0 && out.ExpectedReclaimBytes > 0 {
		out.ExpectedReclaimRatioPPM = int((out.ExpectedReclaimBytes * 1_000_000) / out.CandidateBytesTotal)
	}
	if out.CandidateBytesToCopy > 0 && out.ExpectedReclaimBytes > 0 {
		out.ExpectedReclaimPerByteCopiedPPM = int((out.ExpectedReclaimBytes * 1_000_000) / out.CandidateBytesToCopy)
	}
	return out
}
