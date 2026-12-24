package collections

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math"
	"sync"
	"testing"

	"treedb.dev/internal/compresspolicy"
)

func makeCollectionsAutoCodecNumericBlock(size int) []byte {
	out := make([]byte, size)
	state := uint64(0x5555555512345679)
	for off := 0; off < size; {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		code := uint32(state)
		run := 3 + int((state>>32)&7)
		for k := 0; k < run && off+4 <= size; k++ {
			binary.LittleEndian.PutUint32(out[off:off+4], code)
			off += 4
		}
	}
	return out
}

func makeCollectionsAutoCodecLogBodyBlock(size int) []byte {
	templates := []string{
		`{"level":"info","service":"checkout-api","region":"us-east-1","event":"order.authorized","payment_provider":"stripe","currency":"USD","retry_count":%d,"latency_ms":%d,"message":"Successfully authorized customer payment intent after fraud score verification and inventory reservation check."}`,
		`{"level":"warn","service":"search-gateway","region":"eu-central-1","event":"query.slow_shard","index":"catalog_products_v4","shards_queried":16,"retry_count":%d,"latency_ms":%d,"message":"Shard range scan exceeded soft deadline budget while merging scored postings from cold object store tier."}`,
		`{"level":"error","service":"feed-ingester","region":"us-west-2","event":"stream.backpressure","partition":"firehose-%d","queue_depth":%d,"message":"Consumer checkpoint lag crossed high watermark threshold; pausing upstream partition fetch until memtable flush completes."}`,
		`{"level":"info","service":"profile-hydrator","region":"ap-northeast-1","event":"cache.refresh","namespace":"actor_profiles","batch_size":%d,"latency_ms":%d,"message":"Hydrated cold profile batch from durable columnar projection and published updated read-through cache entries."}`,
		`{"level":"warn","service":"billing-worker","region":"us-east-1","event":"invoice.retry","provider":"adyen","attempt":%d,"latency_ms":%d,"message":"Transient gateway timeout while capturing recurring subscription invoice; scheduled exponential backoff retry job."}`,
		`{"level":"info","service":"relay-dispatch","region":"eu-west-1","event":"webhook.delivered","subscriber":"partner-sync","status_code":200,"attempt":%d,"latency_ms":%d,"message":"Delivered signed webhook event envelope over pooled TLS connection with strict idempotency header verification."}`,
		`{"level":"debug","service":"catalog-indexer","region":"us-west-2","event":"segment.sealed","generation":%d,"rows":%d,"message":"Sealed immutable columnar part image with dictionary encoding, zone-map bounds, and adaptive block compression."}`,
		`{"level":"error","service":"session-router","region":"sa-east-1","event":"auth.token_expired","issuer":"identity-core","skew_ms":%d,"latency_ms":%d,"message":"Rejected bearer access token whose expiration timestamp preceded clock skew tolerance window during edge handoff."}`,
		`{"level":"info","service":"ledger-sync","region":"us-east-1","event":"checkpoint.committed","epoch":%d,"bytes_written":%d,"message":"Persisted atomic manifest root pointer and verified write-ahead log replay checksum across all active shards."}`,
		`{"level":"warn","service":"edge-proxy","region":"eu-central-1","event":"rate_limit.triggered","bucket":"tenant-burst","remaining":%d,"latency_ms":%d,"message":"Applied token bucket throttling to high-volume API client and attached Retry-After response header metadata."}`,
		`{"level":"info","service":"media-transcoder","region":"us-west-2","event":"blob.uploaded","codec":"av1","frame_count":%d,"latency_ms":%d,"message":"Uploaded content-addressed media segments to regional object storage with verified SHA-256 digest manifest."}`,
		`{"level":"info","service":"metrics-collector","region":"ap-northeast-1","event":"rollup.flushed","series":%d,"latency_ms":%d,"message":"Flushed one-minute histogram rollups to compressed time-series blocks without triggering write amplification."}`,
	}
	var buf bytes.Buffer
	buf.Grow(size + 512)
	for i := 0; buf.Len() < size; i++ {
		fmt.Fprintf(&buf, templates[i%len(templates)]+"\n", i%17, 10+(i*13)%950)
	}
	return append([]byte(nil), buf.Bytes()[:size]...)
}

func TestAutoCodecWireStabilityAndPublicAPI(t *testing.T) {
	if AutoBlockCodecRaw != 0 {
		t.Fatalf("AutoBlockCodecRaw=%d want 0", AutoBlockCodecRaw)
	}
	if AutoBlockCodecMinLZ != 1 {
		t.Fatalf("AutoBlockCodecMinLZ=%d want 1", AutoBlockCodecMinLZ)
	}
	if AutoBlockCodecZSTD != 2 {
		t.Fatalf("AutoBlockCodecZSTD=%d want 2", AutoBlockCodecZSTD)
	}
	if AutoBlockCodecRaw.String() != "raw" || AutoBlockCodecMinLZ.String() != "minlz" || AutoBlockCodecZSTD.String() != "zstd" {
		t.Fatalf("unexpected codec strings: %q %q %q", AutoBlockCodecRaw, AutoBlockCodecMinLZ, AutoBlockCodecZSTD)
	}
	if AutoCodecBalanced != 0 || AutoCodecSpeed != 1 || AutoCodecDensity != 2 {
		t.Fatalf("unexpected profile enum values: %d %d %d", AutoCodecBalanced, AutoCodecSpeed, AutoCodecDensity)
	}
	if AutoCodecBalanced.String() != "balanced" || AutoCodecSpeed.String() != "speed" || AutoCodecDensity.String() != "density" {
		t.Fatalf("unexpected profile strings: %q %q %q", AutoCodecBalanced, AutoCodecSpeed, AutoCodecDensity)
	}

	tiny := []byte("short-collections-autocodec-block")
	random64k := make([]byte, 64<<10)
	if _, err := rand.Read(random64k); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	numeric64k := makeCollectionsAutoCodecNumericBlock(64 << 10)
	logBody64k := makeCollectionsAutoCodecLogBodyBlock(64 << 10)

	cases := []struct {
		name       string
		raw        []byte
		profile    AutoCodecProfile
		wantCodec  AutoBlockCodec
		allowOther AutoBlockCodec
		hasOther   bool
	}{
		{name: "tiny_balanced", raw: tiny, profile: AutoCodecBalanced, wantCodec: AutoBlockCodecRaw},
		{name: "random_balanced", raw: random64k, profile: AutoCodecBalanced, wantCodec: AutoBlockCodecRaw},
		{name: "random_speed", raw: random64k, profile: AutoCodecSpeed, wantCodec: AutoBlockCodecRaw},
		// AutoCodecBalanced matches internal/typedcolumn/autocodec_test.go: continuous
		// utility scoring with 16 KiB micro-probing may choose either MinLZ or ZSTD.
		{name: "numeric_balanced", raw: numeric64k, profile: AutoCodecBalanced, wantCodec: AutoBlockCodecMinLZ, allowOther: AutoBlockCodecZSTD, hasOther: true},
		{name: "numeric_speed", raw: numeric64k, profile: AutoCodecSpeed, wantCodec: AutoBlockCodecMinLZ},
		{name: "log_balanced", raw: logBody64k, profile: AutoCodecBalanced, wantCodec: AutoBlockCodecZSTD, allowOther: AutoBlockCodecMinLZ, hasOther: true},
		{name: "log_density", raw: logBody64k, profile: AutoCodecDensity, wantCodec: AutoBlockCodecZSTD},
	}

	var encBuf, decBuf []byte
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			codec, encoded, err := EncodeAutoBlock(encBuf[:0], tc.raw, AutoCodecOptions{Profile: tc.profile})
			if err != nil {
				t.Fatalf("EncodeAutoBlock: %v", err)
			}
			encBuf = encoded[:0]
			if codec != tc.wantCodec && (!tc.hasOther || codec != tc.allowOther) {
				t.Fatalf("codec=%s want %s (stored=%d raw=%d)", codec, tc.wantCodec, len(encoded), len(tc.raw))
			}
			decoded, err := DecodeAutoBlock(decBuf[:0], codec, len(tc.raw), encoded, 0)
			if err != nil {
				t.Fatalf("DecodeAutoBlock: %v", err)
			}
			decBuf = decoded[:0]
			if !bytes.Equal(decoded, tc.raw) {
				t.Fatalf("round-trip mismatch")
			}
			// Overlapping dst == encoded[:0] must also decode cleanly.
			overlapBuf := make([]byte, len(encoded), len(tc.raw)+64)
			copy(overlapBuf, encoded)
			overlapDecoded, err := DecodeAutoBlock(overlapBuf[:0], codec, len(tc.raw), overlapBuf, 0)
			if err != nil {
				t.Fatalf("DecodeAutoBlock(overlapping): %v", err)
			}
			if !bytes.Equal(overlapDecoded, tc.raw) {
				t.Fatalf("overlapping round-trip mismatch")
			}
		})
	}

	// Fail-closed checks on public API.
	for _, badCodec := range []AutoBlockCodec{AutoBlockCodec(3), AutoBlockCodec(255)} {
		if _, err := DecodeAutoBlock(nil, badCodec, 16, make([]byte, 16), 0); err == nil {
			t.Fatalf("expected error for unsupported AutoBlockCodec %d", badCodec)
		}
	}
	if _, _, err := EncodeAutoBlock(nil, logBody64k, AutoCodecOptions{Profile: AutoCodecProfile(42)}); err == nil {
		t.Fatal("expected error for unsupported AutoCodecProfile")
	}
	zstdCodec, zstdPayload, err := EncodeAutoBlock(nil, logBody64k, AutoCodecOptions{Profile: AutoCodecDensity})
	if err != nil {
		t.Fatalf("prepare zstd payload: %v", err)
	}
	if zstdCodec != AutoBlockCodecZSTD {
		t.Fatalf("prepare zstd payload codec=%s want %s", zstdCodec, AutoBlockCodecZSTD)
	}
	decodedZSTD, err := DecodeAutoBlock(nil, zstdCodec, len(logBody64k), zstdPayload, 0)
	if err != nil || !bytes.Equal(decodedZSTD, logBody64k) {
		t.Fatalf("decode intact zstd payload: err=%v len=%d want=%d", err, len(decodedZSTD), len(logBody64k))
	}
	if _, err := DecodeAutoBlock(nil, AutoBlockCodecZSTD, len(logBody64k), zstdPayload, 1024); err == nil {
		t.Fatal("expected error when rawLen exceeds maxDecodeBytes")
	}
	if _, err := DecodeAutoBlock(nil, AutoBlockCodecZSTD, len(logBody64k), zstdPayload[:len(zstdPayload)/2], 0); err == nil {
		t.Fatal("expected error for truncated zstd payload")
	}

	// Concurrent -race safety on public API.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var eBuf, dBuf []byte
			for iter := 0; iter < 16; iter++ {
				tc := cases[(id+iter)%len(cases)]
				codec, encOut, err := EncodeAutoBlock(eBuf[:0], tc.raw, AutoCodecOptions{Profile: tc.profile})
				if err != nil {
					errCh <- err
					return
				}
				eBuf = encOut[:0]
				decOut, err := DecodeAutoBlock(dBuf[:0], codec, len(tc.raw), encOut, 0)
				if err != nil {
					errCh <- err
					return
				}
				dBuf = decOut[:0]
				if !bytes.Equal(decOut, tc.raw) {
					errCh <- fmt.Errorf("worker %d mismatch on %s", id, tc.name)
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent public AutoCodec failed: %v", err)
		}
	}
}

func makeCollectionsAutoCodecSplitMix64Block(size int, seed uint64) []byte {
	out := make([]byte, size)
	x := seed
	for off := 0; off < size; off += 8 {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], z)
		copy(out[off:], tmp[:])
	}
	return out
}

// makeCollectionsByteSplitFloat32Block transposes normalized float32 vectors
// into 4 byte planes (ByteSplit4), matching typedcolumn's ByteSplitFloat32Vector.
func makeCollectionsByteSplitFloat32Block(rows, dims int) []byte {
	n := rows * dims
	out := make([]byte, n*4)
	x := uint64(0x123456789abcdef0)
	for i := 0; i < n; i++ {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		u := float64(z>>11) / float64(uint64(1)<<53)
		bits := math.Float32bits(float32((u - 0.5) * 0.5))
		out[i] = byte(bits)
		out[n+i] = byte(bits >> 8)
		out[2*n+i] = byte(bits >> 16)
		out[3*n+i] = byte(bits >> 24)
	}
	return out
}

func TestAutoCodecCompressionGoalPublicAPIMonotonicity(t *testing.T) {
	log64k := makeCollectionsAutoCodecLogBodyBlock(64 << 10)
	byteSplit64k := makeCollectionsByteSplitFloat32Block(128, 128)
	splitMix64k := makeCollectionsAutoCodecSplitMix64Block(64<<10, 0xfeedfacecafebeef)

	goals := []CompressionGoal{
		CompressionGoalOff,
		CompressionGoalReadLatency,
		CompressionGoalWriteSpeed,
		CompressionGoalBalanced,
		CompressionGoalStorageDense,
	}

	datasets := []struct {
		name string
		raw  []byte
	}{
		{name: "json_text_64k", raw: log64k},
		{name: "float32_bytesplit4_64k", raw: byteSplit64k},
		{name: "splitmix64_incompressible_64k", raw: splitMix64k},
	}

	for _, ds := range datasets {
		t.Run(ds.name, func(t *testing.T) {
			prevBytes := math.MaxInt
			var prevGoal CompressionGoal
			for _, goal := range goals {
				codec, out, err := EncodeAutoBlock(nil, ds.raw, AutoCodecOptions{
					CompressionGoal: goal,
				})
				if err != nil {
					t.Fatalf("EncodeAutoBlock(%s/%s): %v", ds.name, goal, err)
				}
				if goal == CompressionGoalOff && codec != AutoBlockCodecRaw {
					t.Fatalf("%s/off codec=%s want raw", ds.name, codec)
				}
				if goal == CompressionGoalReadLatency && codec == AutoBlockCodecZSTD {
					t.Fatalf("%s/read_latency must never select ZSTD", ds.name)
				}
				if ds.name == "splitmix64_incompressible_64k" && codec != AutoBlockCodecRaw {
					t.Fatalf("%s/%s codec=%s want raw", ds.name, goal, codec)
				}
				decoded, err := DecodeAutoBlock(nil, codec, len(ds.raw), out, 0)
				if err != nil || !bytes.Equal(decoded, ds.raw) {
					t.Fatalf("DecodeAutoBlock(%s/%s): err=%v", ds.name, goal, err)
				}
				if len(out) > prevBytes {
					t.Fatalf("%s non-monotonic: %s (%dB) > %s (%dB)", ds.name, goal, len(out), prevGoal, prevBytes)
				}
				prevBytes = len(out)
				prevGoal = goal
			}
		})
	}

	// Tiered L0 -> L1 -> Cold checks on JSON log block.
	l0Codec, _, err := EncodeAutoBlock(nil, log64k, AutoCodecOptions{
		CompressionGoal: CompressionGoalBalanced,
		Tier:            AutoCodecTierL0,
	})
	if err != nil {
		t.Fatalf("L0 balanced encode: %v", err)
	}
	if l0Codec != AutoBlockCodecMinLZ {
		t.Fatalf("L0 balanced codec=%s want minlz", l0Codec)
	}
	l1Codec, l1Out, err := EncodeAutoBlock(nil, log64k, AutoCodecOptions{
		CompressionGoal: CompressionGoalBalanced,
		Tier:            AutoCodecTierL1,
	})
	if err != nil {
		t.Fatalf("L1 balanced encode: %v", err)
	}
	// Under BalanceBalancedPreferFast (TierGen1ColumnL1), continuous utility
	// scoring may select MinLZ or ZSTD on log64k; Cold must still select ZSTD
	// and stay <= l1Out.
	if l1Codec != AutoBlockCodecMinLZ && l1Codec != AutoBlockCodecZSTD {
		t.Fatalf("L1 balanced codec=%s want minlz or zstd", l1Codec)
	}
	coldCodec, coldOut, err := EncodeAutoBlock(nil, log64k, AutoCodecOptions{
		CompressionGoal: CompressionGoalBalanced,
		Tier:            AutoCodecTierCold,
	})
	if err != nil {
		t.Fatalf("Cold balanced encode: %v", err)
	}
	if coldCodec != AutoBlockCodecZSTD || len(coldOut) > len(l1Out) {
		t.Fatalf("Cold balanced codec=%s len=%d want zstd <= %d", coldCodec, len(coldOut), len(l1Out))
	}

	// Fail closed on invalid goal or tier.
	if _, _, err := EncodeAutoBlock(nil, log64k, AutoCodecOptions{CompressionGoal: CompressionGoal(99)}); err == nil {
		t.Fatal("expected error for unsupported CompressionGoal")
	}
	if _, _, err := EncodeAutoBlock(nil, log64k, AutoCodecOptions{CompressionGoal: CompressionGoalBalanced, Tier: AutoCodecTier(99)}); err == nil {
		t.Fatal("expected error for unsupported AutoCodecTier")
	}

	// Off must still validate invalid sibling fields.
	offInvalidCases := []AutoCodecOptions{
		{CompressionGoal: CompressionGoalOff, BalanceProfile: CompressionBalanceProfile(99)},
		{BalanceProfile: CompressionBalanceOff, CompressionGoal: CompressionGoal(99)},
		{CompressionGoal: CompressionGoalOff, Tier: AutoCodecTier(99)},
		{BalanceProfile: CompressionBalanceOff, Profile: AutoCodecProfile(99)},
	}
	for i, opts := range offInvalidCases {
		if _, _, err := EncodeAutoBlock(nil, log64k, opts); err == nil {
			t.Fatalf("case %d: expected Off with invalid sibling field %+v to fail", i, opts)
		}
	}

	// resolveTypedColumnAutoCodecOptions forwards BalanceProfile faithfully.
	rhCfg := ColumnStoreConfig{BalanceProfile: CompressionBalanceReadHeavyFullSection}
	fastCfg := ColumnStoreConfig{BalanceProfile: CompressionBalanceBalancedPreferFast}
	rhOpts, err := resolveTypedColumnAutoCodecOptions(rhCfg)
	if err != nil {
		t.Fatalf("resolveTypedColumnAutoCodecOptions(read_heavy): %v", err)
	}
	fastOpts, err := resolveTypedColumnAutoCodecOptions(fastCfg)
	if err != nil {
		t.Fatalf("resolveTypedColumnAutoCodecOptions(balanced_prefer_fast): %v", err)
	}
	if rhOpts.BalanceProfile != compresspolicy.BalanceReadHeavyFullSection {
		t.Fatalf("read_heavy BalanceProfile=%v want read_heavy_full_section", rhOpts.BalanceProfile)
	}
	if fastOpts.BalanceProfile != compresspolicy.BalanceBalancedPreferFast {
		t.Fatalf("balanced_prefer_fast BalanceProfile=%v want balanced_prefer_fast", fastOpts.BalanceProfile)
	}

	// effectiveOff normalization canonicalizes "AUTO" / " auto ".
	offAutoCfg := ac2TieredAutoCodecConfig(TypedColumnCompressionPolicyDefault, "")
	offAutoCfg.CompressionGoal = CompressionGoalOff
	offAutoCfg.TypedColumnCompression = " AUTO "
	offAutoCfg.TypedColumnSectionCompression = "auto"
	normOffAuto, err := normalizeColumnStoreConfig("prb_off_auto", offAutoCfg)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig(off + AUTO): %v", err)
	}
	if normOffAuto.TypedColumnCompression != ColumnStoreTypedColumnCompressionNone ||
		normOffAuto.TypedColumnSectionCompression != ColumnStoreTypedColumnCompressionNone {
		t.Fatalf("expected none/none for effectiveOff + AUTO, got (%q, %q)", normOffAuto.TypedColumnCompression, normOffAuto.TypedColumnSectionCompression)
	}

	// normalizedCollectionMetaDiff distinguishes BalanceProfile-only diff from manifest_progress.
	baseMeta := CollectionMeta{
		Name: "prb_meta_diff",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:        true,
				BalanceProfile: CompressionBalanceBalanced,
				Columns:        []ColumnStoreColumn{{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart}},
			},
		},
	}
	bpDiffMeta := copyCollectionMeta(baseMeta)
	bpCfg := bpDiffMeta.Options.ColumnStore.copy()
	bpCfg.BalanceProfile = CompressionBalanceReadHeavyFullSection
	bpDiffMeta.Options.ColumnStore = &bpCfg
	if diff := normalizedCollectionMetaDiff(baseMeta, bpDiffMeta); diff != "balance_profile" {
		t.Fatalf("normalizedCollectionMetaDiff(BalanceProfile-only) = %q want %q", diff, "balance_profile")
	}

	// Whitespace-only AutoCodecProfile must not falsely conflict with BalanceProfile pre-native dispatch.
	var nilDBCol Collection
	if _, err := nilDBCol.columnStoreCompactWithLockTimeout(nil, ColumnStoreCompactOptions{
		BalanceProfile:   CompressionBalanceBalanced,
		AutoCodecProfile: "   ",
	}, 0); err != errCollectionDBNil {
		t.Fatalf("expected whitespace-only AutoCodecProfile to pass conflict check and hit errCollectionDBNil, got %v", err)
	}
	if _, err := nilDBCol.columnStoreCompactWithLockTimeout(nil, ColumnStoreCompactOptions{
		BalanceProfile:   CompressionBalanceBalanced,
		AutoCodecProfile: "bogus",
	}, 0); err == nil || err == errCollectionDBNil {
		t.Fatalf("expected invalid AutoCodecProfile to fail pre-native validation, got %v", err)
	}
}
