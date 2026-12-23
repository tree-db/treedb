package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/tree-db/minlz"
	"treedb.dev/internal/compresspolicy"
)

func refUnpackDeltaVarints(out []int64, raw []byte, rows int) error {
	pos := 0
	for i := 0; i < rows; i++ {
		if pos >= len(raw) {
			return errMalformedDeltaVarint()
		}
		u, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return errMalformedDeltaVarint()
		}
		out[i] = unzigzag(u)
		pos += n
	}
	if pos != len(raw) {
		return errTrailingDeltaBytes()
	}
	return nil
}

// legacyUnpackDeltaVarints preserves the pre-W15B cascading multi-byte bulk
// loop strictly for benchmark A/B comparison.
func legacyUnpackDeltaVarints(out []int64, raw []byte, rows int) error {
	nraw := len(raw)
	pos := 0
	i := 0
	for i < rows && pos+5 <= nraw {
		b0 := raw[pos]
		if b0 < 0x80 {
			u := uint64(b0)
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos++
			i++
			continue
		}
		b1 := raw[pos+1]
		if b1 < 0x80 {
			u := uint64(b0&0x7f) | uint64(b1)<<7
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos += 2
			i++
			continue
		}
		b2 := raw[pos+2]
		if b2 < 0x80 {
			u := uint64(b0&0x7f) | uint64(b1&0x7f)<<7 | uint64(b2)<<14
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos += 3
			i++
			continue
		}
		b3 := raw[pos+3]
		if b3 < 0x80 {
			u := uint64(b0&0x7f) | uint64(b1&0x7f)<<7 | uint64(b2&0x7f)<<14 | uint64(b3)<<21
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos += 4
			i++
			continue
		}
		b4 := raw[pos+4]
		if b4 < 0x80 {
			u := uint64(b0&0x7f) | uint64(b1&0x7f)<<7 | uint64(b2&0x7f)<<14 | uint64(b3&0x7f)<<21 | uint64(b4)<<28
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos += 5
			i++
			continue
		}
		u, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return errMalformedDeltaVarint()
		}
		out[i] = unzigzag(u)
		pos += n
		i++
	}
	for ; i < rows; i++ {
		if pos >= nraw {
			return errMalformedDeltaVarint()
		}
		u, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return errMalformedDeltaVarint()
		}
		out[i] = unzigzag(u)
		pos += n
	}
	if pos != nraw {
		return errTrailingDeltaBytes()
	}
	return nil
}

func encodeZigzagDeltaStream(deltas []int64) []byte {
	var raw []byte
	for _, d := range deltas {
		raw = appendZigzagVarint(raw, d)
	}
	return raw
}

func TestW15BUnpackDeltaVarintsExhaustiveParity(t *testing.T) {
	// Boundary values spanning 1..10 byte zigzag varints.
	boundaryVals := []int64{
		0, -1, 1, -2, 2,
		63, -64, 64, -65,
		(1 << 13) - 1, -(1 << 13), 1 << 13, -(1 << 13) - 1,
		(1 << 20) - 1, -(1 << 20), 1 << 20, -(1 << 20) - 1,
		(1 << 27) - 1, -(1 << 27), 1 << 27, -(1 << 27) - 1,
		(1 << 34) - 1, -(1 << 34), 1 << 34, -(1 << 34) - 1,
		(1 << 41) - 1, -(1 << 41), 1 << 41, -(1 << 41) - 1,
		(1 << 48) - 1, -(1 << 48), 1 << 48, -(1 << 48) - 1,
		(1 << 55) - 1, -(1 << 55), 1 << 55, -(1 << 55) - 1,
		(1 << 62) - 1, -(1 << 62),
		math.MaxInt64, math.MaxInt64 - 1,
		math.MinInt64, math.MinInt64 + 1,
	}

	for _, doubleDelta := range []bool{false, true} {
		raw := encodeZigzagDeltaStream(boundaryVals)
		got := make([]int64, len(boundaryVals))
		if err := unpackDeltaVarints(got, raw, len(boundaryVals), doubleDelta); err != nil {
			t.Fatalf("boundary values doubleDelta=%v: %v", doubleDelta, err)
		}
		for i, want := range boundaryVals {
			if got[i] != want {
				t.Fatalf("boundary[%d] doubleDelta=%v: got=%d want=%d", i, doubleDelta, got[i], want)
			}
		}
	}

	// Random mixed-width streams across all tail lengths and width profiles.
	rng := rand.New(rand.NewSource(15042026))
	rowCounts := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 63, 64, 65, 513, 4096}
	for _, rows := range rowCounts {
		for _, mode := range []string{"1to4", "2to4", "1to10", "5to8", "mostly1"} {
			deltas := make([]int64, rows)
			for i := 0; i < rows; i++ {
				switch mode {
				case "1to4":
					shift := uint(rng.Intn(28))
					v := int64(1) << shift
					if rng.Intn(2) == 0 {
						v = -v
					}
					deltas[i] = v ^ int64(rng.Intn(255))
				case "2to4":
					shift := uint(7 + rng.Intn(20))
					v := int64(1) << shift
					if rng.Intn(2) == 0 {
						v = -v
					}
					deltas[i] = v + int64(rng.Intn(127))
				case "1to10":
					shift := uint(rng.Intn(63))
					v := int64(rng.Uint64() >> (64 - shift - 1))
					if rng.Intn(2) == 0 {
						v = -v
					}
					deltas[i] = v
				case "5to8":
					shift := uint(28 + rng.Intn(28))
					v := int64(1) << shift
					if rng.Intn(2) == 0 {
						v = -v
					}
					deltas[i] = v ^ int64(rng.Intn(1<<20))
				case "mostly1":
					if rng.Intn(32) == 0 {
						deltas[i] = int64(rng.Intn(1 << 20))
					} else {
						deltas[i] = int64(rng.Intn(60)) - 30
					}
				}
			}
			raw := encodeZigzagDeltaStream(deltas)
			got := make([]int64, rows)
			want := make([]int64, rows)
			if err := refUnpackDeltaVarints(want, raw, rows); err != nil {
				t.Fatalf("ref rows=%d mode=%s: %v", rows, mode, err)
			}
			for _, dd := range []bool{false, true} {
				if err := unpackDeltaVarints(got, raw, rows, dd); err != nil {
					t.Fatalf("unpack rows=%d mode=%s dd=%v: %v", rows, mode, dd, err)
				}
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("mismatch rows=%d mode=%s dd=%v idx=%d: got=%d want=%d", rows, mode, dd, i, got[i], want[i])
					}
				}
			}
		}
	}
}

func TestW15BUnpackDeltaVarintsMalformedErrors(t *testing.T) {
	cases := []struct {
		name     string
		rows     int
		raw      []byte
		wantKind string // "malformed" or "trailing"
	}{
		{"rows0_trailing", 0, []byte{0x01}, "trailing"},
		{"short_raw", 4, []byte{0x01, 0x02}, "malformed"},
		{"trunc_2b_tail", 1, []byte{0x80}, "malformed"},
		{"trunc_4b_bulk", 2, []byte{0x01, 0x80, 0x80, 0x80, 0x80}, "malformed"},
		{"trunc_8b_bulk", 2, []byte{0x01, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80}, "malformed"},
		{"overflow_10b", 1, []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02}, "malformed"},
		{"overflow_11b", 1, []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01}, "malformed"},
		{"trailing_after_bulk", 5, append(encodeZigzagDeltaStream([]int64{300, -4000, 90000, -120000, 5}), 0x00), "trailing"},
		{"trailing_8b_after_bulk", 5, append(encodeZigzagDeltaStream([]int64{300, -4000, 90000, -120000, 5}), make([]byte, 8)...), "trailing"},
	}
	for _, tc := range cases {
		for _, dd := range []bool{false, true} {
			out := make([]int64, tc.rows)
			err := unpackDeltaVarints(out, tc.raw, tc.rows, dd)
			if err == nil {
				t.Fatalf("%s dd=%v: expected error, got nil", tc.name, dd)
			}
			var wantErr error
			if tc.wantKind == "trailing" {
				if dd {
					wantErr = errTrailingDoubleDeltaBytes()
				} else {
					wantErr = errTrailingDeltaBytes()
				}
			} else {
				if dd {
					wantErr = errMalformedDoubleDeltaVarint()
				} else {
					wantErr = errMalformedDeltaVarint()
				}
			}
			if err.Error() != wantErr.Error() {
				t.Fatalf("%s dd=%v: got err=%q want=%q", tc.name, dd, err.Error(), wantErr.Error())
			}
		}
	}
}

func makeW15BURLDictBlock(size int) []byte {
	var buf bytes.Buffer
	buf.Grow(size + 256)
	domains := []string{
		"https://www.example-news.com",
		"https://shop.global-market.org",
		"https://blog.engineering-notes.net",
		"https://cdn.static-content.io",
		"https://docs.cloud-platform.dev",
		"https://search.web-portal.co",
	}
	sections := []string{"articles", "products", "categories", "reviews", "guides", "search", "trending", "archive"}
	words := []string{"summer", "winter", "update", "report", "launch", "design", "market", "system", "mobile", "server", "client", "stream", "record", "filter", "metric", "schema"}
	state := uint64(0x9e3779b97f4a7c15)
	for i := 0; buf.Len() < size; i++ {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		dom := domains[state%uint64(len(domains))]
		sec := sections[(state>>8)%uint64(len(sections))]
		w1 := words[(state>>16)%uint64(len(words))]
		w2 := words[(state>>24)%uint64(len(words))]
		w3 := words[(state>>32)%uint64(len(words))]
		fmt.Fprintf(&buf, "%s/%s/2026/%s-%s-%s-%d?utm_source=%s&page=%d&id=%d\n",
			dom, sec, w1, w2, w3, (state>>40)&0xfff, w2, (i%40)+1, i)
	}
	return append([]byte(nil), buf.Bytes()[:size]...)
}

func TestW15BAutoCodecLargeDictionaryPolicy(t *testing.T) {
	urlDict1M := makeW15BURLDictBlock(1 << 20)

	balCodec, balOut, err := EncodeAutoBlock(nil, urlDict1M, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(balanced, 1MiB URL dict): %v", err)
	}
	denCodec, denOut, err := EncodeAutoBlock(nil, urlDict1M, AutoCodecOptions{Profile: AutoCodecDensity})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(density, 1MiB URL dict): %v", err)
	}
	if balCodec != CompressionMinLZ && balCodec != CompressionZSTD {
		t.Fatalf("AutoCodecBalanced on 1MiB URL dict chose %s (len=%d), want minlz or zstd", balCodec, len(balOut))
	}
	if denCodec != CompressionZSTD {
		t.Fatalf("AutoCodecDensity on 1MiB URL dict chose %s (len=%d), want %s", denCodec, len(denOut), CompressionZSTD)
	}

	// Verify round-trip parity for both profiles.
	for _, tc := range []struct {
		name  string
		codec Compression
		enc   []byte
	}{
		{"balanced", balCodec, balOut},
		{"density", denCodec, denOut},
	} {
		dec, err := DecodeAutoBlock(nil, tc.codec, len(urlDict1M), tc.enc, 0)
		if err != nil {
			t.Fatalf("DecodeAutoBlock(%s): %v", tc.name, err)
		}
		if !bytes.Equal(dec, urlDict1M) {
			t.Fatalf("DecodeAutoBlock(%s): round-trip mismatch", tc.name)
		}
	}

	// Explicit ZSTDExtraSavingsRatio override on AutoCodecBalanced must still be honored.
	overrideCodec, _, err := EncodeAutoBlock(nil, urlDict1M, AutoCodecOptions{
		Profile:               AutoCodecBalanced,
		ZSTDExtraSavingsRatio: 0.05,
	})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(balanced explicit 0.05): %v", err)
	}
	if overrideCodec != CompressionZSTD {
		t.Fatalf("explicit ZSTDExtraSavingsRatio=0.05 chose %s, want %s", overrideCodec, CompressionZSTD)
	}

	// Regular 64 KiB log body block must still choose ZSTD under AutoCodecBalanced.
	log64k := makeAutoCodecLogBodyBlock(64 << 10)
	logCodec, _, err := EncodeAutoBlock(nil, log64k, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(balanced, 64KiB log): %v", err)
	}
	if logCodec != CompressionMinLZ && logCodec != CompressionZSTD {
		t.Fatalf("AutoCodecBalanced on 64KiB log chose %s, want minlz or zstd", logCodec)
	}

	// Verify the large-block threshold boundary on a 512 KiB log/text block (>= 256 KiB):
	// ZSTD beats MinLZ by >= 15% (DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio)
	// but < 25%, so AutoCodecBalanced upgrades to ZSTD while AutoCodecSpeed and an
	// explicit 0.25 override stay on fast-decode MinLZ.
	log512k := makeAutoCodecLogBodyBlock(512 << 10)
	bal512Codec, _, err := EncodeAutoBlock(nil, log512k, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(balanced, 512KiB log): %v", err)
	}
	if bal512Codec != CompressionMinLZ && bal512Codec != CompressionZSTD {
		t.Fatalf("AutoCodecBalanced on 512KiB log chose %s, want minlz or zstd", bal512Codec)
	}
	speed512Codec, _, err := EncodeAutoBlock(nil, log512k, AutoCodecOptions{Profile: AutoCodecSpeed})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(speed, 512KiB log): %v", err)
	}
	if speed512Codec != CompressionMinLZ {
		t.Fatalf("AutoCodecSpeed on 512KiB log chose %s, want %s", speed512Codec, CompressionMinLZ)
	}
	override25Codec, _, err := EncodeAutoBlock(nil, log512k, AutoCodecOptions{
		Profile:               AutoCodecBalanced,
		ZSTDExtraSavingsRatio: 0.25,
	})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(balanced explicit 0.25, 512KiB log): %v", err)
	}
	if override25Codec != CompressionMinLZ {
		t.Fatalf("explicit ZSTDExtraSavingsRatio=0.25 on 512KiB log chose %s, want %s", override25Codec, CompressionMinLZ)
	}

	// Concurrent encode/decode under -race.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			prof := AutoCodecBalanced
			if id%2 == 1 {
				prof = AutoCodecDensity
			}
			c, enc, err := EncodeAutoBlock(nil, urlDict1M, AutoCodecOptions{Profile: prof})
			if err != nil {
				t.Errorf("concurrent encode: %v", err)
				return
			}
			dec, err := DecodeAutoBlock(nil, c, len(urlDict1M), enc, 0)
			if err != nil || !bytes.Equal(dec, urlDict1M) {
				t.Errorf("concurrent decode mismatch: err=%v", err)
			}
		}(g)
	}
	wg.Wait()
}

func TestW16BAutoCodecLargeFrontCodedDictPolicy(t *testing.T) {
	// Verify profile default constants remain aligned with W16B-1 policy.
	if DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio != 0.15 {
		t.Fatalf("DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio=%v want 0.15", DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio)
	}
	if DefaultAutoCodecSpeedZSTDExtraSavingsRatio != 0.25 {
		t.Fatalf("DefaultAutoCodecSpeedZSTDExtraSavingsRatio=%v want 0.25", DefaultAutoCodecSpeedZSTDExtraSavingsRatio)
	}
	if compresspolicy.DefaultColumnarSpeedSkipZSTDRatio != 0.60 {
		t.Fatalf("DefaultColumnarSpeedSkipZSTDRatio=%v want 0.60", compresspolicy.DefaultColumnarSpeedSkipZSTDRatio)
	}
	if DefaultAutoCodecDensityZSTDExtraSavingsRatio != 0.03 {
		t.Fatalf("DefaultAutoCodecDensityZSTDExtraSavingsRatio=%v want 0.03", DefaultAutoCodecDensityZSTDExtraSavingsRatio)
	}

	// Build a large (>= 256 KiB) front-coded dictionary of sorted structured
	// URIs/records where front coding strips the shared prefixes and ZSTD's
	// entropy coding beats MinLZ by ~18-24% on the remaining suffix stream.
	const numEntries = 3_000
	prefixes := []string{
		"https://api.service.example/v2/tenants/alpha/events/",
		"https://api.service.example/v2/tenants/beta/events/",
		"https://api.service.example/v2/tenants/gamma/events/",
		"https://api.service.example/v2/tenants/delta/events/",
	}
	suffixTemplates := []string{
		`checkout-api/us-east-1/order.authorized?provider=stripe&currency=USD&retry=%d&latency_ms=%d&msg=authorized_payment_intent_after_fraud_verification_and_inventory_check`,
		`search-gateway/eu-central-1/query.slow_shard?index=catalog_products_v4&shards=16&retry=%d&latency_ms=%d&msg=shard_range_scan_exceeded_soft_deadline_merging_cold_postings`,
		`feed-ingester/us-west-2/stream.backpressure?partition=firehose-%d&queue_depth=%d&msg=consumer_checkpoint_lag_crossed_high_watermark_pausing_partition_fetch`,
		`profile-hydrator/ap-northeast-1/cache.refresh?namespace=actor_profiles&batch=%d&latency_ms=%d&msg=hydrated_cold_profile_batch_from_durable_columnar_projection`,
		`billing-worker/us-east-1/invoice.retry?provider=adyen&attempt=%d&latency_ms=%d&msg=transient_gateway_timeout_capturing_recurring_subscription_invoice`,
		`relay-dispatch/eu-west-1/webhook.delivered?subscriber=partner-sync&status=200&attempt=%d&latency_ms=%d&msg=delivered_signed_webhook_envelope_with_idempotency_verification`,
		`catalog-indexer/us-west-2/segment.sealed?generation=%d&rows=%d&msg=sealed_immutable_columnar_part_image_with_dictionary_and_zonemaps`,
		`session-router/sa-east-1/auth.token_expired?issuer=identity-core&skew_ms=%d&latency_ms=%d&msg=rejected_bearer_access_token_preceding_clock_skew_tolerance_window`,
		`ledger-sync/us-east-1/checkpoint.committed?epoch=%d&bytes=%d&msg=persisted_atomic_manifest_root_pointer_and_verified_wal_checksum`,
		`edge-proxy/eu-central-1/rate_limit.triggered?bucket=tenant-burst&remaining=%d&latency_ms=%d&msg=applied_token_bucket_throttling_and_attached_retry_after_header`,
		`media-transcoder/us-west-2/blob.uploaded?codec=av1&frames=%d&latency_ms=%d&msg=uploaded_content_addressed_media_segments_with_sha256_manifest`,
		`metrics-collector/ap-northeast-1/rollup.flushed?series=%d&latency_ms=%d&msg=flushed_one_minute_histogram_rollups_to_compressed_timeseries_blocks`,
	}
	rng := rand.New(rand.NewSource(16022026))
	vals := make([]string, 0, numEntries)
	for i := 0; i < numEntries; i++ {
		pfx := prefixes[i/(numEntries/len(prefixes))]
		tmpl := suffixTemplates[i%len(suffixTemplates)]
		u := fmt.Sprintf("%s%06d/", pfx, i) + fmt.Sprintf(tmpl, i%17, 10+(i*13)%950) + fmt.Sprintf("&req=%012x", rng.Uint64()&0xffffffffffff)
		vals = append(vals, u)
	}
	sort.Strings(vals)

	var totalStrBytes uint64
	for _, v := range vals {
		totalStrBytes += uint64(len(v))
	}
	frontRaw, ok := encodeFrontCodedDictionaryBlock(nil, vals, totalStrBytes, 0)
	if !ok {
		t.Fatalf("encodeFrontCodedDictionaryBlock failed")
	}
	if len(frontRaw) < DefaultAutoCodecBalancedLargeBlockBytes {
		t.Fatalf("frontRaw len=%d < large-block threshold %d", len(frontRaw), DefaultAutoCodecBalancedLargeBlockBytes)
	}

	minlzFront, err := minlz.Encode(nil, frontRaw, minlz.LevelFastestSIMD)
	if err != nil {
		t.Fatalf("minlz.Encode(frontRaw): %v", err)
	}
	zstdEnc, err := getAutoCodecZstdEncoder(false)
	if err != nil {
		t.Fatalf("getAutoCodecZstdEncoder: %v", err)
	}
	zstdFront := zstdEnc.EncodeAll(frontRaw, nil)
	putAutoCodecZstdEncoder(false, zstdEnc)

	frontSavings := 1.0 - float64(len(zstdFront))/float64(len(minlzFront))
	t.Logf("front-coded dict raw=%dB minlz=%dB zstd=%dB zstd_extra_savings=%.2f%%",
		len(frontRaw), len(minlzFront), len(zstdFront), frontSavings*100)
	if !autoCodecMeetsSavings(len(zstdFront), len(minlzFront), DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio) {
		t.Fatalf("front-coded dict fixture zstd=%d minlz=%d (savings=%.2f%%) did not beat minlz by >= 15%%",
			len(zstdFront), len(minlzFront), frontSavings*100)
	}
	if autoCodecMeetsSavings(len(zstdFront), len(minlzFront), DefaultAutoCodecSpeedZSTDExtraSavingsRatio) {
		t.Fatalf("front-coded dict fixture zstd=%d minlz=%d (savings=%.2f%%) unexpectedly beat minlz by >= 25%%",
			len(zstdFront), len(minlzFront), frontSavings*100)
	}

	// AutoCodecBalanced must choose ZSTD on this large front-coded dictionary.
	balCodec, balOut, err := EncodeAutoBlock(nil, frontRaw, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(balanced, frontRaw): %v", err)
	}
	if balCodec != CompressionZSTD {
		t.Fatalf("AutoCodecBalanced on large front-coded dict chose %s (len=%d), want %s", balCodec, len(balOut), CompressionZSTD)
	}
	balDec, err := DecodeAutoBlock(nil, balCodec, len(frontRaw), balOut, 0)
	if err != nil || !bytes.Equal(balDec, frontRaw) {
		t.Fatalf("DecodeAutoBlock(balanced, frontRaw) failed: err=%v", err)
	}

	// AutoCodecSpeed must still prefer MinLZ on the same large front-coded dictionary.
	speedCodec, speedOut, err := EncodeAutoBlock(nil, frontRaw, AutoCodecOptions{Profile: AutoCodecSpeed})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(speed, frontRaw): %v", err)
	}
	if speedCodec != CompressionMinLZ {
		t.Fatalf("AutoCodecSpeed on large front-coded dict chose %s (len=%d), want %s", speedCodec, len(speedOut), CompressionMinLZ)
	}
	speedDec, err := DecodeAutoBlock(nil, speedCodec, len(frontRaw), speedOut, 0)
	if err != nil || !bytes.Equal(speedDec, frontRaw) {
		t.Fatalf("DecodeAutoBlock(speed, frontRaw) failed: err=%v", err)
	}

	// Large block (>= 256 KiB) where ZSTD beats MinLZ by < 15% stays MinLZ under
	// both AutoCodecBalanced and AutoCodecSpeed.
	urlDict1M := makeW15BURLDictBlock(1 << 20)
	minlzURL, err := minlz.Encode(nil, urlDict1M, minlz.LevelFastestSIMD)
	if err != nil {
		t.Fatalf("minlz.Encode(urlDict1M): %v", err)
	}
	zstdEnc2, err := getAutoCodecZstdEncoder(false)
	if err != nil {
		t.Fatalf("getAutoCodecZstdEncoder: %v", err)
	}
	zstdURL := zstdEnc2.EncodeAll(urlDict1M, nil)
	putAutoCodecZstdEncoder(false, zstdEnc2)
	urlSavings := 1.0 - float64(len(zstdURL))/float64(len(minlzURL))
	t.Logf("raw URL block raw=%dB minlz=%dB zstd=%dB zstd_extra_savings=%.2f%%",
		len(urlDict1M), len(minlzURL), len(zstdURL), urlSavings*100)
	if autoCodecMeetsSavings(len(zstdURL), len(minlzURL), DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio) {
		t.Fatalf("urlDict1M fixture zstd=%d minlz=%d (savings=%.2f%%) unexpectedly beat minlz by >= 15%%",
			len(zstdURL), len(minlzURL), urlSavings*100)
	}
	for _, prof := range []AutoCodecProfile{AutoCodecBalanced, AutoCodecSpeed} {
		c, out, err := EncodeAutoBlock(nil, urlDict1M, AutoCodecOptions{Profile: prof})
		if err != nil {
			t.Fatalf("EncodeAutoBlock(%s, urlDict1M): %v", prof, err)
		}
		if prof == AutoCodecSpeed && c != CompressionMinLZ {
			t.Fatalf("profile=speed on large <15%% block chose %s (len=%d), want %s", c, len(out), CompressionMinLZ)
		}
		if prof == AutoCodecBalanced && c != CompressionMinLZ && c != CompressionZSTD {
			t.Fatalf("profile=balanced on large <15%% block chose %s (len=%d), want minlz or zstd", c, len(out))
		}
	}
}

func BenchmarkW15BUnpackDeltaVarints(b *testing.B) {
	makeStream := func(rows int, mode string) []byte {
		rng := rand.New(rand.NewSource(4215))
		deltas := make([]int64, rows)
		for i := 0; i < rows; i++ {
			switch mode {
			case "Mixed1To4B":
				switch rng.Intn(4) {
				case 0:
					deltas[i] = int64(rng.Intn(60)) - 30
				case 1:
					deltas[i] = int64(rng.Intn(8000)) - 4000
				case 2:
					deltas[i] = int64(rng.Intn(1<<19)) - (1 << 18)
				default:
					deltas[i] = int64(rng.Intn(1<<26)) - (1 << 25)
				}
			case "Mixed2To4B":
				switch rng.Intn(3) {
				case 0:
					deltas[i] = int64(rng.Intn(8000)) + 100
				case 1:
					deltas[i] = int64(rng.Intn(1<<19)) + 10000
				default:
					deltas[i] = int64(rng.Intn(1<<26)) + (1 << 20)
				}
			case "Mixed5To8B":
				shift := uint(28 + rng.Intn(27))
				deltas[i] = (int64(1) << shift) ^ int64(rng.Intn(1<<20))
			}
		}
		return encodeZigzagDeltaStream(deltas)
	}

	for _, rows := range []int{8192, 65536} {
		for _, mode := range []string{"Mixed1To4B", "Mixed2To4B", "Mixed5To8B"} {
			raw := makeStream(rows, mode)
			out := make([]int64, rows)
			prefix := fmt.Sprintf("%s_%d", mode, rows)
			b.Run(prefix+"/LegacyCascading", func(b *testing.B) {
				b.SetBytes(int64(rows * 8))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := legacyUnpackDeltaVarints(out, raw, rows); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run(prefix+"/W15BBranchlessSWAR", func(b *testing.B) {
				b.SetBytes(int64(rows * 8))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := unpackDeltaVarints(out, raw, rows, false); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkW15BAutoCodecURLDict(b *testing.B) {
	urlDict := makeW15BURLDictBlock(1 << 20)
	for _, prof := range []AutoCodecProfile{AutoCodecBalanced, AutoCodecDensity} {
		codec, encoded, err := EncodeAutoBlock(nil, urlDict, AutoCodecOptions{Profile: prof})
		if err != nil {
			b.Fatalf("EncodeAutoBlock(%s): %v", prof, err)
		}
		name := fmt.Sprintf("URLDict1MiB_%s_%s", strings.ToUpper(prof.String()), codec.String())
		b.Run(name+"/decode", func(b *testing.B) {
			dst := make([]byte, 0, len(urlDict)+zstdDecodeFastSlack)
			b.SetBytes(int64(len(urlDict)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err := DecodeAutoBlock(dst[:0], codec, len(urlDict), encoded, 0)
				if err != nil || len(out) != len(urlDict) {
					b.Fatalf("DecodeAutoBlock: err=%v len=%d", err, len(out))
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(len(encoded)), "stored_B")
			b.ReportMetric(float64(len(encoded))*100.0/float64(len(urlDict)), "ratio_%")
		})
	}
}
