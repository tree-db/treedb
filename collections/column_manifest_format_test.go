package collections

import (
	"bytes"
	"strings"
	"testing"
)

func TestColumnManifestRecordDecodeAcceptsV1CompatibilityM1634(t *testing.T) {
	header := mustEncodeColumnManifestHeaderRecordVersionM1634(t, 1)
	decodedHeader, err := decodeColumnManifestHeaderRecord(header)
	if err != nil {
		t.Fatalf("decodeColumnManifestHeaderRecord v1: %v", err)
	}
	if decodedHeader.Generation != 7 || decodedHeader.ExpectedParts != 1 {
		t.Fatalf("unexpected v1 header: %+v", decodedHeader)
	}

	asset := ColumnPreparedAsset{
		Ref: ColumnAssetRef{
			Kind:       ColumnAssetKindTCS1PartImage,
			Namespace:  "events_column_assets",
			Generation: 7,
			PartID:     3,
			FileID:     1,
			Offset:     16,
			Length:     128,
			Checksum:   99,
		},
		Rows:         42,
		Bytes:        128,
		PublishID:    11,
		GenerationID: 7,
		Reason:       string(ColumnPublishOperationInsert),
	}
	part := mustEncodeColumnManifestPartRecordVersionM1634(t, asset, 1)
	decodedPart, err := decodeColumnManifestPartRecord(part)
	if err != nil {
		t.Fatalf("decodeColumnManifestPartRecord v1: %v", err)
	}
	if decodedPart.AssetRef != asset.Ref || decodedPart.Rows != 0 || decodedPart.Bytes != asset.Bytes || decodedPart.Reason != asset.Reason {
		t.Fatalf("unexpected v1 part decode: %+v", decodedPart)
	}

	records := []columnManifestRecord{
		{key: []byte(columnManifestHeaderRecordKey), value: header},
		{key: columnManifestPartRecordKey(asset.Ref.Generation, asset.Ref.PartID), value: part},
	}
	snapshot, err := decodeColumnManifestRecords(records)
	if err != nil {
		t.Fatalf("decodeColumnManifestRecords v1: %v", err)
	}
	if len(snapshot.Parts) != 1 || snapshot.Parts[0].Rows != 0 {
		t.Fatalf("unexpected v1 snapshot parts: %+v", snapshot.Parts)
	}

	scanHeader, err := decodeColumnManifestHeaderRecordForScan(header)
	if err != nil {
		t.Fatalf("decodeColumnManifestHeaderRecordForScan v1: %v", err)
	}
	if scanHeader.generation != 7 || scanHeader.expectedParts != 1 {
		t.Fatalf("unexpected v1 scan header: %+v", scanHeader)
	}
	scanRef, reason, err := decodeColumnManifestPartRefForScan(part, asset.Ref.Namespace)
	if err != nil {
		t.Fatalf("decodeColumnManifestPartRefForScan v1: %v", err)
	}
	if scanRef != asset.Ref || string(reason) != asset.Reason {
		t.Fatalf("unexpected v1 scan part: ref=%+v reason=%q", scanRef, string(reason))
	}
	rewriteRef, _, err := columnAssetRewriteManifestPartRefForPatch(part, asset.Ref.Namespace)
	if err != nil {
		t.Fatalf("columnAssetRewriteManifestPartRefForPatch v1: %v", err)
	}
	if rewriteRef != asset.Ref {
		t.Fatalf("unexpected v1 rewrite ref: %+v", rewriteRef)
	}
}

func TestColumnManifestRecordDecodeSidecarOperationReasonDoesNotInferRole1787(t *testing.T) {
	for _, version := range []uint16{columnManifestRecordVersionV2, columnManifestRecordVersionV3, columnManifestRecordVersion} {
		t.Run("v"+string(rune('0'+version)), func(t *testing.T) {
			asset := ColumnPreparedAsset{
				Ref: ColumnAssetRef{
					Kind:       ColumnAssetKindTCS1Int64Values,
					Namespace:  "events_column_assets",
					Generation: 7,
					PartID:     4,
					FileID:     1,
					Offset:     16,
					Length:     64,
					Checksum:   99,
				},
				Rows:         42,
				Bytes:        64,
				PublishID:    11,
				GenerationID: 7,
				Reason:       string(ColumnPublishOperationInsert),
			}
			raw := mustEncodeColumnManifestPartRecordVersionM1634(t, asset, version)
			decoded, err := decodeColumnManifestPartRecord(raw)
			if err != nil {
				t.Fatalf("decodeColumnManifestPartRecord v%d: %v", version, err)
			}
			if decoded.PartRole != "" {
				t.Fatalf("decoded sidecar part role=%q want empty", decoded.PartRole)
			}
			rewriteRef, _, err := columnAssetRewriteManifestPartRefForPatch(raw, asset.Ref.Namespace)
			if err != nil {
				t.Fatalf("columnAssetRewriteManifestPartRefForPatch v%d: %v", version, err)
			}
			if rewriteRef != asset.Ref {
				t.Fatalf("rewrite ref=%+v want %+v", rewriteRef, asset.Ref)
			}
		})
	}
}

func TestColumnManifestPartRecordSortKeyV4Compatibility1948(t *testing.T) {
	asset := ColumnPreparedAsset{
		Ref: ColumnAssetRef{
			Kind:       ColumnAssetKindTCS1TypedColumnPart,
			Namespace:  "events_column_assets",
			Generation: 9,
			PartID:     typedColumnPartAssetPartID,
			FileID:     1,
			Offset:     32,
			Length:     256,
			Checksum:   123,
		},
		Rows:         8,
		Bytes:        256,
		PublishID:    17,
		GenerationID: 9,
		Reason:       string(ColumnPublishOperationInsert),
		PartRole:     ColumnManifestPartRoleBase,
		SortKey:      columnSortKeyMatchString([]ColumnSortKey{{Column: "time_us"}, {Column: "did"}}),
	}

	current := mustEncodeColumnManifestPartRecordVersionM1634(t, asset, columnManifestRecordVersionV4)
	decoded, err := decodeColumnManifestPartRecord(current)
	if err != nil {
		t.Fatalf("decodeColumnManifestPartRecord v4: %v", err)
	}
	if !columnSortKeysEqual(decoded.SortKey, []ColumnSortKey{{Column: "time_us"}, {Column: "did"}}) {
		t.Fatalf("decoded sort key=%+v", decoded.SortKey)
	}
	scanSortKey, err := decodeColumnManifestPartSortKeyForScan(current)
	if err != nil {
		t.Fatalf("decodeColumnManifestPartSortKeyForScan v4: %v", err)
	}
	if !columnSortKeysEqual(scanSortKey, decoded.SortKey) {
		t.Fatalf("scan sort key=%+v want %+v", scanSortKey, decoded.SortKey)
	}
	ref, rows, bytesN, publishID, generationID, reason, err := decodeColumnManifestPartFieldsForScan(current, asset.Ref.Namespace)
	if err != nil {
		t.Fatalf("decodeColumnManifestPartFieldsForScan v4: %v", err)
	}
	if ref != asset.Ref || rows != asset.Rows || bytesN != asset.Bytes || publishID != asset.PublishID || generationID != asset.GenerationID || string(reason) != asset.Reason {
		t.Fatalf("scan fields ref=%+v rows=%d bytes=%d publish=%d generation=%d reason=%q", ref, rows, bytesN, publishID, generationID, string(reason))
	}
	role, err := decodeColumnManifestPartRoleForScan(current, asset.Ref, []byte(asset.Reason))
	if err != nil {
		t.Fatalf("decodeColumnManifestPartRoleForScan v4: %v", err)
	}
	if role != asset.PartRole {
		t.Fatalf("scan role=%q want %q", role, asset.PartRole)
	}
	rewriteRef, _, err := columnAssetRewriteManifestPartRefForPatch(current, asset.Ref.Namespace)
	if err != nil {
		t.Fatalf("columnAssetRewriteManifestPartRefForPatch v4: %v", err)
	}
	if rewriteRef != asset.Ref {
		t.Fatalf("rewrite ref=%+v want %+v", rewriteRef, asset.Ref)
	}

	v3 := mustEncodeColumnManifestPartRecordVersionM1634(t, asset, columnManifestRecordVersionV3)
	decodedV3, err := decodeColumnManifestPartRecord(v3)
	if err != nil {
		t.Fatalf("decodeColumnManifestPartRecord v3: %v", err)
	}
	if len(decodedV3.SortKey) != 0 {
		t.Fatalf("v3 sort key=%+v want empty", decodedV3.SortKey)
	}
	if _, _, _, _, _, _, err := decodeColumnManifestPartFieldsForScan(v3, asset.Ref.Namespace); err != nil {
		t.Fatalf("decodeColumnManifestPartFieldsForScan v3: %v", err)
	}
	if role, err := decodeColumnManifestPartRoleForScan(v3, asset.Ref, []byte(asset.Reason)); err != nil || role != asset.PartRole {
		t.Fatalf("decodeColumnManifestPartRoleForScan v3 role=%q err=%v", role, err)
	}
	if sortKey, err := decodeColumnManifestPartSortKeyForScan(v3); err != nil || len(sortKey) != 0 {
		t.Fatalf("decodeColumnManifestPartSortKeyForScan v3 sort_key=%+v err=%v", sortKey, err)
	}
}

func TestColumnManifestPartRecordRejectsSortKeyOnNonTypedAsset1948(t *testing.T) {
	asset := ColumnPreparedAsset{
		Ref: ColumnAssetRef{
			Kind:       ColumnAssetKindTCS1PartImage,
			Namespace:  "events_column_assets",
			Generation: 9,
			PartID:     1,
			FileID:     1,
			Offset:     32,
			Length:     256,
			Checksum:   123,
		},
		Rows:         8,
		Bytes:        256,
		PublishID:    17,
		GenerationID: 9,
		Reason:       string(ColumnPublishOperationInsert),
		PartRole:     ColumnManifestPartRoleBase,
		SortKey:      columnSortKeyMatchString([]ColumnSortKey{{Column: "time_us"}}),
	}
	raw := mustEncodeColumnManifestPartRecordVersionM1634(t, asset, columnManifestRecordVersionV4)
	if _, err := decodeColumnManifestPartRecord(raw); err == nil || !strings.Contains(err.Error(), "sort key") {
		t.Fatalf("decodeColumnManifestPartRecord err=%v want sort-key rejection", err)
	}
}

func TestColumnManifestPartRecordSortKeyDirectionAndNULParity1036(t *testing.T) {
	encodeRawSortKey := func(col string, dir string) []byte {
		var b bytes.Buffer
		writeManifestUint32(&b, columnManifestPartMagic)
		writeManifestUint16(&b, columnManifestRecordVersionV4)
		writeManifestString(&b, string(ColumnAssetKindTCS1TypedColumnPart))
		writeManifestString(&b, "events_column_assets")
		writeManifestUint64(&b, 9)   // generation
		writeManifestUint64(&b, 1)   // partID
		writeManifestUint64(&b, 1)   // fileID
		writeManifestUint64(&b, 32)  // offset
		writeManifestUint64(&b, 256) // length
		writeManifestUint64(&b, 123) // checksum
		writeManifestUint64(&b, 8)   // rows
		writeManifestUint64(&b, 256) // bytes
		writeManifestUint64(&b, 17)  // publishID
		writeManifestUint64(&b, 9)   // generationID
		writeManifestString(&b, string(ColumnPublishOperationInsert))
		writeManifestString(&b, string(ColumnManifestPartRoleBase))
		writeManifestUint64(&b, 1) // sort key count
		writeManifestString(&b, col)
		writeManifestString(&b, dir)
		return b.Bytes()
	}

	t.Run("direction_parity", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			dir  string
		}{
			{name: "empty_ascending", dir: ""},
			{name: "desc", dir: string(ColumnSortDescending)},
			{name: "unrecognized_nul_free", dir: "asc"},
			{name: "unrecognized_custom", dir: "ascending"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw := encodeRawSortKey("time_us", tc.dir)
				full, fullErr := decodeColumnManifestPartRecord(raw)
				ref, refErr := decodeColumnManifestPartRecordRef(raw, "events_column_assets")
				if fullErr != nil || refErr != nil {
					t.Fatalf("parity mismatch fullErr=%v refErr=%v (want both nil)", fullErr, refErr)
				}
				if ref != full.AssetRef {
					t.Fatalf("ref=%+v want %+v", ref, full.AssetRef)
				}
			})
		}
	})

	t.Run("rejects_embedded_nul", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			col  string
			dir  string
		}{
			{name: "column_nul", col: "time\x00us", dir: ""},
			{name: "direction_nul", col: "time_us", dir: "de\x00sc"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				raw := encodeRawSortKey(tc.col, tc.dir)
				if _, err := decodeColumnManifestPartRecord(raw); err == nil || !strings.Contains(err.Error(), "malformed column sort key metadata") {
					t.Fatalf("decodeColumnManifestPartRecord err=%v want malformed column sort key metadata", err)
				}
				if _, err := decodeColumnManifestPartRecordRef(raw, "events_column_assets"); err == nil || !strings.Contains(err.Error(), "malformed column sort key metadata") {
					t.Fatalf("decodeColumnManifestPartRecordRef err=%v want malformed column sort key metadata", err)
				}
			})
		}
	})
}

func mustEncodeColumnManifestHeaderRecordVersionM1634(t *testing.T, version uint16) []byte {
	t.Helper()
	var b bytes.Buffer
	writeManifestUint32(&b, columnManifestHeaderMagic)
	writeManifestUint16(&b, version)
	writeManifestString(&b, "events")
	writeManifestString(&b, string(ColumnPublishOperationInsert))
	writeManifestUint64(&b, 7)
	writeManifestUint64(&b, 123)
	writeManifestUint64(&b, 456)
	writeManifestUint64(&b, 42)
	writeManifestUint64(&b, 100)
	writeManifestUint64(&b, 20)
	writeManifestUint64(&b, 80)
	writeManifestUint64(&b, 1)
	return b.Bytes()
}

func mustEncodeColumnManifestPartRecordVersionM1634(t *testing.T, asset ColumnPreparedAsset, version uint16) []byte {
	t.Helper()
	var b bytes.Buffer
	writeManifestUint32(&b, columnManifestPartMagic)
	writeManifestUint16(&b, version)
	writeManifestString(&b, string(asset.Ref.Kind))
	writeManifestString(&b, asset.Ref.Namespace)
	writeManifestUint64(&b, asset.Ref.Generation)
	writeManifestUint64(&b, asset.Ref.PartID)
	writeManifestUint64(&b, uint64(asset.Ref.FileID))
	writeManifestUint64(&b, uint64(asset.Ref.Offset))
	writeManifestUint64(&b, uint64(asset.Ref.Length))
	writeManifestUint64(&b, uint64(asset.Ref.Checksum))
	if version >= columnManifestRecordVersionV2 {
		writeManifestUint64(&b, uint64(asset.Rows))
	}
	writeManifestUint64(&b, uint64(asset.Bytes))
	writeManifestUint64(&b, asset.PublishID)
	writeManifestUint64(&b, asset.GenerationID)
	writeManifestString(&b, asset.Reason)
	if version >= columnManifestRecordVersionV3 {
		writeManifestString(&b, string(asset.PartRole))
	}
	if version >= columnManifestRecordVersionV4 {
		sortKey, err := columnSortKeysFromMatchString(asset.SortKey)
		if err != nil {
			t.Fatalf("columnSortKeysFromMatchString: %v", err)
		}
		writeColumnManifestSortKey(&b, sortKey)
	}
	return b.Bytes()
}
