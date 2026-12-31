package collections

import (
	"encoding/binary"
	"math"
	"strings"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/columnsemantics"
	"treedb.dev/internal/quantizedasset"
	"treedb.dev/internal/typedcolumn"
)

func TestScaledBFloat16DefinitionNormalization(t *testing.T) {
	t.Parallel()

	def := VectorIndexDefinition{
		Name:       "embedding",
		Field:      "embedding",
		Dimensions: 16,
		Metric:     VectorMetricCosine,
		Strategy:   VectorIndexStrategyColumnGraph,
		QuantizedIndexes: []QuantizedVectorIndexDefinition{
			{Name: "q_sbf16", Codec: QuantizedVectorCodecScaledBFloat16},
		},
	}
	got, err := normalizeQuantizedVectorIndexDefinitions(def)
	if err != nil {
		t.Fatalf("normalizeQuantizedVectorIndexDefinitions: %v", err)
	}
	if len(got) != 1 || got[0].Codec != QuantizedVectorCodecScaledBFloat16 || got[0].Version != 1 {
		t.Fatalf("got=%+v want scaled_bfloat16 v1", got)
	}
	if b, ok := filteredVectorScoreBytesPerVec(def, columnVectorGraphNativeSearchQueryModeQuantizedOnly, "q_sbf16"); !ok || b != 16*2+4 {
		t.Fatalf("filteredVectorScoreBytesPerVec=(%d,%v) want (%d,true)", b, ok, 16*2+4)
	}

	for _, bad := range []struct {
		name string
		q    QuantizedVectorIndexDefinition
		want string
	}{
		{name: "bad_version", q: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecScaledBFloat16, Version: 2}, want: "scaled_bfloat16 version=2"},
		{name: "unknown_alias", q: QuantizedVectorIndexDefinition{Name: "q", Codec: "sbf16"}, want: "unsupported"},
		{name: "with_scalar_u8_cal", q: QuantizedVectorIndexDefinition{Name: "q", Codec: QuantizedVectorCodecScaledBFloat16, ScalarU8Calibration: &ScalarU8CalibrationConfig{Mode: ScalarU8CalibrationModeLegacy}}, want: "scalar_u8_calibration"},
	} {
		t.Run(bad.name, func(t *testing.T) {
			d := def
			d.QuantizedIndexes = []QuantizedVectorIndexDefinition{bad.q}
			if _, err := normalizeQuantizedVectorIndexDefinitions(d); err == nil || !strings.Contains(err.Error(), bad.want) {
				t.Fatalf("err=%v want substring %q", err, bad.want)
			}
		})
	}
}

func TestScaledBFloat16ScorePlaneAllMetricsRecallAndReopen(t *testing.T) {
	const (
		dims = 64
		rows = 180
		topK = 10
	)
	qDefs := []QuantizedVectorIndexDefinition{
		{Name: "q_sbf16", Codec: QuantizedVectorCodecScaledBFloat16, Version: 1},
	}
	for _, metric := range []VectorMetric{VectorMetricCosine, VectorMetricInnerProduct, VectorMetricL2} {
		t.Run(string(metric), func(t *testing.T) {
			includeZero := metric != VectorMetricCosine
			docs, queries := makeMetricParityDataset(dims, rows, includeZero)
			dir := t.TempDir()
			db, col, def := openHalfPrecisionTestCollection6501(t, dir, metric, dims, qDefs, docs, false)

			type key struct {
				mode VectorIndexQueryMode
				qi   int
			}
			beforeReopen := make(map[key][]string)
			for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
				var recallSum float64
				for qi, q := range queries {
					gt := groundTruthTopK(metric, docs, q, topK, "")
					opts := VectorIndexSearchOptions{
						IndexName:          def.Name,
						Query:              q,
						TopK:               topK,
						EfSearch:           128,
						QueryMode:          mode,
						QuantizedIndexName: "q_sbf16",
						StatsMode:          VectorIndexSearchStatsModeFullDiagnostics,
					}
					if mode == VectorIndexQueryModeQuantizedRerank {
						opts.QuantizedRerankCandidates = 40
					}
					var buf VectorIndexSearchBuffer
					resp, err := col.SearchVectorIndexWithBuffer(opts, &buf)
					if err != nil {
						_ = db.Close()
						t.Fatalf("metric=%s mode=%s q=%d: %v", metric, mode, qi, err)
					}
					if len(resp.Results) != topK {
						_ = db.Close()
						t.Fatalf("metric=%s mode=%s q=%d len=%d want %d", metric, mode, qi, len(resp.Results), topK)
					}
					wantCodeBytes := resp.Stats.QuantizedScoreCalls * uint64(dims*2+4)
					if resp.Stats.QuantizedScoreCalls == 0 || resp.Stats.QuantizedCodeBytesRead != wantCodeBytes {
						_ = db.Close()
						t.Fatalf("metric=%s mode=%s code_bytes_read=%d want %d (calls=%d)", metric, mode, resp.Stats.QuantizedCodeBytesRead, wantCodeBytes, resp.Stats.QuantizedScoreCalls)
					}
					if columnGraphTypedColumnMmapDirectViewSupportedForTest() && resp.Stats.PreparedGraphSearchViews == 0 {
						_ = db.Close()
						t.Fatalf("metric=%s mode=%s expected prepared traversal route (PreparedGraphSearchViews=0, stats=%+v)", metric, mode, resp.Stats)
					}
					ids := make([]string, len(resp.Results))
					for i, r := range resp.Results {
						ids[i] = string(r.ID)
						if math.IsNaN(r.Score) || math.IsInf(r.Score, 0) {
							_ = db.Close()
							t.Fatalf("metric=%s mode=%s non-finite score %v", metric, mode, r.Score)
						}
						if i > 0 && r.Score > resp.Results[i-1].Score+1e-9 {
							_ = db.Close()
							t.Fatalf("metric=%s mode=%s unsorted scores %v > %v", metric, mode, r.Score, resp.Results[i-1].Score)
						}
					}
					beforeReopen[key{mode, qi}] = ids
					recallSum += recallAtK(resp.Results, gt)
				}
				avgRecall := recallSum / float64(len(queries))
				minRecall := 0.98
				if mode == VectorIndexQueryModeQuantizedRerank {
					minRecall = 0.99
				}
				t.Logf("metric=%-13s mode=%-16s avg Recall@%d = %.4f", metric, mode, topK, avgRecall)
				if avgRecall < minRecall {
					_ = db.Close()
					t.Fatalf("metric=%s mode=%s avg Recall@%d = %.4f < %.2f", metric, mode, topK, avgRecall, minRecall)
				}
			}

			if err := db.Close(); err != nil {
				t.Fatalf("db.Close: %v", err)
			}
			db2, err := backenddb.Open(backenddb.Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("reopen db.Open: %v", err)
			}
			defer func() { _ = db2.Close() }()
			col2, err := NewCollectionManager(db2).OpenCollection("items")
			if err != nil {
				t.Fatalf("reopen OpenCollection: %v", err)
			}
			for _, mode := range []VectorIndexQueryMode{VectorIndexQueryModeQuantizedOnly, VectorIndexQueryModeQuantizedRerank} {
				for qi, q := range queries {
					opts := VectorIndexSearchOptions{
						IndexName:          def.Name,
						Query:              q,
						TopK:               topK,
						EfSearch:           128,
						QueryMode:          mode,
						QuantizedIndexName: "q_sbf16",
					}
					if mode == VectorIndexQueryModeQuantizedRerank {
						opts.QuantizedRerankCandidates = 40
					}
					var buf VectorIndexSearchBuffer
					resp, err := col2.SearchVectorIndexWithBuffer(opts, &buf)
					if err != nil {
						t.Fatalf("reopen metric=%s mode=%s q=%d: %v", metric, mode, qi, err)
					}
					want := beforeReopen[key{mode, qi}]
					if len(resp.Results) != len(want) {
						t.Fatalf("reopen metric=%s mode=%s q=%d len=%d want %d", metric, mode, qi, len(resp.Results), len(want))
					}
					for i, r := range resp.Results {
						if string(r.ID) != want[i] {
							t.Fatalf("reopen metric=%s mode=%s q=%d rank=%d got=%q want=%q", metric, mode, qi, i, string(r.ID), want[i])
						}
					}
				}
			}
		})
	}
}

func TestScaledBFloat16RejectsInvalidScale(t *testing.T) {
	t.Parallel()
	const dims = 8
	def := VectorIndexDefinition{
		Name:       "embedding",
		Field:      "embedding",
		Dimensions: dims,
		Metric:     VectorMetricL2,
		Strategy:   VectorIndexStrategyColumnGraph,
	}
	q := QuantizedVectorIndexDefinition{Name: "q_sbf16", Codec: QuantizedVectorCodecScaledBFloat16, Version: 1}
	codes := make([]byte, dims*2)
	buildPrepared := func(scale float32) *quantizedasset.Prepared {
		t.Helper()
		part, err := typedcolumn.BuildColumnPart(1, typedcolumn.Options{
			SchemaVersion: 1,
			SchemaMode:    typedcolumn.ColumnSchemaFixed,
			Columns: []typedcolumn.ColumnDefinition{
				columnVectorGraphQuantizedPrimaryIDColumnDefinition(),
				{
					Name:               columnVectorGraphQuantizedCodesColumnName,
					Type:               typedcolumn.ColumnTypeBFloat16Vector,
					Encoding:           typedcolumn.EncodingRawBFloat16Vector,
					FixedWidthElements: dims,
					Compression:        typedcolumn.CompressionNone,
					CompressionSet:     true,
					StatsDisabled:      true,
				},
				{
					Name:           columnVectorGraphQuantizedScaledBF16ScaleColumnName,
					Type:           typedcolumn.ColumnTypeFloat32,
					Encoding:       typedcolumn.EncodingRawFloat32,
					Compression:    typedcolumn.CompressionNone,
					CompressionSet: true,
					StatsDisabled:  true,
				},
			},
			LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{typedColumnAdapterPrimaryIDColumn}},
			SortKey:           typedcolumn.SortKey{Columns: []typedcolumn.SortKeyColumn{{Column: typedColumnAdapterPrimaryIDColumn}}},
			PartPolicy:        typedcolumn.ColumnPartPolicy{RowsPerGranule: typedcolumn.DefaultRowsPerGranule},
			Compression:       typedcolumn.ColumnCompressionPolicy{Default: typedcolumn.CompressionNone},
		}, typedcolumn.Batch{
			Rows:    1,
			Columns: map[string][]int64{typedColumnAdapterPrimaryIDColumn: {0}},
			DenseFixedWidthVectors: map[string]typedcolumn.RawDenseFixedWidth{
				columnVectorGraphQuantizedCodesColumnName: {
					Rows:              1,
					ElementsPerRow:    dims,
					ElementWidthBytes: 2,
					Values:            codes,
				},
			},
			Float32Columns: map[string][]float32{
				columnVectorGraphQuantizedScaledBF16ScaleColumnName: {scale},
			},
		})
		if err != nil {
			t.Fatalf("BuildColumnPart: %v", err)
		}
		image, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{
			LayoutLogicalTypes: map[string]string{
				columnVectorGraphQuantizedCodesColumnName:           string(columnsemantics.LogicalBFloat16Vector),
				columnVectorGraphQuantizedScaledBF16ScaleColumnName: string(columnsemantics.LogicalFloat32),
			},
			SectionAlignment: columnVectorGraphScalarU8CodesAlignment,
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage: %v", err)
		}
		assetID := "quantized/q_sbf16/scaled_bfloat16/codes"
		baseGraph := quantizedasset.BaseGraphIdentity{
			IndexName:              def.Name,
			Field:                  def.Field,
			Metric:                 string(VectorMetricL2),
			Dimensions:             dims,
			RowCount:               1,
			BaseManifestGeneration: 1,
			BaseManifestChecksum:   1,
			BaseSchemaHash:         1,
			GraphSchemaHash:        1,
		}
		schema := quantizedasset.SchemaDescriptor{
			Metric:           string(VectorMetricL2),
			VectorDimensions: dims,
			CodeDimensions:   dims,
			CodeWidthBits:    16,
			RowCount:         1,
			OrdinalOrder:     quantizedasset.GraphOrdinalOrderVectorOrdinal,
			Codec:            quantizedasset.CodecDescriptor{Name: q.Codec, Version: q.Version},
			BaseGraph:        baseGraph,
			Columns: []quantizedasset.ColumnDescriptor{
				{
					Role:           quantizedasset.RoleCodes,
					Column:         columnVectorGraphQuantizedCodesColumnName,
					AssetID:        assetID,
					Required:       true,
					LogicalType:    string(columnsemantics.LogicalBFloat16Vector),
					Type:           typedcolumn.ColumnTypeBFloat16Vector,
					Encoding:       typedcolumn.EncodingRawBFloat16Vector,
					ElementsPerRow: dims,
					BytesPerRow:    dims * 2,
					AssetBytes:     int64(len(image.Bytes)),
				},
				{
					Role:        quantizedasset.RoleStep,
					Column:      columnVectorGraphQuantizedScaledBF16ScaleColumnName,
					AssetID:     assetID,
					Required:    true,
					LogicalType: string(columnsemantics.LogicalFloat32),
					Type:        typedcolumn.ColumnTypeFloat32,
					Encoding:    typedcolumn.EncodingRawFloat32,
					AssetBytes:  int64(len(image.Bytes)),
				},
			},
		}
		prepared, err := quantizedasset.Prepare(quantizedasset.PrepareRequest{
			Schema: schema,
			Expected: quantizedasset.ExpectedSchema{
				Metric:           string(VectorMetricL2),
				VectorDimensions: dims,
				CodeDimensions:   dims,
				CodeWidthBits:    16,
				RowCount:         1,
				OrdinalOrder:     quantizedasset.GraphOrdinalOrderVectorOrdinal,
				Codec:            quantizedasset.CodecDescriptor{Name: q.Codec, Version: q.Version},
				BaseGraph:        baseGraph,
				RequiredRoles:    []quantizedasset.Role{quantizedasset.RoleCodes, quantizedasset.RoleStep},
			},
			Parts: []quantizedasset.PartImageSource{{
				AssetID:    assetID,
				Image:      image,
				AssetBytes: int64(len(image.Bytes)),
			}},
		})
		if err != nil {
			t.Fatalf("quantizedasset.Prepare: %v", err)
		}
		return prepared
	}

	if err := validateColumnVectorGraphScaledBFloat16PreparedAsset(def, q, buildPrepared(1.5)); err != nil {
		t.Fatalf("valid prepared asset rejected: %v", err)
	}
	for _, bad := range []float32{0, -1, float32(math.NaN()), float32(math.Inf(1))} {
		p := buildPrepared(1.5)
		scalePayload, ok := p.Float32Payload(quantizedasset.RoleStep)
		if !ok || len(scalePayload) != 4 {
			t.Fatalf("scale payload unavailable len=%d ok=%v", len(scalePayload), ok)
		}
		binary.LittleEndian.PutUint32(scalePayload[:4], math.Float32bits(bad))
		if err := validateColumnVectorGraphScaledBFloat16PreparedAsset(def, q, p); err == nil {
			t.Fatalf("expected invalid scale %v to be rejected", bad)
		}
	}
}
