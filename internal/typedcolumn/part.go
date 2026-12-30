package typedcolumn

import (
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/tree-db/minlz"
	"treedb.dev/internal/compresspolicy"
)

const columnPartDescriptorVersion = 3

type ColumnSchemaMode string

const (
	ColumnSchemaFixed ColumnSchemaMode = "fixed"
)

type ColumnType string

const (
	ColumnTypeInt64              ColumnType = "int64"
	ColumnTypeLowCardinalityCode ColumnType = "low_cardinality_code"
	ColumnTypeBool               ColumnType = "bool"
	ColumnTypeFloat32            ColumnType = "float32"
	ColumnTypeFloat64            ColumnType = "float64"
	ColumnTypeInt8               ColumnType = "int8"
	ColumnTypeUint8              ColumnType = "uint8"
	ColumnTypeInt16              ColumnType = "int16"
	ColumnTypeUint16             ColumnType = "uint16"
	ColumnTypeInt32              ColumnType = "int32"
	ColumnTypeUint32             ColumnType = "uint32"
	ColumnTypeUint64             ColumnType = "uint64"
	// Float16 and BFloat16 are storage-only raw 16-bit bit payloads.
	ColumnTypeFloat16           ColumnType = "float16"
	ColumnTypeBFloat16          ColumnType = "bfloat16"
	ColumnTypeUint8Vector       ColumnType = "uint8_vector"
	ColumnTypeInt8Vector        ColumnType = "int8_vector"
	ColumnTypeUint16Vector      ColumnType = "uint16_vector"
	ColumnTypeInt16Vector       ColumnType = "int16_vector"
	ColumnTypeUint32Vector      ColumnType = "uint32_vector"
	ColumnTypeInt32Vector       ColumnType = "int32_vector"
	ColumnTypeUint64Vector      ColumnType = "uint64_vector"
	ColumnTypeInt64Vector       ColumnType = "int64_vector"
	ColumnTypeFloat16Vector     ColumnType = "float16_vector"
	ColumnTypeBFloat16Vector    ColumnType = "bfloat16_vector"
	ColumnTypeFloat32Vector     ColumnType = "float32_vector"
	ColumnTypeFloat64Vector     ColumnType = "float64_vector"
	ColumnTypeFixedBytes        ColumnType = "fixed_bytes"
	ColumnTypePackedBitVector   ColumnType = "packed_bit_vector"
	ColumnTypePackedUint2Vector ColumnType = "packed_uint2_vector"
	ColumnTypePackedUint4Vector ColumnType = "packed_uint4_vector"
	ColumnTypeUint32List        ColumnType = "uint32_list"
	ColumnTypeStringList        ColumnType = "string_list"
	ColumnTypeBytes             ColumnType = "bytes"
	ColumnTypeAdjacencyList     ColumnType = "adjacency_list"
)

type SortKeyDirection string

const (
	SortKeyAsc  SortKeyDirection = "asc"
	SortKeyDesc SortKeyDirection = "desc"
)

type SortKeyNullOrder string

const (
	SortKeyNullsDefault SortKeyNullOrder = ""
	SortKeyNullsFirst   SortKeyNullOrder = "first"
	SortKeyNullsLast    SortKeyNullOrder = "last"
)

type LogicalPrimaryKey struct {
	Columns []string
}

type SortKey struct {
	Columns []SortKeyColumn
}

type SortKeyColumn struct {
	Column    string
	Direction SortKeyDirection
	Nulls     SortKeyNullOrder
}

type Options struct {
	BuildCodec        *BuildCodec
	BuildWorkers      int
	SchemaVersion     uint32
	SchemaMode        ColumnSchemaMode
	Columns           []ColumnDefinition
	LogicalPrimaryKey LogicalPrimaryKey
	SortKey           SortKey
	PartPolicy        ColumnPartPolicy
	Compression       ColumnCompressionPolicy
	AggregateMetadata []AggregateMetadataDefinition
}

const (
	DefaultMaxPruningValueRowIndexDistinct = 256
	// DefaultMaxPruningMetadataRawBytes caps total raw encoded pruning_metadata
	// bytes per part across all Int64ValueRowIndex columns. Each row entry costs
	// 16 raw bytes (value + row ordinal), so wide tables with many low-cardinality
	// integer columns on large parts (e.g. 128k–521k+ rows x 50 columns) would
	// otherwise emit tens to hundreds of megabytes of pruning metadata and even
	// exceed maxCompressedPruningMetadataSectionRawBytes (falling back to
	// uncompressed storage). Granule min/max zone maps in column_stats are
	// unaffected and remain always enabled.
	DefaultMaxPruningMetadataRawBytes = 512 << 10
)

type ColumnPartPolicy struct {
	RowsPerGranule        int
	DefaultCodecBlockRows int
	AdaptiveMarkSizing    ColumnAdaptiveMarkSizing
	// MaxPruningValueRowIndexDistinct caps the per-row Int64ValueRowIndex
	// inverted pruning index to low-cardinality columns. Zero uses
	// DefaultMaxPruningValueRowIndexDistinct (256); negative disables the cap.
	MaxPruningValueRowIndexDistinct int
	// MaxPruningMetadataRawBytes caps total raw encoded pruning_metadata bytes
	// across all Int64ValueRowIndex columns in a part. Zero uses
	// DefaultMaxPruningMetadataRawBytes (512 KiB); negative disables the default
	// cap while still bounding raw bytes by
	// maxCompressedPruningMetadataSectionRawBytes so compressed pruning sections
	// never fall back to uncompressed storage due to the section raw-size ceiling.
	MaxPruningMetadataRawBytes int
	// OmitContiguousLocatorMap skips allocating and populating the per-row
	// ColumnPart.Locators map when the part has contiguous ascending primary IDs
	// (base + partRow). LocatePrimaryID, BuildColumnPartImage, PrepareColumnPartImage,
	// and accounting use the O(1) contiguous metadata directly.
	OmitContiguousLocatorMap bool
}

type ColumnCompressionPolicy struct {
	Default          Compression
	AutoCodec        bool
	AutoCodecOptions AutoCodecOptions
}

type ColumnDefinition struct {
	Name               string
	Type               ColumnType
	Encoding           Encoding
	Compression        Compression
	CompressionSet     bool
	Cardinality        uint32
	FixedWidthElements int
	BitsPerElement     int
	CodecBlockRows     int
	StatsDisabled      bool
}

type Batch struct {
	Rows                   int
	Columns                map[string][]int64
	Nulls                  map[string][]bool
	Defaults               map[string][]bool
	DefaultValues          map[string]int64
	Float32Columns         map[string][]float32
	Float64Columns         map[string][]float64
	Int8Columns            map[string][]int8
	Uint8Columns           map[string][]uint8
	Int16Columns           map[string][]int16
	Uint16Columns          map[string][]uint16
	Int32Columns           map[string][]int32
	Uint32Columns          map[string][]uint32
	Uint64Columns          map[string][]uint64
	Float16Columns         map[string][]uint16
	BFloat16Columns        map[string][]uint16
	Float32Vectors         map[string][]float32
	DenseFixedWidthVectors map[string]RawDenseFixedWidth
	FixedBytesColumns      map[string]FixedBytesRows
	PackedUintColumns      map[string]PackedUintRows
	Uint32Vectors          map[string][]uint32
	Uint32OffsetsLists     map[string]RawUint32OffsetsList
	BytesColumns           map[string]RawBytesOffsets
}

type contiguousRowLocatorInfo struct {
	valid bool
	base  int64
}

type ColumnPart struct {
	Options            Options
	Descriptor         ColumnPartDescriptor
	Columns            map[string]ColumnPartColumn
	Marks              []SortKeyMark
	Locators           map[int64]RowLocator
	contiguousLocators contiguousRowLocatorInfo
	AggregateMetadata  map[string]AggregateMetadata
	ColumnStats        ColumnPartStats
	PruningMetadata    ColumnPartPruning
}

type ColumnPartDescriptor struct {
	Version           uint8
	PartID            uint64
	SchemaVersion     uint32
	RowCount          int
	VisibleRowCount   int
	LogicalPrimaryKey []string
	SortKey           []SortKeyColumn
	Granules          []GranuleDescriptor
	Columns           []ColumnPartColumnDescriptor
}

type GranuleDescriptor struct {
	Ordinal          int
	FirstRow         int
	RowCount         int
	VisibleRows      int
	DeletedRows      int
	IDLower          int64
	IDUpperExclusive int64
	MarkOrdinal      int
}

type ColumnPartColumnDescriptor struct {
	Name               string
	Type               ColumnType
	FixedWidthElements int
	BitsPerElement     int
	Blocks             []ColumnBlockDescriptor
}

type ColumnBlockDescriptor struct {
	FirstRow          int
	RowCount          int
	FirstGranule      int
	LastGranule       int
	Encoding          Encoding
	Compression       Compression
	RawBytes          int
	StoredBytes       int
	CodecBlockOrdinal int
}

type ColumnPartColumn struct {
	Definition ColumnDefinition
	Blocks     []ColumnBlock
}

type ColumnBlock struct {
	Descriptor ColumnBlockDescriptor
	Granule    EncodedGranule
}

type RowLocator struct {
	PrimaryID      int64
	PartID         uint64
	PartRow        int
	GranuleOrdinal int
	RowInGranule   int
}

const (
	// maxFloat32ScratchCapElems caps a single pooled []float32 scratch buffer at 4 MiB.
	maxFloat32ScratchCapElems = 1 << 20
	// maxFloat32ScratchTotalElems caps total idle pooled []float32 scratch elements at 16 MiB.
	maxFloat32ScratchTotalElems = 4 << 20
	// maxPayloadArenaChunkBytes caps a single speculative chunk allocated when packing
	// block payloads for a multi-block column in (*ColumnPartBuilder).buildColumn.
	maxPayloadArenaChunkBytes = 4 << 20
)

var float32ScratchPool struct {
	mu         sync.Mutex
	bufs       [][]float32
	totalElems int
}

func getFloat32Scratch() []float32 {
	float32ScratchPool.mu.Lock()
	n := len(float32ScratchPool.bufs)
	if n == 0 {
		float32ScratchPool.mu.Unlock()
		return nil
	}
	buf := float32ScratchPool.bufs[n-1]
	float32ScratchPool.bufs[n-1] = nil
	float32ScratchPool.bufs = float32ScratchPool.bufs[:n-1]
	float32ScratchPool.totalElems -= cap(buf)
	float32ScratchPool.mu.Unlock()
	return buf[:0]
}

func putFloat32Scratch(buf []float32) {
	c := cap(buf)
	if c == 0 || c > maxFloat32ScratchCapElems {
		return
	}
	buf = buf[:0]
	float32ScratchPool.mu.Lock()
	if float32ScratchPool.totalElems+c <= maxFloat32ScratchTotalElems {
		float32ScratchPool.bufs = append(float32ScratchPool.bufs, buf)
		float32ScratchPool.totalElems += c
	}
	float32ScratchPool.mu.Unlock()
}

type ColumnPartBuilder struct {
	opts                Options
	order               []int
	identityOrder       bool
	rows                int
	values64            []int64
	codes32             []uint32
	bools               []bool
	nulls               []bool
	defaults            []bool
	float32s            []float32
	float64s            []float64
	int8s               []int8
	u8s                 []uint8
	int16s              []int16
	u16s                []uint16
	int32s              []int32
	u32s                []uint32
	u64s                []uint64
	float16s            []uint16
	bfloat16s           []uint16
	denseRaw            []byte
	packedRaw           []byte
	u32dense            []uint32
	u32offset           []uint64
	bytesData           []byte
	bytesOff            []uint64
	autoCodecScratch    []byte
	autoEncodingColumns map[string]bool
	onAutoCodecProbe    func(colName string, start, end int)
	builder             *GranuleBuilder
}

func NewColumnPartBuilder(opts Options) (*ColumnPartBuilder, error) {
	var autoEncodingColumns map[string]bool
	for _, col := range opts.Columns {
		if col.Encoding == 0 && col.Name != "" {
			if autoEncodingColumns == nil {
				autoEncodingColumns = make(map[string]bool)
			}
			autoEncodingColumns[col.Name] = true
		}
	}
	normalized, err := normalizeOptions(opts)
	if err != nil {
		return nil, err
	}
	return &ColumnPartBuilder{
		opts:                normalized,
		autoEncodingColumns: autoEncodingColumns,
		builder:             NewGranuleBuilder(Config{}),
	}, nil
}

func BuildColumnPart(partID uint64, opts Options, batch Batch) (*ColumnPart, error) {
	builder, err := NewColumnPartBuilder(opts)
	if err != nil {
		return nil, err
	}
	return builder.Build(partID, batch)
}

func (b *ColumnPartBuilder) Build(partID uint64, batch Batch) (*ColumnPart, error) {
	rows, err := validateBatch(batch, b.opts.Columns)
	if err != nil {
		return nil, err
	}
	if b.opts.PartPolicy.AdaptiveMarkSizing.Enabled {
		rawBytes, err := EstimateBatchUncompressedBytes(batch, b.opts.Columns)
		if err != nil {
			return nil, err
		}
		estimate, err := EstimateAdaptiveRowsPerMark(rows, rawBytes, b.opts.PartPolicy.AdaptiveMarkSizing)
		if err != nil {
			return nil, err
		}
		b.opts.PartPolicy.RowsPerGranule = estimate.RowsPerMark
	}
	pkColumn := b.opts.LogicalPrimaryKey.Columns[0]
	identityOrder := b.canUseIdentitySortedOrder(batch, rows, pkColumn)
	b.identityOrder = identityOrder
	b.rows = rows
	if !identityOrder || b.needsOrderSliceForColumns() {
		order, err := b.sortedOrder(batch, rows, pkColumn)
		if err != nil {
			return nil, err
		}
		b.order = order
	} else {
		b.order = b.order[:0]
	}

	omitLocatorMap := b.opts.PartPolicy.OmitContiguousLocatorMap && identityOrder && rows > 0
	partOpts := b.opts
	if b.opts.Compression.AutoCodec || len(b.autoEncodingColumns) > 0 {
		partOpts.Columns = append([]ColumnDefinition(nil), b.opts.Columns...)
	}
	part := &ColumnPart{
		Options: partOpts,
		Descriptor: ColumnPartDescriptor{
			Version:           columnPartDescriptorVersion,
			PartID:            partID,
			SchemaVersion:     b.opts.SchemaVersion,
			RowCount:          rows,
			VisibleRowCount:   rows,
			LogicalPrimaryKey: append([]string(nil), b.opts.LogicalPrimaryKey.Columns...),
			SortKey:           append([]SortKeyColumn(nil), b.opts.SortKey.Columns...),
		},
		Columns: make(map[string]ColumnPartColumn, len(b.opts.Columns)),
	}
	if omitLocatorMap {
		part.contiguousLocators = contiguousRowLocatorInfo{
			valid: true,
			base:  batch.Columns[pkColumn][0],
		}
	} else {
		part.Locators = make(map[int64]RowLocator, rows)
	}

	if err := b.buildGranulesAndLocators(part, batch, pkColumn); err != nil {
		return nil, err
	}
	if b.opts.BuildCodec == nil && len(b.opts.Columns) > 1 && rows >= 1024 && runtime.GOMAXPROCS(0) > 1 {
		numCols := len(b.opts.Columns)
		workers := runtime.GOMAXPROCS(0)
		if b.opts.BuildWorkers > 0 && b.opts.BuildWorkers < workers {
			workers = b.opts.BuildWorkers
		}
		workers = min(workers, numCols)
		if workers > 1 {
			builtCols := make([]ColumnPartColumn, numCols)
			builtDescs := make([]ColumnPartColumnDescriptor, numCols)
			builtErrs := make([]error, numCols)
			colCh := make(chan int, numCols)
			for i := 0; i < numCols; i++ {
				colCh <- i
			}
			close(colCh)
			var wg sync.WaitGroup
			wg.Add(workers)
			for w := 0; w < workers; w++ {
				go func() {
					defer wg.Done()
					local := ColumnPartBuilder{
						opts:                b.opts,
						order:               b.order,
						identityOrder:       b.identityOrder,
						rows:                b.rows,
						autoEncodingColumns: b.autoEncodingColumns,
						onAutoCodecProbe:    b.onAutoCodecProbe,
						builder:             NewGranuleBuilder(Config{}),
					}
					acquiredFloat32 := false
					if !b.identityOrder {
						defer func() {
							if acquiredFloat32 {
								putFloat32Scratch(local.float32s)
							}
						}()
					}
					for idx := range colCh {
						def := b.opts.Columns[idx]
						if !b.identityOrder && !acquiredFloat32 && (def.Type == ColumnTypeFloat32 || def.Type == ColumnTypeFloat32Vector) {
							local.float32s = getFloat32Scratch()
							acquiredFloat32 = true
						}
						builtCols[idx], builtDescs[idx], builtErrs[idx] = local.buildColumn(batch, def)
					}
				}()
			}
			wg.Wait()
			for i, def := range b.opts.Columns {
				if builtErrs[i] != nil {
					return nil, builtErrs[i]
				}
				part.Columns[def.Name] = builtCols[i]
				part.Descriptor.Columns = append(part.Descriptor.Columns, builtDescs[i])
				if b.opts.Compression.AutoCodec {
					part.Options.Columns[i].Encoding = builtCols[i].Definition.Encoding
					part.Options.Columns[i].Compression = builtCols[i].Definition.Compression
				} else if builtCols[i].Definition.Encoding != def.Encoding {
					part.Options.Columns[i].Encoding = builtCols[i].Definition.Encoding
				}
			}
		} else {
			for i, def := range b.opts.Columns {
				column, descriptor, err := b.buildColumn(batch, def)
				if err != nil {
					return nil, err
				}
				part.Columns[def.Name] = column
				part.Descriptor.Columns = append(part.Descriptor.Columns, descriptor)
				if b.opts.Compression.AutoCodec {
					part.Options.Columns[i].Encoding = column.Definition.Encoding
					part.Options.Columns[i].Compression = column.Definition.Compression
				} else if column.Definition.Encoding != def.Encoding {
					part.Options.Columns[i].Encoding = column.Definition.Encoding
				}
			}
		}
	} else {
		for i, def := range b.opts.Columns {
			column, descriptor, err := b.buildColumn(batch, def)
			if err != nil {
				return nil, err
			}
			part.Columns[def.Name] = column
			part.Descriptor.Columns = append(part.Descriptor.Columns, descriptor)
			if b.opts.Compression.AutoCodec {
				part.Options.Columns[i].Encoding = column.Definition.Encoding
				part.Options.Columns[i].Compression = column.Definition.Compression
			} else if column.Definition.Encoding != def.Encoding {
				part.Options.Columns[i].Encoding = column.Definition.Encoding
			}
		}
	}
	if err := b.buildAggregateMetadata(part, batch); err != nil {
		return nil, err
	}
	stats, err := buildColumnPartStats(part)
	if err != nil {
		return nil, err
	}
	part.ColumnStats = stats
	pruning, err := buildColumnPartPruning(part)
	if err != nil {
		return nil, err
	}
	part.PruningMetadata = pruning
	return part, nil
}

func (p *ColumnPart) LocatePrimaryID(primaryID int64) (RowLocator, bool) {
	if p.Locators == nil && p.contiguousLocators.valid {
		return p.locateContiguousPrimaryID(primaryID)
	}
	locator, ok := p.Locators[primaryID]
	return locator, ok
}

func (p *ColumnPart) locateContiguousPrimaryID(primaryID int64) (RowLocator, bool) {
	rows := p.Descriptor.RowCount
	if rows <= 0 || primaryID < p.contiguousLocators.base {
		return RowLocator{}, false
	}
	offset := uint64(primaryID - p.contiguousLocators.base)
	if offset >= uint64(rows) {
		return RowLocator{}, false
	}
	partRow := int(offset)
	granules := p.Descriptor.Granules
	if len(granules) == 0 {
		return RowLocator{}, false
	}
	if rpg := p.Options.PartPolicy.RowsPerGranule; rpg > 0 {
		idx := partRow / rpg
		if idx < len(granules) {
			g := granules[idx]
			if partRow >= g.FirstRow && partRow < g.FirstRow+g.RowCount {
				return RowLocator{
					PrimaryID:      primaryID,
					PartID:         p.Descriptor.PartID,
					PartRow:        partRow,
					GranuleOrdinal: idx,
					RowInGranule:   partRow - g.FirstRow,
				}, true
			}
		}
	}
	idx := sort.Search(len(granules), func(i int) bool {
		return granules[i].FirstRow+granules[i].RowCount > partRow
	})
	if idx >= len(granules) {
		return RowLocator{}, false
	}
	g := granules[idx]
	if partRow < g.FirstRow || partRow >= g.FirstRow+g.RowCount {
		return RowLocator{}, false
	}
	return RowLocator{
		PrimaryID:      primaryID,
		PartID:         p.Descriptor.PartID,
		PartRow:        partRow,
		GranuleOrdinal: idx,
		RowInGranule:   partRow - g.FirstRow,
	}, true
}

func (p *ColumnPart) EncodedColumnBlocks(name string) ([]EncodedGranule, error) {
	column, ok := p.Columns[name]
	if !ok {
		return nil, fmt.Errorf("typedcolumn: missing column %s", name)
	}
	out := make([]EncodedGranule, len(column.Blocks))
	for i, block := range column.Blocks {
		out[i] = block.Granule
	}
	return out, nil
}

func (p *ColumnPart) NewScanner() *ColumnPartScanner {
	return &ColumnPartScanner{part: p}
}

type ColumnPartScanner struct {
	part     *ColumnPart
	reader   GranuleReader
	values   []int64
	codes    []uint32
	bools    []bool
	nulls    []bool
	defaults []bool
	scratch  []int64
}

type ProjectedScanResult struct {
	Rows        int
	Columns     map[string][]int64
	Diagnostics PartScanDiagnostics
}

type PartScanDiagnostics struct {
	RowsScanned        int
	ColumnsProjected   int
	GranulesConsidered int
	GranulesDecoded    int
	BlocksDecoded      int
	BytesDecoded       int
}

func (s *ColumnPartScanner) ScanProjected(columns []string) (ProjectedScanResult, error) {
	return s.ScanProjectedInto(make(map[string][]int64, len(columns)), columns)
}

func (s *ColumnPartScanner) ScanProjectedInto(dst map[string][]int64, columns []string) (ProjectedScanResult, error) {
	if s.part == nil {
		return ProjectedScanResult{}, errors.New("typedcolumn: nil part scanner")
	}
	projection, err := s.validateProjection(columns)
	if err != nil {
		return ProjectedScanResult{}, err
	}
	if dst == nil {
		dst = make(map[string][]int64, len(projection))
	}
	out := ProjectedScanResult{
		Rows:    s.part.Descriptor.RowCount,
		Columns: dst,
		Diagnostics: PartScanDiagnostics{
			RowsScanned:        s.part.Descriptor.RowCount,
			ColumnsProjected:   len(projection),
			GranulesConsidered: len(s.part.Descriptor.Granules),
		},
	}
	next := make(map[string][]int64, len(projection))
	for _, name := range projection {
		values, diagnostics, err := s.scanColumnInto(name, dst[name])
		if err != nil {
			return ProjectedScanResult{}, err
		}
		next[name] = values
		if diagnostics.GranulesDecoded > out.Diagnostics.GranulesDecoded {
			out.Diagnostics.GranulesDecoded = diagnostics.GranulesDecoded
		}
		out.Diagnostics.BlocksDecoded += diagnostics.BlocksDecoded
		out.Diagnostics.BytesDecoded += diagnostics.BytesDecoded
	}
	for name := range dst {
		if _, ok := next[name]; !ok {
			delete(dst, name)
		}
	}
	for name, values := range next {
		dst[name] = values
	}
	return out, nil
}

// ScanProjectedGranulesInto scans only the blocks where keepBlock[bi] is true
// across all requested columns, packing surviving rows contiguously into dst.
// Every projected column must share identical block counts and (FirstRow, RowCount)
// boundaries for kept blocks; otherwise it falls back to ScanProjectedInto.
func (s *ColumnPartScanner) ScanProjectedGranulesInto(dst map[string][]int64, columns []string, keepBlock []bool) (ProjectedScanResult, bool, error) {
	if s.part == nil {
		return ProjectedScanResult{}, false, errors.New("typedcolumn: nil part scanner")
	}
	if len(keepBlock) == 0 {
		res, err := s.ScanProjectedInto(dst, columns)
		return res, false, err
	}
	projection, err := s.validateProjection(columns)
	if err != nil {
		return ProjectedScanResult{}, false, err
	}
	if len(projection) == 0 {
		return ProjectedScanResult{Columns: dst}, true, nil
	}
	// Verify all projected columns share identical block count and kept-block row ranges.
	firstCol, ok := s.part.Columns[projection[0]]
	if !ok || len(firstCol.Blocks) != len(keepBlock) {
		res, err := s.ScanProjectedInto(dst, columns)
		return res, false, err
	}
	keptRows := 0
	keptBlocks := 0
	for bi, keep := range keepBlock {
		if keep {
			keptRows += firstCol.Blocks[bi].Descriptor.RowCount
			keptBlocks++
		}
	}
	for _, name := range projection[1:] {
		col, ok := s.part.Columns[name]
		if !ok || len(col.Blocks) != len(keepBlock) {
			res, err := s.ScanProjectedInto(dst, columns)
			return res, false, err
		}
		for bi, keep := range keepBlock {
			if !keep {
				continue
			}
			a := firstCol.Blocks[bi].Descriptor
			b := col.Blocks[bi].Descriptor
			if a.FirstRow != b.FirstRow || a.RowCount != b.RowCount {
				res, err := s.ScanProjectedInto(dst, columns)
				return res, false, err
			}
		}
	}
	if dst == nil {
		dst = make(map[string][]int64, len(projection))
	}
	out := ProjectedScanResult{
		Rows:    keptRows,
		Columns: dst,
		Diagnostics: PartScanDiagnostics{
			RowsScanned:        keptRows,
			ColumnsProjected:   len(projection),
			GranulesConsidered: len(s.part.Descriptor.Granules),
		},
	}
	next := make(map[string][]int64, len(projection))
	for _, name := range projection {
		col := s.part.Columns[name]
		vals := dst[name]
		if cap(vals) < keptRows {
			vals = make([]int64, 0, keptRows)
		} else {
			vals = vals[:0]
		}
		var colGranules int
		for bi, keep := range keepBlock {
			if !keep {
				continue
			}
			block := col.Blocks[bi]
			decoded, err := s.decodeBlock(col.Definition, block.Granule)
			if err != nil {
				return ProjectedScanResult{}, true, err
			}
			if len(decoded) != block.Descriptor.RowCount {
				return ProjectedScanResult{}, true, fmt.Errorf("typedcolumn: block rows=%d decoded=%d", block.Descriptor.RowCount, len(decoded))
			}
			vals = append(vals, decoded...)
			out.Diagnostics.BlocksDecoded++
			out.Diagnostics.BytesDecoded += block.Granule.RawBytes
			colGranules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
		}
		if colGranules > out.Diagnostics.GranulesDecoded {
			out.Diagnostics.GranulesDecoded = colGranules
		}
		next[name] = vals
	}
	for name := range dst {
		if _, ok := next[name]; !ok {
			delete(dst, name)
		}
	}
	for name, values := range next {
		dst[name] = values
	}
	return out, true, nil
}

func (s *ColumnPartScanner) ScanProjectedRows(columns []string, rows []int) (ProjectedScanResult, error) {
	return s.ScanProjectedRowsInto(make(map[string][]int64, len(columns)), columns, rows)
}

func (s *ColumnPartScanner) ScanProjectedRowsInto(dst map[string][]int64, columns []string, rows []int) (ProjectedScanResult, error) {
	if s.part == nil {
		return ProjectedScanResult{}, errors.New("typedcolumn: nil part scanner")
	}
	if rows == nil {
		return s.ScanProjectedInto(dst, columns)
	}
	projection, err := s.validateProjection(columns)
	if err != nil {
		return ProjectedScanResult{}, err
	}
	if err := validateProjectedScanRows(rows, s.part.Descriptor.RowCount); err != nil {
		return ProjectedScanResult{}, err
	}
	if dst == nil {
		dst = make(map[string][]int64, len(projection))
	}
	out := ProjectedScanResult{
		Rows:    len(rows),
		Columns: dst,
		Diagnostics: PartScanDiagnostics{
			RowsScanned:        len(rows),
			ColumnsProjected:   len(projection),
			GranulesConsidered: len(s.part.Descriptor.Granules),
		},
	}
	next := make(map[string][]int64, len(projection))
	for _, name := range projection {
		values, diagnostics, err := s.scanColumnRowsInto(name, dst[name], rows)
		if err != nil {
			return ProjectedScanResult{}, err
		}
		next[name] = values
		if diagnostics.GranulesDecoded > out.Diagnostics.GranulesDecoded {
			out.Diagnostics.GranulesDecoded = diagnostics.GranulesDecoded
		}
		out.Diagnostics.BlocksDecoded += diagnostics.BlocksDecoded
		out.Diagnostics.BytesDecoded += diagnostics.BytesDecoded
	}
	for name := range dst {
		if _, ok := next[name]; !ok {
			delete(dst, name)
		}
	}
	for name, values := range next {
		dst[name] = values
	}
	return out, nil
}

func validateProjectedScanRows(rows []int, totalRows int) error {
	previous := -1
	for i, row := range rows {
		if row < 0 || row >= totalRows {
			return fmt.Errorf("typedcolumn: projected row[%d]=%d outside part rows=%d", i, row, totalRows)
		}
		if row <= previous {
			return fmt.Errorf("typedcolumn: projected rows must be strictly increasing at index %d (%d after %d)", i, row, previous)
		}
		previous = row
	}
	return nil
}

func (s *ColumnPartScanner) validateProjection(columns []string) ([]string, error) {
	if len(columns) == 0 {
		return nil, errors.New("typedcolumn: empty projection")
	}
	seen := make(map[string]struct{}, len(columns))
	for _, name := range columns {
		if name == "" {
			return nil, errors.New("typedcolumn: empty projection column")
		}
		if _, ok := seen[name]; ok {
			return nil, fmt.Errorf("typedcolumn: duplicate projection column %s", name)
		}
		if _, ok := s.part.Columns[name]; !ok {
			return nil, fmt.Errorf("typedcolumn: missing column %s", name)
		}
		seen[name] = struct{}{}
	}
	return columns, nil
}

func (s *ColumnPartScanner) ValueAt(locator RowLocator, columnName string) (int64, error) {
	if s.part == nil {
		return 0, errors.New("typedcolumn: nil part scanner")
	}
	if locator.PartID != s.part.Descriptor.PartID {
		return 0, fmt.Errorf("typedcolumn: locator part=%d want %d", locator.PartID, s.part.Descriptor.PartID)
	}
	column, ok := s.part.Columns[columnName]
	if !ok {
		return 0, fmt.Errorf("typedcolumn: missing column %s", columnName)
	}
	for _, block := range column.Blocks {
		if locator.PartRow < block.Descriptor.FirstRow || locator.PartRow >= block.Descriptor.FirstRow+block.Descriptor.RowCount {
			continue
		}
		values, err := s.decodeBlock(column.Definition, block.Granule)
		if err != nil {
			return 0, err
		}
		return values[locator.PartRow-block.Descriptor.FirstRow], nil
	}
	return 0, fmt.Errorf("typedcolumn: locator row %d outside column %s", locator.PartRow, columnName)
}

func (s *ColumnPartScanner) scanColumn(name string) ([]int64, PartScanDiagnostics, error) {
	return s.scanColumnInto(name, nil)
}

func (s *ColumnPartScanner) scanColumnInto(name string, dst []int64) ([]int64, PartScanDiagnostics, error) {
	column, ok := s.part.Columns[name]
	if !ok {
		return nil, PartScanDiagnostics{}, fmt.Errorf("typedcolumn: missing column %s", name)
	}
	out := ensureInt64Len(dst[:0], s.part.Descriptor.RowCount)
	var diagnostics PartScanDiagnostics
	granulesDecoded, err := countGranulesCoveredByBlocks(column.Blocks)
	if err != nil {
		return nil, diagnostics, fmt.Errorf("typedcolumn: column %s: %w", name, err)
	}
	diagnostics.GranulesDecoded = granulesDecoded
	for _, block := range column.Blocks {
		values, err := s.decodeBlock(column.Definition, block.Granule)
		if err != nil {
			return nil, diagnostics, err
		}
		if len(values) != block.Descriptor.RowCount {
			return nil, diagnostics, fmt.Errorf("typedcolumn: block rows=%d decoded=%d", block.Descriptor.RowCount, len(values))
		}
		copy(out[block.Descriptor.FirstRow:block.Descriptor.FirstRow+block.Descriptor.RowCount], values)
		diagnostics.BlocksDecoded++
		diagnostics.BytesDecoded += block.Granule.RawBytes
	}
	return out, diagnostics, nil
}

func (s *ColumnPartScanner) scanColumnRowsInto(name string, dst []int64, rows []int) ([]int64, PartScanDiagnostics, error) {
	column, ok := s.part.Columns[name]
	if !ok {
		return nil, PartScanDiagnostics{}, fmt.Errorf("typedcolumn: missing column %s", name)
	}
	if len(rows) == 0 {
		return dst[:0], PartScanDiagnostics{}, nil
	}
	if rows[0] < 0 || rows[len(rows)-1] >= s.part.Descriptor.RowCount {
		return nil, PartScanDiagnostics{}, fmt.Errorf("typedcolumn: visible row range [%d,%d] outside part rows=%d", rows[0], rows[len(rows)-1], s.part.Descriptor.RowCount)
	}
	out := dst[:0]
	if cap(out) < len(rows) {
		out = make([]int64, 0, len(rows))
	}
	var diagnostics PartScanDiagnostics
	coveredStart := -1
	coveredEnd := -1
	prevFirstGranule := -1
	rowIndex := 0
	for _, block := range column.Blocks {
		first := block.Descriptor.FirstRow
		limit := first + block.Descriptor.RowCount
		for rowIndex < len(rows) && rows[rowIndex] < first {
			return nil, diagnostics, fmt.Errorf("typedcolumn: visible row %d before block %d first row %d", rows[rowIndex], block.Descriptor.CodecBlockOrdinal, first)
		}
		start := rowIndex
		for rowIndex < len(rows) && rows[rowIndex] < limit {
			rowIndex++
		}
		if start == rowIndex {
			continue
		}
		values, err := s.decodeBlock(column.Definition, block.Granule)
		if err != nil {
			return nil, diagnostics, err
		}
		if len(values) != block.Descriptor.RowCount {
			return nil, diagnostics, fmt.Errorf("typedcolumn: block rows=%d decoded=%d", block.Descriptor.RowCount, len(values))
		}
		for _, row := range rows[start:rowIndex] {
			out = append(out, values[row-first])
		}
		diagnostics.BlocksDecoded++
		diagnostics.BytesDecoded += block.Granule.RawBytes
		if block.Descriptor.FirstGranule < 0 || block.Descriptor.LastGranule < block.Descriptor.FirstGranule {
			return nil, diagnostics, fmt.Errorf("typedcolumn: invalid granule range %d..%d", block.Descriptor.FirstGranule, block.Descriptor.LastGranule)
		}
		if prevFirstGranule >= 0 && block.Descriptor.FirstGranule < prevFirstGranule {
			return nil, diagnostics, fmt.Errorf("typedcolumn: granule ranges out of order: %d after %d", block.Descriptor.FirstGranule, prevFirstGranule)
		}
		prevFirstGranule = block.Descriptor.FirstGranule
		coveredStart, coveredEnd = extendGranuleCoverage(coveredStart, coveredEnd, block.Descriptor.FirstGranule, block.Descriptor.LastGranule, &diagnostics.GranulesDecoded)
	}
	if coveredStart >= 0 {
		diagnostics.GranulesDecoded += coveredEnd - coveredStart + 1
	}
	if rowIndex != len(rows) {
		return nil, diagnostics, fmt.Errorf("typedcolumn: %d visible rows outside column %s blocks", len(rows)-rowIndex, name)
	}
	diagnostics.RowsScanned = len(rows)
	return out, diagnostics, nil
}

func extendGranuleCoverage(coveredStart, coveredEnd, first, last int, total *int) (int, int) {
	if coveredStart < 0 {
		return first, last
	}
	if first <= coveredEnd+1 {
		if last > coveredEnd {
			coveredEnd = last
		}
		return coveredStart, coveredEnd
	}
	*total += coveredEnd - coveredStart + 1
	return first, last
}

func countGranulesCoveredByBlocks(blocks []ColumnBlock) (int, error) {
	total := 0
	coveredStart := -1
	coveredEnd := -1
	prevFirst := -1
	for _, block := range blocks {
		first := block.Descriptor.FirstGranule
		last := block.Descriptor.LastGranule
		if first < 0 || last < first {
			return 0, fmt.Errorf("invalid granule range %d..%d", first, last)
		}
		if prevFirst >= 0 && first < prevFirst {
			return 0, fmt.Errorf("granule ranges out of order: %d after %d", first, prevFirst)
		}
		prevFirst = first
		if coveredStart < 0 {
			coveredStart = first
			coveredEnd = last
			continue
		}
		if first <= coveredEnd+1 {
			if last > coveredEnd {
				coveredEnd = last
			}
			continue
		}
		total += coveredEnd - coveredStart + 1
		coveredStart = first
		coveredEnd = last
	}
	if coveredStart >= 0 {
		total += coveredEnd - coveredStart + 1
	}
	return total, nil
}

func (s *ColumnPartScanner) decodeBlock(def ColumnDefinition, g EncodedGranule) ([]int64, error) {
	if g.Encoding == EncodingNullableInt64 {
		values, nulls, defaults, err := s.reader.DecodeNullableInt64Into(s.values[:0], s.nulls[:0], s.defaults[:0], g)
		if err != nil {
			return nil, err
		}
		s.values, s.nulls, s.defaults = values, nulls, defaults
		return values, validateNullableDecodedCarrierValues(def.Type, values)
	}
	switch def.Type {
	case ColumnTypeInt64:
		values, err := s.reader.DecodeInt64Into(s.values[:0], g)
		if err != nil {
			return nil, err
		}
		s.values = values
		return values, nil
	case ColumnTypeLowCardinalityCode:
		codes, err := decodeLowCardinalityBlockCodes(&s.reader, s.codes[:0], def, g)
		if err != nil {
			return nil, err
		}
		s.codes = codes
		s.scratch = ensureInt64Len(s.scratch[:0], len(codes))
		for i, code := range codes {
			s.scratch[i] = int64(code)
		}
		return s.scratch, nil
	case ColumnTypeBool:
		values, err := s.reader.DecodeBoolInto(s.bools[:0], g)
		if err != nil {
			return nil, err
		}
		s.bools = values
		s.scratch = ensureInt64Len(s.scratch[:0], len(values))
		for i, v := range values {
			if v {
				s.scratch[i] = 1
			} else {
				s.scratch[i] = 0
			}
		}
		return s.scratch, nil
	case ColumnTypeInt8, ColumnTypeUint8, ColumnTypeInt16, ColumnTypeUint16, ColumnTypeInt32, ColumnTypeUint32:
		values, err := s.reader.DecodeIntegerAsInt64Into(s.scratch[:0], def.Type, g)
		if err != nil {
			return nil, err
		}
		s.scratch = values
		return values, nil
	default:
		return nil, fmt.Errorf("typedcolumn: unsupported column type %s", def.Type)
	}
}

func validateLowCardinalityGranuleMinMax(name string, cardinality uint32, g EncodedGranule) error {
	if !g.HasMinMax {
		return nil
	}
	if g.Min < 0 || g.Max < 0 || g.Min > g.Max || uint64(g.Max) >= uint64(cardinality) {
		return fmt.Errorf("typedcolumn: low-cardinality column %s granule minmax [%d,%d] outside cardinality %d", name, g.Min, g.Max, cardinality)
	}
	return nil
}

func decodeLowCardinalityBlockCodes(r *GranuleReader, dst []uint32, def ColumnDefinition, g EncodedGranule) ([]uint32, error) {
	if def.Cardinality == 0 {
		return r.DecodeUint32CodesInto(dst, g)
	}
	if err := validateLowCardinalityGranuleMinMax(def.Name, def.Cardinality, g); err != nil {
		return nil, err
	}
	switch g.Encoding {
	case EncodingLowCardinalityUint32:
		raw, err := r.decompressPayload(g)
		if err != nil {
			return nil, err
		}
		header, err := parseUint32CodesHeader(raw, g.Rows)
		if err != nil {
			return nil, err
		}
		if header.cardinality > def.Cardinality {
			return nil, fmt.Errorf("typedcolumn: low-cardinality column %s granule header cardinality %d exceeds column cardinality %d", def.Name, header.cardinality, def.Cardinality)
		}
		out := ensureUint32Len(dst, g.Rows)
		maxCode := unpackUint32Codes(out, header.data, header.width)
		if maxCode >= header.cardinality || maxCode >= def.Cardinality {
			for _, code := range out {
				if code >= header.cardinality {
					return nil, fmt.Errorf("typedcolumn: code %d outside cardinality %d", code, header.cardinality)
				}
				if code >= def.Cardinality {
					return nil, fmt.Errorf("typedcolumn: low-cardinality column %s code %d outside cardinality %d", def.Name, code, def.Cardinality)
				}
			}
		}
		return out, nil
	case EncodingUint32PFOR:
		raw, err := r.decompressPayload(g)
		if err != nil {
			return nil, err
		}
		out, headerCardinality, err := DecodeUint32PFORInto(dst, raw, g.Rows)
		if err != nil {
			return nil, err
		}
		if headerCardinality > def.Cardinality {
			return nil, fmt.Errorf("typedcolumn: low-cardinality column %s granule header cardinality %d exceeds column cardinality %d", def.Name, headerCardinality, def.Cardinality)
		}
		// DecodeUint32PFORInto already guarantees every decoded code < headerCardinality
		// on every chunk, and headerCardinality <= def.Cardinality.
		return out, nil
	default:
		codes, err := r.DecodeUint32CodesInto(dst, g)
		if err != nil {
			return nil, err
		}
		for _, code := range codes {
			if code >= def.Cardinality {
				return nil, fmt.Errorf("typedcolumn: low-cardinality column %s code %d outside cardinality %d", def.Name, code, def.Cardinality)
			}
		}
		return codes, nil
	}
}

func normalizeOptions(opts Options) (Options, error) {
	opts.Columns = append([]ColumnDefinition(nil), opts.Columns...)
	opts.LogicalPrimaryKey.Columns = append([]string(nil), opts.LogicalPrimaryKey.Columns...)
	opts.SortKey.Columns = append([]SortKeyColumn(nil), opts.SortKey.Columns...)
	if opts.SchemaVersion == 0 {
		opts.SchemaVersion = 1
	}
	if opts.SchemaMode == "" {
		opts.SchemaMode = ColumnSchemaFixed
	}
	if opts.SchemaMode != ColumnSchemaFixed {
		return Options{}, fmt.Errorf("typedcolumn: unsupported schema mode %s", opts.SchemaMode)
	}
	var err error
	if opts.PartPolicy.AdaptiveMarkSizing.Enabled {
		opts.PartPolicy.AdaptiveMarkSizing, err = NormalizeColumnAdaptiveMarkSizing(opts.PartPolicy.AdaptiveMarkSizing, opts.PartPolicy.RowsPerGranule)
		if err != nil {
			return Options{}, err
		}
		opts.PartPolicy.RowsPerGranule = opts.PartPolicy.AdaptiveMarkSizing.MaxRows
	} else {
		if opts.PartPolicy.RowsPerGranule == 0 {
			opts.PartPolicy.RowsPerGranule = DefaultRowsPerGranule
		}
		if opts.PartPolicy.RowsPerGranule <= 0 {
			return Options{}, fmt.Errorf("typedcolumn: invalid rows per granule %d", opts.PartPolicy.RowsPerGranule)
		}
	}
	if opts.PartPolicy.DefaultCodecBlockRows < 0 {
		return Options{}, fmt.Errorf("typedcolumn: invalid default codec block rows %d", opts.PartPolicy.DefaultCodecBlockRows)
	}
	if err := validateCompression(opts.Compression.Default); err != nil {
		return Options{}, fmt.Errorf("typedcolumn: unsupported default compression %s", opts.Compression.Default)
	}
	if opts.Compression.AutoCodec {
		if _, err := normalizeAutoCodecOptions(opts.Compression.AutoCodecOptions); err != nil {
			return Options{}, err
		}
	}
	if len(opts.LogicalPrimaryKey.Columns) != 1 {
		return Options{}, fmt.Errorf("typedcolumn: engine requires exactly one logical primary key column, got %d", len(opts.LogicalPrimaryKey.Columns))
	}
	if len(opts.SortKey.Columns) == 0 {
		opts.SortKey.Columns = []SortKeyColumn{{Column: opts.LogicalPrimaryKey.Columns[0]}}
	}
	if len(opts.Columns) == 0 {
		return Options{}, errors.New("typedcolumn: no declared columns")
	}
	defaultCompression := opts.Compression.Default
	if opts.Compression.AutoCodec {
		defaultCompression = CompressionNone
	}
	cols := make([]ColumnDefinition, len(opts.Columns))
	copy(cols, opts.Columns)
	opts.Columns = cols
	seen := make(map[string]struct{}, len(opts.Columns))
	columnsByName := make(map[string]ColumnDefinition, len(opts.Columns))
	for i := range opts.Columns {
		def, err := normalizeColumnDefinition(opts.Columns[i], defaultCompression)
		if err != nil {
			return Options{}, err
		}
		if _, ok := seen[def.Name]; ok {
			return Options{}, fmt.Errorf("typedcolumn: duplicate column %s", def.Name)
		}
		seen[def.Name] = struct{}{}
		columnsByName[def.Name] = def
		opts.Columns[i] = def
	}
	primaryKeyDefinition, ok := columnsByName[opts.LogicalPrimaryKey.Columns[0]]
	if !ok {
		return Options{}, fmt.Errorf("typedcolumn: logical primary key column %s is not declared", opts.LogicalPrimaryKey.Columns[0])
	}
	if !isInt64SortCarrier(primaryKeyDefinition.Type) {
		return Options{}, fmt.Errorf("typedcolumn: logical primary key column %s type=%s is not scalar/int64 sort carrier", opts.LogicalPrimaryKey.Columns[0], primaryKeyDefinition.Type)
	}
	for i := range opts.SortKey.Columns {
		c := &opts.SortKey.Columns[i]
		if c.Column == "" {
			return Options{}, fmt.Errorf("typedcolumn: empty sort key column at %d", i)
		}
		def, ok := columnsByName[c.Column]
		if !ok {
			return Options{}, fmt.Errorf("typedcolumn: sort key column %s is not declared", c.Column)
		}
		if !isInt64SortCarrier(def.Type) {
			return Options{}, fmt.Errorf("typedcolumn: sort key column %s type=%s is not scalar/int64 sort carrier", c.Column, def.Type)
		}
		if c.Direction == "" {
			c.Direction = SortKeyAsc
		}
		if c.Direction != SortKeyAsc && c.Direction != SortKeyDesc {
			return Options{}, fmt.Errorf("typedcolumn: unsupported sort direction %s", c.Direction)
		}
		if c.Nulls != SortKeyNullsDefault && c.Nulls != SortKeyNullsFirst && c.Nulls != SortKeyNullsLast {
			return Options{}, fmt.Errorf("typedcolumn: unsupported null order %s", c.Nulls)
		}
	}
	seenMetadata := make(map[string]struct{}, len(opts.AggregateMetadata))
	for i := range opts.AggregateMetadata {
		def, err := normalizeAggregateMetadataDefinition(opts.AggregateMetadata[i], columnsByName)
		if err != nil {
			return Options{}, err
		}
		if _, ok := seenMetadata[def.Name]; ok {
			return Options{}, fmt.Errorf("typedcolumn: duplicate aggregate metadata %s", def.Name)
		}
		seenMetadata[def.Name] = struct{}{}
		opts.AggregateMetadata[i] = def
	}
	return opts, nil
}

func normalizeColumnDefinition(def ColumnDefinition, defaultCompression Compression) (ColumnDefinition, error) {
	if def.Name == "" {
		return ColumnDefinition{}, errors.New("typedcolumn: empty column name")
	}
	if def.Type == "" {
		def.Type = ColumnTypeInt64
	}
	if def.CodecBlockRows < 0 {
		return ColumnDefinition{}, fmt.Errorf("typedcolumn: invalid codec block rows %d for %s", def.CodecBlockRows, def.Name)
	}
	if !def.CompressionSet && def.Compression == CompressionNone && defaultCompression != CompressionNone {
		def.Compression = defaultCompression
	}
	if err := validateCompression(def.Compression); err != nil {
		return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported compression %s for %s", def.Compression, def.Name)
	}
	switch def.Type {
	case ColumnTypeInt64:
		if def.Encoding == 0 {
			def.Encoding = EncodingDeltaVarint
		}
		if def.Encoding != EncodingRawInt64 && def.Encoding != EncodingDeltaVarint && def.Encoding != EncodingDoubleDeltaVarint && def.Encoding != EncodingDeltaBitpack && def.Encoding != EncodingFORBitpack && def.Encoding != EncodingInt64RLE && def.Encoding != EncodingPCO && def.Encoding != EncodingNullableInt64 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported int64 encoding %s for %s", def.Encoding, def.Name)
		}
	case ColumnTypeLowCardinalityCode:
		if def.Encoding == 0 {
			def.Encoding = EncodingLowCardinalityUint32
		}
		if def.Encoding != EncodingLowCardinalityUint32 && def.Encoding != EncodingUint32PFOR && def.Encoding != EncodingNullableInt64 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported low-cardinality encoding %s for %s", def.Encoding, def.Name)
		}
	case ColumnTypeBool:
		if def.Encoding == 0 {
			def.Encoding = EncodingBoolBitpackRLE
		}
		if def.Encoding != EncodingBoolBitpackRLE && def.Encoding != EncodingNullableInt64 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported bool encoding %s for %s", def.Encoding, def.Name)
		}
	case ColumnTypeFloat32:
		if def.Encoding == 0 {
			def.Encoding = EncodingRawFloat32
		}
		if def.Encoding != EncodingRawFloat32 && def.Encoding != EncodingPCO {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported float32 encoding %s for %s", def.Encoding, def.Name)
		}
	case ColumnTypeFloat64:
		if def.Encoding == 0 {
			def.Encoding = EncodingRawFloat64
		}
		if def.Encoding != EncodingRawFloat64 && def.Encoding != EncodingPCO {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported float64 encoding %s for %s", def.Encoding, def.Name)
		}
	case ColumnTypeInt8, ColumnTypeUint8, ColumnTypeInt16, ColumnTypeUint16, ColumnTypeInt32, ColumnTypeUint32, ColumnTypeUint64, ColumnTypeFloat16, ColumnTypeBFloat16:
		want := rawScalarEncodingForColumnType(def.Type)
		if want == 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported scalar column type %s for %s", def.Type, def.Name)
		}
		if def.Encoding == 0 {
			def.Encoding = want
		}
		pcoAllowed := def.Encoding == EncodingPCO && (def.Type == ColumnTypeInt32 || def.Type == ColumnTypeUint32 || def.Type == ColumnTypeUint64)
		if def.Encoding != want && !pcoAllowed {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported %s encoding %s for %s", def.Type, def.Encoding, def.Name)
		}
		if def.FixedWidthElements != 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: %s column %s requires fixed_width_elements=0", def.Type, def.Name)
		}
	case ColumnTypeFloat32Vector:
		if def.FixedWidthElements <= 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: float32_vector column %s requires positive fixed-width elements", def.Name)
		}
		if def.BitsPerElement != 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: float32_vector column %s requires bits_per_element=0", def.Name)
		}
		if def.Encoding == 0 {
			def.Encoding = EncodingRawFloat32Vector
		}
		if def.Encoding != EncodingRawFloat32Vector && def.Encoding != EncodingByteSplitFloat32Vector {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported float32_vector encoding %s for %s", def.Encoding, def.Name)
		}
		if def.Encoding == EncodingByteSplitFloat32Vector {
			if err := validateByteSplitVectorCompression(def.Compression); err != nil {
				return ColumnDefinition{}, fmt.Errorf("typedcolumn: %w for %s", err, def.Name)
			}
		} else if def.Compression != CompressionNone {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: float32_vector column %s requires uncompressed dense sections", def.Name)
		}
	case ColumnTypeUint8Vector, ColumnTypeInt8Vector, ColumnTypeUint16Vector, ColumnTypeInt16Vector, ColumnTypeUint32Vector, ColumnTypeInt32Vector, ColumnTypeUint64Vector, ColumnTypeInt64Vector, ColumnTypeFloat16Vector, ColumnTypeBFloat16Vector, ColumnTypeFloat64Vector:
		if def.FixedWidthElements <= 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: dense vector column %s type=%s requires positive fixed-width elements", def.Name, def.Type)
		}
		if def.BitsPerElement != 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: dense vector column %s type=%s requires bits_per_element=0", def.Name, def.Type)
		}
		wantEncoding, ok := DenseFixedWidthVectorEncoding(def.Type)
		if !ok || wantEncoding == EncodingRawFloat32Vector {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported dense vector type %s for %s", def.Type, def.Name)
		}
		if def.Encoding == 0 {
			def.Encoding = wantEncoding
		}
		byteSplitEnc, hasByteSplit := ByteSplitVectorEncoding(def.Type)
		isByteSplit := hasByteSplit && def.Encoding == byteSplitEnc
		if def.Encoding != wantEncoding && !isByteSplit {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported dense vector encoding %s for %s type=%s want %s", def.Encoding, def.Name, def.Type, wantEncoding)
		}
		if isByteSplit {
			if err := validateByteSplitVectorCompression(def.Compression); err != nil {
				return ColumnDefinition{}, fmt.Errorf("typedcolumn: %w for %s type=%s", err, def.Name, def.Type)
			}
		} else if def.Compression != CompressionNone {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: dense vector column %s type=%s requires uncompressed dense sections", def.Name, def.Type)
		}
	case ColumnTypeFixedBytes:
		if def.FixedWidthElements <= 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: fixed_bytes column %s requires positive bytes_per_row/fixed-width elements", def.Name)
		}
		if def.BitsPerElement != 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: fixed_bytes column %s requires bits_per_element=0", def.Name)
		}
		if def.Encoding == 0 {
			def.Encoding = EncodingRawFixedBytes
		}
		if def.Encoding != EncodingRawFixedBytes {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported fixed_bytes encoding %s for %s", def.Encoding, def.Name)
		}
		if def.Compression != CompressionNone {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: fixed_bytes column %s requires uncompressed raw sections", def.Name)
		}
	case ColumnTypePackedBitVector, ColumnTypePackedUint2Vector, ColumnTypePackedUint4Vector:
		bitsPerElement, ok := PackedUintVectorBits(def.Type)
		if !ok {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported packed_uint vector type %s for %s", def.Type, def.Name)
		}
		if def.FixedWidthElements <= 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: packed_uint vector column %s type=%s requires positive fixed-width elements", def.Name, def.Type)
		}
		if def.BitsPerElement == 0 {
			def.BitsPerElement = bitsPerElement
		}
		if def.BitsPerElement != bitsPerElement {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: packed_uint vector column %s type=%s bits_per_element=%d want %d", def.Name, def.Type, def.BitsPerElement, bitsPerElement)
		}
		wantEncoding, _ := PackedUintVectorEncoding(def.Type)
		if def.Encoding == 0 {
			def.Encoding = wantEncoding
		}
		if def.Encoding != wantEncoding {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported packed_uint vector encoding %s for %s type=%s want %s", def.Encoding, def.Name, def.Type, wantEncoding)
		}
		if def.Compression != CompressionNone {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: packed_uint vector column %s type=%s requires uncompressed raw sections", def.Name, def.Type)
		}
	case ColumnTypeUint32List:
		if def.Encoding == 0 {
			def.Encoding = EncodingRawUint32OffsetsList
		}
		if def.Encoding != EncodingRawUint32OffsetsList {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported uint32_list encoding %s for %s", def.Encoding, def.Name)
		}
		if def.FixedWidthElements != 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: uint32_list column %s requires fixed-width elements=0", def.Name)
		}
		if def.BitsPerElement != 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: uint32_list column %s requires bits_per_element=0", def.Name)
		}
		if def.Compression != CompressionNone {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: uint32_list column %s requires uncompressed offsets-list sections", def.Name)
		}
	case ColumnTypeStringList:
		if def.Encoding == 0 {
			def.Encoding = EncodingRawUint32OffsetsList
		}
		if def.Encoding != EncodingRawUint32OffsetsList {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported string_list encoding %s for %s", def.Encoding, def.Name)
		}
		if def.FixedWidthElements != 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: string_list column %s requires fixed-width elements=0", def.Name)
		}
		if def.BitsPerElement != 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: string_list column %s requires bits_per_element=0", def.Name)
		}
		if def.Cardinality > maxCodeCardinality {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: string_list column %s cardinality %d exceeds cap %d", def.Name, def.Cardinality, maxCodeCardinality)
		}
		if def.Compression != CompressionNone {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: string_list column %s requires uncompressed offsets-list sections", def.Name)
		}
	case ColumnTypeBytes:
		if def.Encoding == 0 {
			def.Encoding = EncodingRawBytesOffsets
		}
		if def.Encoding != EncodingRawBytesOffsets {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported bytes encoding %s for %s", def.Encoding, def.Name)
		}
		if def.FixedWidthElements != 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: bytes column %s requires fixed-width elements=0", def.Name)
		}
		if def.BitsPerElement != 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: bytes column %s requires bits_per_element=0", def.Name)
		}
		if def.Compression != CompressionNone {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: bytes column %s requires uncompressed offsets sections", def.Name)
		}
	case ColumnTypeAdjacencyList:
		if def.BitsPerElement != 0 {
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: adjacency_list column %s requires bits_per_element=0", def.Name)
		}
		if def.Encoding == 0 {
			def.Encoding = EncodingRawUint32Dense
		}
		switch def.Encoding {
		case EncodingRawUint32Dense:
			if def.FixedWidthElements <= 0 {
				return ColumnDefinition{}, fmt.Errorf("typedcolumn: adjacency_list column %s requires positive fixed-width elements", def.Name)
			}
			if def.Compression != CompressionNone {
				return ColumnDefinition{}, fmt.Errorf("typedcolumn: adjacency_list column %s requires uncompressed dense sections", def.Name)
			}
		case EncodingRawUint32OffsetsList:
			if def.FixedWidthElements != 0 {
				return ColumnDefinition{}, fmt.Errorf("typedcolumn: adjacency_list column %s raw_uint32_offsets_list requires fixed-width elements=0", def.Name)
			}
			if def.Compression != CompressionNone {
				return ColumnDefinition{}, fmt.Errorf("typedcolumn: adjacency_list column %s requires uncompressed offsets-list sections", def.Name)
			}
		default:
			return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported adjacency_list encoding %s for %s", def.Encoding, def.Name)
		}
	default:
		return ColumnDefinition{}, fmt.Errorf("typedcolumn: unsupported column type %s for %s", def.Type, def.Name)
	}
	if !IsDenseFixedWidthVectorColumnType(def.Type) && !IsPackedUintVectorColumnType(def.Type) && def.Type != ColumnTypeFixedBytes && def.Type != ColumnTypeAdjacencyList && def.Type != ColumnTypeUint32List && def.Type != ColumnTypeStringList && def.Type != ColumnTypeBytes && def.FixedWidthElements != 0 {
		return ColumnDefinition{}, fmt.Errorf("typedcolumn: scalar column %s has fixed-width elements=%d", def.Name, def.FixedWidthElements)
	}
	if !IsPackedUintVectorColumnType(def.Type) && def.BitsPerElement != 0 {
		return ColumnDefinition{}, fmt.Errorf("typedcolumn: column %s type=%s has bits_per_element=%d", def.Name, def.Type, def.BitsPerElement)
	}
	return def, nil
}

func validateCompression(compression Compression) error {
	switch compression {
	case CompressionNone, CompressionSnappy, CompressionLZ4, CompressionZSTD, CompressionMinLZ:
		return nil
	default:
		return fmt.Errorf("typedcolumn: unsupported compression %s", compression)
	}
}

func validateBatch(batch Batch, defs []ColumnDefinition) (int, error) {
	declared := make(map[string]ColumnDefinition, len(defs))
	nullableDeclared := make(map[string]struct{}, len(defs))
	rows := batch.Rows
	for _, def := range defs {
		declared[def.Name] = def
		switch def.Type {
		case ColumnTypeFloat32:
			values, ok := batch.Float32Columns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing float32 column %s", def.Name)
			}
			if rows == 0 {
				rows = len(values)
			}
			if len(values) != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, len(values), rows)
			}
		case ColumnTypeFloat64:
			values, ok := batch.Float64Columns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing float64 column %s", def.Name)
			}
			if rows == 0 {
				rows = len(values)
			}
			if len(values) != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, len(values), rows)
			}
		case ColumnTypeInt8:
			values, ok := batch.Int8Columns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing int8 column %s", def.Name)
			}
			if rows == 0 {
				rows = len(values)
			}
			if len(values) != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, len(values), rows)
			}
		case ColumnTypeUint8:
			values, ok := batch.Uint8Columns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing uint8 column %s", def.Name)
			}
			if rows == 0 {
				rows = len(values)
			}
			if len(values) != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, len(values), rows)
			}
		case ColumnTypeInt16:
			values, ok := batch.Int16Columns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing int16 column %s", def.Name)
			}
			if rows == 0 {
				rows = len(values)
			}
			if len(values) != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, len(values), rows)
			}
		case ColumnTypeUint16:
			values, ok := batch.Uint16Columns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing uint16 column %s", def.Name)
			}
			if rows == 0 {
				rows = len(values)
			}
			if len(values) != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, len(values), rows)
			}
		case ColumnTypeInt32:
			values, ok := batch.Int32Columns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing int32 column %s", def.Name)
			}
			if rows == 0 {
				rows = len(values)
			}
			if len(values) != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, len(values), rows)
			}
		case ColumnTypeUint32:
			values, ok := batch.Uint32Columns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing uint32 column %s", def.Name)
			}
			if rows == 0 {
				rows = len(values)
			}
			if len(values) != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, len(values), rows)
			}
		case ColumnTypeUint64:
			values, ok := batch.Uint64Columns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing uint64 column %s", def.Name)
			}
			if rows == 0 {
				rows = len(values)
			}
			if len(values) != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, len(values), rows)
			}
		case ColumnTypeFloat16:
			values, ok := batch.Float16Columns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing float16 column %s", def.Name)
			}
			if rows == 0 {
				rows = len(values)
			}
			if len(values) != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, len(values), rows)
			}
		case ColumnTypeBFloat16:
			values, ok := batch.BFloat16Columns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing bfloat16 column %s", def.Name)
			}
			if rows == 0 {
				rows = len(values)
			}
			if len(values) != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, len(values), rows)
			}
		case ColumnTypeFloat32Vector:
			values, ok := batch.Float32Vectors[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing float32_vector column %s", def.Name)
			}
			columnRows, err := denseRowsForValues(len(values), def.FixedWidthElements, def.Name)
			if err != nil {
				return 0, err
			}
			if rows == 0 {
				rows = columnRows
			}
			if columnRows != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, columnRows, rows)
			}
		case ColumnTypeUint8Vector, ColumnTypeInt8Vector, ColumnTypeUint16Vector, ColumnTypeInt16Vector, ColumnTypeUint32Vector, ColumnTypeInt32Vector, ColumnTypeUint64Vector, ColumnTypeInt64Vector, ColumnTypeFloat16Vector, ColumnTypeBFloat16Vector, ColumnTypeFloat64Vector:
			values, ok := batch.DenseFixedWidthVectors[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing dense vector column %s", def.Name)
			}
			elementWidth, ok := DenseFixedWidthVectorElementWidth(def.Type)
			if !ok || elementWidth == 0 {
				return 0, fmt.Errorf("typedcolumn: unsupported dense vector type %s", def.Type)
			}
			if values.ElementsPerRow != def.FixedWidthElements || values.ElementWidthBytes != elementWidth {
				return 0, fmt.Errorf("typedcolumn: dense vector column %s metadata elements_per_row=%d width=%d want elements_per_row=%d width=%d", def.Name, values.ElementsPerRow, values.ElementWidthBytes, def.FixedWidthElements, elementWidth)
			}
			if err := validateRawDenseFixedWidth(values, def.Name); err != nil {
				return 0, err
			}
			if rows == 0 {
				rows = values.Rows
			}
			if values.Rows != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, values.Rows, rows)
			}
		case ColumnTypeFixedBytes:
			values, ok := batch.FixedBytesColumns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing fixed_bytes column %s", def.Name)
			}
			if values.BytesPerRow != def.FixedWidthElements {
				return 0, fmt.Errorf("typedcolumn: fixed_bytes column %s bytes_per_row=%d want %d", def.Name, values.BytesPerRow, def.FixedWidthElements)
			}
			if err := values.Validate(); err != nil {
				return 0, fmt.Errorf("typedcolumn: column %s: %w", def.Name, err)
			}
			if rows == 0 {
				rows = values.Rows
			}
			if values.Rows != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, values.Rows, rows)
			}
		case ColumnTypePackedBitVector, ColumnTypePackedUint2Vector, ColumnTypePackedUint4Vector:
			values, ok := batch.PackedUintColumns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing packed_uint column %s", def.Name)
			}
			bitsPerElement, _ := PackedUintVectorBits(def.Type)
			if values.ElementsPerRow != def.FixedWidthElements || values.BitsPerElement != bitsPerElement {
				return 0, fmt.Errorf("typedcolumn: packed_uint column %s metadata elements_per_row=%d bits=%d want elements_per_row=%d bits=%d", def.Name, values.ElementsPerRow, values.BitsPerElement, def.FixedWidthElements, bitsPerElement)
			}
			if err := values.Validate(); err != nil {
				return 0, fmt.Errorf("typedcolumn: column %s: %w", def.Name, err)
			}
			if rows == 0 {
				rows = values.Rows
			}
			if values.Rows != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, values.Rows, rows)
			}
		case ColumnTypeUint32List, ColumnTypeStringList:
			list, ok := batch.Uint32OffsetsLists[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing %s offsets-list column %s", def.Type, def.Name)
			}
			if err := ValidateRawUint32OffsetsListShape(list.Rows, list.Offsets, uint64(len(list.Values))); err != nil {
				return 0, fmt.Errorf("typedcolumn: column %s: %w", def.Name, err)
			}
			if def.Type == ColumnTypeStringList {
				if def.Cardinality == 0 {
					if len(list.Values) != 0 {
						return 0, fmt.Errorf("typedcolumn: string_list column %s has %d codes with cardinality 0", def.Name, len(list.Values))
					}
				} else {
					for idx, code := range list.Values {
						if code >= def.Cardinality {
							return 0, fmt.Errorf("typedcolumn: string_list column %s code[%d]=%d outside cardinality %d", def.Name, idx, code, def.Cardinality)
						}
					}
				}
			}
			columnRows := list.Rows
			if rows == 0 {
				rows = columnRows
			}
			if columnRows != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, columnRows, rows)
			}
		case ColumnTypeBytes:
			bytesColumn, ok := batch.BytesColumns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing bytes offsets column %s", def.Name)
			}
			if err := ValidateRawBytesOffsetsShape(bytesColumn.Rows, bytesColumn.Offsets, uint64(len(bytesColumn.Values))); err != nil {
				return 0, fmt.Errorf("typedcolumn: column %s: %w", def.Name, err)
			}
			columnRows := bytesColumn.Rows
			if rows == 0 {
				rows = columnRows
			}
			if columnRows != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, columnRows, rows)
			}
		case ColumnTypeAdjacencyList:
			var columnRows int
			switch def.Encoding {
			case EncodingRawUint32OffsetsList:
				list, ok := batch.Uint32OffsetsLists[def.Name]
				if !ok {
					return 0, fmt.Errorf("typedcolumn: missing adjacency_list offsets-list column %s", def.Name)
				}
				if err := ValidateRawUint32OffsetsListShape(list.Rows, list.Offsets, uint64(len(list.Values))); err != nil {
					return 0, fmt.Errorf("typedcolumn: column %s: %w", def.Name, err)
				}
				columnRows = list.Rows
			default:
				values, ok := batch.Uint32Vectors[def.Name]
				if !ok {
					return 0, fmt.Errorf("typedcolumn: missing adjacency_list column %s", def.Name)
				}
				var err error
				columnRows, err = denseRowsForValues(len(values), def.FixedWidthElements, def.Name)
				if err != nil {
					return 0, err
				}
			}
			if rows == 0 {
				rows = columnRows
			}
			if columnRows != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, columnRows, rows)
			}
		default:
			values, ok := batch.Columns[def.Name]
			if !ok {
				return 0, fmt.Errorf("typedcolumn: missing column %s", def.Name)
			}
			if rows == 0 {
				rows = len(values)
			}
			if len(values) != rows {
				return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", def.Name, len(values), rows)
			}
			if def.Encoding != EncodingNullableInt64 {
				if _, ok := batch.Nulls[def.Name]; ok {
					return 0, fmt.Errorf("typedcolumn: nullable metadata supplied for non-nullable column %s", def.Name)
				}
				if _, ok := batch.Defaults[def.Name]; ok {
					return 0, fmt.Errorf("typedcolumn: nullable metadata supplied for non-nullable column %s", def.Name)
				}
				if _, ok := batch.DefaultValues[def.Name]; ok {
					return 0, fmt.Errorf("typedcolumn: nullable metadata supplied for non-nullable column %s", def.Name)
				}
				continue
			}
			nullableDeclared[def.Name] = struct{}{}
			if err := validateOptionalBoolRows("nulls for "+def.Name, rows, batch.Nulls[def.Name]); err != nil {
				return 0, err
			}
			if err := validateOptionalBoolRows("defaults for "+def.Name, rows, batch.Defaults[def.Name]); err != nil {
				return 0, err
			}
		}
	}
	for name, values := range batch.Columns {
		def, ok := declared[name]
		if !ok {
			return 0, fmt.Errorf("typedcolumn: undeclared column %s", name)
		}
		if !columnTypeUsesInt64BatchCarrier(def.Type) {
			return 0, fmt.Errorf("typedcolumn: column %s supplied in int64 carrier but declared type %s", name, def.Type)
		}
		if rows > 0 && len(values) != rows {
			return 0, fmt.Errorf("typedcolumn: column %s rows=%d want=%d", name, len(values), rows)
		}
	}
	for name := range batch.Nulls {
		if _, ok := declared[name]; !ok {
			return 0, fmt.Errorf("typedcolumn: undeclared nullable nulls column %s", name)
		}
		if _, ok := nullableDeclared[name]; !ok {
			return 0, fmt.Errorf("typedcolumn: nullable metadata supplied for non-nullable column %s", name)
		}
	}
	for name := range batch.Defaults {
		if _, ok := declared[name]; !ok {
			return 0, fmt.Errorf("typedcolumn: undeclared nullable defaults column %s", name)
		}
		if _, ok := nullableDeclared[name]; !ok {
			return 0, fmt.Errorf("typedcolumn: nullable metadata supplied for non-nullable column %s", name)
		}
	}
	for name := range batch.DefaultValues {
		if _, ok := declared[name]; !ok {
			return 0, fmt.Errorf("typedcolumn: undeclared nullable default value column %s", name)
		}
		if _, ok := nullableDeclared[name]; !ok {
			return 0, fmt.Errorf("typedcolumn: nullable metadata supplied for non-nullable column %s", name)
		}
	}
	for name, values := range batch.Float32Columns {
		if err := validateTypedBatchCarrier(declared, name, ColumnTypeFloat32, "float32", len(values), rows); err != nil {
			return 0, err
		}
	}
	for name, values := range batch.Float64Columns {
		if err := validateTypedBatchCarrier(declared, name, ColumnTypeFloat64, "float64", len(values), rows); err != nil {
			return 0, err
		}
	}
	for name, values := range batch.Int8Columns {
		if err := validateTypedBatchCarrier(declared, name, ColumnTypeInt8, "int8", len(values), rows); err != nil {
			return 0, err
		}
	}
	for name, values := range batch.Uint8Columns {
		if err := validateTypedBatchCarrier(declared, name, ColumnTypeUint8, "uint8", len(values), rows); err != nil {
			return 0, err
		}
	}
	for name, values := range batch.Int16Columns {
		if err := validateTypedBatchCarrier(declared, name, ColumnTypeInt16, "int16", len(values), rows); err != nil {
			return 0, err
		}
	}
	for name, values := range batch.Uint16Columns {
		if err := validateTypedBatchCarrier(declared, name, ColumnTypeUint16, "uint16", len(values), rows); err != nil {
			return 0, err
		}
	}
	for name, values := range batch.Int32Columns {
		if err := validateTypedBatchCarrier(declared, name, ColumnTypeInt32, "int32", len(values), rows); err != nil {
			return 0, err
		}
	}
	for name, values := range batch.Uint32Columns {
		if err := validateTypedBatchCarrier(declared, name, ColumnTypeUint32, "uint32", len(values), rows); err != nil {
			return 0, err
		}
	}
	for name, values := range batch.Uint64Columns {
		if err := validateTypedBatchCarrier(declared, name, ColumnTypeUint64, "uint64", len(values), rows); err != nil {
			return 0, err
		}
	}
	for name, values := range batch.Float16Columns {
		if err := validateTypedBatchCarrier(declared, name, ColumnTypeFloat16, "float16", len(values), rows); err != nil {
			return 0, err
		}
	}
	for name, values := range batch.BFloat16Columns {
		if err := validateTypedBatchCarrier(declared, name, ColumnTypeBFloat16, "bfloat16", len(values), rows); err != nil {
			return 0, err
		}
	}
	for name := range batch.Float32Vectors {
		if _, ok := declared[name]; !ok {
			return 0, fmt.Errorf("typedcolumn: undeclared float32_vector column %s", name)
		}
	}
	for name := range batch.DenseFixedWidthVectors {
		if _, ok := declared[name]; !ok {
			return 0, fmt.Errorf("typedcolumn: undeclared dense vector column %s", name)
		}
	}
	for name := range batch.FixedBytesColumns {
		def, ok := declared[name]
		if !ok {
			return 0, fmt.Errorf("typedcolumn: undeclared fixed_bytes column %s", name)
		}
		if def.Type != ColumnTypeFixedBytes {
			return 0, fmt.Errorf("typedcolumn: column %s supplied in fixed_bytes carrier but declared type %s", name, def.Type)
		}
	}
	for name := range batch.PackedUintColumns {
		def, ok := declared[name]
		if !ok {
			return 0, fmt.Errorf("typedcolumn: undeclared packed_uint column %s", name)
		}
		if !IsPackedUintVectorColumnType(def.Type) {
			return 0, fmt.Errorf("typedcolumn: column %s supplied in packed_uint carrier but declared type %s", name, def.Type)
		}
	}
	for name := range batch.Uint32Vectors {
		if _, ok := declared[name]; !ok {
			return 0, fmt.Errorf("typedcolumn: undeclared adjacency_list column %s", name)
		}
	}
	for name := range batch.Uint32OffsetsLists {
		if _, ok := declared[name]; !ok {
			return 0, fmt.Errorf("typedcolumn: undeclared uint32 offsets-list column %s", name)
		}
	}
	for name := range batch.BytesColumns {
		if _, ok := declared[name]; !ok {
			return 0, fmt.Errorf("typedcolumn: undeclared bytes offsets column %s", name)
		}
	}
	if rows <= 0 {
		if rows == 0 && batchAllowsZeroRowsForOffsetsList(batch, defs) {
			return 0, nil
		}
		return 0, fmt.Errorf("typedcolumn: invalid part rows %d", rows)
	}
	return rows, nil
}

func columnTypeUsesInt64BatchCarrier(t ColumnType) bool {
	switch t {
	case ColumnTypeInt64, ColumnTypeBool, ColumnTypeLowCardinalityCode:
		return true
	default:
		return false
	}
}

func validateTypedBatchCarrier(declared map[string]ColumnDefinition, name string, want ColumnType, carrier string, actualRows, rows int) error {
	def, ok := declared[name]
	if !ok {
		return fmt.Errorf("typedcolumn: undeclared %s column %s", carrier, name)
	}
	if def.Type != want {
		return fmt.Errorf("typedcolumn: column %s supplied in %s carrier but declared type %s", name, carrier, def.Type)
	}
	if rows > 0 && actualRows != rows {
		return fmt.Errorf("typedcolumn: column %s rows=%d want=%d", name, actualRows, rows)
	}
	return nil
}

func batchAllowsZeroRowsForOffsetsList(batch Batch, defs []ColumnDefinition) bool {
	hasOffsetsList := false
	for _, def := range defs {
		switch def.Type {
		case ColumnTypeUint32List, ColumnTypeStringList, ColumnTypeAdjacencyList:
			if def.Encoding != EncodingRawUint32OffsetsList {
				return false
			}
			list, ok := batch.Uint32OffsetsLists[def.Name]
			if !ok || list.Rows != 0 || len(list.Offsets) != 1 || len(list.Values) != 0 || list.Offsets[0] != 0 {
				return false
			}
			hasOffsetsList = true
		case ColumnTypeBytes:
			if def.Encoding != EncodingRawBytesOffsets {
				return false
			}
			bytesColumn, ok := batch.BytesColumns[def.Name]
			if !ok || bytesColumn.Rows != 0 || len(bytesColumn.Offsets) != 1 || len(bytesColumn.Values) != 0 || bytesColumn.Offsets[0] != 0 {
				return false
			}
			hasOffsetsList = true
		case ColumnTypeFixedBytes:
			values, ok := batch.FixedBytesColumns[def.Name]
			if !ok || values.Rows != 0 || values.BytesPerRow != def.FixedWidthElements || len(values.Values) != 0 {
				return false
			}
			hasOffsetsList = true
		case ColumnTypePackedBitVector, ColumnTypePackedUint2Vector, ColumnTypePackedUint4Vector:
			bitsPerElement, _ := PackedUintVectorBits(def.Type)
			rowBytes, err := PackedUintRowBytes(def.FixedWidthElements, bitsPerElement)
			if err != nil {
				return false
			}
			values, ok := batch.PackedUintColumns[def.Name]
			if !ok || values.Rows != 0 || values.ElementsPerRow != def.FixedWidthElements || values.BitsPerElement != bitsPerElement || values.BytesPerRow != rowBytes || len(values.Values) != 0 {
				return false
			}
			hasOffsetsList = true
		case ColumnTypeInt64:
			if def.Encoding != EncodingRawInt64 || len(batch.Columns[def.Name]) != 0 {
				return false
			}
		default:
			return false
		}
	}
	return hasOffsetsList
}

func (b *ColumnPartBuilder) sortedOrder(batch Batch, rows int, pkColumn string) ([]int, error) {
	if cap(b.order) < rows {
		b.order = make([]int, rows)
	} else {
		b.order = b.order[:rows]
	}
	if b.canUseIdentitySortedOrder(batch, rows, pkColumn) {
		for i := range b.order {
			b.order[i] = i
		}
		return b.order, nil
	}
	for i := range b.order {
		b.order[i] = i
	}
	sort.Slice(b.order, func(i, j int) bool {
		left := b.order[i]
		right := b.order[j]
		for _, c := range b.opts.SortKey.Columns {
			values := batch.Columns[c.Column]
			if values[left] == values[right] {
				continue
			}
			if c.Direction == SortKeyDesc {
				return values[left] > values[right]
			}
			return values[left] < values[right]
		}
		pk := batch.Columns[pkColumn]
		if pk[left] != pk[right] {
			return pk[left] < pk[right]
		}
		return left < right
	})
	return b.order, nil
}

func (b *ColumnPartBuilder) canUseIdentitySortedOrder(batch Batch, rows int, pkColumn string) bool {
	if len(b.opts.SortKey.Columns) != 1 {
		return false
	}
	sortColumn := b.opts.SortKey.Columns[0]
	if sortColumn.Column != pkColumn || sortColumn.Direction != SortKeyAsc || sortColumn.Nulls != SortKeyNullsDefault {
		return false
	}
	pkValues := batch.Columns[pkColumn]
	if len(pkValues) != rows {
		return false
	}
	if rows <= 1 {
		return true
	}
	base := pkValues[0]
	if base > math.MaxInt64-int64(rows-1) {
		return false
	}
	for row := 1; row < rows; row++ {
		if pkValues[row] != base+int64(row) {
			return false
		}
	}
	return true
}

func (b *ColumnPartBuilder) rowCount() int {
	if b.identityOrder {
		return b.rows
	}
	return len(b.order)
}

func (b *ColumnPartBuilder) needsOrderSliceForColumns() bool {
	for _, def := range b.opts.Columns {
		switch def.Type {
		case ColumnTypeInt64, ColumnTypeLowCardinalityCode, ColumnTypeBool,
			ColumnTypeFloat32, ColumnTypeFloat64,
			ColumnTypeInt8, ColumnTypeUint8, ColumnTypeInt16, ColumnTypeUint16,
			ColumnTypeInt32, ColumnTypeUint32, ColumnTypeUint64,
			ColumnTypeFloat16, ColumnTypeBFloat16:
		default:
			return true
		}
	}
	return false
}

func (b *ColumnPartBuilder) buildGranulesAndLocators(part *ColumnPart, batch Batch, pkColumn string) error {
	rowsPerGranule := b.opts.PartPolicy.RowsPerGranule
	pkValues := batch.Columns[pkColumn]
	totalRows := b.rowCount()
	omitLocatorMap := part.Locators == nil && part.contiguousLocators.valid
	if omitLocatorMap && totalRows > 0 {
		lastPrimaryID := part.contiguousLocators.base + int64(totalRows-1)
		if lastPrimaryID == math.MaxInt64 {
			return fmt.Errorf("typedcolumn: primary id %d cannot form exclusive upper bound", lastPrimaryID)
		}
	}
	for start := 0; start < totalRows; start += rowsPerGranule {
		end := min(start+rowsPerGranule, totalRows)
		ordinal := len(part.Descriptor.Granules)
		idLower, idUpper := int64(math.MaxInt64), int64(math.MinInt64)
		if omitLocatorMap {
			idLower = part.contiguousLocators.base + int64(start)
			idUpper = part.contiguousLocators.base + int64(end-1)
		} else {
			for partRow := start; partRow < end; partRow++ {
				srcRow := partRow
				if !b.identityOrder {
					srcRow = b.order[partRow]
				}
				primaryID := pkValues[srcRow]
				if primaryID == math.MaxInt64 {
					return fmt.Errorf("typedcolumn: primary id %d cannot form exclusive upper bound", primaryID)
				}
				if _, exists := part.Locators[primaryID]; exists {
					return fmt.Errorf("typedcolumn: duplicate primary id %d", primaryID)
				}
				if primaryID < idLower {
					idLower = primaryID
				}
				if primaryID > idUpper {
					idUpper = primaryID
				}
				part.Locators[primaryID] = RowLocator{
					PrimaryID:      primaryID,
					PartID:         part.Descriptor.PartID,
					PartRow:        partRow,
					GranuleOrdinal: ordinal,
					RowInGranule:   partRow - start,
				}
			}
		}
		markColumns := make([]SortKeyColumnValues, len(b.opts.SortKey.Columns))
		for i, sortColumn := range b.opts.SortKey.Columns {
			values := make([]int64, end-start)
			sourceValues := batch.Columns[sortColumn.Column]
			if b.identityOrder {
				copy(values, sourceValues[start:end])
			} else {
				for row := start; row < end; row++ {
					values[row-start] = sourceValues[b.order[row]]
				}
			}
			markColumns[i] = SortKeyColumnValues{Name: sortColumn.Column, Direction: sortColumn.Direction, Values: values}
		}
		mark, err := buildOwnedSortKeyMark(markColumns)
		if err != nil {
			return err
		}
		part.Marks = append(part.Marks, mark)
		part.Descriptor.Granules = append(part.Descriptor.Granules, GranuleDescriptor{
			Ordinal:          ordinal,
			FirstRow:         start,
			RowCount:         end - start,
			VisibleRows:      end - start,
			IDLower:          idLower,
			IDUpperExclusive: exclusiveInt64Upper(idUpper),
			MarkOrdinal:      len(part.Marks) - 1,
		})
	}
	return nil
}

func (b *ColumnPartBuilder) columnUsesAutoCodec(def ColumnDefinition) bool {
	if !b.opts.Compression.AutoCodec {
		return false
	}
	if def.CompressionSet || def.Compression != CompressionNone {
		return false
	}
	return columnDefinitionSupportsAutoCodec(def)
}

func columnDefinitionSupportsAutoCodec(def ColumnDefinition) bool {
	switch def.Type {
	case ColumnTypeInt64,
		ColumnTypeLowCardinalityCode,
		ColumnTypeBool,
		ColumnTypeFloat32,
		ColumnTypeFloat64,
		ColumnTypeInt8,
		ColumnTypeUint8,
		ColumnTypeInt16,
		ColumnTypeUint16,
		ColumnTypeInt32,
		ColumnTypeUint32,
		ColumnTypeUint64,
		ColumnTypeFloat16,
		ColumnTypeBFloat16,
		ColumnTypeFloat32Vector:
		return true
	default:
		return false
	}
}

func (b *ColumnPartBuilder) columnAllowsAutoEncoding(def ColumnDefinition) bool {
	return b.autoEncodingColumns != nil && b.autoEncodingColumns[def.Name]
}

func autoLogicalEncodingsForColumnType(def ColumnDefinition) []Encoding {
	switch def.Type {
	case ColumnTypeInt64:
		return []Encoding{
			EncodingRawInt64,
			EncodingInt64RLE,
			EncodingFORBitpack,
			EncodingDeltaVarint,
			EncodingDoubleDeltaVarint,
			EncodingDeltaBitpack,
			EncodingPCO,
		}
	case ColumnTypeInt32, ColumnTypeUint32, ColumnTypeUint64:
		raw := rawScalarEncodingForColumnType(def.Type)
		if raw == 0 {
			return nil
		}
		return []Encoding{raw, EncodingPCO}
	case ColumnTypeFloat32:
		return []Encoding{EncodingRawFloat32, EncodingPCO}
	case ColumnTypeFloat64:
		return []Encoding{EncodingRawFloat64, EncodingPCO}
	case ColumnTypeFloat32Vector:
		return []Encoding{EncodingRawFloat32Vector, EncodingByteSplitFloat32Vector}
	case ColumnTypeLowCardinalityCode:
		if def.Encoding == EncodingNullableInt64 {
			return nil
		}
		return []Encoding{EncodingLowCardinalityUint32, EncodingUint32PFOR}
	default:
		return nil
	}
}

func lowCardinalityCodeByteWidth(cardinality uint32) int {
	if cardinality > 0 && cardinality <= 256 {
		return 1
	}
	if cardinality > 256 && cardinality <= 65536 {
		return 2
	}
	return 4
}

func (b *ColumnPartBuilder) isLogicalEncodingAutoEligible(def ColumnDefinition) bool {
	if !b.columnAllowsAutoEncoding(def) {
		return false
	}
	return len(autoLogicalEncodingsForColumnType(def)) > 1
}

const (
	autoCodecRegimeProbeIntervalBlocks = 16
	autoCodecRegimeShiftDegradeRatio   = 0.15
	autoCodecIncompressibleHoldBlocks  = 4
	autoCodecJointSampleMaxRows        = 2048
)

type autoCodecRegimeMemo struct {
	hasMemo              bool
	encoding             Encoding
	compression          Compression
	zstdLevel            compresspolicy.ZSTDLevelHint
	ratio                float64
	rawBytes             int
	pcoNearRaw           bool
	blocksSinceProbe     int
	incompressibleStreak int
	holdoffRemaining     int
}

func columnLogicalRefBytes(def ColumnDefinition, rows, fallbackRawBytes int) int {
	switch def.Type {
	case ColumnTypeFloat32Vector:
		return rows * def.FixedWidthElements * 4
	case ColumnTypeInt64, ColumnTypeUint64, ColumnTypeFloat64:
		return rows * 8
	case ColumnTypeInt32, ColumnTypeUint32, ColumnTypeFloat32:
		return rows * 4
	case ColumnTypeLowCardinalityCode:
		return rows * lowCardinalityCodeByteWidth(def.Cardinality)
	default:
		return fallbackRawBytes
	}
}

func (b *ColumnPartBuilder) probeJointEncodingAndCodec(batch Batch, def ColumnDefinition, start, end int, norm normalizedAutoCodecOptions, intent compresspolicy.Intent, colClass compresspolicy.ColumnarBlockClass) (EncodedGranule, compresspolicy.ZSTDLevelHint, error) {
	if b.onAutoCodecProbe != nil {
		b.onAutoCodecProbe(def.Name, start, end)
	}
	if !b.isLogicalEncodingAutoEligible(def) {
		probeDef := def
		probeDef.Compression = CompressionNone
		g, err := b.buildColumnBlockGranule(batch, probeDef, start, end)
		if err != nil {
			return EncodedGranule{}, 0, err
		}
		if def.Type == ColumnTypeFloat32Vector && def.Encoding != EncodingByteSplitFloat32Vector {
			return g, 0, nil
		}
		out, lvl, err := b.applyAutoCodecToGranuleWithLevel(g, def.Type)
		return out, lvl, err
	}

	candidates := autoLogicalEncodingsForColumnType(def)
	sampleEnd := end
	if sampleEnd-start > autoCodecJointSampleMaxRows {
		sampleEnd = start + autoCodecJointSampleMaxRows
	}
	_, balProfile, objSpec, err := resolveAutoCodecBalanceObjective(b.opts.Compression.AutoCodecOptions, colClass)
	if err != nil {
		return EncodedGranule{}, 0, err
	}
	compObj := competitionObjectiveForBalanceProfile(balProfile)
	cal := intent.Calibrator
	if cal == nil || intent.CalibrationMode == compresspolicy.CalibrationDeterministicPriors {
		cal = nil
	}
	sampleRows := sampleEnd - start
	sampleRefBytes := columnLogicalRefBytes(def, sampleRows, 0)
	dataClass := compresspolicy.ColumnarDataClassForBlock(colClass, sampleRows*8)

	// Score joint (LogicalEncoding x PhysicalCodec) candidate via CP1
	// objective weights using deterministic calibrated physical codec costs
	// plus per-element logical transform costs (never noisy single-shot
	// wall-clock jitter).
	scoreCandidate := func(enc Encoding, comp Compression, zLevel compresspolicy.ZSTDLevelHint, rawLen, storedLen, rows int) float64 {
		id := autoCodecCandidateID(comp, zLevel)
		encRate, decRate := cal.EffectiveCosts(id, int64(rawLen))
		if encRate <= 0 {
			encRate = 15
		}
		if decRate <= 0 {
			decRate = 15
		}
		var logicalEncCostNs, logicalDecCostNs int64
		rows64 := int64(rows)
		switch enc {
		case EncodingInt64RLE:
			logicalEncCostNs = rows64 * 2
			logicalDecCostNs = rows64 * 1
		case EncodingFORBitpack:
			logicalEncCostNs = rows64 * 2
			logicalDecCostNs = rows64 * 1
		case EncodingDeltaVarint:
			logicalEncCostNs = rows64 * 3
			logicalDecCostNs = rows64 * 2
		case EncodingDoubleDeltaVarint:
			logicalEncCostNs = rows64 * 4
			logicalDecCostNs = rows64 * 3
		case EncodingDeltaBitpack:
			logicalEncCostNs = rows64 * 3
			logicalDecCostNs = rows64 * 1
		case EncodingUint32PFOR:
			logicalEncCostNs = rows64 * 3
			logicalDecCostNs = rows64 * 1
		case EncodingPCO:
			logicalEncCostNs = rows64 * 10
			logicalDecCostNs = rows64 * 6
		case EncodingByteSplitFloat32Vector:
			logicalEncCostNs = int64(rawLen) / 8
			logicalDecCostNs = int64(rawLen) / 8
		}
		refBytes := columnLogicalRefBytes(def, rows, rawLen)
		if refBytes <= 0 {
			refBytes = 1
		}
		ratio := float64(storedLen) / float64(refBytes)
		physScale := float64(rawLen) / float64(refBytes)
		encNsPerB := (encRate/1024.0)*physScale + float64(logicalEncCostNs)/float64(refBytes)
		decNsPerB := (decRate/1024.0)*physScale + float64(logicalDecCostNs)/float64(refBytes)
		const cpuRefNsPerByte = 100.0
		cost := objSpec.SavedBytesWeight*ratio +
			objSpec.EncodeTimeWeight*(encNsPerB/cpuRefNsPerByte) +
			objSpec.DecodeTimeWeight*objSpec.ExpectedDecodeMultiplier*(decNsPerB/cpuRefNsPerByte)
		// Tie-break slightly in favor of simpler raw/uncompressed when savings are negligible.
		if enc == candidates[0] && comp == CompressionNone {
			cost -= 1e-6
		}
		return cost
	}

	var (
		bestScore             float64
		hasBest               bool
		bestStoredBytes       int
		bestSampleStoredBytes int
		bestEnc               Encoding
		bestComp              Compression
		bestZLevel            compresspolicy.ZSTDLevelHint
		bestSample            EncodedGranule
		fullIsSample          = (sampleEnd == end)
	)
	for _, enc := range candidates {
		if enc == EncodingPCO && hasBest && bestStoredBytes > 0 && sampleRows > 0 && sampleRefBytes > 0 {
			pcoCand := compresspolicy.CandidateID{CodecSlot: 1}
			if skip, _ := compresspolicy.ShouldSkipExpensiveColumnarTrial(
				intent.Goal,
				compObj,
				int64(sampleRefBytes),
				int64(bestStoredBytes),
				int64(sampleRows),
				pcoCand,
			); skip {
				continue
			}
		}
		candDef := def
		candDef.Encoding = enc
		candDef.Compression = CompressionNone
		encStart := time.Now()
		rawG, buildErr := b.buildColumnBlockGranule(batch, candDef, start, sampleEnd)
		logicalEncNs := time.Since(encStart).Nanoseconds()
		if buildErr != nil {
			continue
		}
		if enc == EncodingFORBitpack && rawG.HasMinMax && !forBitpackBeneficial(rawG.Min, rawG.Max, sampleRows) {
			continue
		}
		rawLen := len(rawG.Payload)
		comp := CompressionNone
		storedLen := rawLen
		zLevel := compresspolicy.ZSTDLevelHint(0)
		var outG EncodedGranule
		physEncNs := int64(0)
		if enc == EncodingRawFloat32Vector {
			if fullIsSample {
				outG = rawG
				outG.Payload = append([]byte(nil), rawG.Payload...)
			}
		} else {
			physStart := time.Now()
			chosenComp, encoded, _, lvl, autoErr := encodeAutoBlockWithClassLogicalSizeRowCountLevelAndDecision(b.autoCodecScratch[:0], rawG.Payload, b.opts.Compression.AutoCodecOptions, colClass, 0, sampleRows, nil)
			physEncNs = time.Since(physStart).Nanoseconds()
			if autoErr != nil {
				return EncodedGranule{}, 0, autoErr
			}
			if cap(encoded) <= autoCodecMaxPooledScratchBytes {
				b.autoCodecScratch = encoded
			}
			comp = chosenComp
			zLevel = lvl
			if comp != CompressionNone && len(encoded) < rawLen {
				storedLen = len(encoded)
			} else {
				comp = CompressionNone
				zLevel = 0
			}
			if fullIsSample {
				outG = rawG
				outG.Compression = comp
				outG.RawBytes = rawLen
				outG.StoredBytes = storedLen
				outG.PayloadRef = PayloadRef{Kind: PayloadRefInline, Length: storedLen}
				outG.CodecReport.Encoding = enc
				outG.CodecReport.RequestedCompression = comp
				outG.CodecReport.ActualCompression = comp
				outG.CodecReport.CompressionAttempted = true
				outG.CodecReport.CompressionKept = comp != CompressionNone
				outG.CodecReport.CompressionNanos = logicalEncNs + physEncNs
				outG.CodecReport.RawBytes = rawLen
				outG.CodecReport.StoredBytes = storedLen
				if comp != CompressionNone {
					outG.Payload = append([]byte(nil), encoded...)
				} else {
					outG.Payload = append([]byte(nil), rawG.Payload...)
				}
			}
		}

		if storedLen > 0 && (bestStoredBytes == 0 || storedLen < bestStoredBytes) {
			bestStoredBytes = storedLen
		}

		_ = logicalEncNs
		_ = physEncNs
		cost := scoreCandidate(enc, comp, zLevel, rawLen, storedLen, sampleRows)
		_ = intent
		_ = dataClass
		if !hasBest || cost < bestScore {
			hasBest = true
			bestScore = cost
			bestSampleStoredBytes = storedLen
			bestEnc = enc
			bestComp = comp
			bestZLevel = zLevel
			if fullIsSample {
				bestSample = outG
			}
		}
	}

	if !hasBest {
		probeDef := def
		probeDef.Compression = CompressionNone
		g, err := b.buildColumnBlockGranule(batch, probeDef, start, end)
		if err != nil {
			return EncodedGranule{}, 0, err
		}
		return g, 0, nil
	}
	if fullIsSample {
		return bestSample, bestZLevel, nil
	}

	// Re-encode the full block using the winning (LogicalEncoding, PhysicalCodec, ZSTDLevel).
	winDef := def
	winDef.Encoding = bestEnc
	winDef.Compression = CompressionNone
	g, err := b.buildColumnBlockGranule(batch, winDef, start, end)
	if err != nil {
		return EncodedGranule{}, 0, err
	}
	var out EncodedGranule
	var outLevel compresspolicy.ZSTDLevelHint
	if bestComp == CompressionNone || bestEnc == EncodingRawFloat32Vector {
		out = g
	} else {
		var kept bool
		out, kept, err = b.applyMemoizedCodecToGranule(g, bestComp, bestZLevel, norm.spec.MinSavingsRatio)
		if err != nil {
			return EncodedGranule{}, 0, err
		}
		if kept {
			outLevel = bestZLevel
		}
	}

	rowsInBlock := end - start
	fullRefBytes := columnLogicalRefBytes(def, rowsInBlock, out.RawBytes)
	isInt64Auto := def.Type == ColumnTypeInt64 && def.Encoding != EncodingNullableInt64
	forEligible := isInt64Auto && out.HasMinMax && forBitpackBeneficial(out.Min, out.Max, rowsInBlock)
	forDisqualified := isInt64Auto && out.Encoding == EncodingFORBitpack && !forEligible

	// Guard against sample-to-full-block explosions past autoCodecJointSampleMaxRows:
	// e.g. a compact logical encoding such as PCO can win on the 2,048-row
	// sample while distinct values fit within its bin cap, then explode 2x-8x
	// across the full block once distinct cardinality exceeds that limit. When
	// the full-block ratio degrades by > 15 percentage points and per-row bytes
	// grow > 1.5x (or approach near-raw >= 75%), re-evaluate the remaining
	// logical candidates on the full block using the same CP1 cost objective.
	if !forDisqualified &&
		isCompactLogicalEncoding(out.Encoding) &&
		sampleRows > 0 && rowsInBlock > sampleRows &&
		sampleRefBytes > 0 && fullRefBytes > 0 &&
		bestSampleStoredBytes > 0 {
		sampleRatio := float64(bestSampleStoredBytes) / float64(sampleRefBytes)
		fullRatio := float64(out.StoredBytes) / float64(fullRefBytes)
		perRowExploded := int64(out.StoredBytes)*int64(sampleRows)*2 > int64(bestSampleStoredBytes)*int64(rowsInBlock)*3
		nearRawDegraded := int64(out.StoredBytes)*4 >= int64(fullRefBytes)*3
		if fullRatio > sampleRatio+autoCodecRegimeShiftDegradeRatio && (perRowExploded || nearRawDegraded) {
			bestFull := out
			bestFull.Payload = append([]byte(nil), out.Payload...)
			bestFullLvl := outLevel
			bestFullScore := scoreCandidate(bestFull.Encoding, bestFull.Compression, bestFullLvl, bestFull.RawBytes, bestFull.StoredBytes, rowsInBlock)
			bestFullStoredBytes := bestFull.StoredBytes
			explodedEnc := out.Encoding

			// Re-evaluate physical AutoCodec on the already-built uncompressed
			// full-block granule g (still intact in b.builder before trying
			// other logical candidates) so a sample-winning encoding whose
			// optimal physical codec shifted on the full block is scored fairly.
			if bestEnc != EncodingRawFloat32Vector {
				reAutoG, reAutoLvl, reAutoErr := b.applyAutoCodecToGranuleWithLevel(g, def.Type)
				if reAutoErr != nil {
					return EncodedGranule{}, 0, reAutoErr
				}
				if reAutoG.StoredBytes > 0 && (bestFullStoredBytes == 0 || reAutoG.StoredBytes < bestFullStoredBytes) {
					bestFullStoredBytes = reAutoG.StoredBytes
				}
				reAutoScore := scoreCandidate(reAutoG.Encoding, reAutoG.Compression, reAutoLvl, reAutoG.RawBytes, reAutoG.StoredBytes, rowsInBlock)
				if reAutoScore < bestFullScore {
					reAutoG.Payload = append([]byte(nil), reAutoG.Payload...)
					bestFull = reAutoG
					bestFullLvl = reAutoLvl
					bestFullScore = reAutoScore
				}
			}

			for _, cand := range candidates {
				if cand == explodedEnc {
					continue
				}
				if cand == EncodingFORBitpack && isInt64Auto && !forEligible {
					continue
				}
				if cand == EncodingPCO && bestFullStoredBytes > 0 && rowsInBlock > 0 && fullRefBytes > 0 {
					pcoCand := compresspolicy.CandidateID{CodecSlot: 1}
					if skip, _ := compresspolicy.ShouldSkipExpensiveColumnarTrial(
						intent.Goal,
						compObj,
						int64(fullRefBytes),
						int64(bestFullStoredBytes),
						int64(rowsInBlock),
						pcoCand,
					); skip {
						continue
					}
				}
				candDef := def
				candDef.Encoding = cand
				candDef.Compression = CompressionNone
				candG, candErr := b.buildColumnBlockGranule(batch, candDef, start, end)
				if candErr != nil {
					continue
				}
				if cand == EncodingFORBitpack && candG.HasMinMax && !forBitpackBeneficial(candG.Min, candG.Max, rowsInBlock) {
					continue
				}
				var candLvl compresspolicy.ZSTDLevelHint
				if cand != EncodingRawFloat32Vector {
					candG, candLvl, candErr = b.applyAutoCodecToGranuleWithLevel(candG, def.Type)
					if candErr != nil {
						return EncodedGranule{}, 0, candErr
					}
				}
				if candG.StoredBytes > 0 && (bestFullStoredBytes == 0 || candG.StoredBytes < bestFullStoredBytes) {
					bestFullStoredBytes = candG.StoredBytes
				}
				candScore := scoreCandidate(cand, candG.Compression, candLvl, candG.RawBytes, candG.StoredBytes, rowsInBlock)
				if candScore < bestFullScore {
					candG.Payload = append([]byte(nil), candG.Payload...)
					bestFull = candG
					bestFullLvl = candLvl
					bestFullScore = candScore
				}
			}
			out = bestFull
			outLevel = bestFullLvl
		}
	}

	// Guard against mid-block regime shifts past autoCodecJointSampleMaxRows:
	// (a) if FOR won the sample but the full block widened past
	//     forBitpackMaxAutoBitWidth (56 bits), drop back to RawInt64;
	// (b) if any other encoding expanded past min(rawBytes, forBytes), fall
	//     back to FOR-bitpack (if eligible) or RawInt64.
	if isInt64Auto {
		rawBytes := rowsInBlock * 8
		targetEnc := EncodingRawInt64
		targetBound := rawBytes
		if forEligible {
			targetEnc = EncodingFORBitpack
			targetBound = forBitpackEncodedBytes(out.Min, out.Max, rowsInBlock)
		}
		if forDisqualified || (out.StoredBytes >= targetBound && targetEnc != out.Encoding) {
			fbDef := def
			fbDef.Encoding = targetEnc
			fbDef.Compression = CompressionNone
			alt, altErr := b.buildColumnBlockGranule(batch, fbDef, start, end)
			if altErr != nil {
				return EncodedGranule{}, 0, altErr
			}
			alt, altLvl, altErr := b.applyAutoCodecToGranuleWithLevel(alt, def.Type)
			if altErr != nil {
				return EncodedGranule{}, 0, altErr
			}
			// When a late outlier past the sample window disqualifies
			// EncodingFORBitpack (span > 56 bits), reconsider the remaining
			// logical encodings on the full block before falling back to
			// EncodingRawInt64.
			if forDisqualified {
				alt.Payload = append([]byte(nil), alt.Payload...)
				for _, cand := range candidates {
					if cand == EncodingFORBitpack || cand == EncodingRawInt64 || cand == targetEnc {
						continue
					}
					if cand == EncodingPCO && alt.StoredBytes > 0 && rowsInBlock > 0 && rawBytes > 0 {
						pcoCand := compresspolicy.CandidateID{CodecSlot: 1}
						if skip, _ := compresspolicy.ShouldSkipExpensiveColumnarTrial(
							intent.Goal,
							compObj,
							int64(rawBytes),
							int64(alt.StoredBytes),
							int64(rowsInBlock),
							pcoCand,
						); skip {
							continue
						}
					}
					candDef := def
					candDef.Encoding = cand
					candDef.Compression = CompressionNone
					candG, candErr := b.buildColumnBlockGranule(batch, candDef, start, end)
					if candErr != nil {
						return EncodedGranule{}, 0, candErr
					}
					candG, candLvl, candErr := b.applyAutoCodecToGranuleWithLevel(candG, def.Type)
					if candErr != nil {
						return EncodedGranule{}, 0, candErr
					}
					if candG.StoredBytes < alt.StoredBytes {
						candG.Payload = append([]byte(nil), candG.Payload...)
						alt = candG
						altLvl = candLvl
					}
				}
			}
			return alt, altLvl, nil
		}
	}
	return out, outLevel, nil
}

func columnarBlockClassForColumnType(colType ColumnType) compresspolicy.ColumnarBlockClass {
	switch colType {
	case ColumnTypeInt8, ColumnTypeUint8, ColumnTypeInt16, ColumnTypeUint16,
		ColumnTypeInt32, ColumnTypeUint32, ColumnTypeInt64, ColumnTypeUint64,
		ColumnTypeLowCardinalityCode, ColumnTypeBool:
		return compresspolicy.ColumnarBlockInteger
	case ColumnTypeUint8Vector, ColumnTypeInt8Vector, ColumnTypeUint16Vector, ColumnTypeInt16Vector,
		ColumnTypeUint32Vector, ColumnTypeInt32Vector, ColumnTypeUint64Vector, ColumnTypeInt64Vector,
		ColumnTypeFloat16Vector, ColumnTypeBFloat16Vector, ColumnTypeFloat32Vector, ColumnTypeFloat64Vector,
		ColumnTypePackedBitVector, ColumnTypePackedUint2Vector, ColumnTypePackedUint4Vector:
		return compresspolicy.ColumnarBlockVector
	case ColumnTypeBytes:
		return compresspolicy.ColumnarBlockString
	default:
		return compresspolicy.ColumnarBlockRegular
	}
}

func (b *ColumnPartBuilder) applyAutoCodecToGranule(g EncodedGranule, colType ColumnType) (EncodedGranule, error) {
	out, _, err := b.applyAutoCodecToGranuleWithLevel(g, colType)
	return out, err
}

func (b *ColumnPartBuilder) applyAutoCodecToGranuleWithLevel(g EncodedGranule, colType ColumnType) (EncodedGranule, compresspolicy.ZSTDLevelHint, error) {
	raw := g.Payload
	start := time.Now()
	chosen, encoded, _, winLevel, err := encodeAutoBlockWithClassLogicalSizeRowCountLevelAndDecision(b.autoCodecScratch[:0], raw, b.opts.Compression.AutoCodecOptions, columnarBlockClassForColumnType(colType), 0, g.Rows, nil)
	elapsed := time.Since(start).Nanoseconds()
	if err != nil {
		return EncodedGranule{}, 0, err
	}
	if cap(encoded) <= autoCodecMaxPooledScratchBytes {
		b.autoCodecScratch = encoded
	}
	report := g.CodecReport
	report.Encoding = g.Encoding
	report.RawBytes = len(raw)
	report.CompressionAttempted = true
	report.CompressionNanos = elapsed
	if chosen == CompressionNone || len(encoded) >= len(raw) {
		report.RequestedCompression = CompressionNone
		report.ActualCompression = CompressionNone
		report.CompressionKept = false
		report.CompressionFallbackReason = "autocodec_raw"
		report.StoredBytes = len(raw)
		g.Compression = CompressionNone
		g.RawBytes = len(raw)
		g.StoredBytes = len(raw)
		g.PayloadRef = PayloadRef{Kind: PayloadRefInline, Length: len(raw)}
		g.CodecReport = report
		g.Payload = raw
		return g, 0, nil
	}
	report.RequestedCompression = chosen
	report.ActualCompression = chosen
	report.CompressionKept = true
	report.CompressionFallbackReason = ""
	report.StoredBytes = len(encoded)
	g.Compression = chosen
	g.RawBytes = len(raw)
	g.StoredBytes = len(encoded)
	g.PayloadRef = PayloadRef{Kind: PayloadRefInline, Length: len(encoded)}
	g.CodecReport = report
	g.Payload = encoded
	return g, winLevel, nil
}

func (b *ColumnPartBuilder) applyMemoizedCodecToGranule(g EncodedGranule, codec Compression, zstdLevel compresspolicy.ZSTDLevelHint, minSavingsRatio float64) (EncodedGranule, bool, error) {
	raw := g.Payload
	report := g.CodecReport
	report.Encoding = g.Encoding
	report.RequestedCompression = codec
	report.RawBytes = len(raw)
	if len(raw) == 0 || codec == CompressionNone {
		report.ActualCompression = CompressionNone
		report.CompressionAttempted = false
		report.CompressionKept = false
		report.StoredBytes = len(raw)
		g.Compression = CompressionNone
		g.RawBytes = len(raw)
		g.StoredBytes = len(raw)
		g.PayloadRef = PayloadRef{Kind: PayloadRefInline, Length: len(raw)}
		g.CodecReport = report
		g.Payload = raw
		return g, false, nil
	}

	var encoded []byte
	var elapsed int64
	switch codec {
	case CompressionZSTD:
		enc, err := getZstdEncoderForLevel(zstdLevel)
		if err != nil {
			return EncodedGranule{}, false, fmt.Errorf("typedcolumn: autocodec %s zstd encoder: %w", zstdLevel, err)
		}
		start := time.Now()
		encoded = enc.EncodeAll(raw, b.autoCodecScratch[:0])
		elapsed = time.Since(start).Nanoseconds()
		putZstdEncoderForLevel(zstdLevel, enc)
	case CompressionMinLZ:
		need := minlz.MaxEncodedLen(len(raw))
		if need < 0 {
			return g, false, nil
		}
		buf := b.autoCodecScratch
		if cap(buf) < need {
			buf = make([]byte, need)
		} else {
			buf = buf[:need]
		}
		start := time.Now()
		out, err := minlz.Encode(buf, raw, typedColumnMinLZEncodeLevel(len(raw)))
		elapsed = time.Since(start).Nanoseconds()
		if err != nil {
			if errors.Is(err, minlz.ErrTooLarge) {
				return g, false, nil
			}
			return EncodedGranule{}, false, fmt.Errorf("typedcolumn: autocodec minlz encode: %w", err)
		}
		encoded = out
	default:
		return g, false, fmt.Errorf("typedcolumn: unsupported memoized autocodec compression %s", codec)
	}
	if cap(encoded) <= autoCodecMaxPooledScratchBytes {
		b.autoCodecScratch = encoded
	}
	report.CompressionAttempted = true
	report.CompressionNanos = elapsed
	if !autoCodecMeetsSavings(len(encoded), len(raw), minSavingsRatio) {
		report.ActualCompression = CompressionNone
		report.CompressionKept = false
		report.CompressionFallbackReason = "below_min_savings"
		report.StoredBytes = len(raw)
		g.Compression = CompressionNone
		g.RawBytes = len(raw)
		g.StoredBytes = len(raw)
		g.PayloadRef = PayloadRef{Kind: PayloadRefInline, Length: len(raw)}
		g.CodecReport = report
		g.Payload = raw
		return g, false, nil
	}
	report.ActualCompression = codec
	report.CompressionKept = true
	report.CompressionFallbackReason = ""
	report.StoredBytes = len(encoded)
	g.Compression = codec
	g.RawBytes = len(raw)
	g.StoredBytes = len(encoded)
	g.PayloadRef = PayloadRef{Kind: PayloadRefInline, Length: len(encoded)}
	g.CodecReport = report
	g.Payload = encoded
	return g, true, nil
}

func isCompactLogicalEncoding(enc Encoding) bool {
	switch enc {
	case EncodingPCO, EncodingDeltaVarint, EncodingDoubleDeltaVarint,
		EncodingDeltaBitpack, EncodingFORBitpack, EncodingInt64RLE, EncodingUint32PFOR:
		return true
	default:
		return false
	}
}

func (b *ColumnPartBuilder) buildColumn(batch Batch, def ColumnDefinition) (ColumnPartColumn, ColumnPartColumnDescriptor, error) {
	blockRows := def.CodecBlockRows
	if blockRows == 0 {
		blockRows = b.opts.PartPolicy.DefaultCodecBlockRows
	}
	if blockRows == 0 {
		blockRows = b.opts.PartPolicy.RowsPerGranule
	}
	autoCodec := b.columnUsesAutoCodec(def)
	colClass := columnarBlockClassForColumnType(def.Type)
	var norm normalizedAutoCodecOptions
	var intent compresspolicy.Intent
	if autoCodec {
		var err error
		norm, err = normalizeAutoCodecOptions(b.opts.Compression.AutoCodecOptions)
		if err != nil {
			return ColumnPartColumn{}, ColumnPartColumnDescriptor{}, err
		}
		if !norm.spec.Enabled {
			autoCodec = false
			def.Compression = CompressionNone
		} else {
			intent, err = resolveAutoCodecIntent(b.opts.Compression.AutoCodecOptions)
			if err != nil {
				return ColumnPartColumn{}, ColumnPartColumnDescriptor{}, err
			}
		}
	}
	var memo autoCodecRegimeMemo
	autoLogicalEligible := b.isLogicalEncodingAutoEligible(def)
	updateMemoFromProbe := func(g EncodedGranule, winLevel compresspolicy.ZSTDLevelHint) {
		memo.hasMemo = true
		memo.encoding = g.Encoding
		memo.compression = g.Compression
		memo.zstdLevel = winLevel
		memo.rawBytes = g.RawBytes
		memoRefBytes := columnLogicalRefBytes(def, g.Rows, 0)
		memo.pcoNearRaw = g.Encoding == EncodingPCO && memoRefBytes > 0 && g.StoredBytes >= (memoRefBytes*3)/4
		memo.blocksSinceProbe = 0
		if g.RawBytes > 0 {
			memo.ratio = float64(g.StoredBytes) / float64(g.RawBytes)
		} else {
			memo.ratio = 1.0
		}
		if g.Compression == CompressionNone {
			if isCompactLogicalEncoding(g.Encoding) && autoLogicalEligible {
				// Compact logical encodings often skip outer compression while
				// still achieving high density: memoize up to
				// autoCodecRegimeProbeIntervalBlocks and monitor rawBytes for
				// regime shifts instead of re-probing every block.
				memo.incompressibleStreak = 0
				memo.holdoffRemaining = 0
			} else {
				memo.incompressibleStreak++
				if memo.incompressibleStreak >= 2 {
					memo.holdoffRemaining = autoCodecIncompressibleHoldBlocks
				}
			}
		} else {
			memo.incompressibleStreak = 0
			memo.holdoffRemaining = 0
		}
	}
	column := ColumnPartColumn{Definition: def}
	descriptor := ColumnPartColumnDescriptor{Name: def.Name, Type: def.Type, FixedWidthElements: def.FixedWidthElements, BitsPerElement: def.BitsPerElement}
	totalRows := b.rowCount()
	var payloadArena []byte
	var payloadArenaOff int
	for start := 0; start < totalRows; start += blockRows {
		end := min(start+blockRows, totalRows)
		var g EncodedGranule
		var err error
		if autoCodec {
			compactUncompressedMemo := memo.compression == CompressionNone &&
				isCompactLogicalEncoding(memo.encoding) &&
				autoLogicalEligible
			shouldProbe := !memo.hasMemo ||
				(memo.compression == CompressionNone && !compactUncompressedMemo && memo.holdoffRemaining == 0) ||
				memo.blocksSinceProbe >= autoCodecRegimeProbeIntervalBlocks
			if shouldProbe {
				var winLevel compresspolicy.ZSTDLevelHint
				g, winLevel, err = b.probeJointEncodingAndCodec(batch, def, start, end, norm, intent, colClass)
				if err != nil {
					return ColumnPartColumn{}, ColumnPartColumnDescriptor{}, err
				}
				updateMemoFromProbe(g, winLevel)
			} else if memo.compression == CompressionNone {
				// Reuse memoized encoding either for compact logical encodings
				// that won uncompressed or during raw incompressible holdoff.
				if memo.holdoffRemaining > 0 {
					memo.holdoffRemaining--
				}
				memo.blocksSinceProbe++
				rawDef := def
				rawDef.Encoding = memo.encoding
				rawDef.Compression = CompressionNone
				g, err = b.buildColumnBlockGranule(batch, rawDef, start, end)
				if err != nil {
					return ColumnPartColumn{}, ColumnPartColumnDescriptor{}, err
				}
				// Re-probe immediately if:
				// - a logical encoding's raw output grew >= 15% relative to the memoized regime,
				// - a memoized FOR block widened past forBitpackMaxAutoBitWidth,
				// - a memoized compact int64 encoding expanded past raw or eligible FOR, or
				// - a reused RawInt64 holdoff block became narrow enough for eligible FOR.
				rowsInBlock := end - start
				forEligible := g.HasMinMax && forBitpackBeneficial(g.Min, g.Max, rowsInBlock)
				fullRefBytes := columnLogicalRefBytes(def, rowsInBlock, 0)
				pcoNearRaw := autoLogicalEligible &&
					memo.encoding == EncodingPCO &&
					!memo.pcoNearRaw &&
					fullRefBytes > 0 &&
					g.StoredBytes >= (fullRefBytes*3)/4
				int64NeedsReprobe := false
				if def.Type == ColumnTypeInt64 && autoLogicalEligible {
					if memo.encoding == EncodingRawInt64 {
						int64NeedsReprobe = forEligible && forBitpackEncodedBytes(g.Min, g.Max, rowsInBlock) < g.StoredBytes
					} else if isCompactLogicalEncoding(memo.encoding) {
						int64NeedsReprobe = (memo.encoding == EncodingFORBitpack && !forEligible) ||
							g.StoredBytes >= rowsInBlock*8 ||
							(forEligible && g.StoredBytes > forBitpackEncodedBytes(g.Min, g.Max, rowsInBlock))
					}
				}
				if int64NeedsReprobe || pcoNearRaw || (memo.rawBytes > 0 && float64(g.RawBytes) >= float64(memo.rawBytes)*(1.0+autoCodecRegimeShiftDegradeRatio)) {
					var winLevel compresspolicy.ZSTDLevelHint
					g, winLevel, err = b.probeJointEncodingAndCodec(batch, def, start, end, norm, intent, colClass)
					if err != nil {
						return ColumnPartColumn{}, ColumnPartColumnDescriptor{}, err
					}
					updateMemoFromProbe(g, winLevel)
				}
			} else {
				// Fast path: reuse memoized (Encoding, Compression, ZSTDLevel),
				// strictly enforcing MinSavingsRatio and re-probing on >= 15%
				// regime-shift degradation, int64 non-expansion / FOR width-cap
				// violation, or a narrow block under raw memoization.
				memo.blocksSinceProbe++
				rawDef := def
				rawDef.Encoding = memo.encoding
				rawDef.Compression = CompressionNone
				g, err = b.buildColumnBlockGranule(batch, rawDef, start, end)
				if err != nil {
					return ColumnPartColumn{}, ColumnPartColumnDescriptor{}, err
				}
				var kept bool
				g, kept, err = b.applyMemoizedCodecToGranule(g, memo.compression, memo.zstdLevel, norm.spec.MinSavingsRatio)
				if err != nil {
					return ColumnPartColumn{}, ColumnPartColumnDescriptor{}, err
				}
				curRatio := 1.0
				if g.RawBytes > 0 {
					curRatio = float64(g.StoredBytes) / float64(g.RawBytes)
				}
				rowsInBlock := end - start
				forEligible := g.HasMinMax && forBitpackBeneficial(g.Min, g.Max, rowsInBlock)
				fullRefBytes := columnLogicalRefBytes(def, rowsInBlock, 0)
				pcoNearRaw := autoLogicalEligible &&
					memo.encoding == EncodingPCO &&
					!memo.pcoNearRaw &&
					fullRefBytes > 0 &&
					g.StoredBytes >= (fullRefBytes*3)/4
				int64NeedsReprobe := false
				if def.Type == ColumnTypeInt64 && autoLogicalEligible {
					if memo.encoding == EncodingRawInt64 {
						int64NeedsReprobe = forEligible && forBitpackEncodedBytes(g.Min, g.Max, rowsInBlock) < g.StoredBytes
					} else if isCompactLogicalEncoding(memo.encoding) {
						int64NeedsReprobe = (memo.encoding == EncodingFORBitpack && !forEligible) ||
							g.StoredBytes >= rowsInBlock*8 ||
							(forEligible && g.StoredBytes > forBitpackEncodedBytes(g.Min, g.Max, rowsInBlock))
					}
				}
				logicalRawRegimeShifted := isCompactLogicalEncoding(memo.encoding) && memo.rawBytes > 0 &&
					float64(g.RawBytes) >= float64(memo.rawBytes)*(1.0+autoCodecRegimeShiftDegradeRatio)
				regimeShifted := !kept || int64NeedsReprobe || pcoNearRaw || logicalRawRegimeShifted || (memo.ratio > 0 && curRatio >= memo.ratio*(1.0+autoCodecRegimeShiftDegradeRatio))
				if regimeShifted {
					var winLevel compresspolicy.ZSTDLevelHint
					g, winLevel, err = b.probeJointEncodingAndCodec(batch, def, start, end, norm, intent, colClass)
					if err != nil {
						return ColumnPartColumn{}, ColumnPartColumnDescriptor{}, err
					}
					updateMemoFromProbe(g, winLevel)
				}
			}
		} else {
			g, err = b.buildColumnBlockGranule(batch, def, start, end)
			if err != nil {
				return ColumnPartColumn{}, ColumnPartColumnDescriptor{}, err
			}
			// Universal non-expansion guard for default-encoding non-null int64
			// columns under concrete codecs: if the default encoding expanded
			// past min(rawBytes, forBytes), re-encode with FOR-bitpack (when
			// bit-packed span < raw) or RawInt64 under def.Compression. Because
			// admitCompressionInto never exceeds raw input size, the fallback
			// is guaranteed <= targetBound <= g.StoredBytes.
			if def.Type == ColumnTypeInt64 &&
				def.Encoding != EncodingNullableInt64 &&
				def.Encoding != EncodingRawInt64 &&
				b.columnAllowsAutoEncoding(def) {
				rowsInBlock := end - start
				rawBytes := rowsInBlock * 8
				targetEnc := EncodingRawInt64
				targetBound := rawBytes
				if g.HasMinMax && forBitpackBeneficial(g.Min, g.Max, rowsInBlock) {
					targetEnc = EncodingFORBitpack
					targetBound = forBitpackEncodedBytes(g.Min, g.Max, rowsInBlock)
				}
				if g.StoredBytes >= targetBound && targetEnc != g.Encoding {
					fallbackDef := def
					fallbackDef.Encoding = targetEnc
					g, err = b.buildColumnBlockGranule(batch, fallbackDef, start, end)
					if err != nil {
						return ColumnPartColumn{}, ColumnPartColumnDescriptor{}, err
					}
				}
			}
		}
		owned := g
		if n := len(g.Payload); n == 0 {
			owned.Payload = nil
		} else if n <= len(payloadArena)-payloadArenaOff {
			dst := payloadArena[payloadArenaOff : payloadArenaOff+n : payloadArenaOff+n]
			copy(dst, g.Payload)
			payloadArenaOff += n
			owned.Payload = dst
		} else {
			remainingBlocks := (totalRows - start + blockRows - 1) / blockRows
			if remainingBlocks <= 1 || n >= maxPayloadArenaChunkBytes {
				dst := make([]byte, n)
				copy(dst, g.Payload)
				owned.Payload = dst
			} else {
				chunkLen := maxPayloadArenaChunkBytes
				if n <= maxPayloadArenaChunkBytes/remainingBlocks {
					chunkLen = n * remainingBlocks
				}
				payloadArena = make([]byte, chunkLen)
				dst := payloadArena[0:n:n]
				copy(dst, g.Payload)
				payloadArenaOff = n
				owned.Payload = dst
			}
		}
		// Sync column.Definition with Block 0 so addColumnDataSections records
		// section.Encoding == block0.Encoding (and section.Compression == block0.Compression
		// under AutoCodec) matching CP3's decodeColumnPartDescriptorSection contract.
		if len(column.Blocks) == 0 {
			if autoCodec {
				column.Definition.Encoding = owned.Encoding
				column.Definition.Compression = owned.Compression
			} else if owned.Encoding != column.Definition.Encoding {
				column.Definition.Encoding = owned.Encoding
			}
		}
		desc := ColumnBlockDescriptor{
			FirstRow:          start,
			RowCount:          end - start,
			FirstGranule:      start / b.opts.PartPolicy.RowsPerGranule,
			LastGranule:       (end - 1) / b.opts.PartPolicy.RowsPerGranule,
			Encoding:          owned.Encoding,
			Compression:       owned.Compression,
			RawBytes:          owned.RawBytes,
			StoredBytes:       owned.StoredBytes,
			CodecBlockOrdinal: len(column.Blocks),
		}
		column.Blocks = append(column.Blocks, ColumnBlock{Descriptor: desc, Granule: owned})
		descriptor.Blocks = append(descriptor.Blocks, desc)
	}
	return column, descriptor, nil
}

func (b *ColumnPartBuilder) buildColumnBlockGranule(batch Batch, def ColumnDefinition, start int, end int) (EncodedGranule, error) {
	cfg := Config{Encoding: def.Encoding, Compression: def.Compression, BuildCodec: b.opts.BuildCodec}
	b.builder.Reset(cfg)
	switch def.Type {
	case ColumnTypeFloat32:
		sourceValues := batch.Float32Columns[def.Name]
		if b.identityOrder {
			return b.builder.BuildFloat32(sourceValues[start:end])
		}
		b.float32s = ensureFloat32Len(b.float32s[:0], end-start)
		for row := start; row < end; row++ {
			b.float32s[row-start] = sourceValues[b.order[row]]
		}
		return b.builder.BuildFloat32(b.float32s)
	case ColumnTypeFloat64:
		sourceValues := batch.Float64Columns[def.Name]
		if b.identityOrder {
			return b.builder.BuildFloat64(sourceValues[start:end])
		}
		b.float64s = ensureFloat64Len(b.float64s[:0], end-start)
		for row := start; row < end; row++ {
			b.float64s[row-start] = sourceValues[b.order[row]]
		}
		return b.builder.BuildFloat64(b.float64s)
	case ColumnTypeInt8:
		sourceValues := batch.Int8Columns[def.Name]
		if b.identityOrder {
			return b.builder.BuildInt8(sourceValues[start:end])
		}
		b.int8s = ensureInt8Len(b.int8s[:0], end-start)
		for row := start; row < end; row++ {
			b.int8s[row-start] = sourceValues[b.order[row]]
		}
		return b.builder.BuildInt8(b.int8s)
	case ColumnTypeUint8:
		sourceValues := batch.Uint8Columns[def.Name]
		if b.identityOrder {
			return b.builder.BuildUint8(sourceValues[start:end])
		}
		b.u8s = ensureUint8Len(b.u8s[:0], end-start)
		for row := start; row < end; row++ {
			b.u8s[row-start] = sourceValues[b.order[row]]
		}
		return b.builder.BuildUint8(b.u8s)
	case ColumnTypeInt16:
		sourceValues := batch.Int16Columns[def.Name]
		if b.identityOrder {
			return b.builder.BuildInt16(sourceValues[start:end])
		}
		b.int16s = ensureInt16Len(b.int16s[:0], end-start)
		for row := start; row < end; row++ {
			b.int16s[row-start] = sourceValues[b.order[row]]
		}
		return b.builder.BuildInt16(b.int16s)
	case ColumnTypeUint16:
		sourceValues := batch.Uint16Columns[def.Name]
		if b.identityOrder {
			return b.builder.BuildUint16(sourceValues[start:end])
		}
		b.u16s = ensureUint16Len(b.u16s[:0], end-start)
		for row := start; row < end; row++ {
			b.u16s[row-start] = sourceValues[b.order[row]]
		}
		return b.builder.BuildUint16(b.u16s)
	case ColumnTypeInt32:
		sourceValues := batch.Int32Columns[def.Name]
		if b.identityOrder {
			return b.builder.BuildInt32(sourceValues[start:end])
		}
		b.int32s = ensureInt32Len(b.int32s[:0], end-start)
		for row := start; row < end; row++ {
			b.int32s[row-start] = sourceValues[b.order[row]]
		}
		return b.builder.BuildInt32(b.int32s)
	case ColumnTypeUint32:
		sourceValues := batch.Uint32Columns[def.Name]
		if b.identityOrder {
			return b.builder.BuildUint32(sourceValues[start:end])
		}
		b.u32s = ensureUint32Len(b.u32s[:0], end-start)
		for row := start; row < end; row++ {
			b.u32s[row-start] = sourceValues[b.order[row]]
		}
		return b.builder.BuildUint32(b.u32s)
	case ColumnTypeUint64:
		sourceValues := batch.Uint64Columns[def.Name]
		if b.identityOrder {
			return b.builder.BuildUint64(sourceValues[start:end])
		}
		b.u64s = ensureUint64Len(b.u64s[:0], end-start)
		for row := start; row < end; row++ {
			b.u64s[row-start] = sourceValues[b.order[row]]
		}
		return b.builder.BuildUint64(b.u64s)
	case ColumnTypeFloat16:
		sourceValues := batch.Float16Columns[def.Name]
		if b.identityOrder {
			return b.builder.BuildFloat16Bits(sourceValues[start:end])
		}
		b.float16s = ensureUint16Len(b.float16s[:0], end-start)
		for row := start; row < end; row++ {
			b.float16s[row-start] = sourceValues[b.order[row]]
		}
		return b.builder.BuildFloat16Bits(b.float16s)
	case ColumnTypeBFloat16:
		sourceValues := batch.BFloat16Columns[def.Name]
		if b.identityOrder {
			return b.builder.BuildBFloat16Bits(sourceValues[start:end])
		}
		b.bfloat16s = ensureUint16Len(b.bfloat16s[:0], end-start)
		for row := start; row < end; row++ {
			b.bfloat16s[row-start] = sourceValues[b.order[row]]
		}
		return b.builder.BuildBFloat16Bits(b.bfloat16s)
	case ColumnTypeFloat32Vector:
		sourceValues := batch.Float32Vectors[def.Name]
		values, err := b.gatherFloat32Dense(sourceValues, def.FixedWidthElements, start, end)
		if err != nil {
			return EncodedGranule{}, err
		}
		return b.builder.BuildFloat32Vector(values, end-start, def.FixedWidthElements)
	case ColumnTypeUint8Vector, ColumnTypeInt8Vector, ColumnTypeUint16Vector, ColumnTypeInt16Vector, ColumnTypeUint32Vector, ColumnTypeInt32Vector, ColumnTypeUint64Vector, ColumnTypeInt64Vector, ColumnTypeFloat16Vector, ColumnTypeBFloat16Vector, ColumnTypeFloat64Vector:
		elementWidth, ok := DenseFixedWidthVectorElementWidth(def.Type)
		if !ok {
			return EncodedGranule{}, fmt.Errorf("typedcolumn: unsupported dense vector type %s", def.Type)
		}
		values, err := b.gatherDenseFixedWidth(batch.DenseFixedWidthVectors[def.Name], def, start, end)
		if err != nil {
			return EncodedGranule{}, err
		}
		return b.builder.BuildDenseFixedWidth(values, end-start, def.FixedWidthElements, elementWidth)
	case ColumnTypeFixedBytes:
		values, err := b.gatherFixedBytes(batch.FixedBytesColumns[def.Name], def, start, end)
		if err != nil {
			return EncodedGranule{}, err
		}
		return b.builder.BuildFixedBytes(values, end-start, def.FixedWidthElements)
	case ColumnTypePackedBitVector, ColumnTypePackedUint2Vector, ColumnTypePackedUint4Vector:
		values, err := b.gatherPackedUint(batch.PackedUintColumns[def.Name], def, start, end)
		if err != nil {
			return EncodedGranule{}, err
		}
		return b.builder.BuildPackedUint(values, end-start, def.FixedWidthElements, def.BitsPerElement)
	case ColumnTypeUint32List, ColumnTypeStringList:
		list, err := b.gatherUint32OffsetsList(batch.Uint32OffsetsLists[def.Name], start, end)
		if err != nil {
			return EncodedGranule{}, err
		}
		return b.builder.BuildUint32OffsetsList(list.Rows, list.Offsets, list.Values)
	case ColumnTypeBytes:
		bytesColumn, err := b.gatherBytesOffsets(batch.BytesColumns[def.Name], start, end)
		if err != nil {
			return EncodedGranule{}, err
		}
		return b.builder.BuildBytes(bytesColumn.Rows, bytesColumn.Offsets, bytesColumn.Values)
	case ColumnTypeAdjacencyList:
		if def.Encoding == EncodingRawUint32OffsetsList {
			list, err := b.gatherUint32OffsetsList(batch.Uint32OffsetsLists[def.Name], start, end)
			if err != nil {
				return EncodedGranule{}, err
			}
			return b.builder.BuildUint32OffsetsList(list.Rows, list.Offsets, list.Values)
		}
		sourceValues := batch.Uint32Vectors[def.Name]
		values, err := b.gatherUint32Dense(sourceValues, def.FixedWidthElements, start, end)
		if err != nil {
			return EncodedGranule{}, err
		}
		return b.builder.BuildUint32Dense(values, end-start, def.FixedWidthElements)
	}

	sourceValues := batch.Columns[def.Name]
	var values64 []int64
	if b.identityOrder {
		values64 = sourceValues[start:end]
	} else {
		b.values64 = ensureInt64Len(b.values64[:0], end-start)
		for row := start; row < end; row++ {
			b.values64[row-start] = sourceValues[b.order[row]]
		}
		values64 = b.values64
	}
	if def.Encoding == EncodingNullableInt64 {
		var nulls, defaults []bool
		if b.identityOrder {
			if src := batch.Nulls[def.Name]; len(src) > 0 {
				nulls = src[start:end]
			}
			if src := batch.Defaults[def.Name]; len(src) > 0 {
				defaults = src[start:end]
			}
		} else {
			b.nulls = gatherOptionalBools(b.nulls[:0], batch.Nulls[def.Name], b.order, start, end)
			b.defaults = gatherOptionalBools(b.defaults[:0], batch.Defaults[def.Name], b.order, start, end)
			nulls = b.nulls
			defaults = b.defaults
		}
		defaultValue, hasDefaultValue := batch.DefaultValues[def.Name]
		if err := validateNullableInt64DefaultValue(def, defaultValue, hasDefaultValue); err != nil {
			return EncodedGranule{}, err
		}
		for i, v := range values64 {
			if boolAt(nulls, i) || boolAt(defaults, i) {
				continue
			}
			if err := validateNullableCarrierValue(def.Type, def.Name, v); err != nil {
				return EncodedGranule{}, err
			}
		}
		return b.builder.BuildNullableInt64(values64, nulls, defaults, defaultValue)
	}
	switch def.Type {
	case ColumnTypeInt64:
		return b.builder.BuildInt64(values64)
	case ColumnTypeLowCardinalityCode:
		b.codes32 = ensureUint32Len(b.codes32[:0], len(values64))
		for i, v := range values64 {
			if v < 0 || v > math.MaxUint32 {
				return EncodedGranule{}, fmt.Errorf("typedcolumn: code value %d outside uint32 for %s", v, def.Name)
			}
			b.codes32[i] = uint32(v)
		}
		return b.builder.BuildUint32Codes(b.codes32, def.Cardinality)
	case ColumnTypeBool:
		b.bools = ensureBoolLen(b.bools[:0], len(values64))
		for i, v := range values64 {
			if v != 0 && v != 1 {
				return EncodedGranule{}, fmt.Errorf("typedcolumn: bool value %d outside 0/1 for %s", v, def.Name)
			}
			b.bools[i] = v == 1
		}
		return b.builder.BuildBool(b.bools)
	default:
		return EncodedGranule{}, fmt.Errorf("typedcolumn: unsupported column type %s", def.Type)
	}
}

func isInt64SortCarrier(t ColumnType) bool {
	switch t {
	case ColumnTypeInt64, ColumnTypeLowCardinalityCode, ColumnTypeBool:
		return true
	default:
		return false
	}
}

func gatherOptionalBools(dst []bool, source []bool, order []int, start int, end int) []bool {
	if len(source) == 0 {
		return nil
	}
	out := ensureBoolLen(dst, end-start)
	for row := start; row < end; row++ {
		out[row-start] = source[order[row]]
	}
	return out
}

func validateNullableInt64DefaultValue(def ColumnDefinition, defaultValue int64, ok bool) error {
	if !ok {
		return nil
	}
	return validateNullableCarrierValue(def.Type, def.Name, defaultValue)
}

func validateNullableDecodedCarrierValues(columnType ColumnType, values []int64) error {
	for _, value := range values {
		if err := validateNullableCarrierValue(columnType, "scan", value); err != nil {
			return err
		}
	}
	return nil
}

func validateNullableCarrierValue(columnType ColumnType, name string, value int64) error {
	switch columnType {
	case ColumnTypeLowCardinalityCode:
		if value < 0 || value > math.MaxUint32 {
			return fmt.Errorf("typedcolumn: code value %d outside uint32 for %s", value, name)
		}
	case ColumnTypeBool:
		if value != 0 && value != 1 {
			return fmt.Errorf("typedcolumn: bool value %d outside 0/1 for %s", value, name)
		}
	}
	return nil
}

func exclusiveInt64Upper(v int64) int64 {
	if v == math.MaxInt64 {
		return math.MaxInt64
	}
	return v + 1
}
