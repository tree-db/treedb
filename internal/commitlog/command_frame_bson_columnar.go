package commitlog

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
)

const (
	collectionBatchBSONColumnarInnerVersion = uint16(1)
	collectionBatchBSONColumnarMaxFields    = 256
	collectionBatchBSONColumnarMaxColCap    = 4 << 20
	collectionBatchBSONColumnarMaxBodyCap   = 16 << 20
	collectionBatchBSONColumnarRingMaxBytes = 6 << 20
	collectionBatchColumnarZstdWindowSize   = 32 << 10
)

const (
	bsonHdrMode8 uint8 = iota
	bsonHdrMode9
	bsonHdrMode16
	bsonHdrModeBytes
)

const (
	bsonColKindNull uint8 = iota
	bsonColKindFixed1
	bsonColKindFixed4
	bsonColKindFixed8
	bsonColKindFixed12
	bsonColKindFixed16
	bsonColKindString
	bsonColKindSubdoc
	bsonColKindBinary
)

const (
	bsonOpGeneric uint8 = iota
	bsonOpHdr8String
	bsonOpHdr9String
	bsonOpHdr8Fixed8
	bsonOpHdr8Fixed4
	bsonOpHdr8Fixed1
	bsonOpHdr8Fixed12
	bsonOpHdr16Fixed8
)

// Columnar fields are contiguous per column (~15-60 KiB each), so a 32 KiB
// window fits inside L1/L2 cache across concurrent producers and yields both
// faster Zstd encoding and ~15-17% smaller WAL output than a 512 KiB window.
var collectionBatchColumnarZstdEncPool = sync.Pool{
	New: func() any {
		enc, _ := zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.SpeedFastest),
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderCRC(false),
			zstd.WithWindowSize(collectionBatchColumnarZstdWindowSize),
		)
		return enc
	},
}

// bsonColumnarFieldSpec holds hot per-column metadata packed tightly (40 bytes)
// for the inner document-extraction loop.
type bsonColumnarFieldSpec struct {
	hdrLo    uint64 // little-endian first min(8, hdrLen) bytes of hdr
	hdrHi    uint64 // little-endian bytes 8..min(16, hdrLen) of hdr (low byte when hdrLen == 9)
	hdrMask  uint64 // bitmask for hdrLo (hdrLen <= 8) or hdrHi (9 <= hdrLen <= 16)
	hdrLen   uint32 // len(hdr) == 1 + len(key)
	minCheck uint32 // minimum remaining doc bytes required at start of this field
	runEnd   uint16 // last consecutive column index sharing the same specialized string op
	hdrMode  uint8
	kind     uint8
	op       uint8
	width    int8 // >= 0 for fixed-width types, -1 for varlen types
	typ      byte
}

// bsonColumnarFieldCold holds cold schema metadata used only during schema
// setup, fallback header comparison, and body header assembly.
type bsonColumnarFieldCold struct {
	firstLen int    // approximate per-doc encoded bytes from doc0 for pre-sizing
	hdr      []byte // [typ, key..., 0x00] slice into doc0
	key      []byte // includes trailing 0x00 terminator during encode
}

func bsonColumnarColKind(typ byte, width int8) uint8 {
	switch width {
	case 0:
		return bsonColKindNull
	case 1:
		return bsonColKindFixed1
	case 4:
		return bsonColKindFixed4
	case 8:
		return bsonColKindFixed8
	case 12:
		return bsonColKindFixed12
	case 16:
		return bsonColKindFixed16
	default:
		switch typ {
		case 0x02:
			return bsonColKindString
		case 0x03, 0x04:
			return bsonColKindSubdoc
		case 0x05:
			return bsonColKindBinary
		default:
			return bsonColKindNull
		}
	}
}

func makeBSONColumnarFieldSpec(typ byte, width int8, firstLen int, hdr []byte) (bsonColumnarFieldSpec, bsonColumnarFieldCold) {
	sp := bsonColumnarFieldSpec{
		hdrLen: uint32(len(hdr)),
		kind:   bsonColumnarColKind(typ, width),
		width:  width,
		typ:    typ,
	}
	if len(hdr) >= 8 {
		sp.hdrLo = binary.LittleEndian.Uint64(hdr[:8])
		if len(hdr) == 8 {
			sp.hdrMask = ^uint64(0)
		} else if len(hdr) == 9 {
			sp.hdrHi = uint64(hdr[8])
			sp.hdrMask = 0xff
		} else if len(hdr) <= 16 {
			var tmp [8]byte
			copy(tmp[:], hdr[8:])
			sp.hdrHi = binary.LittleEndian.Uint64(tmp[:])
			if len(hdr) == 16 {
				sp.hdrMask = ^uint64(0)
			} else {
				sp.hdrMask = (uint64(1) << (uint(len(hdr)-8) * 8)) - 1
			}
		}
	} else {
		var tmp [8]byte
		copy(tmp[:], hdr)
		sp.hdrLo = binary.LittleEndian.Uint64(tmp[:])
		sp.hdrMask = (uint64(1) << (uint(len(hdr)) * 8)) - 1
	}
	cold := bsonColumnarFieldCold{
		firstLen: firstLen,
		hdr:      hdr,
		key:      hdr[1:],
	}
	return sp, cold
}

type bsonColumnarEncodeScratch struct {
	specs     []bsonColumnarFieldSpec
	coldSpecs []bsonColumnarFieldCold
	cols      [][]byte
	maxCols   int
	idsCol    []byte
	body      []byte

	wg            sync.WaitGroup
	workerFn      func()
	copyFn        func()
	workSpecs     []bsonColumnarFieldSpec
	workColdSpecs []bsonColumnarFieldCold
	workSlice     []CollectionDocument
	workDoc0Len   int
	workBudget    int
	workerOK      bool

	copyBody     []byte
	copyShards   [4]*bsonColumnarEncodeScratch
	copyNShards  int
	copyStartCol int
	copyEndCol   int
	copyOff      int
}

func (s *bsonColumnarEncodeScratch) runWorker() {
	s.workerOK = extractBSONColumnarSlice(s, s.workSpecs, s.workColdSpecs, s.workSlice, s.workDoc0Len, s.workBudget)
	s.wg.Done()
}

func (s *bsonColumnarEncodeScratch) runCopyWorker() {
	body := s.copyBody
	off := s.copyOff
	nShards := s.copyNShards
	for c := s.copyStartCol; c < s.copyEndCol; c++ {
		for k := 0; k < nShards; k++ {
			off += copy(body[off:], s.copyShards[k].cols[c])
		}
	}
	s.wg.Done()
}

var bsonColumnarActiveEncoders atomic.Int32

var bsonColumnarScratchRing = make(chan *bsonColumnarEncodeScratch, 16)

var bsonColumnarScratchPool = sync.Pool{
	New: func() any {
		s := &bsonColumnarEncodeScratch{
			specs:     make([]bsonColumnarFieldSpec, 0, 64),
			coldSpecs: make([]bsonColumnarFieldCold, 0, 64),
			cols:      make([][]byte, 0, 64),
			idsCol:    make([]byte, 0, 64<<10),
			body:      make([]byte, 0, 256<<10),
		}
		s.workerFn = s.runWorker
		s.copyFn = s.runCopyWorker
		return s
	},
}

func acquireBSONColumnarScratch() *bsonColumnarEncodeScratch {
	select {
	case s := <-bsonColumnarScratchRing:
		return s
	default:
		return bsonColumnarScratchPool.Get().(*bsonColumnarEncodeScratch)
	}
}

func releaseBSONColumnarScratch(s *bsonColumnarEncodeScratch) {
	if s == nil {
		return
	}
	s.specs = s.specs[:0]
	clear(s.coldSpecs[:cap(s.coldSpecs)])
	s.coldSpecs = s.coldSpecs[:0]
	s.workSpecs = nil
	s.workColdSpecs = nil
	s.workSlice = nil
	s.workDoc0Len = 0
	s.workBudget = 0
	s.workerOK = false
	s.copyBody = nil
	s.copyShards = [4]*bsonColumnarEncodeScratch{}
	s.copyNShards = 0
	s.copyStartCol = 0
	s.copyEndCol = 0
	s.copyOff = 0
	retained := 0
	if s.maxCols > 0 {
		cols := s.cols[:s.maxCols]
		for i := range cols {
			if cap(cols[i]) > collectionBatchBSONColumnarMaxColCap {
				cols[i] = nil
			} else {
				cols[i] = cols[i][:0]
				retained += cap(cols[i])
			}
		}
	}
	if cap(s.idsCol) > collectionBatchBSONColumnarMaxColCap {
		s.idsCol = nil
	} else {
		s.idsCol = s.idsCol[:0]
		retained += cap(s.idsCol)
	}
	if cap(s.body) > collectionBatchBSONColumnarMaxBodyCap {
		s.body = nil
	} else {
		s.body = s.body[:0]
		retained += cap(s.body)
	}
	if retained <= collectionBatchBSONColumnarRingMaxBytes {
		select {
		case bsonColumnarScratchRing <- s:
			return
		default:
		}
	}
	bsonColumnarScratchPool.Put(s)
}

func loadU64LE(p unsafe.Pointer) uint64 {
	return binary.LittleEndian.Uint64(unsafe.Slice((*byte)(p), 8))
}

func storeU64LE(p unsafe.Pointer, v uint64) {
	binary.LittleEndian.PutUint64(unsafe.Slice((*byte)(p), 8), v)
}

func loadU32LE(p unsafe.Pointer) uint32 {
	return binary.LittleEndian.Uint32(unsafe.Slice((*byte)(p), 4))
}

func storeU32LE(p unsafe.Pointer, v uint32) {
	binary.LittleEndian.PutUint32(unsafe.Slice((*byte)(p), 4), v)
}

// bsonColumnarFixedWidth returns the byte width of supported fixed-width BSON
// types, or -1 for variable-length / unsupported types.
func bsonColumnarFixedWidth(typ byte) int {
	switch typ {
	case 0x01, 0x09, 0x11, 0x12: // double, datetime, timestamp, int64
		return 8
	case 0x07: // ObjectID
		return 12
	case 0x08: // boolean
		return 1
	case 0x0A: // null
		return 0
	case 0x10: // int32
		return 4
	case 0x13: // decimal128
		return 16
	default:
		return -1
	}
}

func bsonColumnarTypeSupported(typ byte) bool {
	return typ == 0x02 || typ == 0x03 || typ == 0x04 || typ == 0x05 || bsonColumnarFixedWidth(typ) >= 0
}

// parseBSONColumnarSchema inspects doc0 and extracts its field specs if doc0 is
// a valid flat BSON document containing only supported field types. It also
// returns minDocBytes, the minimum valid document byte length for this schema.
func parseBSONColumnarSchema(doc0 []byte, dst []bsonColumnarFieldSpec, coldDst []bsonColumnarFieldCold) ([]bsonColumnarFieldSpec, []bsonColumnarFieldCold, int, bool) {
	n := len(doc0)
	if n < 5 || doc0[n-1] != 0 {
		return nil, nil, 0, false
	}
	if int(binary.LittleEndian.Uint32(doc0[0:4])) != n {
		return nil, nil, 0, false
	}
	specs := dst[:0]
	coldSpecs := coldDst[:0]
	pos := 4
	end := n - 1
	for pos < end {
		typPos := pos
		typ := doc0[pos]
		pos++
		if !bsonColumnarTypeSupported(typ) {
			return nil, nil, 0, false
		}
		z := bytes.IndexByte(doc0[pos:end], 0)
		if z <= 0 || z > 65535 {
			return nil, nil, 0, false
		}
		pos += z + 1
		hdr := doc0[typPos:pos]
		if len(specs) >= collectionBatchBSONColumnarMaxFields {
			return nil, nil, 0, false
		}
		if w := bsonColumnarFixedWidth(typ); w >= 0 {
			if pos+w > end {
				return nil, nil, 0, false
			}
			sp, cold := makeBSONColumnarFieldSpec(typ, int8(w), w, hdr)
			specs = append(specs, sp)
			coldSpecs = append(coldSpecs, cold)
			pos += w
			continue
		}
		switch typ {
		case 0x02: // UTF-8 string: uint32 len (includes trailing NUL) + bytes
			if pos+5 > end {
				return nil, nil, 0, false
			}
			l32 := binary.LittleEndian.Uint32(doc0[pos : pos+4])
			if uint(l32)-1 >= uint(end-(pos+4)) {
				return nil, nil, 0, false
			}
			l := int(l32)
			if doc0[pos+4+l-1] != 0 {
				return nil, nil, 0, false
			}
			sp, cold := makeBSONColumnarFieldSpec(typ, -1, l+1, hdr)
			specs = append(specs, sp)
			coldSpecs = append(coldSpecs, cold)
			pos += 4 + l
		case 0x03, 0x04: // Embedded document / Array: uint32 totalLen (includes 4B len + trailing NUL)
			if pos+5 > end {
				return nil, nil, 0, false
			}
			l32 := binary.LittleEndian.Uint32(doc0[pos : pos+4])
			if l32 < 5 || uint(l32) > uint(end-pos) {
				return nil, nil, 0, false
			}
			l := int(l32)
			if doc0[pos+l-1] != 0 {
				return nil, nil, 0, false
			}
			sp, cold := makeBSONColumnarFieldSpec(typ, -1, l-3, hdr)
			specs = append(specs, sp)
			coldSpecs = append(coldSpecs, cold)
			pos += l
		case 0x05: // Binary: uint32 len + uint8 subtype + bytes
			if pos+5 > end {
				return nil, nil, 0, false
			}
			l32 := binary.LittleEndian.Uint32(doc0[pos : pos+4])
			if uint(l32) > uint(end-pos-5) {
				return nil, nil, 0, false
			}
			l := int(l32)
			sp, cold := makeBSONColumnarFieldSpec(typ, -1, l+2, hdr)
			specs = append(specs, sp)
			coldSpecs = append(coldSpecs, cold)
			pos += 5 + l
		default:
			return nil, nil, 0, false
		}
	}
	if pos != end || len(specs) == 0 {
		return nil, nil, 0, false
	}

	// Backward pass: compute minimum remaining document bytes at each column so
	// header load widths (8B/9B/16B) and specialized ops are provably in-bounds
	// for every valid document matching this schema.
	minRem := 0
	for c := len(specs) - 1; c >= 0; c-- {
		sp := &specs[c]
		hl := int(sp.hdrLen)
		var fieldMin int
		if sp.width >= 0 {
			fieldMin = hl + int(sp.width)
		} else {
			fieldMin = hl + 5
		}
		minRem += fieldMin
		switch {
		case hl <= 8 && minRem >= 8:
			sp.hdrMode = bsonHdrMode8
		case hl == 9:
			sp.hdrMode = bsonHdrMode9
		case hl >= 10 && hl <= 16 && minRem >= 16:
			sp.hdrMode = bsonHdrMode16
		default:
			sp.hdrMode = bsonHdrModeBytes
		}
		sp.op = bsonOpGeneric
		sp.minCheck = uint32(fieldMin)
		switch sp.hdrMode {
		case bsonHdrMode8:
			if sp.minCheck < 8 {
				sp.minCheck = 8
			}
			switch sp.kind {
			case bsonColKindString:
				sp.op = bsonOpHdr8String
			case bsonColKindFixed8:
				sp.op = bsonOpHdr8Fixed8
			case bsonColKindFixed4:
				sp.op = bsonOpHdr8Fixed4
			case bsonColKindFixed1:
				sp.op = bsonOpHdr8Fixed1
			case bsonColKindFixed12:
				sp.op = bsonOpHdr8Fixed12
			}
		case bsonHdrMode9:
			if sp.minCheck < 9 {
				sp.minCheck = 9
			}
			if sp.kind == bsonColKindString {
				sp.op = bsonOpHdr9String
			}
		case bsonHdrMode16:
			if sp.minCheck < 16 {
				sp.minCheck = 16
			}
			if sp.kind == bsonColKindFixed8 {
				sp.op = bsonOpHdr16Fixed8
			}
		}
		if c < len(specs)-1 && specs[c+1].op == sp.op && (sp.op == bsonOpHdr9String || sp.op == bsonOpHdr8String) {
			sp.runEnd = specs[c+1].runEnd
		} else {
			sp.runEnd = uint16(c)
		}
	}
	return specs, coldSpecs, 5 + minRem, true
}

//go:noinline
func appendBSONColumnarVarlenSlow(cols [][]byte, c, pos, l int, payload []byte) int {
	col := cols[c][:pos]
	if l < 128 {
		col = append(col, byte(l))
	} else {
		col = binary.AppendUvarint(col, uint64(l))
	}
	col = append(col, payload...)
	newPos := len(col)
	cols[c] = col[:cap(col)]
	return newPos
}

//go:noinline
func appendBSONColumnarIDSlow(idBuf []byte, pos int, id []byte) ([]byte, int) {
	idLen := len(id)
	col := idBuf[:pos]
	if idLen < 128 {
		col = append(col, byte(idLen))
	} else {
		col = binary.AppendUvarint(col, uint64(idLen))
	}
	col = append(col, id...)
	return col[:cap(col)], len(col)
}

type bsonColCursor struct {
	base unsafe.Pointer
	cap  int
	pos  int
}

func extractBSONColumnarSlice(dst *bsonColumnarEncodeScratch, specs []bsonColumnarFieldSpec, coldSpecs []bsonColumnarFieldCold, slice []CollectionDocument, doc0Len, budget int) bool {
	ncols := len(specs)
	if cap(dst.cols) < ncols {
		newCols := make([][]byte, ncols)
		copy(newCols, dst.cols[:dst.maxCols])
		dst.cols = newCols
	} else {
		dst.cols = dst.cols[:ncols]
	}
	if ncols > dst.maxCols {
		dst.maxCols = ncols
	}
	cols := dst.cols
	nSlice := len(slice)
	if nSlice == 0 {
		dst.idsCol = dst.idsCol[:0]
		for c := 0; c < ncols; c++ {
			cols[c] = cols[c][:0]
		}
		return true
	}

	avgDocLen := budget / nSlice
	if doc0Len < 1 {
		doc0Len = 1
	}

	// Pre-size columns cleanly:
	// - Fixed-width columns get exact length nSlice*w (zero cap checks / header writes in loop).
	// - Variable-length columns retain their learned capacity across calls (never shrunk) and
	//   cold-allocate with avgDocLen/doc0Len scaling + slack to prevent growslice reallocations.
	var cur [collectionBatchBSONColumnarMaxFields]bsonColCursor
	varlenBudget := budget*2 + nSlice*ncols*16
	if varlenBudget > collectionBatchBSONColumnarMaxBodyCap {
		varlenBudget = collectionBatchBSONColumnarMaxBodyCap
	}
	for c := 0; c < ncols; c++ {
		if w := int(specs[c].width); w >= 0 {
			exact := nSlice * w
			if exact == 0 {
				cols[c] = cols[c][:0]
				continue
			}
			if cap(cols[c]) < exact {
				cols[c] = make([]byte, exact)
			} else {
				cols[c] = cols[c][:exact]
			}
			cur[c] = bsonColCursor{
				base: unsafe.Pointer(unsafe.SliceData(cols[c])),
				cap:  exact,
			}
			continue
		}
		fl := coldSpecs[c].firstLen
		if fl < 1 {
			fl = 1
		}
		est := nSlice * fl
		if avgDocLen > doc0Len {
			est = (est/doc0Len)*avgDocLen + (est%doc0Len)*avgDocLen/doc0Len
		}
		est = est*2 + nSlice*16
		if est > varlenBudget {
			est = varlenBudget
		}
		if est > collectionBatchBSONColumnarMaxColCap {
			est = collectionBatchBSONColumnarMaxColCap
		}
		if est < 64 {
			est = 64
		}
		if cap(cols[c]) < est {
			cols[c] = make([]byte, est)
			if varlenBudget > est {
				varlenBudget -= est
			} else {
				varlenBudget = 0
			}
		} else {
			cols[c] = cols[c][:cap(cols[c])]
		}
		cur[c] = bsonColCursor{
			base: unsafe.Pointer(unsafe.SliceData(cols[c])),
			cap:  len(cols[c]),
		}
	}

	idUnit := len(slice[0].ID) + 2
	if len(slice[nSlice-1].ID)+2 > idUnit {
		idUnit = len(slice[nSlice-1].ID) + 2
	}
	estIDs := nSlice*idUnit + nSlice*4
	if estIDs > collectionBatchBSONColumnarMaxColCap {
		estIDs = collectionBatchBSONColumnarMaxColCap
	}
	if cap(dst.idsCol) < estIDs {
		dst.idsCol = make([]byte, estIDs)
	} else {
		dst.idsCol = dst.idsCol[:cap(dst.idsCol)]
	}
	idBuf := dst.idsCol
	idBase := unsafe.Pointer(unsafe.SliceData(idBuf))
	idCap := len(idBuf)
	idPos := 0

	specsBase := unsafe.Pointer(unsafe.SliceData(specs))
	curBase := unsafe.Pointer(&cur[0])
	const specSize = unsafe.Sizeof(bsonColumnarFieldSpec{})
	const curSize = unsafe.Sizeof(bsonColCursor{})

	off4, off8, off12, off16 := 0, 0, 0, 0
	for i := range slice {
		doc := &slice[i]
		id := doc.ID
		idLen := len(id)
		if idLen < 128 && idCap-idPos >= 1+idLen {
			dstPtr := unsafe.Add(idBase, idPos)
			*(*byte)(dstPtr) = byte(idLen)
			if idLen > 0 {
				valDst := unsafe.Add(dstPtr, 1)
				idSrc := unsafe.Pointer(unsafe.SliceData(id))
				if idLen >= 8 && idLen <= 16 {
					storeU64LE(valDst, loadU64LE(idSrc))
					storeU64LE(unsafe.Add(valDst, idLen-8), loadU64LE(unsafe.Add(idSrc, idLen-8)))
				} else if idLen > 16 && idLen <= 32 {
					storeU64LE(valDst, loadU64LE(idSrc))
					storeU64LE(unsafe.Add(valDst, 8), loadU64LE(unsafe.Add(idSrc, 8)))
					storeU64LE(unsafe.Add(valDst, idLen-16), loadU64LE(unsafe.Add(idSrc, idLen-16)))
					storeU64LE(unsafe.Add(valDst, idLen-8), loadU64LE(unsafe.Add(idSrc, idLen-8)))
				} else {
					copy(unsafe.Slice((*byte)(valDst), idLen), id)
				}
			}
			idPos += 1 + idLen
		} else {
			idBuf, idPos = appendBSONColumnarIDSlow(idBuf, idPos, id)
			idBase = unsafe.Pointer(unsafe.SliceData(idBuf))
			idCap = len(idBuf)
		}

		b := doc.Document
		bn := len(b)
		if bn < 5 {
			dst.idsCol = idBuf[:idPos]
			return false
		}
		docBase := unsafe.Pointer(unsafe.SliceData(b))
		if *(*byte)(unsafe.Add(docBase, bn-1)) != 0 || int(loadU32LE(docBase)) != bn {
			dst.idsCol = idBuf[:idPos]
			return false
		}
		p := 4
		e := bn - 1

		for c := 0; c < ncols; c++ {
			sp := (*bsonColumnarFieldSpec)(unsafe.Add(specsBase, uintptr(c)*specSize))
			switch sp.op {
			case bsonOpHdr9String:
				endC := int(sp.runEnd)
				for {
					if e-p < 14 || loadU64LE(unsafe.Add(docBase, p)) != sp.hdrLo || *(*byte)(unsafe.Add(docBase, p+8)) != byte(sp.hdrHi) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l32 := loadU32LE(unsafe.Add(docBase, p+9))
					valStart := p + 13
					if uint(l32)-1 >= uint(e-valStart) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l := int(l32)
					end := valStart + l
					if *(*byte)(unsafe.Add(docBase, end-1)) != 0 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					cc := (*bsonColCursor)(unsafe.Add(curBase, uintptr(c)*curSize))
					pos := cc.pos
					if l < 128 && cc.cap-pos >= 1+l {
						dstPtr := unsafe.Add(cc.base, pos)
						*(*byte)(dstPtr) = byte(l)
						valDst := unsafe.Add(dstPtr, 1)
						srcPtr := unsafe.Add(docBase, valStart)
						if l <= 16 {
							if l >= 8 {
								storeU64LE(valDst, loadU64LE(srcPtr))
								storeU64LE(unsafe.Add(valDst, l-8), loadU64LE(unsafe.Add(srcPtr, l-8)))
							} else if l >= 4 {
								storeU32LE(valDst, loadU32LE(srcPtr))
								storeU32LE(unsafe.Add(valDst, l-4), loadU32LE(unsafe.Add(srcPtr, l-4)))
							} else {
								*(*byte)(valDst) = *(*byte)(srcPtr)
								if l >= 2 {
									*(*byte)(unsafe.Add(valDst, 1)) = *(*byte)(unsafe.Add(srcPtr, 1))
									if l == 3 {
										*(*byte)(unsafe.Add(valDst, 2)) = *(*byte)(unsafe.Add(srcPtr, 2))
									}
								}
							}
						} else if l <= 32 {
							storeU64LE(valDst, loadU64LE(srcPtr))
							storeU64LE(unsafe.Add(valDst, 8), loadU64LE(unsafe.Add(srcPtr, 8)))
							storeU64LE(unsafe.Add(valDst, l-16), loadU64LE(unsafe.Add(srcPtr, l-16)))
							storeU64LE(unsafe.Add(valDst, l-8), loadU64LE(unsafe.Add(srcPtr, l-8)))
						} else {
							copy(unsafe.Slice((*byte)(valDst), l), unsafe.Slice((*byte)(srcPtr), l))
						}
						cc.pos = pos + 1 + l
					} else {
						cc.pos = appendBSONColumnarVarlenSlow(cols, c, pos, l, b[valStart:end])
						cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
						cc.cap = len(cols[c])
					}
					p = end
					if c >= endC {
						break
					}
					c++
					sp = (*bsonColumnarFieldSpec)(unsafe.Add(specsBase, uintptr(c)*specSize))
				}

			case bsonOpHdr8String:
				endC := int(sp.runEnd)
				for {
					hl := int(sp.hdrLen)
					valStart := p + hl + 4
					if e-p < hl+5 || (loadU64LE(unsafe.Add(docBase, p))&sp.hdrMask) != sp.hdrLo {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l32 := loadU32LE(unsafe.Add(docBase, p+hl))
					if uint(l32)-1 >= uint(e-valStart) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l := int(l32)
					end := valStart + l
					if *(*byte)(unsafe.Add(docBase, end-1)) != 0 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					cc := (*bsonColCursor)(unsafe.Add(curBase, uintptr(c)*curSize))
					pos := cc.pos
					if l < 128 && cc.cap-pos >= 1+l {
						dstPtr := unsafe.Add(cc.base, pos)
						*(*byte)(dstPtr) = byte(l)
						valDst := unsafe.Add(dstPtr, 1)
						srcPtr := unsafe.Add(docBase, valStart)
						if l <= 16 {
							if l >= 8 {
								storeU64LE(valDst, loadU64LE(srcPtr))
								storeU64LE(unsafe.Add(valDst, l-8), loadU64LE(unsafe.Add(srcPtr, l-8)))
							} else if l >= 4 {
								storeU32LE(valDst, loadU32LE(srcPtr))
								storeU32LE(unsafe.Add(valDst, l-4), loadU32LE(unsafe.Add(srcPtr, l-4)))
							} else {
								*(*byte)(valDst) = *(*byte)(srcPtr)
								if l >= 2 {
									*(*byte)(unsafe.Add(valDst, 1)) = *(*byte)(unsafe.Add(srcPtr, 1))
									if l == 3 {
										*(*byte)(unsafe.Add(valDst, 2)) = *(*byte)(unsafe.Add(srcPtr, 2))
									}
								}
							}
						} else if l <= 32 {
							storeU64LE(valDst, loadU64LE(srcPtr))
							storeU64LE(unsafe.Add(valDst, 8), loadU64LE(unsafe.Add(srcPtr, 8)))
							storeU64LE(unsafe.Add(valDst, l-16), loadU64LE(unsafe.Add(srcPtr, l-16)))
							storeU64LE(unsafe.Add(valDst, l-8), loadU64LE(unsafe.Add(srcPtr, l-8)))
						} else {
							copy(unsafe.Slice((*byte)(valDst), l), unsafe.Slice((*byte)(srcPtr), l))
						}
						cc.pos = pos + 1 + l
					} else {
						cc.pos = appendBSONColumnarVarlenSlow(cols, c, pos, l, b[valStart:end])
						cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
						cc.cap = len(cols[c])
					}
					p = end
					if c >= endC {
						break
					}
					c++
					sp = (*bsonColumnarFieldSpec)(unsafe.Add(specsBase, uintptr(c)*specSize))
				}

			case bsonOpHdr8Fixed8:
				hl := int(sp.hdrLen)
				if e-p < hl+8 || (loadU64LE(unsafe.Add(docBase, p))&sp.hdrMask) != sp.hdrLo {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				cc := (*bsonColCursor)(unsafe.Add(curBase, uintptr(c)*curSize))
				storeU64LE(unsafe.Add(cc.base, off8), loadU64LE(unsafe.Add(docBase, p+hl)))
				p += hl + 8

			case bsonOpHdr8Fixed4:
				hl := int(sp.hdrLen)
				if e-p < int(sp.minCheck) || (loadU64LE(unsafe.Add(docBase, p))&sp.hdrMask) != sp.hdrLo {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				cc := (*bsonColCursor)(unsafe.Add(curBase, uintptr(c)*curSize))
				storeU32LE(unsafe.Add(cc.base, off4), loadU32LE(unsafe.Add(docBase, p+hl)))
				p += hl + 4

			case bsonOpHdr8Fixed1:
				hl := int(sp.hdrLen)
				if e-p < int(sp.minCheck) || (loadU64LE(unsafe.Add(docBase, p))&sp.hdrMask) != sp.hdrLo {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				cc := (*bsonColCursor)(unsafe.Add(curBase, uintptr(c)*curSize))
				*(*byte)(unsafe.Add(cc.base, i)) = *(*byte)(unsafe.Add(docBase, p+hl))
				p += hl + 1

			case bsonOpHdr8Fixed12:
				hl := int(sp.hdrLen)
				if e-p < hl+12 || (loadU64LE(unsafe.Add(docBase, p))&sp.hdrMask) != sp.hdrLo {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				cc := (*bsonColCursor)(unsafe.Add(curBase, uintptr(c)*curSize))
				dst12 := unsafe.Add(cc.base, off12)
				src12 := unsafe.Add(docBase, p+hl)
				storeU64LE(dst12, loadU64LE(src12))
				storeU32LE(unsafe.Add(dst12, 8), loadU32LE(unsafe.Add(src12, 8)))
				p += hl + 12

			case bsonOpHdr16Fixed8:
				hl := int(sp.hdrLen)
				if e-p < hl+8 || loadU64LE(unsafe.Add(docBase, p)) != sp.hdrLo || (loadU64LE(unsafe.Add(docBase, p+8))&sp.hdrMask) != sp.hdrHi {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				cc := (*bsonColCursor)(unsafe.Add(curBase, uintptr(c)*curSize))
				storeU64LE(unsafe.Add(cc.base, off8), loadU64LE(unsafe.Add(docBase, p+hl)))
				p += hl + 8

			default:
				hl := int(sp.hdrLen)
				if e-p < int(sp.minCheck) {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				switch sp.hdrMode {
				case bsonHdrMode8:
					if (loadU64LE(unsafe.Add(docBase, p)) & sp.hdrMask) != sp.hdrLo {
						dst.idsCol = idBuf[:idPos]
						return false
					}
				case bsonHdrMode9:
					if loadU64LE(unsafe.Add(docBase, p)) != sp.hdrLo || *(*byte)(unsafe.Add(docBase, p+8)) != byte(sp.hdrHi) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
				case bsonHdrMode16:
					if loadU64LE(unsafe.Add(docBase, p)) != sp.hdrLo || (loadU64LE(unsafe.Add(docBase, p+8))&sp.hdrMask) != sp.hdrHi {
						dst.idsCol = idBuf[:idPos]
						return false
					}
				default:
					if !bytes.Equal(b[p:p+hl], coldSpecs[c].hdr) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
				}
				p += hl
				cc := (*bsonColCursor)(unsafe.Add(curBase, uintptr(c)*curSize))
				switch sp.kind {
				case bsonColKindNull:
					// zero payload bytes
				case bsonColKindFixed1:
					if e-p < 1 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					*(*byte)(unsafe.Add(cc.base, i)) = *(*byte)(unsafe.Add(docBase, p))
					p++
				case bsonColKindFixed4:
					if e-p < 4 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					storeU32LE(unsafe.Add(cc.base, off4), loadU32LE(unsafe.Add(docBase, p)))
					p += 4
				case bsonColKindFixed8:
					if e-p < 8 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					storeU64LE(unsafe.Add(cc.base, off8), loadU64LE(unsafe.Add(docBase, p)))
					p += 8
				case bsonColKindFixed12:
					if e-p < 12 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					dst12 := unsafe.Add(cc.base, off12)
					src12 := unsafe.Add(docBase, p)
					storeU64LE(dst12, loadU64LE(src12))
					storeU32LE(unsafe.Add(dst12, 8), loadU32LE(unsafe.Add(src12, 8)))
					p += 12
				case bsonColKindFixed16:
					if e-p < 16 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					dst16 := unsafe.Add(cc.base, off16)
					src16 := unsafe.Add(docBase, p)
					storeU64LE(dst16, loadU64LE(src16))
					storeU64LE(unsafe.Add(dst16, 8), loadU64LE(unsafe.Add(src16, 8)))
					p += 16
				case bsonColKindString:
					if e-p < 5 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l32 := loadU32LE(unsafe.Add(docBase, p))
					valStart := p + 4
					if uint(l32)-1 >= uint(e-valStart) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l := int(l32)
					end := valStart + l
					if *(*byte)(unsafe.Add(docBase, end-1)) != 0 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					pos := cc.pos
					if l < 128 && cc.cap-pos >= 1+l {
						dstPtr := unsafe.Add(cc.base, pos)
						*(*byte)(dstPtr) = byte(l)
						copy(unsafe.Slice((*byte)(unsafe.Add(dstPtr, 1)), l), unsafe.Slice((*byte)(unsafe.Add(docBase, valStart)), l))
						cc.pos = pos + 1 + l
					} else {
						cc.pos = appendBSONColumnarVarlenSlow(cols, c, pos, l, b[valStart:end])
						cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
						cc.cap = len(cols[c])
					}
					p = end
				case bsonColKindSubdoc:
					if e-p < 5 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l32 := loadU32LE(unsafe.Add(docBase, p))
					if l32 < 5 || uint(l32) > uint(e-p) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l := int(l32)
					end := p + l
					if *(*byte)(unsafe.Add(docBase, end-1)) != 0 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					bodyLen := l - 4
					pos := cc.pos
					if l < 128 && cc.cap-pos >= 1+bodyLen {
						dstPtr := unsafe.Add(cc.base, pos)
						*(*byte)(dstPtr) = byte(l)
						copy(unsafe.Slice((*byte)(unsafe.Add(dstPtr, 1)), bodyLen), unsafe.Slice((*byte)(unsafe.Add(docBase, p+4)), bodyLen))
						cc.pos = pos + 1 + bodyLen
					} else {
						cc.pos = appendBSONColumnarVarlenSlow(cols, c, pos, l, b[p+4:end])
						cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
						cc.cap = len(cols[c])
					}
					p = end
				case bsonColKindBinary:
					if e-p < 5 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l32 := loadU32LE(unsafe.Add(docBase, p))
					if uint(l32) > uint(e-p-5) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l := int(l32)
					payloadLen := 1 + l
					end := p + 5 + l
					pos := cc.pos
					if l < 128 && cc.cap-pos >= 1+payloadLen {
						dstPtr := unsafe.Add(cc.base, pos)
						*(*byte)(dstPtr) = byte(l)
						copy(unsafe.Slice((*byte)(unsafe.Add(dstPtr, 1)), payloadLen), unsafe.Slice((*byte)(unsafe.Add(docBase, p+4)), payloadLen))
						cc.pos = pos + 1 + payloadLen
					} else {
						cc.pos = appendBSONColumnarVarlenSlow(cols, c, pos, l, b[p+4:end])
						cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
						cc.cap = len(cols[c])
					}
					p = end
				default:
					dst.idsCol = idBuf[:idPos]
					return false
				}
			}
		}
		if p != e {
			dst.idsCol = idBuf[:idPos]
			return false
		}
		off4 += 4
		off8 += 8
		off12 += 12
		off16 += 16
	}

	// Trim variable-length columns to their exact written lengths.
	for c := 0; c < ncols; c++ {
		if specs[c].width < 0 {
			cols[c] = cols[c][:cur[c].pos]
		}
	}
	dst.idsCol = idBuf[:idPos]
	return true
}

func buildBSONColumnarBody(s *bsonColumnarEncodeScratch, collection string, ordered []CollectionDocument, rawTotal int) ([]byte, bool) {
	if len(ordered) < 2 || len(collection) == 0 {
		return nil, false
	}
	// Fast O(1) rejection for JSON, template-v1, and arbitrary non-BSON blobs.
	doc0 := ordered[0].Document
	if len(doc0) < 5 || doc0[len(doc0)-1] != 0 || int(binary.LittleEndian.Uint32(doc0[0:4])) != len(doc0) {
		return nil, false
	}

	specs, coldSpecs, minDocBytes, ok := parseBSONColumnarSchema(doc0, s.specs, s.coldSpecs)
	if !ok {
		return nil, false
	}
	// Fail fast before allocating if rawTotal cannot even hold len(ordered)
	// minimum-sized documents matching this schema.
	if rawTotal <= 0 || uint64(len(ordered))*uint64(8+1+minDocBytes) > uint64(rawTotal) {
		return nil, false
	}
	s.specs = specs
	s.coldSpecs = coldSpecs
	ncols := len(specs)
	doc0Len := len(doc0)

	active := bsonColumnarActiveEncoders.Add(1)
	defer bsonColumnarActiveEncoders.Add(-1)
	maxProcs := runtime.GOMAXPROCS(0)
	nShards := 1
	if maxProcs >= 4 && len(ordered) >= 1024 && int(active) <= 2 {
		nShards = 4
	} else if maxProcs > 1 && len(ordered) >= 512 && int(active) <= maxProcs/2 {
		nShards = 2
	}

	var shards [4]*bsonColumnarEncodeScratch
	shards[0] = s
	if nShards == 4 {
		s2 := acquireBSONColumnarScratch()
		defer releaseBSONColumnarScratch(s2)
		s3 := acquireBSONColumnarScratch()
		defer releaseBSONColumnarScratch(s3)
		s4 := acquireBSONColumnarScratch()
		defer releaseBSONColumnarScratch(s4)
		shards[1], shards[2], shards[3] = s2, s3, s4

		n := len(ordered)
		q1 := n / 4
		q2 := n / 2
		q3 := (3 * n) / 4
		qBudget := rawTotal / 4

		s2.workSpecs, s2.workColdSpecs, s2.workSlice, s2.workDoc0Len, s2.workBudget = specs, coldSpecs, ordered[q1:q2], doc0Len, qBudget
		s3.workSpecs, s3.workColdSpecs, s3.workSlice, s3.workDoc0Len, s3.workBudget = specs, coldSpecs, ordered[q2:q3], doc0Len, qBudget
		s4.workSpecs, s4.workColdSpecs, s4.workSlice, s4.workDoc0Len, s4.workBudget = specs, coldSpecs, ordered[q3:], doc0Len, rawTotal-3*qBudget

		s2.wg.Add(1)
		s3.wg.Add(1)
		s4.wg.Add(1)
		go s2.workerFn()
		go s3.workerFn()
		go s4.workerFn()
		leftOK := extractBSONColumnarSlice(s, specs, coldSpecs, ordered[:q1], doc0Len, qBudget)
		s2.wg.Wait()
		s3.wg.Wait()
		s4.wg.Wait()
		if !leftOK || !s2.workerOK || !s3.workerOK || !s4.workerOK {
			return nil, false
		}
	} else if nShards == 2 {
		s2 := acquireBSONColumnarScratch()
		defer releaseBSONColumnarScratch(s2)
		shards[1] = s2
		mid := len(ordered) / 2
		halfBudget := rawTotal / 2
		s2.workSpecs = specs
		s2.workColdSpecs = coldSpecs
		s2.workSlice = ordered[mid:]
		s2.workDoc0Len = doc0Len
		s2.workBudget = rawTotal - halfBudget
		s2.wg.Add(1)
		go s2.workerFn()
		leftOK := extractBSONColumnarSlice(s, specs, coldSpecs, ordered[:mid], doc0Len, halfBudget)
		s2.wg.Wait()
		if !leftOK || !s2.workerOK {
			return nil, false
		}
	} else {
		if !extractBSONColumnarSlice(s, specs, coldSpecs, ordered, doc0Len, rawTotal) {
			return nil, false
		}
	}

	// Compute exact columnar body size and per-column byte offsets.
	headerLen := 2 + 4 + 4 + 2 + len(collection)
	for c := 0; c < ncols; c++ {
		headerLen += 1 + 2 + len(coldSpecs[c].key) - 1 // exclude trailing NUL
	}
	idsBytes := 0
	for k := 0; k < nShards; k++ {
		idsBytes += len(shards[k].idsCol)
	}
	var colOffsets [collectionBatchBSONColumnarMaxFields]int
	curOff := headerLen + idsBytes
	for c := 0; c < ncols; c++ {
		colOffsets[c] = curOff
		for k := 0; k < nShards; k++ {
			curOff += len(shards[k].cols[c])
		}
	}
	bodyLen := curOff
	if uint64(bodyLen) > collectionBatchS2MaxDecodedBytes {
		return nil, false
	}
	if cap(s.body) < bodyLen {
		s.body = make([]byte, bodyLen)
	} else {
		s.body = s.body[:bodyLen]
	}
	body := s.body
	off := 0
	binary.LittleEndian.PutUint16(body[off:off+2], collectionBatchBSONColumnarInnerVersion)
	off += 2
	binary.LittleEndian.PutUint32(body[off:off+4], uint32(len(collection)))
	off += 4
	binary.LittleEndian.PutUint32(body[off:off+4], uint32(len(ordered)))
	off += 4
	binary.LittleEndian.PutUint16(body[off:off+2], uint16(ncols))
	off += 2
	off += copy(body[off:], collection)
	for c := 0; c < ncols; c++ {
		body[off] = specs[c].typ
		off++
		keyNoNul := coldSpecs[c].key[:len(coldSpecs[c].key)-1]
		binary.LittleEndian.PutUint16(body[off:off+2], uint16(len(keyNoNul)))
		off += 2
		off += copy(body[off:], keyNoNul)
	}

	// For multi-shard batches with large bodies, split the column copy across
	// two goroutines by byte offset using the already-acquired s2 scratch.
	if nShards >= 2 && ncols >= 2 && bodyLen >= 128<<10 {
		halfTarget := headerLen + (bodyLen-headerLen)/2
		splitCol := ncols / 2
		for c := 1; c < ncols; c++ {
			if colOffsets[c] >= halfTarget {
				splitCol = c
				break
			}
		}
		if splitCol > 0 && splitCol < ncols {
			s2 := shards[1]
			s2.copyBody = body
			s2.copyShards = shards
			s2.copyNShards = nShards
			s2.copyStartCol = splitCol
			s2.copyEndCol = ncols
			s2.copyOff = colOffsets[splitCol]
			s2.wg.Add(1)
			go s2.copyFn()
			for k := 0; k < nShards; k++ {
				off += copy(body[off:], shards[k].idsCol)
			}
			for c := 0; c < splitCol; c++ {
				for k := 0; k < nShards; k++ {
					off += copy(body[off:], shards[k].cols[c])
				}
			}
			s2.wg.Wait()
			return body, true
		}
	}

	for k := 0; k < nShards; k++ {
		off += copy(body[off:], shards[k].idsCol)
	}
	for c := 0; c < ncols; c++ {
		for k := 0; k < nShards; k++ {
			off += copy(body[off:], shards[k].cols[c])
		}
	}

	return body, true
}

// tryEncodeCollectionInsertBatchBSONColumnarMinLZTo attempts to encode a
// uniform-schema BSON insert batch using payload version 7 (lossless
// BSON-columnar layout + MinLZ LevelFastestSIMD).
func tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(dst []byte, collection string, ordered []CollectionDocument, rawTotal int) ([]byte, bool) {
	s := acquireBSONColumnarScratch()
	defer releaseBSONColumnarScratch(s)
	body, ok := buildBSONColumnarBody(s, collection, ordered, rawTotal)
	if !ok || len(body) > minlz.MaxBlockSize {
		return nil, false
	}
	bodyLen := len(body)
	maxComp := minlz.MaxEncodedLen(bodyLen)
	if maxComp < 0 {
		return nil, false
	}
	if cap(dst) >= collectionBatchS2HeaderSize+maxComp {
		compDst := dst[collectionBatchS2HeaderSize : collectionBatchS2HeaderSize+maxComp]
		comp, err := minlz.Encode(compDst, body, minlz.LevelFastestSIMD)
		if err != nil || len(comp) == 0 {
			return nil, false
		}
		outLen := collectionBatchS2HeaderSize + len(comp)
		if outLen <= rawTotal-rawTotal/8 {
			out := dst[:outLen]
			if &comp[0] != &out[collectionBatchS2HeaderSize] {
				copy(out[collectionBatchS2HeaderSize:], comp)
			}
			binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionBSONColumnarMinLZ)
			binary.LittleEndian.PutUint32(out[2:6], uint32(bodyLen))
			return out, true
		}
		return nil, false
	}
	compBuf := acquireCollectionBatchScratch(&collectionBatchCompScratchPool, maxComp)
	defer releaseCollectionBatchScratch(&collectionBatchCompScratchPool, compBuf)
	comp, err := minlz.Encode((*compBuf)[:maxComp], body, minlz.LevelFastestSIMD)
	if err != nil || len(comp) == 0 {
		return nil, false
	}
	outLen := collectionBatchS2HeaderSize + len(comp)
	if outLen <= rawTotal-rawTotal/8 {
		var out []byte
		if cap(dst) >= outLen {
			out = dst[:outLen]
		} else {
			out = make([]byte, outLen)
		}
		binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionBSONColumnarMinLZ)
		binary.LittleEndian.PutUint32(out[2:6], uint32(bodyLen))
		copy(out[collectionBatchS2HeaderSize:], comp)
		return out, true
	}
	return nil, false
}

// tryEncodeCollectionInsertBatchBSONColumnarZstdTo attempts to encode a
// uniform-schema BSON insert batch using payload version 6 (lossless
// BSON-columnar layout + pooled 32 KiB Zstd SpeedFastest).
func tryEncodeCollectionInsertBatchBSONColumnarZstdTo(dst []byte, collection string, ordered []CollectionDocument, rawTotal int) ([]byte, bool) {
	s := acquireBSONColumnarScratch()
	defer releaseBSONColumnarScratch(s)
	body, ok := buildBSONColumnarBody(s, collection, ordered, rawTotal)
	if !ok {
		return nil, false
	}
	bodyLen := len(body)

	enc, _ := collectionBatchColumnarZstdEncPool.Get().(*zstd.Encoder)
	if enc == nil {
		return nil, false
	}
	defer collectionBatchColumnarZstdEncPool.Put(enc)

	if cap(dst) >= collectionBatchS2HeaderSize+bodyLen {
		out := dst[:collectionBatchS2HeaderSize]
		out = enc.EncodeAll(body, out)
		if len(out) <= rawTotal-rawTotal/8 {
			binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionBSONColumnarZstd)
			binary.LittleEndian.PutUint32(out[2:6], uint32(bodyLen))
			return out, true
		}
		return nil, false
	}

	compBuf := acquireCollectionBatchScratch(&collectionBatchCompScratchPool, bodyLen)
	defer releaseCollectionBatchScratch(&collectionBatchCompScratchPool, compBuf)
	comp := enc.EncodeAll(body, (*compBuf)[:0])
	*compBuf = comp

	outLen := collectionBatchS2HeaderSize + len(comp)
	if outLen <= rawTotal-rawTotal/8 {
		var out []byte
		if cap(dst) >= outLen {
			out = dst[:outLen]
		} else {
			out = make([]byte, outLen)
		}
		binary.LittleEndian.PutUint16(out[0:2], collectionBatchPayloadVersionBSONColumnarZstd)
		binary.LittleEndian.PutUint32(out[2:6], uint32(bodyLen))
		copy(out[collectionBatchS2HeaderSize:], comp)
		return out, true
	}
	return nil, false
}

// decodeCollectionInsertBatchBSONColumnarToRaw decodes a decompressed version-6
// columnar body back into an exact canonical version-1 CollectionInsertBatchByID
// payload inside a pooled collectionBatchRawScratchPool buffer.
func decodeCollectionInsertBatchBSONColumnarToRaw(colBody []byte) (raw []byte, scratch *[]byte, err error) {
	if len(colBody) < 12 {
		return nil, nil, ErrCorrupt
	}
	off := 0
	innerVer := binary.LittleEndian.Uint16(colBody[off : off+2])
	off += 2
	if innerVer != collectionBatchBSONColumnarInnerVersion {
		return nil, nil, ErrCorrupt
	}
	colLen := binary.LittleEndian.Uint32(colBody[off : off+4])
	off += 4
	docCountU32 := binary.LittleEndian.Uint32(colBody[off : off+4])
	off += 4
	fieldCountU16 := binary.LittleEndian.Uint16(colBody[off : off+2])
	off += 2
	if colLen == 0 || docCountU32 < 2 || fieldCountU16 == 0 || int(fieldCountU16) > collectionBatchBSONColumnarMaxFields {
		return nil, nil, ErrCorrupt
	}
	if uint64(colLen) > uint64(len(colBody)-off) {
		return nil, nil, ErrCorrupt
	}
	collection := colBody[off : off+int(colLen)]
	off += int(colLen)

	docCount, err := commandPayloadCountToInt(docCountU32)
	if err != nil {
		return nil, nil, err
	}
	ncols := int(fieldCountU16)

	type decodeField struct {
		typ   byte
		key   []byte // excludes NUL
		width int    // >=0 for fixed-width, -1 for varlen
	}
	fields := make([]decodeField, ncols)
	fixedPerDocBase := uint64(5) // 4B doc length + 1B trailing NUL
	for c := 0; c < ncols; c++ {
		if off+3 > len(colBody) {
			return nil, nil, ErrCorrupt
		}
		typ := colBody[off]
		off++
		if !bsonColumnarTypeSupported(typ) {
			return nil, nil, ErrCorrupt
		}
		keyLen := int(binary.LittleEndian.Uint16(colBody[off : off+2]))
		off += 2
		if keyLen == 0 || off+keyLen > len(colBody) {
			return nil, nil, ErrCorrupt
		}
		key := colBody[off : off+keyLen]
		if bytes.IndexByte(key, 0) >= 0 {
			return nil, nil, ErrCorrupt
		}
		off += keyLen
		w := bsonColumnarFixedWidth(typ)
		fields[c] = decodeField{typ: typ, key: key, width: w}
		fixedPerDocBase += uint64(1 + keyLen + 1)
		if w >= 0 {
			fixedPerDocBase += uint64(w)
		}
	}

	// Bound docCount against remaining columnar bytes and the 128 MiB decoded
	// raw payload limit BEFORE allocating per-document slices (fail-closed
	// against inflated DocumentCount headers in corrupt frames).
	minPerDocColBytes := uint64(2) // >=1B ID uvarint + >=1B non-empty ID
	for c := 0; c < ncols; c++ {
		if fields[c].width >= 0 {
			minPerDocColBytes += uint64(fields[c].width)
		} else {
			minPerDocColBytes += 1
		}
	}
	if uint64(docCount) > uint64(len(colBody)-off)/minPerDocColBytes {
		return nil, nil, ErrCorrupt
	}
	var totalRaw uint64 = uint64(10 + len(collection))
	minPerDocRaw := uint64(8) + 1 + fixedPerDocBase
	if totalRaw > collectionBatchS2MaxDecodedBytes || uint64(docCount) > (collectionBatchS2MaxDecodedBytes-totalRaw)/minPerDocRaw {
		return nil, nil, ErrRecordTooLarge
	}

	// Parse IDs column and compute exact per-document sizes.
	ids := make([][]byte, docCount)
	docSizes := make([]uint64, docCount)
	for i := 0; i < docCount; i++ {
		idLen, n := binary.Uvarint(colBody[off:])
		if n <= 0 || idLen == 0 || idLen > uint64(len(colBody)-off-n) {
			return nil, nil, ErrCorrupt
		}
		off += n
		ids[i] = colBody[off : off+int(idLen)]
		off += int(idLen)
		docSizes[i] = fixedPerDocBase
		extra := uint64(8) + idLen
		if extra > collectionBatchS2MaxDecodedBytes-totalRaw {
			return nil, nil, ErrRecordTooLarge
		}
		totalRaw += extra
	}

	// Record start offset of each column and validate exact column bounds.
	colStarts := make([]int, ncols)
	for c := 0; c < ncols; c++ {
		colStarts[c] = off
		f := fields[c]
		if f.width >= 0 {
			need := uint64(docCount) * uint64(f.width)
			if need > uint64(len(colBody)-off) {
				return nil, nil, ErrCorrupt
			}
			off += int(need)
			continue
		}
		switch f.typ {
		case 0x02: // string: uvarint(l) + bytes[l], BSON adds 4B len + l
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 || l < 1 || l > uint64(len(colBody)-off-n) {
					return nil, nil, ErrCorrupt
				}
				off += n
				if colBody[off+int(l)-1] != 0 {
					return nil, nil, ErrCorrupt
				}
				off += int(l)
				add := uint64(4) + l
				if add > collectionBatchS2MaxDecodedBytes-docSizes[i] {
					return nil, nil, ErrRecordTooLarge
				}
				docSizes[i] += add
			}
		case 0x03, 0x04: // embedded doc/array: uvarint(l>=5) + bytes[l-4], BSON total len is l
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 || l < 5 {
					return nil, nil, ErrCorrupt
				}
				bodyBytes := l - 4
				if bodyBytes > uint64(len(colBody)-off-n) {
					return nil, nil, ErrCorrupt
				}
				off += n
				if colBody[off+int(bodyBytes)-1] != 0 {
					return nil, nil, ErrCorrupt
				}
				off += int(bodyBytes)
				if l > collectionBatchS2MaxDecodedBytes-docSizes[i] {
					return nil, nil, ErrRecordTooLarge
				}
				docSizes[i] += l
			}
		case 0x05: // binary: uvarint(l) + subtype(1) + bytes[l], BSON adds 4B len + 1B subtype + l
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 {
					return nil, nil, ErrCorrupt
				}
				rem := uint64(len(colBody) - off - n)
				if rem < 1 || l > rem-1 {
					return nil, nil, ErrCorrupt
				}
				off += n + 1 + int(l)
				add := uint64(5) + l
				if add > collectionBatchS2MaxDecodedBytes-docSizes[i] {
					return nil, nil, ErrRecordTooLarge
				}
				docSizes[i] += add
			}
		default:
			return nil, nil, ErrCorrupt
		}
	}
	if off != len(colBody) {
		return nil, nil, ErrCorrupt
	}

	for i := 0; i < docCount; i++ {
		if docSizes[i] > uint64(int32(^uint32(0)>>1)) || docSizes[i] > collectionBatchS2MaxDecodedBytes-totalRaw {
			return nil, nil, ErrRecordTooLarge
		}
		totalRaw += docSizes[i]
	}

	scratch = acquireCollectionBatchScratch(&collectionBatchRawScratchPool, int(totalRaw))
	out := (*scratch)[:int(totalRaw)]
	outOff := encodeCollectionBatchHeader(out, string(collection), docCount)

	// Maintain per-column read cursors and reconstruct each doc in exact BSON format.
	colCursors := colStarts
	for i := 0; i < docCount; i++ {
		id := ids[i]
		dSize := int(docSizes[i])
		binary.LittleEndian.PutUint32(out[outOff:outOff+4], uint32(len(id)))
		binary.LittleEndian.PutUint32(out[outOff+4:outOff+8], uint32(dSize))
		outOff += 8
		outOff += copy(out[outOff:], id)

		docStart := outOff
		binary.LittleEndian.PutUint32(out[outOff:outOff+4], uint32(dSize))
		outOff += 4
		for c := 0; c < ncols; c++ {
			f := fields[c]
			out[outOff] = f.typ
			outOff++
			outOff += copy(out[outOff:], f.key)
			out[outOff] = 0
			outOff++
			if f.width >= 0 {
				if f.width > 0 {
					cur := colCursors[c]
					outOff += copy(out[outOff:], colBody[cur:cur+f.width])
					colCursors[c] = cur + f.width
				}
				continue
			}
			cur := colCursors[c]
			switch f.typ {
			case 0x02:
				l, n := binary.Uvarint(colBody[cur:])
				cur += n
				binary.LittleEndian.PutUint32(out[outOff:outOff+4], uint32(l))
				outOff += 4
				outOff += copy(out[outOff:], colBody[cur:cur+int(l)])
				colCursors[c] = cur + int(l)
			case 0x03, 0x04:
				l, n := binary.Uvarint(colBody[cur:])
				cur += n
				binary.LittleEndian.PutUint32(out[outOff:outOff+4], uint32(l))
				outOff += 4
				bodyBytes := int(l - 4)
				outOff += copy(out[outOff:], colBody[cur:cur+bodyBytes])
				colCursors[c] = cur + bodyBytes
			case 0x05:
				l, n := binary.Uvarint(colBody[cur:])
				cur += n
				binary.LittleEndian.PutUint32(out[outOff:outOff+4], uint32(l))
				outOff += 4
				out[outOff] = colBody[cur] // subtype
				outOff++
				cur++
				outOff += copy(out[outOff:], colBody[cur:cur+int(l)])
				colCursors[c] = cur + int(l)
			}
		}
		out[outOff] = 0
		outOff++
		if outOff-docStart != dSize {
			releaseCollectionBatchScratch(&collectionBatchRawScratchPool, scratch)
			return nil, nil, ErrCorrupt
		}
	}
	if outOff != int(totalRaw) {
		releaseCollectionBatchScratch(&collectionBatchRawScratchPool, scratch)
		return nil, nil, ErrCorrupt
	}
	*scratch = out
	return out, scratch, nil
}

// validateCollectionInsertBatchBSONColumnar validates a decompressed version-6
// columnar body in place without allocating or reconstructing raw BSON
// documents, enforcing identical header, strictly-increasing ID, column-bounds,
// NUL-terminator, EOF, and 128 MiB decoded-size checks as full decode.
func validateCollectionInsertBatchBSONColumnar(colBody []byte) error {
	if len(colBody) < 12 {
		return ErrCorrupt
	}
	off := 0
	if binary.LittleEndian.Uint16(colBody[off:off+2]) != collectionBatchBSONColumnarInnerVersion {
		return ErrCorrupt
	}
	off += 2
	colLen := binary.LittleEndian.Uint32(colBody[off : off+4])
	off += 4
	docCountU32 := binary.LittleEndian.Uint32(colBody[off : off+4])
	off += 4
	fieldCountU16 := binary.LittleEndian.Uint16(colBody[off : off+2])
	off += 2
	if colLen == 0 || docCountU32 < 2 || fieldCountU16 == 0 || int(fieldCountU16) > collectionBatchBSONColumnarMaxFields {
		return ErrCorrupt
	}
	if uint64(colLen) > uint64(len(colBody)-off) {
		return ErrCorrupt
	}
	off += int(colLen)
	docCount, err := commandPayloadCountToInt(docCountU32)
	if err != nil {
		return err
	}
	ncols := int(fieldCountU16)

	var types [collectionBatchBSONColumnarMaxFields]byte
	var widths [collectionBatchBSONColumnarMaxFields]int8
	fixedPerDocBase := uint64(5)
	minPerDocColBytes := uint64(2)
	for c := 0; c < ncols; c++ {
		if off+3 > len(colBody) {
			return ErrCorrupt
		}
		typ := colBody[off]
		off++
		if !bsonColumnarTypeSupported(typ) {
			return ErrCorrupt
		}
		keyLen := int(binary.LittleEndian.Uint16(colBody[off : off+2]))
		off += 2
		if keyLen == 0 || off+keyLen > len(colBody) {
			return ErrCorrupt
		}
		if bytes.IndexByte(colBody[off:off+keyLen], 0) >= 0 {
			return ErrCorrupt
		}
		off += keyLen
		w := bsonColumnarFixedWidth(typ)
		types[c] = typ
		widths[c] = int8(w)
		fixedPerDocBase += uint64(1 + keyLen + 1)
		if w >= 0 {
			fixedPerDocBase += uint64(w)
			minPerDocColBytes += uint64(w)
		} else {
			minPerDocColBytes += 1
		}
	}
	if uint64(docCount) > uint64(len(colBody)-off)/minPerDocColBytes {
		return ErrCorrupt
	}
	totalRaw := uint64(10) + uint64(colLen)
	minPerDocRaw := uint64(8) + 1 + fixedPerDocBase
	if totalRaw > collectionBatchS2MaxDecodedBytes || uint64(docCount) > (collectionBatchS2MaxDecodedBytes-totalRaw)/minPerDocRaw {
		return ErrRecordTooLarge
	}

	var prevID []byte
	for i := 0; i < docCount; i++ {
		idLen, n := binary.Uvarint(colBody[off:])
		if n <= 0 || idLen == 0 || idLen > uint64(len(colBody)-off-n) {
			return ErrCorrupt
		}
		off += n
		id := colBody[off : off+int(idLen)]
		off += int(idLen)
		if i > 0 && bytes.Compare(prevID, id) >= 0 {
			return ErrCorrupt
		}
		prevID = id
		extra := uint64(8) + idLen + fixedPerDocBase
		if extra > collectionBatchS2MaxDecodedBytes-totalRaw {
			return ErrRecordTooLarge
		}
		totalRaw += extra
	}

	for c := 0; c < ncols; c++ {
		if w := int(widths[c]); w >= 0 {
			need := uint64(docCount) * uint64(w)
			if need > uint64(len(colBody)-off) {
				return ErrCorrupt
			}
			off += int(need)
			continue
		}
		switch types[c] {
		case 0x02:
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 || l < 1 || l > uint64(len(colBody)-off-n) {
					return ErrCorrupt
				}
				off += n
				if colBody[off+int(l)-1] != 0 {
					return ErrCorrupt
				}
				off += int(l)
				add := uint64(4) + l
				if add > collectionBatchS2MaxDecodedBytes-totalRaw {
					return ErrRecordTooLarge
				}
				totalRaw += add
			}
		case 0x03, 0x04:
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 || l < 5 {
					return ErrCorrupt
				}
				bodyBytes := l - 4
				if bodyBytes > uint64(len(colBody)-off-n) {
					return ErrCorrupt
				}
				off += n
				if colBody[off+int(bodyBytes)-1] != 0 {
					return ErrCorrupt
				}
				off += int(bodyBytes)
				if l > collectionBatchS2MaxDecodedBytes-totalRaw {
					return ErrRecordTooLarge
				}
				totalRaw += l
			}
		case 0x05:
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 {
					return ErrCorrupt
				}
				rem := uint64(len(colBody) - off - n)
				if rem < 1 || l > rem-1 {
					return ErrCorrupt
				}
				off += n + 1 + int(l)
				add := uint64(5) + l
				if add > collectionBatchS2MaxDecodedBytes-totalRaw {
					return ErrRecordTooLarge
				}
				totalRaw += add
			}
		default:
			return ErrCorrupt
		}
	}
	if off != len(colBody) {
		return ErrCorrupt
	}
	return nil
}
