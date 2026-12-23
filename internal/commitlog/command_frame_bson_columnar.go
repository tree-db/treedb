package commitlog

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

const (
	collectionBatchBSONColumnarInnerVersion       = uint16(1)
	collectionBatchBSONColumnarMaxFields          = 256
	collectionBatchBSONColumnarMaxColCap          = 4 << 20
	collectionBatchBSONColumnarMaxBodyCap         = 16 << 20
	collectionBatchBSONColumnarMaxCompCap         = 16 << 20
	collectionBatchBSONColumnarRingMaxBytes       = 12 << 20
	collectionBatchBSONColumnarWorkerRingMaxBytes = 4 << 20
	collectionBatchColumnarZstdWindowSize         = 32 << 10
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
	bsonOpHdr9String8to15
	bsonOpHdr16String
	bsonOpHdr8Subdoc
	bsonOpHdr9Subdoc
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

// bsonColumnarFieldSpec holds hot per-column metadata packed tightly (48 bytes)
// for the inner document-extraction loop.
type bsonColumnarFieldSpec struct {
	hdrLo       uint64 // little-endian first min(8, hdrLen) bytes of hdr
	hdrHi       uint64 // little-endian bytes 8..min(16, hdrLen); for bsonOpHdr9String8to15: byte(hdr[8]) | (uint64(expLen)<<8)
	hdrMask     uint64 // bitmask for hdrLo (hdrLen <= 8) or hdrHi (9 <= hdrLen <= 16)
	hdrLen      uint32 // len(hdr) == 1 + len(key)
	minCheck    uint32 // minimum remaining doc bytes required at start of this field
	runExpBytes uint32 // for bsonOpHdr9String8to15: sum of (13+expLen) from this col through runEnd
	runEnd      uint16 // last consecutive column index sharing the same specialized string op
	expLen      uint16 // expected string byte length (incl. NUL) from doc0 for bsonOpHdr9String8to15
	hdrMode     uint8
	kind        uint8
	op          uint8
	width       int8 // >= 0 for fixed-width types, -1 for varlen types
	typ         byte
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
	specs         []bsonColumnarFieldSpec
	coldSpecs     []bsonColumnarFieldCold
	cols          [][]byte
	maxCols       int
	colArena      []byte
	learnedPerDoc []int
	learnedCols   int
	idsCol        []byte
	body          []byte
	compBuf       []byte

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
	copyShards   [8]*bsonColumnarEncodeScratch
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
			specs:         make([]bsonColumnarFieldSpec, 0, 64),
			coldSpecs:     make([]bsonColumnarFieldCold, 0, 64),
			cols:          make([][]byte, 0, 64),
			learnedPerDoc: make([]int, 0, 64),
			idsCol:        make([]byte, 0, 64<<10),
			body:          make([]byte, 0, 256<<10),
		}
		s.workerFn = s.runWorker
		s.copyFn = s.runCopyWorker
		return s
	},
}

var bsonColumnarWorkerRing = make(chan *bsonColumnarEncodeScratch, 24)

var bsonColumnarWorkerPool = sync.Pool{
	New: func() any {
		s := &bsonColumnarEncodeScratch{
			cols:          make([][]byte, 0, 64),
			learnedPerDoc: make([]int, 0, 64),
			idsCol:        make([]byte, 0, 16<<10),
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

func acquireBSONColumnarWorkerScratch() *bsonColumnarEncodeScratch {
	select {
	case s := <-bsonColumnarWorkerRing:
		return s
	default:
		return bsonColumnarWorkerPool.Get().(*bsonColumnarEncodeScratch)
	}
}

func resetBSONColumnarScratchCommon(s *bsonColumnarEncodeScratch) int {
	s.specs = s.specs[:0]
	if cap(s.coldSpecs) > 0 {
		clear(s.coldSpecs[:cap(s.coldSpecs)])
		s.coldSpecs = s.coldSpecs[:0]
	}
	s.workSpecs = nil
	s.workColdSpecs = nil
	s.workSlice = nil
	s.workDoc0Len = 0
	s.workBudget = 0
	s.workerOK = false
	s.copyBody = nil
	s.copyShards = [8]*bsonColumnarEncodeScratch{}
	s.copyNShards = 0
	s.copyStartCol = 0
	s.copyEndCol = 0
	s.copyOff = 0
	if s.maxCols > 0 {
		clear(s.cols[:s.maxCols])
		s.cols = s.cols[:0]
		s.maxCols = 0
	}
	retained := 0
	if cap(s.colArena) > collectionBatchBSONColumnarMaxBodyCap {
		s.colArena = nil
		s.learnedCols = 0
	} else {
		s.colArena = s.colArena[:0]
		retained += cap(s.colArena)
	}
	if cap(s.idsCol) > collectionBatchBSONColumnarMaxColCap {
		s.idsCol = nil
	} else {
		s.idsCol = s.idsCol[:0]
		retained += cap(s.idsCol)
	}
	return retained
}

func releaseBSONColumnarScratch(s *bsonColumnarEncodeScratch) {
	if s == nil {
		return
	}
	retained := resetBSONColumnarScratchCommon(s)
	if cap(s.body) > collectionBatchBSONColumnarMaxBodyCap {
		s.body = nil
	} else {
		s.body = s.body[:0]
		retained += cap(s.body)
	}
	if cap(s.compBuf) > collectionBatchBSONColumnarMaxCompCap {
		s.compBuf = nil
	} else {
		s.compBuf = s.compBuf[:0]
		retained += cap(s.compBuf)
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

func releaseBSONColumnarWorkerScratch(s *bsonColumnarEncodeScratch) {
	if s == nil {
		return
	}
	retained := resetBSONColumnarScratchCommon(s)
	s.body = nil
	s.compBuf = nil
	if retained <= collectionBatchBSONColumnarWorkerRingMaxBytes {
		select {
		case bsonColumnarWorkerRing <- s:
			return
		default:
		}
	}
	bsonColumnarWorkerPool.Put(s)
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
			case bsonColKindSubdoc:
				sp.op = bsonOpHdr8Subdoc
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
			switch sp.kind {
			case bsonColKindString:
				expL := coldSpecs[c].firstLen - 1
				if expL >= 8 && expL <= 15 {
					sp.op = bsonOpHdr9String8to15
					sp.expLen = uint16(expL)
					sp.hdrHi = uint64(byte(sp.hdrHi)) | (uint64(expL) << 8)
				} else {
					sp.op = bsonOpHdr9String
				}
			case bsonColKindSubdoc:
				sp.op = bsonOpHdr9Subdoc
			}
		case bsonHdrMode16:
			if sp.minCheck < 16 {
				sp.minCheck = 16
			}
			switch sp.kind {
			case bsonColKindFixed8:
				sp.op = bsonOpHdr16Fixed8
			case bsonColKindString:
				sp.op = bsonOpHdr16String
			}
		}
		if c < len(specs)-1 && specs[c+1].op == sp.op &&
			((sp.op == bsonOpHdr9String8to15 && specs[c+1].expLen == sp.expLen) || sp.op == bsonOpHdr9String || sp.op == bsonOpHdr8String) {
			sp.runEnd = specs[c+1].runEnd
			if sp.op == bsonOpHdr9String8to15 {
				sp.runExpBytes = uint32(13+int(sp.expLen)) + specs[c+1].runExpBytes
			}
		} else {
			sp.runEnd = uint16(c)
			if sp.op == bsonOpHdr9String8to15 {
				sp.runExpBytes = uint32(13 + int(sp.expLen))
			}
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

type bsonHdr9FastEntry struct {
	hdrLo uint64
	hdrHi uint64
	base  unsafe.Pointer
}

//go:noinline
func extractBSONHdr9Uniform11Run(docPtr unsafe.Pointer, entries []bsonHdr9FastEntry, runPos uintptr) int {
	for k := range entries {
		e := &entries[k]
		w0 := loadU64LE(docPtr)
		w1 := loadU64LE(unsafe.Add(docPtr, 8))
		w2 := loadU64LE(unsafe.Add(docPtr, 16))
		if (w0^e.hdrLo)|((w1&0x0000_00ff_ffff_ffff)^e.hdrHi)|(w2>>56) != 0 {
			return k
		}
		dstPtr := unsafe.Add(e.base, runPos)
		storeU32LE(dstPtr, 11|uint32((w1>>32)&0xffffff00))
		storeU64LE(unsafe.Add(dstPtr, 4), w2)
		docPtr = unsafe.Add(docPtr, 24)
	}
	return len(entries)
}

//go:noinline
func extractBSONHdr9Uniform8to10Run(docPtr unsafe.Pointer, entries []bsonHdr9FastEntry, runPos uintptr, expL int) int {
	step := uintptr(13 + expL)
	hiOff := uintptr(5 + expL)
	dstHiOff := uintptr(expL - 7)
	lenPrefix := uint32(expL)
	for k := range entries {
		e := &entries[k]
		w0 := loadU64LE(docPtr)
		w1 := loadU64LE(unsafe.Add(docPtr, 8))
		vHi := loadU64LE(unsafe.Add(docPtr, hiOff))
		if (w0^e.hdrLo)|((w1&0x0000_00ff_ffff_ffff)^e.hdrHi)|(vHi>>56) != 0 {
			return k
		}
		dstPtr := unsafe.Add(e.base, runPos)
		storeU32LE(dstPtr, lenPrefix|uint32((w1>>32)&0xffffff00))
		storeU64LE(unsafe.Add(dstPtr, dstHiOff), vHi)
		docPtr = unsafe.Add(docPtr, step)
	}
	return len(entries)
}

//go:noinline
func extractBSONHdr9Uniform12to15Run(docPtr unsafe.Pointer, entries []bsonHdr9FastEntry, runPos uintptr, expL int) int {
	step := uintptr(13 + expL)
	hiOff := uintptr(5 + expL)
	dstHiOff := uintptr(expL - 7)
	lenPrefix := uint64(expL)
	for k := range entries {
		e := &entries[k]
		w0 := loadU64LE(docPtr)
		w1 := loadU64LE(unsafe.Add(docPtr, 8))
		w2 := loadU64LE(unsafe.Add(docPtr, 16))
		vHi := loadU64LE(unsafe.Add(docPtr, hiOff))
		if (w0^e.hdrLo)|((w1&0x0000_00ff_ffff_ffff)^e.hdrHi)|(vHi>>56) != 0 {
			return k
		}
		dstPtr := unsafe.Add(e.base, runPos)
		storeU64LE(dstPtr, lenPrefix|((w1>>32)&0xffffff00)|(w2<<32))
		storeU64LE(unsafe.Add(dstPtr, dstHiOff), vHi)
		docPtr = unsafe.Add(docPtr, step)
	}
	return len(entries)
}

func copyBSONColumnarShortBytes(valDst, srcPtr unsafe.Pointer, l int) {
	if l <= 16 {
		if l >= 8 {
			storeU64LE(valDst, loadU64LE(srcPtr))
			storeU64LE(unsafe.Add(valDst, l-8), loadU64LE(unsafe.Add(srcPtr, l-8)))
			return
		}
		if l >= 4 {
			storeU32LE(valDst, loadU32LE(srcPtr))
			storeU32LE(unsafe.Add(valDst, l-4), loadU32LE(unsafe.Add(srcPtr, l-4)))
			return
		}
		*(*byte)(valDst) = *(*byte)(srcPtr)
		if l >= 2 {
			*(*byte)(unsafe.Add(valDst, 1)) = *(*byte)(unsafe.Add(srcPtr, 1))
			if l == 3 {
				*(*byte)(unsafe.Add(valDst, 2)) = *(*byte)(unsafe.Add(srcPtr, 2))
			}
		}
		return
	}
	if l <= 32 {
		storeU64LE(valDst, loadU64LE(srcPtr))
		storeU64LE(unsafe.Add(valDst, 8), loadU64LE(unsafe.Add(srcPtr, 8)))
		storeU64LE(unsafe.Add(valDst, l-16), loadU64LE(unsafe.Add(srcPtr, l-16)))
		storeU64LE(unsafe.Add(valDst, l-8), loadU64LE(unsafe.Add(srcPtr, l-8)))
		return
	}
	copy(unsafe.Slice((*byte)(valDst), l), unsafe.Slice((*byte)(srcPtr), l))
}

type bsonColCursor struct {
	base unsafe.Pointer
	pos  uint32
	cap  uint32
}

func extractBSONColumnarSlice(dst *bsonColumnarEncodeScratch, specs []bsonColumnarFieldSpec, coldSpecs []bsonColumnarFieldCold, slice []CollectionDocument, doc0Len, budget int) bool {
	ncols := len(specs)
	if cap(dst.cols) < ncols {
		dst.cols = make([][]byte, ncols)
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
			cols[c] = nil
		}
		return true
	}

	if dst.learnedCols != ncols {
		if cap(dst.learnedPerDoc) < ncols {
			dst.learnedPerDoc = make([]int, ncols)
		} else {
			dst.learnedPerDoc = dst.learnedPerDoc[:ncols]
			clear(dst.learnedPerDoc)
		}
		dst.learnedCols = ncols
	}
	learned := dst.learnedPerDoc

	avgDocLen := budget / nSlice
	if doc0Len < 1 {
		doc0Len = 1
	}

	// Pre-size columns inside a single contiguous cache-set-colored arena:
	// - Eliminates per-column large-object 8 KiB page alignment (which caused
	//   all uniform columns to alias the same L1d cache sets).
	// - Avoids oversized 2x + nSlice*16 cold-start allocation churn while
	//   learning true per-doc sizes on any column whose doc0 was unusually tiny.
	var cur [collectionBatchBSONColumnarMaxFields]bsonColCursor
	var colSizes [collectionBatchBSONColumnarMaxFields]int
	var colOffsets [collectionBatchBSONColumnarMaxFields]int
	var runUniform [collectionBatchBSONColumnarMaxFields]bool
	var fastHdr9 [collectionBatchBSONColumnarMaxFields]bsonHdr9FastEntry
	varlenBudget := budget + budget/2 + nSlice*ncols*2
	if varlenBudget > collectionBatchBSONColumnarMaxBodyCap {
		varlenBudget = collectionBatchBSONColumnarMaxBodyCap
	}
	var learnedWant [collectionBatchBSONColumnarMaxFields]int
	var firstWant [collectionBatchBSONColumnarMaxFields]int
	var learnedTotal uint64
	for c := 0; c < ncols; c++ {
		if w := int(specs[c].width); w >= 0 {
			colSizes[c] = nSlice * w
			continue
		}
		if lp := learned[c]; lp > 0 {
			estU64 := uint64(nSlice) * uint64(lp)
			estU64 = estU64 + estU64/4 + 256
			if estU64 > collectionBatchBSONColumnarMaxColCap {
				estU64 = collectionBatchBSONColumnarMaxColCap
			}
			est := int(estU64)
			if est < 64 {
				est = 64
			}
			learnedWant[c] = est
			learnedTotal += uint64(est)
		}
		fl := coldSpecs[c].firstLen
		if fl < 1 {
			fl = 1
		}
		estU64 := uint64(nSlice) * uint64(fl)
		if learned[c] == 0 && avgDocLen > doc0Len {
			estU64 = (estU64/uint64(doc0Len))*uint64(avgDocLen) + (estU64%uint64(doc0Len))*uint64(avgDocLen)/uint64(doc0Len)
		}
		estU64 = estU64 + estU64/4 + 256
		if estU64 > collectionBatchBSONColumnarMaxColCap {
			estU64 = collectionBatchBSONColumnarMaxColCap
		}
		est := int(estU64)
		if est < 64 {
			est = 64
		}
		firstWant[c] = est
	}
	// Pass 1: reserve budget for columns with observed learnedPerDoc sizes first
	// (scaling proportionally if total exceeds varlenBudget) so an early outlier
	// doc0 field cannot starve later columns.
	remBudget := varlenBudget
	learnedBudget := remBudget
	var extraTotal uint64
	for c := 0; c < ncols; c++ {
		if specs[c].width < 0 {
			sz := 0
			if lw := learnedWant[c]; lw > 0 {
				sz = lw
				if learnedTotal > uint64(learnedBudget) {
					if learnedBudget > 0 {
						sz = int((uint64(sz) * uint64(learnedBudget)) / learnedTotal)
					} else {
						sz = 0
					}
				}
				if sz > remBudget {
					sz = remBudget
				}
				if sz < 64 {
					sz = 64
				}
				if remBudget > sz {
					remBudget -= sz
				} else {
					remBudget = 0
				}
			}
			colSizes[c] = sz
			if firstWant[c] > sz {
				extraTotal += uint64(firstWant[c] - sz)
			}
		}
	}
	// Pass 2: distribute remaining budget proportionally across unlearned
	// columns and discretionary firstLen headroom.
	extraRem := remBudget
	for c := 0; c < ncols; c++ {
		if specs[c].width < 0 {
			base := colSizes[c]
			if firstWant[c] > base {
				add := firstWant[c] - base
				if extraTotal > uint64(extraRem) {
					if extraRem > 0 {
						add = int((uint64(add) * uint64(extraRem)) / extraTotal)
					} else {
						add = 0
					}
				}
				if add > remBudget {
					add = remBudget
				}
				if remBudget > add {
					remBudget -= add
				} else {
					remBudget = 0
				}
				base += add
			}
			if base < 64 {
				base = 64
			}
			colSizes[c] = base
		}
	}
	unpaddedTotal := 0
	arenaOff := 0
	prevOff := -1
	for c := 0; c < ncols; c++ {
		sz := colSizes[c]
		if sz == 0 {
			continue
		}
		unpaddedTotal += sz
		arenaOff = (arenaOff + 63) &^ 63
		if prevOff >= 0 && ((arenaOff-prevOff)&4095) == 0 {
			arenaOff += 64
		}
		colOffsets[c] = arenaOff
		prevOff = arenaOff
		arenaOff += sz
	}
	if unpaddedTotal <= collectionBatchBSONColumnarMaxBodyCap && arenaOff > collectionBatchBSONColumnarMaxBodyCap {
		// Optional alignment/anti-4K-alias padding crossed the release retention
		// cap; pack tightly so the arena remains retainable across calls.
		arenaOff = 0
		for c := 0; c < ncols; c++ {
			sz := colSizes[c]
			if sz == 0 {
				continue
			}
			colOffsets[c] = arenaOff
			arenaOff += sz
		}
	}
	for c := 0; c < ncols; c++ {
		if specs[c].op == bsonOpHdr9String8to15 {
			endC := int(specs[c].runEnd)
			needTotal := nSlice * (1 + int(specs[c].expLen))
			okCap := true
			for k := c; k <= endC; k++ {
				if colSizes[k] < needTotal {
					okCap = false
					break
				}
			}
			runUniform[c] = okCap
			c = endC
		}
	}
	if arenaOff > 0 {
		if cap(dst.colArena) < arenaOff {
			dst.colArena = make([]byte, arenaOff)
		} else {
			dst.colArena = dst.colArena[:arenaOff]
		}
		arena := dst.colArena
		for c := 0; c < ncols; c++ {
			sz := colSizes[c]
			if sz == 0 {
				cols[c] = nil
				continue
			}
			off := colOffsets[c]
			sCol := arena[off : off+sz : off+sz]
			cols[c] = sCol
			cur[c] = bsonColCursor{
				base: unsafe.Pointer(unsafe.SliceData(sCol)),
				cap:  uint32(sz),
			}
		}
	} else {
		for c := 0; c < ncols; c++ {
			cols[c] = nil
		}
	}
	for c := 0; c < ncols; c++ {
		if runUniform[c] {
			endC := int(specs[c].runEnd)
			for k := c; k <= endC; k++ {
				fastHdr9[k] = bsonHdr9FastEntry{
					hdrLo: specs[k].hdrLo,
					hdrHi: specs[k].hdrHi,
					base:  cur[k].base,
				}
			}
			c = endC
		}
	}

	idUnit := len(slice[0].ID) + 1
	if len(slice[nSlice-1].ID)+1 > idUnit {
		idUnit = len(slice[nSlice-1].ID) + 1
	}
	estIDs := nSlice*idUnit + nSlice/4 + 256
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
			if idLen >= 8 && idLen <= 15 {
				idSrc := unsafe.Pointer(unsafe.SliceData(id))
				storeU64LE(dstPtr, uint64(idLen)|(loadU64LE(idSrc)<<8))
				storeU64LE(unsafe.Add(dstPtr, idLen-7), loadU64LE(unsafe.Add(idSrc, idLen-8)))
			} else if idLen == 16 {
				idSrc := unsafe.Pointer(unsafe.SliceData(id))
				*(*byte)(dstPtr) = 16
				valDst := unsafe.Add(dstPtr, 1)
				storeU64LE(valDst, loadU64LE(idSrc))
				storeU64LE(unsafe.Add(valDst, 8), loadU64LE(unsafe.Add(idSrc, 8)))
			} else if idLen > 16 && idLen <= 32 {
				idSrc := unsafe.Pointer(unsafe.SliceData(id))
				*(*byte)(dstPtr) = byte(idLen)
				valDst := unsafe.Add(dstPtr, 1)
				storeU64LE(valDst, loadU64LE(idSrc))
				storeU64LE(unsafe.Add(valDst, 8), loadU64LE(unsafe.Add(idSrc, 8)))
				storeU64LE(unsafe.Add(valDst, idLen-16), loadU64LE(unsafe.Add(idSrc, idLen-16)))
				storeU64LE(unsafe.Add(valDst, idLen-8), loadU64LE(unsafe.Add(idSrc, idLen-8)))
			} else {
				*(*byte)(dstPtr) = byte(idLen)
				if idLen > 0 {
					copyBSONColumnarShortBytes(unsafe.Add(dstPtr, 1), unsafe.Pointer(unsafe.SliceData(id)), idLen)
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

		sp := (*bsonColumnarFieldSpec)(specsBase)
		cc := (*bsonColCursor)(curBase)
		c := 0
		for {
			switch sp.op {
			case bsonOpHdr9String8to15:
				endC := int(sp.runEnd)
				if runUniform[c] {
					expL := int(sp.expLen)
					if e-p >= int(sp.runExpBytes) {
						count := endC - c + 1
						runPos := uintptr(i * (1 + expL))
						entries := fastHdr9[c : endC+1]
						var done int
						if expL == 11 {
							done = extractBSONHdr9Uniform11Run(unsafe.Add(docBase, p), entries, runPos)
						} else if expL < 11 {
							done = extractBSONHdr9Uniform8to10Run(unsafe.Add(docBase, p), entries, runPos, expL)
						} else {
							done = extractBSONHdr9Uniform12to15Run(unsafe.Add(docBase, p), entries, runPos, expL)
						}
						if done == count {
							p += int(sp.runExpBytes)
							if count > 1 {
								c = endC
								sp = (*bsonColumnarFieldSpec)(unsafe.Add(specsBase, uintptr(c)*specSize))
								cc = (*bsonColCursor)(unsafe.Add(curBase, uintptr(c)*curSize))
							}
							break
						}
						runUniform[c] = false
						prevPos := uint32(i * (1 + expL))
						nextPos := uint32((i + 1) * (1 + expL))
						for k := c; k < c+done; k++ {
							cur[k].pos = nextPos
						}
						for k := c + done; k <= endC; k++ {
							cur[k].pos = prevPos
						}
						p += done * (13 + expL)
						c += done
						sp = (*bsonColumnarFieldSpec)(unsafe.Add(specsBase, uintptr(c)*specSize))
						cc = (*bsonColCursor)(unsafe.Add(curBase, uintptr(c)*curSize))
					} else {
						runUniform[c] = false
						prevPos := uint32(i * (1 + expL))
						for k := c; k <= endC; k++ {
							cur[k].pos = prevPos
						}
					}
				}
				for {
					docPtr := unsafe.Add(docBase, p)
					if e-p < 14 || loadU64LE(docPtr) != sp.hdrLo || *(*byte)(unsafe.Add(docPtr, 8)) != byte(sp.hdrHi) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l32 := loadU32LE(unsafe.Add(docPtr, 9))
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
					pos := int(cc.pos)
					if l < 128 && int(cc.cap)-pos >= 1+l {
						dstPtr := unsafe.Add(cc.base, pos)
						srcPtr := unsafe.Add(docPtr, 13)
						if l >= 8 && l <= 15 {
							storeU64LE(dstPtr, uint64(l)|(loadU64LE(srcPtr)<<8))
							storeU64LE(unsafe.Add(dstPtr, l-7), loadU64LE(unsafe.Add(srcPtr, l-8)))
						} else if l > 32 {
							*(*byte)(dstPtr) = byte(l)
							copy(unsafe.Slice((*byte)(unsafe.Add(dstPtr, 1)), l), unsafe.Slice((*byte)(srcPtr), l))
						} else {
							*(*byte)(dstPtr) = byte(l)
							copyBSONColumnarShortBytes(unsafe.Add(dstPtr, 1), srcPtr, l)
						}
						cc.pos = uint32(pos + 1 + l)
					} else {
						cc.pos = uint32(appendBSONColumnarVarlenSlow(cols, c, pos, l, b[valStart:end]))
						cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
						cc.cap = uint32(len(cols[c]))
					}
					p = end
					if c >= endC {
						break
					}
					c++
					sp = (*bsonColumnarFieldSpec)(unsafe.Add(unsafe.Pointer(sp), specSize))
					cc = (*bsonColCursor)(unsafe.Add(unsafe.Pointer(cc), curSize))
				}

			case bsonOpHdr9String:
				endC := int(sp.runEnd)
				for {
					docPtr := unsafe.Add(docBase, p)
					if e-p < 14 || loadU64LE(docPtr) != sp.hdrLo || *(*byte)(unsafe.Add(docPtr, 8)) != byte(sp.hdrHi) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l32 := loadU32LE(unsafe.Add(docPtr, 9))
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
					pos := int(cc.pos)
					if l < 128 && int(cc.cap)-pos >= 1+l {
						dstPtr := unsafe.Add(cc.base, pos)
						srcPtr := unsafe.Add(docPtr, 13)
						if l >= 8 && l <= 15 {
							storeU64LE(dstPtr, uint64(l)|(loadU64LE(srcPtr)<<8))
							storeU64LE(unsafe.Add(dstPtr, l-7), loadU64LE(unsafe.Add(srcPtr, l-8)))
						} else {
							*(*byte)(dstPtr) = byte(l)
							copyBSONColumnarShortBytes(unsafe.Add(dstPtr, 1), srcPtr, l)
						}
						cc.pos = uint32(pos + 1 + l)
					} else {
						cc.pos = uint32(appendBSONColumnarVarlenSlow(cols, c, pos, l, b[valStart:end]))
						cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
						cc.cap = uint32(len(cols[c]))
					}
					p = end
					if c >= endC {
						break
					}
					c++
					sp = (*bsonColumnarFieldSpec)(unsafe.Add(unsafe.Pointer(sp), specSize))
					cc = (*bsonColCursor)(unsafe.Add(unsafe.Pointer(cc), curSize))
				}

			case bsonOpHdr8String:
				endC := int(sp.runEnd)
				for {
					hl := int(sp.hdrLen)
					docPtr := unsafe.Add(docBase, p)
					valStart := p + hl + 4
					if e-p < hl+5 || (loadU64LE(docPtr)&sp.hdrMask) != sp.hdrLo {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l32 := loadU32LE(unsafe.Add(docPtr, hl))
					if uint(l32)-1 >= uint(e-valStart) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l := int(l32)
					end := valStart + l
					pos := int(cc.pos)
					if l < 128 && int(cc.cap)-pos >= 1+l {
						dstPtr := unsafe.Add(cc.base, pos)
						srcPtr := unsafe.Add(docPtr, hl+4)
						if l >= 8 && l <= 15 {
							vLo := loadU64LE(srcPtr)
							vHi := loadU64LE(unsafe.Add(srcPtr, l-8))
							if vHi>>56 != 0 {
								dst.idsCol = idBuf[:idPos]
								return false
							}
							storeU64LE(dstPtr, uint64(l)|(vLo<<8))
							storeU64LE(unsafe.Add(dstPtr, l-7), vHi)
						} else if l >= 16 && l <= 32 {
							v0 := loadU64LE(srcPtr)
							v1 := loadU64LE(unsafe.Add(srcPtr, 8))
							v2 := loadU64LE(unsafe.Add(srcPtr, l-16))
							v3 := loadU64LE(unsafe.Add(srcPtr, l-8))
							if v3>>56 != 0 {
								dst.idsCol = idBuf[:idPos]
								return false
							}
							*(*byte)(dstPtr) = byte(l)
							valDst := unsafe.Add(dstPtr, 1)
							storeU64LE(valDst, v0)
							storeU64LE(unsafe.Add(valDst, 8), v1)
							storeU64LE(unsafe.Add(valDst, l-16), v2)
							storeU64LE(unsafe.Add(valDst, l-8), v3)
						} else {
							if *(*byte)(unsafe.Add(docBase, end-1)) != 0 {
								dst.idsCol = idBuf[:idPos]
								return false
							}
							*(*byte)(dstPtr) = byte(l)
							copyBSONColumnarShortBytes(unsafe.Add(dstPtr, 1), srcPtr, l)
						}
						cc.pos = uint32(pos + 1 + l)
					} else {
						if *(*byte)(unsafe.Add(docBase, end-1)) != 0 {
							dst.idsCol = idBuf[:idPos]
							return false
						}
						cc.pos = uint32(appendBSONColumnarVarlenSlow(cols, c, pos, l, b[valStart:end]))
						cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
						cc.cap = uint32(len(cols[c]))
					}
					p = end
					if c >= endC {
						break
					}
					c++
					sp = (*bsonColumnarFieldSpec)(unsafe.Add(unsafe.Pointer(sp), specSize))
					cc = (*bsonColCursor)(unsafe.Add(unsafe.Pointer(cc), curSize))
				}

			case bsonOpHdr16String:
				hl := int(sp.hdrLen)
				docPtr := unsafe.Add(docBase, p)
				if e-p < int(sp.minCheck) || loadU64LE(docPtr) != sp.hdrLo || (loadU64LE(unsafe.Add(docPtr, 8))&sp.hdrMask) != sp.hdrHi {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				l32 := loadU32LE(unsafe.Add(docPtr, hl))
				valStart := p + hl + 4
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
				pos := int(cc.pos)
				if l < 128 && int(cc.cap)-pos >= 1+l {
					dstPtr := unsafe.Add(cc.base, pos)
					srcPtr := unsafe.Add(docPtr, hl+4)
					if l >= 8 && l <= 15 {
						storeU64LE(dstPtr, uint64(l)|(loadU64LE(srcPtr)<<8))
						storeU64LE(unsafe.Add(dstPtr, l-7), loadU64LE(unsafe.Add(srcPtr, l-8)))
					} else {
						*(*byte)(dstPtr) = byte(l)
						copyBSONColumnarShortBytes(unsafe.Add(dstPtr, 1), srcPtr, l)
					}
					cc.pos = uint32(pos + 1 + l)
				} else {
					cc.pos = uint32(appendBSONColumnarVarlenSlow(cols, c, pos, l, b[valStart:end]))
					cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
					cc.cap = uint32(len(cols[c]))
				}
				p = end

			case bsonOpHdr8Subdoc:
				hl := int(sp.hdrLen)
				docPtr := unsafe.Add(docBase, p)
				if e-p < int(sp.minCheck) || (loadU64LE(docPtr)&sp.hdrMask) != sp.hdrLo {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				l32 := loadU32LE(unsafe.Add(docPtr, hl))
				valOff := p + hl
				if l32 < 5 || uint(l32) > uint(e-valOff) {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				l := int(l32)
				end := valOff + l
				if *(*byte)(unsafe.Add(docBase, end-1)) != 0 {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				bodyLen := l - 4
				pos := int(cc.pos)
				if l < 128 && int(cc.cap)-pos >= 1+bodyLen {
					dstPtr := unsafe.Add(cc.base, pos)
					*(*byte)(dstPtr) = byte(l)
					srcPtr := unsafe.Add(docPtr, hl+4)
					if bodyLen > 32 {
						copy(unsafe.Slice((*byte)(unsafe.Add(dstPtr, 1)), bodyLen), unsafe.Slice((*byte)(srcPtr), bodyLen))
					} else {
						copyBSONColumnarShortBytes(unsafe.Add(dstPtr, 1), srcPtr, bodyLen)
					}
					cc.pos = uint32(pos + 1 + bodyLen)
				} else {
					cc.pos = uint32(appendBSONColumnarVarlenSlow(cols, c, pos, l, b[valOff+4:end]))
					cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
					cc.cap = uint32(len(cols[c]))
				}
				p = end

			case bsonOpHdr9Subdoc:
				docPtr := unsafe.Add(docBase, p)
				if e-p < 14 || loadU64LE(docPtr) != sp.hdrLo || *(*byte)(unsafe.Add(docPtr, 8)) != byte(sp.hdrHi) {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				l32 := loadU32LE(unsafe.Add(docPtr, 9))
				valOff := p + 9
				if l32 < 5 || uint(l32) > uint(e-valOff) {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				l := int(l32)
				end := valOff + l
				if *(*byte)(unsafe.Add(docBase, end-1)) != 0 {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				bodyLen := l - 4
				pos := int(cc.pos)
				if l < 128 && int(cc.cap)-pos >= 1+bodyLen {
					dstPtr := unsafe.Add(cc.base, pos)
					*(*byte)(dstPtr) = byte(l)
					srcPtr := unsafe.Add(docPtr, 13)
					if bodyLen > 32 {
						copy(unsafe.Slice((*byte)(unsafe.Add(dstPtr, 1)), bodyLen), unsafe.Slice((*byte)(srcPtr), bodyLen))
					} else {
						copyBSONColumnarShortBytes(unsafe.Add(dstPtr, 1), srcPtr, bodyLen)
					}
					cc.pos = uint32(pos + 1 + bodyLen)
				} else {
					cc.pos = uint32(appendBSONColumnarVarlenSlow(cols, c, pos, l, b[valOff+4:end]))
					cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
					cc.cap = uint32(len(cols[c]))
				}
				p = end

			case bsonOpHdr8Fixed8:
				hl := int(sp.hdrLen)
				docPtr := unsafe.Add(docBase, p)
				if e-p < hl+8 || (loadU64LE(docPtr)&sp.hdrMask) != sp.hdrLo {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				storeU64LE(unsafe.Add(cc.base, off8), loadU64LE(unsafe.Add(docPtr, hl)))
				p += hl + 8

			case bsonOpHdr8Fixed4:
				hl := int(sp.hdrLen)
				docPtr := unsafe.Add(docBase, p)
				if e-p < int(sp.minCheck) || (loadU64LE(docPtr)&sp.hdrMask) != sp.hdrLo {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				storeU32LE(unsafe.Add(cc.base, off4), loadU32LE(unsafe.Add(docPtr, hl)))
				p += hl + 4

			case bsonOpHdr8Fixed1:
				hl := int(sp.hdrLen)
				docPtr := unsafe.Add(docBase, p)
				if e-p < int(sp.minCheck) || (loadU64LE(docPtr)&sp.hdrMask) != sp.hdrLo {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				*(*byte)(unsafe.Add(cc.base, i)) = *(*byte)(unsafe.Add(docPtr, hl))
				p += hl + 1

			case bsonOpHdr8Fixed12:
				hl := int(sp.hdrLen)
				docPtr := unsafe.Add(docBase, p)
				if e-p < hl+12 || (loadU64LE(docPtr)&sp.hdrMask) != sp.hdrLo {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				dst12 := unsafe.Add(cc.base, off12)
				src12 := unsafe.Add(docPtr, hl)
				storeU64LE(dst12, loadU64LE(src12))
				storeU32LE(unsafe.Add(dst12, 8), loadU32LE(unsafe.Add(src12, 8)))
				p += hl + 12

			case bsonOpHdr16Fixed8:
				hl := int(sp.hdrLen)
				docPtr := unsafe.Add(docBase, p)
				if e-p < hl+8 || loadU64LE(docPtr) != sp.hdrLo || (loadU64LE(unsafe.Add(docPtr, 8))&sp.hdrMask) != sp.hdrHi {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				storeU64LE(unsafe.Add(cc.base, off8), loadU64LE(unsafe.Add(docPtr, hl)))
				p += hl + 8

			default:
				hl := int(sp.hdrLen)
				if e-p < int(sp.minCheck) {
					dst.idsCol = idBuf[:idPos]
					return false
				}
				docPtr := unsafe.Add(docBase, p)
				switch sp.hdrMode {
				case bsonHdrMode8:
					if (loadU64LE(docPtr) & sp.hdrMask) != sp.hdrLo {
						dst.idsCol = idBuf[:idPos]
						return false
					}
				case bsonHdrMode9:
					if loadU64LE(docPtr) != sp.hdrLo || *(*byte)(unsafe.Add(docPtr, 8)) != byte(sp.hdrHi) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
				case bsonHdrMode16:
					if loadU64LE(docPtr) != sp.hdrLo || (loadU64LE(unsafe.Add(docPtr, 8))&sp.hdrMask) != sp.hdrHi {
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
				valPtr := unsafe.Add(docBase, p)
				switch sp.kind {
				case bsonColKindNull:
					// zero payload bytes
				case bsonColKindFixed1:
					if e-p < 1 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					*(*byte)(unsafe.Add(cc.base, i)) = *(*byte)(valPtr)
					p++
				case bsonColKindFixed4:
					if e-p < 4 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					storeU32LE(unsafe.Add(cc.base, off4), loadU32LE(valPtr))
					p += 4
				case bsonColKindFixed8:
					if e-p < 8 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					storeU64LE(unsafe.Add(cc.base, off8), loadU64LE(valPtr))
					p += 8
				case bsonColKindFixed12:
					if e-p < 12 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					dst12 := unsafe.Add(cc.base, off12)
					storeU64LE(dst12, loadU64LE(valPtr))
					storeU32LE(unsafe.Add(dst12, 8), loadU32LE(unsafe.Add(valPtr, 8)))
					p += 12
				case bsonColKindFixed16:
					if e-p < 16 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					dst16 := unsafe.Add(cc.base, off16)
					storeU64LE(dst16, loadU64LE(valPtr))
					storeU64LE(unsafe.Add(dst16, 8), loadU64LE(unsafe.Add(valPtr, 8)))
					p += 16
				case bsonColKindString:
					if e-p < 5 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l32 := loadU32LE(valPtr)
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
					pos := int(cc.pos)
					if l < 128 && int(cc.cap)-pos >= 1+l {
						dstPtr := unsafe.Add(cc.base, pos)
						*(*byte)(dstPtr) = byte(l)
						copyBSONColumnarShortBytes(unsafe.Add(dstPtr, 1), unsafe.Add(valPtr, 4), l)
						cc.pos = uint32(pos + 1 + l)
					} else {
						cc.pos = uint32(appendBSONColumnarVarlenSlow(cols, c, pos, l, b[valStart:end]))
						cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
						cc.cap = uint32(len(cols[c]))
					}
					p = end
				case bsonColKindSubdoc:
					if e-p < 5 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l32 := loadU32LE(valPtr)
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
					pos := int(cc.pos)
					if l < 128 && int(cc.cap)-pos >= 1+bodyLen {
						dstPtr := unsafe.Add(cc.base, pos)
						*(*byte)(dstPtr) = byte(l)
						copyBSONColumnarShortBytes(unsafe.Add(dstPtr, 1), unsafe.Add(valPtr, 4), bodyLen)
						cc.pos = uint32(pos + 1 + bodyLen)
					} else {
						cc.pos = uint32(appendBSONColumnarVarlenSlow(cols, c, pos, l, b[p+4:end]))
						cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
						cc.cap = uint32(len(cols[c]))
					}
					p = end
				case bsonColKindBinary:
					if e-p < 5 {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l32 := loadU32LE(valPtr)
					if uint(l32) > uint(e-p-5) {
						dst.idsCol = idBuf[:idPos]
						return false
					}
					l := int(l32)
					payloadLen := 1 + l
					end := p + 5 + l
					pos := int(cc.pos)
					if l < 128 && int(cc.cap)-pos >= 1+payloadLen {
						dstPtr := unsafe.Add(cc.base, pos)
						*(*byte)(dstPtr) = byte(l)
						copyBSONColumnarShortBytes(unsafe.Add(dstPtr, 1), unsafe.Add(valPtr, 4), payloadLen)
						cc.pos = uint32(pos + 1 + payloadLen)
					} else {
						cc.pos = uint32(appendBSONColumnarVarlenSlow(cols, c, pos, l, b[p+4:end]))
						cc.base = unsafe.Pointer(unsafe.SliceData(cols[c]))
						cc.cap = uint32(len(cols[c]))
					}
					p = end
				default:
					dst.idsCol = idBuf[:idPos]
					return false
				}
			}
			c++
			if c >= ncols {
				break
			}
			sp = (*bsonColumnarFieldSpec)(unsafe.Add(unsafe.Pointer(sp), specSize))
			cc = (*bsonColCursor)(unsafe.Add(unsafe.Pointer(cc), curSize))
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

	// Flush cursor positions for runs that stayed on the uniform fast path.
	for c := 0; c < ncols; c++ {
		if runUniform[c] {
			finalPos := uint32(nSlice * (1 + int(specs[c].expLen)))
			endC := int(specs[c].runEnd)
			for k := c; k <= endC; k++ {
				cur[k].pos = finalPos
			}
			c = endC
		}
	}

	// Trim variable-length columns to their exact written lengths and rebase
	// learned per-doc sizes to the current batch's observed widths so stale high
	// estimates decay immediately when workload column widths shift.
	for c := 0; c < ncols; c++ {
		if specs[c].width < 0 {
			written := int(cur[c].pos)
			cols[c] = cols[c][:written]
			perDoc := (written + nSlice - 1) / nSlice
			if perDoc < 1 {
				perDoc = 1
			}
			learned[c] = perDoc
		}
	}
	dst.idsCol = idBuf[:idPos]
	return true
}

func buildBSONColumnarBody(s *bsonColumnarEncodeScratch, collection string, ordered []CollectionDocument, rawTotal int) ([]byte, bool) {
	active := bsonColumnarActiveEncoders.Add(1)
	defer bsonColumnarActiveEncoders.Add(-1)
	return buildBSONColumnarBodyWithActive(s, collection, ordered, rawTotal, active)
}

func buildBSONColumnarBodyWithActive(s *bsonColumnarEncodeScratch, collection string, ordered []CollectionDocument, rawTotal int, active int32) ([]byte, bool) {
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

	maxProcs := runtime.GOMAXPROCS(0)
	nShards := 1
	if maxProcs >= 8 && len(ordered) >= 2048 && int(active) == 1 {
		nShards = 8
	} else if maxProcs >= 4 && len(ordered) >= 1024 && int(active) <= 2 {
		nShards = 4
	} else if maxProcs > 1 && len(ordered) >= 512 {
		twoLimit := maxProcs / 4
		if twoLimit < 1 {
			twoLimit = 1
		}
		if int(active) <= twoLimit {
			nShards = 2
		}
	}

	var shards [8]*bsonColumnarEncodeScratch
	shards[0] = s
	if nShards == 8 {
		n := len(ordered)
		sBudget := rawTotal / 8
		launched := 0
		defer func() {
			for k := 1; k <= launched; k++ {
				shards[k].wg.Wait()
				releaseBSONColumnarWorkerScratch(shards[k])
			}
		}()
		for k := 1; k < 8; k++ {
			sk := acquireBSONColumnarWorkerScratch()
			shards[k] = sk
			lo := (k * n) / 8
			hi := ((k + 1) * n) / 8
			bgt := sBudget
			if k == 7 {
				bgt = rawTotal - 7*sBudget
			}
			sk.workSpecs, sk.workColdSpecs, sk.workSlice, sk.workDoc0Len, sk.workBudget = specs, coldSpecs, ordered[lo:hi], doc0Len, bgt
			sk.wg.Add(1)
			launched = k
			go sk.workerFn()
		}
		leftOK := extractBSONColumnarSlice(s, specs, coldSpecs, ordered[:n/8], doc0Len, sBudget)
		allOK := leftOK
		for k := 1; k < 8; k++ {
			shards[k].wg.Wait()
			if !shards[k].workerOK {
				allOK = false
			}
		}
		if !allOK {
			return nil, false
		}
	} else if nShards == 4 {
		s2 := acquireBSONColumnarWorkerScratch()
		defer func() {
			s2.wg.Wait()
			releaseBSONColumnarWorkerScratch(s2)
		}()
		s3 := acquireBSONColumnarWorkerScratch()
		defer func() {
			s3.wg.Wait()
			releaseBSONColumnarWorkerScratch(s3)
		}()
		s4 := acquireBSONColumnarWorkerScratch()
		defer func() {
			s4.wg.Wait()
			releaseBSONColumnarWorkerScratch(s4)
		}()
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
		s2 := acquireBSONColumnarWorkerScratch()
		defer func() {
			s2.wg.Wait()
			releaseBSONColumnarWorkerScratch(s2)
		}()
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
	var colOffsets [collectionBatchBSONColumnarMaxFields]int
	var bodyLen int
	if nShards == 1 {
		curOff := headerLen + len(s.idsCol)
		cols := s.cols[:ncols]
		for c := 0; c < ncols; c++ {
			curOff += len(cols[c])
		}
		bodyLen = curOff
	} else {
		idsBytes := 0
		for k := 0; k < nShards; k++ {
			idsBytes += len(shards[k].idsCol)
		}
		curOff := headerLen + idsBytes
		for c := 0; c < ncols; c++ {
			colOffsets[c] = curOff
			for k := 0; k < nShards; k++ {
				curOff += len(shards[k].cols[c])
			}
		}
		bodyLen = curOff
	}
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

	if nShards == 1 {
		off += copy(body[off:], s.idsCol)
		cols := s.cols[:ncols]
		for c := 0; c < ncols; c++ {
			off += copy(body[off:], cols[c])
		}
		return body, true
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

// encodeBSONColumnarMinLZ compresses a columnar body with MinLZ into dst
// (len >= minlz.MaxEncodedLen(len(src))), using scalar LevelFastest below
// 64 KiB and LevelFastestSIMD at or above 64 KiB via the bounded GC-surviving
// minlz.BlockEncoder pools.
func encodeBSONColumnarMinLZ(dst, src []byte) ([]byte, error) {
	pool := rawKVBatchMinLZSIMDPool
	if commitLogMinLZEncodeLevel(len(src)) == minlz.LevelFastest {
		pool = rawKVBatchMinLZFastestPool
	}
	enc := pool.get()
	out, err := enc.Encode(dst, src)
	pool.put(enc)
	return out, err
}

// tryEncodeCollectionInsertBatchBSONColumnarWithPolicyTo builds the lossless
// BSON-columnar body at most once and compresses it via CP1 CompeteCandidates.
func tryEncodeCollectionInsertBatchBSONColumnarWithPolicyTo(
	dst []byte,
	collection string,
	ordered []CollectionDocument,
	rawTotal int,
	dec compresspolicy.CommandWALDecision,
) ([]byte, bool) {
	goal := compresspolicy.GoalAuto
	switch dec.Counters.RequestedIntent {
	case "off":
		goal = compresspolicy.GoalOff
	case "write_speed":
		goal = compresspolicy.GoalWriteSpeed
	case "read_latency":
		goal = compresspolicy.GoalReadLatency
	case "balanced":
		goal = compresspolicy.GoalBalanced
	case "storage_dense":
		goal = compresspolicy.GoalStorageDense
	}
	dur := compresspolicy.DurabilityStrictFsync
	if dec.Mode == compresspolicy.CommandWALModeMinLZ {
		dur = compresspolicy.DurabilityRelaxed
	}
	out, _, ok := tryEncodeCollectionInsertBatchBSONColumnarWithIntentTo(dst, collection, ordered, rawTotal, compresspolicy.Intent{
		Goal:       goal,
		Tier:       compresspolicy.TierGen0CommandWAL,
		Durability: dur,
	}, dec)
	return out, ok
}

// tryEncodeCollectionInsertBatchBSONColumnarWithIntentTo builds the lossless
// BSON-columnar body at most once and competes v7 (MinLZ) vs v6 (ZSTD) vs raw
// via CP1 CompeteCandidates using policy MinCompressibilitySave and calibrated
// EncodeNs + replay DecodeNs. Under GoalOff / BalanceOff / ModeOff or
// non-ZSTD-eligible policies (Relaxed, NoFsync, WriteSpeed, ReadLatency,
// FastestPreferSpeed), zero ZSTD trials execute.
func tryEncodeCollectionInsertBatchBSONColumnarWithIntentTo(
	dst []byte,
	collection string,
	ordered []CollectionDocument,
	rawTotal int,
	intent compresspolicy.Intent,
	dec compresspolicy.CommandWALDecision,
) ([]byte, compresspolicy.BoundedDecisionCounters, bool) {
	if dec.Mode == compresspolicy.CommandWALModeRaw || commandWALIntentDisabled(intent) {
		return nil, dec.Counters, false
	}
	active := bsonColumnarActiveEncoders.Add(1)
	defer bsonColumnarActiveEncoders.Add(-1)

	s := acquireBSONColumnarScratch()
	defer releaseBSONColumnarScratch(s)
	body, ok := buildBSONColumnarBodyWithActive(s, collection, ordered, rawTotal, active)
	if !ok {
		return nil, dec.Counters, false
	}
	minSave := commandWALMinSavingsRatio(intent, dec)
	maxSavedLen := commandWALMaxSavedLen(rawTotal, minSave)
	if maxSavedLen <= collectionBatchS2HeaderSize {
		return nil, dec.Counters, false
	}
	allowZSTD := commandWALAllowsZSTD(intent, dec)
	bodyLen := len(body)

	writeFramed := func(target []byte, tag uint16, comp []byte) []byte {
		outLen := collectionBatchS2HeaderSize + len(comp)
		var out []byte
		if cap(target) >= outLen {
			out = target[:outLen]
		} else {
			out = make([]byte, outLen)
		}
		if len(comp) > 0 && &comp[0] != &out[collectionBatchS2HeaderSize] {
			copy(out[collectionBatchS2HeaderSize:], comp)
		}
		binary.LittleEndian.PutUint16(out[0:2], tag)
		binary.LittleEndian.PutUint32(out[2:6], uint32(bodyLen))
		return out
	}

	// Fast path (Relaxed, NoFsync, WriteSpeed, ReadLatency, FastestPreferSpeed):
	// never execute ZSTD trials, and gate MinLZ scratch on rawTotal <= minlz.MaxBlockSize
	// to match CollectionInsertBatchByIDCompressionWorkspaceBytesForIntent.
	if !allowZSTD {
		if rawTotal > minlz.MaxBlockSize {
			return nil, dec.Counters, false
		}
		out, ok := encodeBSONColumnarBodyMinLZWithLimitTo(dst, s, body, maxSavedLen)
		if !ok {
			return nil, dec.Counters, false
		}
		counters := dec.Counters
		counters.WinnerCodec = "bson_columnar_minlz"
		counters.SkipReason = "none"
		return out, counters, true
	}

	// Competition path: compete BSON-columnar v7 (MinLZ) vs v6 (ZSTD) vs raw
	// without short-circuiting on CompeteMinLZFirst.
	var (
		cands    [3]compresspolicy.CandidateObservation
		nCands   int
		minlzIdx = -1
		minlzPtr *[]byte
		minlzC   []byte
		zstdIdx  = -1
		zstdC    []byte
	)
	cands[nCands] = compresspolicy.CandidateObservation{
		ID:                 compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone},
		RawBytes:           int64(rawTotal),
		StoredPayloadBytes: int64(rawTotal),
		SampleCount:        1,
	}
	nCands++

	minlzID := compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}
	if rawTotal <= minlz.MaxBlockSize && bodyLen <= minlz.MaxBlockSize {
		if maxComp := minlz.MaxEncodedLen(bodyLen); maxComp > 0 {
			minlzPtr = acquireCollectionBatchScratch(&collectionBatchCompScratchPool, maxComp)
			defer releaseCollectionBatchScratch(&collectionBatchCompScratchPool, minlzPtr)
			t0 := time.Now()
			comp, err := encodeBSONColumnarMinLZ((*minlzPtr)[:maxComp], body)
			measured := time.Since(t0).Nanoseconds()
			if err == nil && len(comp) > 0 && collectionBatchS2HeaderSize+len(comp) <= maxSavedLen {
				commandWALObserveEncode(intent, minlzID, int64(rawTotal), measured)
				minlzIdx = nCands
				minlzC = comp
				cands[nCands] = compresspolicy.CandidateObservation{
					ID:                 minlzID,
					RawBytes:           int64(rawTotal),
					HeaderBytes:        collectionBatchS2HeaderSize,
					StoredPayloadBytes: int64(len(comp)),
					EncodeNs:           commandWALEncodeElapsed(valuelog.BlockCodecMinLZ, measured),
					DecodeNs:           commandWALCalibratedDecodeNs(intent, minlzID, int64(bodyLen)),
					SampleCount:        1,
				}
				nCands++
			}
		}
	}

	zstdID := compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: compresspolicy.ZSTDLevelFastest}
	if enc, _ := collectionBatchColumnarZstdEncPool.Get().(*zstd.Encoder); enc != nil {
		if cap(s.compBuf) < bodyLen {
			s.compBuf = make([]byte, 0, bodyLen)
		}
		t0 := time.Now()
		comp := enc.EncodeAll(body, s.compBuf[:0])
		measured := time.Since(t0).Nanoseconds()
		s.compBuf = comp
		collectionBatchColumnarZstdEncPool.Put(enc)
		if len(comp) > 0 && collectionBatchS2HeaderSize+len(comp) <= maxSavedLen {
			commandWALObserveEncode(intent, zstdID, int64(rawTotal), measured)
			zstdIdx = nCands
			zstdC = comp
			cands[nCands] = compresspolicy.CandidateObservation{
				ID:                 zstdID,
				RawBytes:           int64(rawTotal),
				HeaderBytes:        collectionBatchS2HeaderSize,
				StoredPayloadBytes: int64(len(comp)),
				EncodeNs:           commandWALEncodeElapsed(valuelog.BlockCodecZSTD, measured),
				DecodeNs:           commandWALCalibratedDecodeNs(intent, zstdID, int64(bodyLen)),
				SampleCount:        1,
			}
			nCands++
		}
	}

	if minlzIdx < 0 && zstdIdx < 0 {
		return nil, dec.Counters, false
	}

	compRes, compErr := compresspolicy.CompeteCandidates(
		intent,
		compresspolicy.StreamWAL,
		compresspolicy.ObjectiveAuto,
		compresspolicy.CompetitionLimits{MinCompressibilitySave: minSave},
		0,
		cands[:nCands],
	)
	if compErr != nil {
		return nil, dec.Counters, false
	}
	switch compRes.WinnerIndex {
	case minlzIdx:
		out := writeFramed(dst, collectionBatchPayloadVersionBSONColumnarMinLZ, minlzC)
		compRes.Counters.WinnerCodec = "bson_columnar_minlz"
		compRes.Counters.SkipReason = "none"
		return out, compRes.Counters, true
	case zstdIdx:
		out := writeFramed(dst, collectionBatchPayloadVersionBSONColumnarZstd, zstdC)
		compRes.Counters.WinnerCodec = "bson_columnar_zstd"
		compRes.Counters.SkipReason = "none"
		return out, compRes.Counters, true
	default:
		return nil, compRes.Counters, false
	}
}

func encodeBSONColumnarBodyMinLZTo(dst []byte, s *bsonColumnarEncodeScratch, body []byte, rawTotal int) ([]byte, bool) {
	return encodeBSONColumnarBodyMinLZWithLimitTo(dst, s, body, rawTotal-rawTotal/8)
}

func encodeBSONColumnarBodyMinLZWithLimitTo(dst []byte, s *bsonColumnarEncodeScratch, body []byte, maxSavedLen int) ([]byte, bool) {
	if len(body) > minlz.MaxBlockSize {
		return nil, false
	}
	bodyLen := len(body)
	maxComp := minlz.MaxEncodedLen(bodyLen)
	if maxComp < 0 {
		return nil, false
	}
	if cap(dst) >= collectionBatchS2HeaderSize+maxComp {
		compDst := dst[collectionBatchS2HeaderSize : collectionBatchS2HeaderSize+maxComp]
		comp, err := encodeBSONColumnarMinLZ(compDst, body)
		if err != nil || len(comp) == 0 {
			return nil, false
		}
		outLen := collectionBatchS2HeaderSize + len(comp)
		if outLen <= maxSavedLen {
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
	if cap(s.compBuf) < maxComp {
		s.compBuf = make([]byte, maxComp)
	}
	comp, err := encodeBSONColumnarMinLZ(s.compBuf[:maxComp], body)
	if err != nil || len(comp) == 0 {
		return nil, false
	}
	outLen := collectionBatchS2HeaderSize + len(comp)
	if outLen <= maxSavedLen {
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

func encodeBSONColumnarBodyZstdTo(dst []byte, s *bsonColumnarEncodeScratch, body []byte, rawTotal int) ([]byte, bool) {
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

	if cap(s.compBuf) < bodyLen {
		s.compBuf = make([]byte, 0, bodyLen)
	}
	comp := enc.EncodeAll(body, s.compBuf[:0])
	s.compBuf = comp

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

// tryEncodeCollectionInsertBatchBSONColumnarMinLZTo attempts to encode a
// uniform-schema BSON insert batch using payload version 7 (lossless
// BSON-columnar layout + calibrated MinLZ).
func tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(dst []byte, collection string, ordered []CollectionDocument, rawTotal int) ([]byte, bool) {
	active := bsonColumnarActiveEncoders.Add(1)
	defer bsonColumnarActiveEncoders.Add(-1)

	s := acquireBSONColumnarScratch()
	defer releaseBSONColumnarScratch(s)
	body, ok := buildBSONColumnarBodyWithActive(s, collection, ordered, rawTotal, active)
	if !ok {
		return nil, false
	}
	return encodeBSONColumnarBodyMinLZTo(dst, s, body, rawTotal)
}

// tryEncodeCollectionInsertBatchBSONColumnarZstdTo attempts to encode a
// uniform-schema BSON insert batch using payload version 6 (lossless
// BSON-columnar layout + pooled 32 KiB Zstd SpeedFastest).
func tryEncodeCollectionInsertBatchBSONColumnarZstdTo(dst []byte, collection string, ordered []CollectionDocument, rawTotal int) ([]byte, bool) {
	active := bsonColumnarActiveEncoders.Add(1)
	defer bsonColumnarActiveEncoders.Add(-1)

	s := acquireBSONColumnarScratch()
	defer releaseBSONColumnarScratch(s)
	body, ok := buildBSONColumnarBodyWithActive(s, collection, ordered, rawTotal, active)
	if !ok {
		return nil, false
	}
	return encodeBSONColumnarBodyZstdTo(dst, s, body, rawTotal)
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
	_, err := validateCollectionInsertBatchBSONColumnarMax(colBody, collectionBatchS2MaxDecodedBytes)
	return err
}

// validateCollectionInsertBatchBSONColumnarMax validates a decompressed
// version-6/version-7 columnar body in place without allocating or
// reconstructing raw BSON documents, enforcing maxDecodedBytes on the exact
// reconstructed raw v1 BSON batch length totalRaw and returning totalRaw.
func validateCollectionInsertBatchBSONColumnarMax(colBody []byte, maxDecodedBytes uint64) (int, error) {
	if len(colBody) < 12 {
		return 0, ErrCorrupt
	}
	off := 0
	if binary.LittleEndian.Uint16(colBody[off:off+2]) != collectionBatchBSONColumnarInnerVersion {
		return 0, ErrCorrupt
	}
	off += 2
	colLen := binary.LittleEndian.Uint32(colBody[off : off+4])
	off += 4
	docCountU32 := binary.LittleEndian.Uint32(colBody[off : off+4])
	off += 4
	fieldCountU16 := binary.LittleEndian.Uint16(colBody[off : off+2])
	off += 2
	if colLen == 0 || docCountU32 < 2 || fieldCountU16 == 0 || int(fieldCountU16) > collectionBatchBSONColumnarMaxFields {
		return 0, ErrCorrupt
	}
	if uint64(colLen) > uint64(len(colBody)-off) {
		return 0, ErrCorrupt
	}
	off += int(colLen)
	docCount, err := commandPayloadCountToInt(docCountU32)
	if err != nil {
		return 0, err
	}
	ncols := int(fieldCountU16)

	var types [collectionBatchBSONColumnarMaxFields]byte
	var widths [collectionBatchBSONColumnarMaxFields]int8
	fixedPerDocBase := uint64(5)
	minPerDocColBytes := uint64(2)
	for c := 0; c < ncols; c++ {
		if off+3 > len(colBody) {
			return 0, ErrCorrupt
		}
		typ := colBody[off]
		off++
		if !bsonColumnarTypeSupported(typ) {
			return 0, ErrCorrupt
		}
		keyLen := int(binary.LittleEndian.Uint16(colBody[off : off+2]))
		off += 2
		if keyLen == 0 || off+keyLen > len(colBody) {
			return 0, ErrCorrupt
		}
		if bytes.IndexByte(colBody[off:off+keyLen], 0) >= 0 {
			return 0, ErrCorrupt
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
		return 0, ErrCorrupt
	}
	totalRaw := uint64(10) + uint64(colLen)
	minPerDocRaw := uint64(8) + 1 + fixedPerDocBase
	if totalRaw > maxDecodedBytes || uint64(docCount) > (maxDecodedBytes-totalRaw)/minPerDocRaw {
		return 0, ErrRecordTooLarge
	}

	var prevID []byte
	for i := 0; i < docCount; i++ {
		idLen, n := binary.Uvarint(colBody[off:])
		if n <= 0 || idLen == 0 || idLen > uint64(len(colBody)-off-n) {
			return 0, ErrCorrupt
		}
		off += n
		id := colBody[off : off+int(idLen)]
		off += int(idLen)
		if i > 0 && bytes.Compare(prevID, id) >= 0 {
			return 0, ErrCorrupt
		}
		prevID = id
		extra := uint64(8) + idLen + fixedPerDocBase
		if extra > maxDecodedBytes-totalRaw {
			return 0, ErrRecordTooLarge
		}
		totalRaw += extra
	}

	for c := 0; c < ncols; c++ {
		if w := int(widths[c]); w >= 0 {
			need := uint64(docCount) * uint64(w)
			if need > uint64(len(colBody)-off) {
				return 0, ErrCorrupt
			}
			off += int(need)
			continue
		}
		switch types[c] {
		case 0x02:
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 || l < 1 || l > uint64(len(colBody)-off-n) {
					return 0, ErrCorrupt
				}
				off += n
				if colBody[off+int(l)-1] != 0 {
					return 0, ErrCorrupt
				}
				off += int(l)
				add := uint64(4) + l
				if add > maxDecodedBytes-totalRaw {
					return 0, ErrRecordTooLarge
				}
				totalRaw += add
			}
		case 0x03, 0x04:
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 || l < 5 {
					return 0, ErrCorrupt
				}
				bodyBytes := l - 4
				if bodyBytes > uint64(len(colBody)-off-n) {
					return 0, ErrCorrupt
				}
				off += n
				if colBody[off+int(bodyBytes)-1] != 0 {
					return 0, ErrCorrupt
				}
				off += int(bodyBytes)
				if l > maxDecodedBytes-totalRaw {
					return 0, ErrRecordTooLarge
				}
				totalRaw += l
			}
		case 0x05:
			for i := 0; i < docCount; i++ {
				l, n := binary.Uvarint(colBody[off:])
				if n <= 0 {
					return 0, ErrCorrupt
				}
				rem := uint64(len(colBody) - off - n)
				if rem < 1 || l > rem-1 {
					return 0, ErrCorrupt
				}
				off += n + 1 + int(l)
				add := uint64(5) + l
				if add > maxDecodedBytes-totalRaw {
					return 0, ErrRecordTooLarge
				}
				totalRaw += add
			}
		default:
			return 0, ErrCorrupt
		}
	}
	if off != len(colBody) {
		return 0, ErrCorrupt
	}
	return int(totalRaw), nil
}
