package collections

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"unsafe"

	"github.com/buger/jsonparser"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/node"
)

const (
	defaultTextV2ColdMemBudgetBytes = 8 << 20
	minTextV2ColdMemBudgetBytes     = 1024
	textV2ColdBatchMaxDocs          = 64
	textV2ColdBatchMaxBytes         = 4 << 20
	textV2ColdMaxWorkers            = 8
)

type textV2ColdBackfillInput struct {
	PrimaryIter          iterator.UnsafeIterator // primary row stream in ascending documentID key order
	Meta                 CollectionMeta
	Def                  TextIndexDefinition
	PlannerOpts          collectionOptions // includes templateResolver for DocumentFormatTemplateV1
	MemBudgetBytes       int               // 0 => default 16 MiB mutable posting window; configurable down to 1 KiB for tests
	CheckInlineThreshold bool              // true when backenddb has a value-log appender (db.HasValueLogAppender())
}

type textV2ColdBackfillResult struct {
	RootNames []string                             // exact 7 collectionTextV2RootNames(meta.Name, def.Name)
	Policies  []backenddb.OrderedRootStoragePolicy // backendRootStoragePolicy per root
	RootIDs   []uint64                             // 7 non-zero physical roots built via group.BuildNativeOrderedRootColdScan
	Stats     TextIndexBackfillStats
}

// compareEncodedTextString compares two strings in the exact byte order of
// appendTextString (LEB128 uvarint(len(s)) || raw bytes of s).
//
// In LEB128 uvarint, two unequal lengths always diverge at or before the end
// of the shorter varint (MSB=0 vs MSB=1), so comparing uvarint prefixes is
// sufficient whenever len(a) != len(b).
func compareEncodedTextString(a, b string) int {
	la, lb := len(a), len(b)
	if la == lb {
		return strings.Compare(a, b)
	}
	if la < 128 && lb < 128 {
		if la < lb {
			return -1
		}
		return 1
	}
	var bufA, bufB [binary.MaxVarintLen64]byte
	na := binary.PutUvarint(bufA[:], uint64(la))
	nb := binary.PutUvarint(bufB[:], uint64(lb))
	return bytes.Compare(bufA[:na], bufB[:nb])
}

// textV2ColdDocMeta holds compact per-document metadata (~40 B/doc) across the
// entire corpus so Stage 2 (docid/docmap/norm-blocks) and Stage 3 (inline tight
// posting-block summaries) never re-read the primary root or retain full docs.
type textV2ColdDocMeta struct {
	fieldCount       int
	docIDArena       []byte
	docIDOffsets     []uint64 // len == docCount + 1
	flatFieldLengths []uint32 // len == docCount * fieldCount
}

func newTextV2ColdDocMeta(fieldCount int) *textV2ColdDocMeta {
	return &textV2ColdDocMeta{
		fieldCount:   fieldCount,
		docIDOffsets: []uint64{0},
	}
}

func (m *textV2ColdDocMeta) count() int {
	if m == nil || len(m.docIDOffsets) == 0 {
		return 0
	}
	return len(m.docIDOffsets) - 1
}

func (m *textV2ColdDocMeta) appendDoc(docID []byte, fieldLengths []uint32) {
	m.docIDArena = append(m.docIDArena, docID...)
	m.docIDOffsets = append(m.docIDOffsets, uint64(len(m.docIDArena)))
	m.flatFieldLengths = append(m.flatFieldLengths, fieldLengths...)
}

func (m *textV2ColdDocMeta) docIDAt(idx int) []byte {
	start := m.docIDOffsets[idx]
	end := m.docIDOffsets[idx+1]
	return m.docIDArena[start:end]
}

func (m *textV2ColdDocMeta) fieldLengthsAt(idx int) []uint32 {
	base := idx * m.fieldCount
	return m.flatFieldLengths[base : base+m.fieldCount]
}

func (m *textV2ColdDocMeta) lookup(ordinal uint64) ([]uint32, []byte, bool) {
	if m == nil || ordinal == 0 {
		return nil, nil, false
	}
	idx := int(ordinal - 1)
	if idx < 0 || idx >= m.count() {
		return nil, nil, false
	}
	return m.fieldLengthsAt(idx), m.docIDAt(idx), true
}

// textV2PostingRunSegment is an immutable, prefix+delta-varint encoded posting
// run sorted by compareEncodedTextString(termA, termB), with each term's
// postings already in strictly ascending ordinal order.
type textV2PostingRunSegment struct {
	data       []byte
	fieldCount int
}

type textV2PostingWindowTerm struct {
	termOff uint32
	termLen uint32
	head    int32
	tail    int32
	count   uint32
}

type textV2PostingWindowNode struct {
	ordinal uint64
	next    int32
}

type textV2PostingWindow struct {
	fieldCount  int
	budgetBytes int
	seed        maphash.Seed
	termArena   []byte
	terms       []textV2PostingWindowTerm
	table       []int32
	nodes       []textV2PostingWindowNode
	freqArena   []uint32
	sortOrder   []int32
	approxBytes int
}

func newTextV2PostingWindow(fieldCount, budgetBytes int) *textV2PostingWindow {
	return &textV2PostingWindow{
		fieldCount:  fieldCount,
		budgetBytes: budgetBytes,
		seed:        maphash.MakeSeed(),
	}
}

func (w *textV2PostingWindow) reset() {
	w.termArena = w.termArena[:0]
	w.terms = w.terms[:0]
	w.nodes = w.nodes[:0]
	w.freqArena = w.freqArena[:0]
	w.sortOrder = w.sortOrder[:0]
	// Release an oversized hash table (e.g., grown by a single high-cardinality
	// document) so its retained capacity cannot exhaust the next window's budget
	// and force every subsequent small document into its own run.
	maxRetainedTableBytes := w.budgetBytes / 4
	if maxRetainedTableBytes < 4096 {
		maxRetainedTableBytes = 4096
	}
	if len(w.table)*4 > maxRetainedTableBytes {
		w.table = nil
		w.approxBytes = 0
		return
	}
	for i := range w.table {
		w.table[i] = -1
	}
	w.approxBytes = len(w.table) * 4
}

func (w *textV2PostingWindow) termBytes(idx int32) []byte {
	t := w.terms[idx]
	return w.termArena[t.termOff : t.termOff+t.termLen]
}

func (w *textV2PostingWindow) termString(idx int32) string {
	b := w.termBytes(idx)
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}

func (w *textV2PostingWindow) growTable(minSlots int) {
	size := 1024
	for size < minSlots {
		size <<= 1
	}
	tbl := make([]int32, size)
	for i := range tbl {
		tbl[i] = -1
	}
	mask := uint64(size - 1)
	for i := range w.terms {
		h := maphash.Bytes(w.seed, w.termBytes(int32(i)))
		slot := h & mask
		for tbl[slot] != -1 {
			slot = (slot + 1) & mask
		}
		tbl[slot] = int32(i)
	}
	w.approxBytes += (len(tbl) - len(w.table)) * 4
	w.table = tbl
}

func (w *textV2PostingWindow) addPosting(term []byte, ordinal uint64, fieldFreqs []uint32) {
	if len(w.table) == 0 || (len(w.terms)+1)*10 >= len(w.table)*7 {
		target := len(w.table) * 2
		if target < 1024 {
			target = 1024
		}
		w.growTable(target)
	}
	mask := uint64(len(w.table) - 1)
	h := maphash.Bytes(w.seed, term)
	slot := h & mask
	termIdx := int32(-1)
	for {
		cur := w.table[slot]
		if cur == -1 {
			break
		}
		if bytes.Equal(w.termBytes(cur), term) {
			termIdx = cur
			break
		}
		slot = (slot + 1) & mask
	}
	nodeIdx := int32(len(w.nodes))
	w.nodes = append(w.nodes, textV2PostingWindowNode{
		ordinal: ordinal,
		next:    -1,
	})
	w.freqArena = append(w.freqArena, fieldFreqs...)
	w.approxBytes += 16 + len(fieldFreqs)*4

	if termIdx == -1 {
		off := uint32(len(w.termArena))
		w.termArena = append(w.termArena, term...)
		termIdx = int32(len(w.terms))
		w.terms = append(w.terms, textV2PostingWindowTerm{
			termOff: off,
			termLen: uint32(len(term)),
			head:    nodeIdx,
			tail:    nodeIdx,
			count:   1,
		})
		w.table[slot] = termIdx
		w.approxBytes += len(term) + 24
	} else {
		t := &w.terms[termIdx]
		w.nodes[t.tail].next = nodeIdx
		t.tail = nodeIdx
		t.count++
	}
}

func (w *textV2PostingWindow) shouldFlush() bool {
	return len(w.nodes) > 0 && w.approxBytes >= w.budgetBytes
}

func (w *textV2PostingWindow) sealRun() *textV2PostingRunSegment {
	if len(w.terms) == 0 {
		return nil
	}
	if cap(w.sortOrder) < len(w.terms) {
		w.sortOrder = make([]int32, len(w.terms))
	} else {
		w.sortOrder = w.sortOrder[:len(w.terms)]
	}
	for i := range w.terms {
		w.sortOrder[i] = int32(i)
	}
	slices.SortFunc(w.sortOrder, func(a, b int32) int {
		return compareEncodedTextString(w.termString(a), w.termString(b))
	})

	estBytes := len(w.termArena)/2 + len(w.nodes)*3 + len(w.terms)*4
	buf := make([]byte, 0, estBytes)
	var varBuf [binary.MaxVarintLen64]byte
	var prevTerm []byte
	fc := w.fieldCount

	for _, termIdx := range w.sortOrder {
		term := w.termBytes(termIdx)
		prefixLen := 0
		maxPrefix := len(prevTerm)
		if len(term) < maxPrefix {
			maxPrefix = len(term)
		}
		for prefixLen < maxPrefix && prevTerm[prefixLen] == term[prefixLen] {
			prefixLen++
		}
		suffixLen := len(term) - prefixLen
		n := binary.PutUvarint(varBuf[:], uint64(prefixLen))
		buf = append(buf, varBuf[:n]...)
		n = binary.PutUvarint(varBuf[:], uint64(suffixLen))
		buf = append(buf, varBuf[:n]...)
		buf = append(buf, term[prefixLen:]...)
		prevTerm = term

		t := w.terms[termIdx]
		n = binary.PutUvarint(varBuf[:], uint64(t.count))
		buf = append(buf, varBuf[:n]...)

		prevOrd := uint64(0)
		for p := t.head; p != -1; p = w.nodes[p].next {
			ord := w.nodes[p].ordinal
			delta := ord - prevOrd
			prevOrd = ord
			n = binary.PutUvarint(varBuf[:], delta)
			buf = append(buf, varBuf[:n]...)

			freqs := w.freqArena[int(p)*fc : int(p+1)*fc]
			if fc <= 4 {
				var mask byte
				for j := 0; j < fc; j++ {
					f := freqs[j]
					var code byte
					switch f {
					case 0:
						code = 0
					case 1:
						code = 1
					case 2:
						code = 2
					default:
						code = 3
					}
					mask |= code << uint(j*2)
				}
				buf = append(buf, mask)
				for j := 0; j < fc; j++ {
					if freqs[j] >= 3 {
						n = binary.PutUvarint(varBuf[:], uint64(freqs[j]))
						buf = append(buf, varBuf[:n]...)
					}
				}
			} else {
				for j := 0; j < fc; j++ {
					n = binary.PutUvarint(varBuf[:], uint64(freqs[j]))
					buf = append(buf, varBuf[:n]...)
				}
			}
		}
	}
	w.reset()
	return &textV2PostingRunSegment{data: buf, fieldCount: fc}
}

type textV2PostingRunCursor struct {
	seg         *textV2PostingRunSegment
	runIdx      int
	off         int
	termBuf     []byte
	remPostings uint32
	prevOrdinal uint64
	valid       bool
}

func (c *textV2PostingRunCursor) reset() error {
	c.off = 0
	c.termBuf = c.termBuf[:0]
	c.remPostings = 0
	c.prevOrdinal = 0
	c.valid = false
	return c.advanceTerm()
}

func (c *textV2PostingRunCursor) termString() string {
	if len(c.termBuf) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(c.termBuf), len(c.termBuf))
}

func (c *textV2PostingRunCursor) advanceTerm() error {
	data := c.seg.data
	if c.off >= len(data) {
		c.valid = false
		return nil
	}
	prefixLen, n := binary.Uvarint(data[c.off:])
	if n <= 0 || prefixLen > uint64(len(c.termBuf)) {
		return errMalformedTextStorage("text-v2 cold posting run corrupt prefix len")
	}
	c.off += n
	suffixLen, n := binary.Uvarint(data[c.off:])
	if n <= 0 || suffixLen > uint64(len(data)-c.off-n) {
		return errMalformedTextStorage("text-v2 cold posting run corrupt suffix len")
	}
	c.off += n
	c.termBuf = append(c.termBuf[:prefixLen], data[c.off:c.off+int(suffixLen)]...)
	c.off += int(suffixLen)
	count, n := binary.Uvarint(data[c.off:])
	if n <= 0 || count == 0 || count > math.MaxUint32 {
		return errMalformedTextStorage("text-v2 cold posting run corrupt posting count")
	}
	c.off += n
	c.remPostings = uint32(count)
	c.prevOrdinal = 0
	c.valid = true
	return nil
}

func (c *textV2PostingRunCursor) nextPosting(dstFreqs []uint32) (uint64, uint32, bool, error) {
	if c.remPostings == 0 {
		return 0, 0, false, nil
	}
	data := c.seg.data
	delta, n := binary.Uvarint(data[c.off:])
	if n <= 0 || delta == 0 {
		return 0, 0, false, errMalformedTextStorage("text-v2 cold posting run corrupt ordinal delta")
	}
	c.off += n
	ord := c.prevOrdinal + delta
	c.prevOrdinal = ord
	fc := c.seg.fieldCount
	var totalTF uint32
	if fc <= 4 {
		if c.off >= len(data) {
			return 0, 0, false, errMalformedTextStorage("text-v2 cold posting run truncated freq mask")
		}
		mask := data[c.off]
		c.off++
		for j := 0; j < fc; j++ {
			code := (mask >> uint(j*2)) & 0x03
			var f uint32
			if code < 3 {
				f = uint32(code)
			} else {
				v, vn := binary.Uvarint(data[c.off:])
				if vn <= 0 || v > math.MaxUint32 {
					return 0, 0, false, errMalformedTextStorage("text-v2 cold posting run corrupt field freq")
				}
				c.off += vn
				f = uint32(v)
			}
			dstFreqs[j] = f
			totalTF += f
		}
	} else {
		for j := 0; j < fc; j++ {
			v, vn := binary.Uvarint(data[c.off:])
			if vn <= 0 || v > math.MaxUint32 {
				return 0, 0, false, errMalformedTextStorage("text-v2 cold posting run corrupt field freq")
			}
			c.off += vn
			f := uint32(v)
			dstFreqs[j] = f
			totalTF += f
		}
	}
	c.remPostings--
	return ord, totalTF, true, nil
}

type textV2RunCursorHeap []*textV2PostingRunCursor

func (h textV2RunCursorHeap) Len() int { return len(h) }
func (h textV2RunCursorHeap) Less(i, j int) bool {
	cmp := compareEncodedTextString(h[i].termString(), h[j].termString())
	if cmp != 0 {
		return cmp < 0
	}
	return h[i].runIdx < h[j].runIdx
}
func (h textV2RunCursorHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *textV2RunCursorHeap) Push(x any)   { *h = append(*h, x.(*textV2PostingRunCursor)) }
func (h *textV2RunCursorHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return item
}

// --- Parallel Flat-Arena Document Analyzer (Stage 1) ---

type coldRawDoc struct {
	ordinal uint64
	docID   []byte
	rawDoc  []byte
}

type coldAnalyzedDocTerm struct {
	termOff uint32
	termLen uint32
	freqOff uint32 // offset into flat fieldFreqs (fieldCount uint32s)
}

type coldAnalyzedDoc struct {
	ordinal      uint64
	docID        []byte
	fieldPresent []bool
	fieldLengths []uint32
	termArena    []byte
	terms        []coldAnalyzedDocTerm
	fieldFreqs   []uint32
	posSlab      []byte
	posEntries   []encodedTextV2PositionEntry
}

type coldDocWorker struct {
	def            TextIndexDefinition
	opts           collectionOptions
	fieldCount     int
	topLevelFastOK bool
	seed           maphash.Seed

	// Reusable per-document scratch.
	jsonValues      []jsonParserIndexValue
	unescapeScratch []byte
	arrayScratch    []byte
	tokBuf          []byte
	simpleFastOK    bool
	maxTokenBytes   int
	termTable       []int32
	termGen         []uint32
	curGen          uint32

	// Reusable per-doc position accumulation when def.StorePositions == true.
	posLinkHead []int32 // indexed by termIdx*fieldCount + fieldIdx
	posLinkTail []int32
	posNodes    []coldPosNode
	posFields   []textV2PositionFieldValue
	posSlice    []uint32
	offSlice    []textTokenOffset
	posSort     []coldPosSortKey

	// Active document sink state.
	activeFieldIdx int
	activeDoc      *coldAnalyzedDoc
}

type coldPosNode struct {
	pos  uint32
	off  textTokenOffset
	next int32
}

func newColdDocWorker(def TextIndexDefinition, opts collectionOptions) *coldDocWorker {
	fc := len(def.Fields)
	topFast := fc > 0
	for _, f := range def.Fields {
		if f.Field == "" || strings.Contains(f.Field, ".") {
			topFast = false
			break
		}
	}
	simpleFast := (def.Analyzer == "" || def.Analyzer == TextAnalyzerSimple) &&
		(def.AnalyzerOptions == nil || (def.AnalyzerOptions.Stemmer == "" && len(def.AnalyzerOptions.StopWords) == 0 && len(def.AnalyzerOptions.Synonyms) == 0))
	maxTok := DefaultSimpleTextMaxTokenBytes
	if def.AnalyzerOptions != nil && def.AnalyzerOptions.MaxTokenBytes > 0 {
		maxTok = def.AnalyzerOptions.MaxTokenBytes
	}
	return &coldDocWorker{
		def:            def,
		opts:           opts,
		fieldCount:     fc,
		topLevelFastOK: topFast,
		simpleFastOK:   simpleFast,
		maxTokenBytes:  maxTok,
		seed:           maphash.MakeSeed(),
		jsonValues:     make([]jsonParserIndexValue, fc),
	}
}

func (w *coldDocWorker) analyzeFieldText(text string) error {
	if w.simpleFastOK {
		// Check ASCII-only fast path; fall back to full Unicode analyzer on any non-ASCII byte.
		ascii := true
		for i := 0; i < len(text); i++ {
			if text[i] >= 0x80 {
				ascii = false
				break
			}
		}
		if ascii {
			return w.analyzeSimpleASCII(text)
		}
	}
	return AnalyzeTextToSinkWithOptions(w.def.Analyzer, w.def.AnalyzerOptions, text, w)
}

func (w *coldDocWorker) analyzeSimpleASCII(text string) error {
	maxTok := w.maxTokenBytes
	start := -1
	pos := 0
	oversized := false
	w.tokBuf = w.tokBuf[:0]
	for i := 0; i < len(text); i++ {
		b := text[i]
		if (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_' {
			if start < 0 {
				start = i
			}
			if !oversized {
				if len(w.tokBuf)+1 > maxTok {
					oversized = true
					w.tokBuf = w.tokBuf[:0]
				} else {
					w.tokBuf = append(w.tokBuf, b)
				}
			}
		} else if b >= 'A' && b <= 'Z' {
			if start < 0 {
				start = i
			}
			if !oversized {
				if len(w.tokBuf)+1 > maxTok {
					oversized = true
					w.tokBuf = w.tokBuf[:0]
				} else {
					w.tokBuf = append(w.tokBuf, b+('a'-'A'))
				}
			}
		} else if start >= 0 {
			if oversized {
				pos++
				oversized = false
			} else if len(w.tokBuf) > 0 {
				term := unsafe.String(unsafe.SliceData(w.tokBuf), len(w.tokBuf))
				if err := w.AddTextToken(TextToken{
					Term:        term,
					Position:    pos,
					StartOffset: start,
					EndOffset:   i,
				}); err != nil {
					return err
				}
				pos++
			}
			w.tokBuf = w.tokBuf[:0]
			start = -1
		}
	}
	if start >= 0 && !oversized && len(w.tokBuf) > 0 {
		term := unsafe.String(unsafe.SliceData(w.tokBuf), len(w.tokBuf))
		if err := w.AddTextToken(TextToken{
			Term:        term,
			Position:    pos,
			StartOffset: start,
			EndOffset:   len(text),
		}); err != nil {
			return err
		}
	}
	return nil
}

func (w *coldDocWorker) resetTermTable(minSlots int) {
	if len(w.termTable) < minSlots {
		size := 256
		for size < minSlots {
			size <<= 1
		}
		w.termTable = make([]int32, size)
		w.termGen = make([]uint32, size)
		w.curGen = 1
		return
	}
	w.curGen++
	if w.curGen == 0 {
		clear(w.termGen)
		w.curGen = 1
	}
}

func (w *coldDocWorker) growTermTable() {
	newSize := len(w.termTable) * 2
	if newSize < 256 {
		newSize = 256
	}
	w.termTable = make([]int32, newSize)
	w.termGen = make([]uint32, newSize)
	w.curGen = 1
	mask := uint64(newSize - 1)
	doc := w.activeDoc
	for i := range doc.terms {
		t := doc.terms[i]
		tb := doc.termArena[t.termOff : t.termOff+t.termLen]
		slot := maphash.Bytes(w.seed, tb) & mask
		for w.termGen[slot] == w.curGen {
			slot = (slot + 1) & mask
		}
		w.termGen[slot] = w.curGen
		w.termTable[slot] = int32(i)
	}
}

func (w *coldDocWorker) AddTextToken(token TextToken) error {
	doc := w.activeDoc
	fi := w.activeFieldIdx
	doc.fieldLengths[fi]++

	if len(w.termTable) == 0 || (len(doc.terms)+1)*10 >= len(w.termTable)*7 {
		w.growTermTable()
	}
	mask := uint64(len(w.termTable) - 1)
	h := maphash.String(w.seed, token.Term)
	slot := h & mask
	termIdx := int32(-1)
	for w.termGen[slot] == w.curGen {
		cand := w.termTable[slot]
		t := doc.terms[cand]
		if textBytesEqualString(doc.termArena[t.termOff:t.termOff+t.termLen], token.Term) {
			termIdx = cand
			break
		}
		slot = (slot + 1) & mask
	}
	if termIdx == -1 {
		termOff := uint32(len(doc.termArena))
		doc.termArena = append(doc.termArena, token.Term...)
		freqOff := uint32(len(doc.fieldFreqs))
		for j := 0; j < w.fieldCount; j++ {
			doc.fieldFreqs = append(doc.fieldFreqs, 0)
		}
		termIdx = int32(len(doc.terms))
		doc.terms = append(doc.terms, coldAnalyzedDocTerm{
			termOff: termOff,
			termLen: uint32(len(token.Term)),
			freqOff: freqOff,
		})
		w.termGen[slot] = w.curGen
		w.termTable[slot] = termIdx
		if w.def.StorePositions {
			for j := 0; j < w.fieldCount; j++ {
				w.posLinkHead = append(w.posLinkHead, -1)
				w.posLinkTail = append(w.posLinkTail, -1)
			}
		}
	}
	t := doc.terms[termIdx]
	doc.fieldFreqs[int(t.freqOff)+fi]++

	if w.def.StorePositions {
		nodeIdx := int32(len(w.posNodes))
		var off textTokenOffset
		if w.def.StoreOffsets {
			off = textTokenOffset{Start: uint32(token.StartOffset), End: uint32(token.EndOffset)}
		}
		w.posNodes = append(w.posNodes, coldPosNode{
			pos:  uint32(token.Position),
			off:  off,
			next: -1,
		})
		linkIdx := int(termIdx)*w.fieldCount + fi
		if w.posLinkHead[linkIdx] == -1 {
			w.posLinkHead[linkIdx] = nodeIdx
			w.posLinkTail[linkIdx] = nodeIdx
		} else {
			w.posNodes[w.posLinkTail[linkIdx]].next = nodeIdx
			w.posLinkTail[linkIdx] = nodeIdx
		}
	}
	return nil
}

func (w *coldDocWorker) extractJSONFieldTextZeroCopy(val jsonParserIndexValue) (string, bool, error) {
	switch val.valueType {
	case jsonparser.NotExist, jsonparser.Null:
		return "", false, nil
	case jsonparser.String:
		unescaped, err := textJSONParserStringBytes(val.raw, &w.unescapeScratch)
		if err != nil {
			return "", false, fmt.Errorf("collections: text index extraction requires JSON document: %w", err)
		}
		if len(unescaped) == 0 {
			return "", true, nil
		}
		return unsafe.String(unsafe.SliceData(unescaped), len(unescaped)), true, nil
	case jsonparser.Array:
		w.arrayScratch = w.arrayScratch[:0]
		found := false
		var parseErr error
		_, err := jsonparser.ArrayEach(val.raw, func(elem []byte, dataType jsonparser.ValueType, _ int, elemErr error) {
			if parseErr != nil {
				return
			}
			if elemErr != nil {
				parseErr = elemErr
				return
			}
			if dataType != jsonparser.String {
				return
			}
			unescaped, err := textJSONParserStringBytes(elem, &w.unescapeScratch)
			if err != nil {
				parseErr = err
				return
			}
			if found {
				w.arrayScratch = append(w.arrayScratch, ' ')
			}
			w.arrayScratch = append(w.arrayScratch, unescaped...)
			found = true
		})
		if err != nil {
			return "", false, fmt.Errorf("collections: text index extraction requires JSON document: %w", err)
		}
		if parseErr != nil {
			return "", false, fmt.Errorf("collections: text index extraction requires JSON document: %w", parseErr)
		}
		if !found {
			return "", false, nil
		}
		return unsafe.String(unsafe.SliceData(w.arrayScratch), len(w.arrayScratch)), true, nil
	default:
		return "", false, nil
	}
}

func (w *coldDocWorker) analyzeDoc(raw coldRawDoc, dst *coldAnalyzedDoc) error {
	dst.ordinal = raw.ordinal
	dst.docID = raw.docID
	if cap(dst.fieldPresent) < w.fieldCount {
		dst.fieldPresent = make([]bool, w.fieldCount)
	} else {
		dst.fieldPresent = dst.fieldPresent[:w.fieldCount]
		clear(dst.fieldPresent)
	}
	if cap(dst.fieldLengths) < w.fieldCount {
		dst.fieldLengths = make([]uint32, w.fieldCount)
	} else {
		dst.fieldLengths = dst.fieldLengths[:w.fieldCount]
		clear(dst.fieldLengths)
	}
	dst.termArena = dst.termArena[:0]
	dst.terms = dst.terms[:0]
	dst.fieldFreqs = dst.fieldFreqs[:0]
	dst.posSlab = dst.posSlab[:0]
	dst.posEntries = dst.posEntries[:0]

	w.resetTermTable(256)
	if w.def.StorePositions {
		w.posLinkHead = w.posLinkHead[:0]
		w.posLinkTail = w.posLinkTail[:0]
		w.posNodes = w.posNodes[:0]
	}
	w.activeDoc = dst

	jsonDoc, err := materializeTextBackfillDocumentJSON(raw.rawDoc, w.opts)
	if err != nil {
		return err
	}

	if w.topLevelFastOK {
		handled, err := selectTextIndexDocumentJSONRootValues(w.def, jsonDoc, w.jsonValues)
		if err != nil {
			return err
		}
		if handled {
			for fi := range w.def.Fields {
				text, ok, err := w.extractJSONFieldTextZeroCopy(w.jsonValues[fi])
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
				dst.fieldPresent[fi] = true
				w.activeFieldIdx = fi
				if err := w.analyzeFieldText(text); err != nil {
					return err
				}
			}
			return w.encodeDocPositions(dst)
		}
	}

	obj, err := decodeTextIndexDocumentJSONObject(jsonDoc)
	if err != nil {
		return err
	}
	for fi, fieldDef := range w.def.Fields {
		value, found := extractIndexPathValue(obj, splitIndexPath(fieldDef.Field))
		if !found || value == nil {
			continue
		}
		text, ok := textIndexFieldText(value)
		if !ok {
			continue
		}
		dst.fieldPresent[fi] = true
		w.activeFieldIdx = fi
		if err := w.analyzeFieldText(text); err != nil {
			return err
		}
	}
	return w.encodeDocPositions(dst)
}

type coldPosSortKey struct {
	prefix  uint64 // big-endian first 8 bytes of term (zero-padded)
	termLen uint32
	termIdx int32
}

func packColdPosTermPrefix(b []byte) uint64 {
	if len(b) >= 8 {
		return binary.BigEndian.Uint64(b[:8])
	}
	var p uint64
	for i := 0; i < len(b); i++ {
		p |= uint64(b[i]) << (56 - 8*i)
	}
	return p
}

func sortColdPosKeys(keys []coldPosSortKey, terms []coldAnalyzedDocTerm, arena []byte) {
	slices.SortFunc(keys, func(a, b coldPosSortKey) int {
		la, lb := a.termLen, b.termLen
		if la < 128 && lb < 128 {
			if la != lb {
				if la < lb {
					return -1
				}
				return 1
			}
			if a.prefix != b.prefix {
				if a.prefix < b.prefix {
					return -1
				}
				return 1
			}
			if la <= 8 {
				return 0
			}
			ta, tb := terms[a.termIdx], terms[b.termIdx]
			return bytes.Compare(arena[ta.termOff+8:ta.termOff+la], arena[tb.termOff+8:tb.termOff+lb])
		}
		ta, tb := terms[a.termIdx], terms[b.termIdx]
		sa := unsafe.String(unsafe.SliceData(arena[ta.termOff:ta.termOff+la]), la)
		sb := unsafe.String(unsafe.SliceData(arena[tb.termOff:tb.termOff+lb]), lb)
		return compareEncodedTextString(sa, sb)
	})
}

func (w *coldDocWorker) encodeDocPositions(dst *coldAnalyzedDoc) error {
	if !w.def.StorePositions || len(dst.terms) == 0 {
		return nil
	}
	if cap(w.posSort) < len(dst.terms) {
		w.posSort = make([]coldPosSortKey, len(dst.terms))
	} else {
		w.posSort = w.posSort[:len(dst.terms)]
	}
	arena := dst.termArena
	for i, t := range dst.terms {
		w.posSort[i] = coldPosSortKey{
			prefix:  packColdPosTermPrefix(arena[t.termOff : t.termOff+t.termLen]),
			termLen: t.termLen,
			termIdx: int32(i),
		}
	}
	sortColdPosKeys(w.posSort, dst.terms, arena)

	for _, sk := range w.posSort {
		termIdx := sk.termIdx
		t := dst.terms[termIdx]
		termStr := unsafe.String(unsafe.SliceData(dst.termArena[t.termOff:t.termOff+t.termLen]), t.termLen)
		w.posFields = w.posFields[:0]
		w.posSlice = w.posSlice[:0]
		w.offSlice = w.offSlice[:0]
		baseLink := int(termIdx) * w.fieldCount
		for fi := 0; fi < w.fieldCount; fi++ {
			freq := dst.fieldFreqs[int(t.freqOff)+fi]
			if freq == 0 {
				continue
			}
			posStart := len(w.posSlice)
			offStart := len(w.offSlice)
			for p := w.posLinkHead[baseLink+fi]; p != -1; p = w.posNodes[p].next {
				node := w.posNodes[p]
				w.posSlice = append(w.posSlice, node.pos)
				if w.def.StoreOffsets {
					w.offSlice = append(w.offSlice, node.off)
				}
			}
			var offsets []textTokenOffset
			if w.def.StoreOffsets {
				offsets = w.offSlice[offStart:len(w.offSlice)]
			}
			w.posFields = append(w.posFields, textV2PositionFieldValue{
				FieldIndex: uint32(fi),
				Frequency:  freq,
				Positions:  w.posSlice[posStart:len(w.posSlice)],
				Offsets:    offsets,
			})
		}
		if len(w.posFields) == 0 {
			continue
		}
		keyOff := len(dst.posSlab)
		dst.posSlab = appendEncodedTextV2PositionKey(dst.posSlab, dst.ordinal, termStr)
		keyLen := len(dst.posSlab) - keyOff
		valOff := len(dst.posSlab)
		dst.posSlab = appendEncodedTextV2PositionValue(dst.posSlab, textV2PositionValue{
			FormatVersion: textV2FormatVersion,
			Ordinal:       dst.ordinal,
			Generation:    1,
			Term:          termStr,
			Fields:        w.posFields,
		})
		valLen := len(dst.posSlab) - valOff
		if uint64(len(dst.posSlab)) > math.MaxUint32 {
			return errMalformedTextStorage("text-v2 position slab overflow")
		}
		dst.posEntries = append(dst.posEntries, encodedTextV2PositionEntry{
			keyOff: uint32(keyOff),
			keyLen: uint32(keyLen),
			valOff: uint32(valOff),
			valLen: uint32(valLen),
		})
	}
	return nil
}

// buildTextV2PhysicalRootsInGroup builds all 7 text-v2 physical roots directly
// into group via BuildNativeOrderedRootColdScan without external temp files or
// full-corpus in-memory memtable.Tables.
func buildTextV2PhysicalRootsInGroup(
	ctx context.Context,
	group nativeOrderedRootColdScanner,
	input textV2ColdBackfillInput,
) (textV2ColdBackfillResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if group == nil {
		return textV2ColdBackfillResult{}, errors.New("collections: nil cold root build group")
	}
	rootNames := collectionTextV2RootNames(input.Meta.Name, input.Def.Name)
	policies := make([]backenddb.OrderedRootStoragePolicy, len(rootNames))
	families := make([]textV2RootFamily, len(rootNames))
	for i, rootName := range rootNames {
		policy, err := textV2RootStoragePolicyForDefinition(input.Meta, input.Def, rootName)
		if err != nil {
			return textV2ColdBackfillResult{}, err
		}
		policies[i] = policy
		family, ok := textV2RootFamilyForName(input.Meta.Name, input.Def.Name, rootName)
		if !ok {
			return textV2ColdBackfillResult{}, fmt.Errorf("collections: unknown text-v2 root %q", rootName)
		}
		families[i] = family
	}

	fieldNames := textV2FieldNames(input.Def)
	fieldCount := len(fieldNames)
	memBudget := input.MemBudgetBytes
	if memBudget <= 0 {
		memBudget = defaultTextV2ColdMemBudgetBytes
	} else if memBudget < minTextV2ColdMemBudgetBytes {
		memBudget = minTextV2ColdMemBudgetBytes
	}

	const (
		idxDocID         = 0
		idxDocMap        = 1
		idxTerms         = 2
		idxPostingBlocks = 3
		idxNormBlocks    = 4
		idxPositions     = 5
		idxGenerations   = 6
	)

	rootIDs := make([]uint64, len(rootNames))
	var stats TextIndexBackfillStats

	formatValueFor := func(family textV2RootFamily) []byte {
		return encodeTextV2RootFormatValue(textV2RootFormatValue{
			FormatVersion:   textV2FormatVersion,
			Family:          family,
			DocMapBlockSize: textV2DefaultDocMapBlockSize,
			NormBlockSize:   textV2DefaultNormBlockSize,
			Fields:          fieldNames,
		})
	}

	// Stage 1: Single primary pass + parallel flat-arena analysis + direct streaming positions cold scan.
	docMeta := newTextV2ColdDocMeta(fieldCount)
	fieldDocCounts := make([]uint64, fieldCount)
	fieldTotalTokens := make([]uint64, fieldCount)
	window := newTextV2PostingWindow(fieldCount, memBudget)
	var runs []*textV2PostingRunSegment

	workers := runtime.GOMAXPROCS(0)
	if workers > textV2ColdMaxWorkers {
		workers = textV2ColdMaxWorkers
	}
	if workers < 1 {
		workers = 1
	}

	var stage1FormatBytes uint64
	var stage1PosEntries int
	var stage1PosBytes uint64
	var docsScanned int

	posRootID, err := group.BuildNativeOrderedRootColdScan(backenddb.OrderedRootColdScanPublishInput{
		StoragePolicy:        policies[idxPositions],
		EntryCount:           1,
		CheckInlineThreshold: input.CheckInlineThreshold,
		ImmutableSlices:      false,
		ImmutableForBuild:    false,
		Scan: func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
			fmtKey := encodeTextV2FormatKey()
			fmtVal := formatValueFor(families[idxPositions])
			if err := emit(fmtKey, fmtVal, page.ValuePtr{}, node.FlagInline, 0); err != nil {
				return err
			}
			stage1FormatBytes = uint64(len(fmtKey) + len(fmtVal))

			it := input.PrimaryIter
			if it == nil {
				return nil
			}

			// Materialize template-v1 documents on the reader goroutine because
			// templateV1SnapshotResolver maintains an unsynchronized lookup cache.
			materializeOnReader := input.PlannerOpts.templateResolver != nil
			workerOpts := input.PlannerOpts
			if materializeOnReader {
				workerOpts.templateResolver = nil
				workerOpts.documentFormat = DocumentFormatJSON
			}
			workerPool := make([]*coldDocWorker, workers)
			for i := range workerPool {
				workerPool[i] = newColdDocWorker(input.Def, workerOpts)
			}
			rawBatch := make([]coldRawDoc, 0, textV2ColdBatchMaxDocs)
			analyzedBatch := make([]coldAnalyzedDoc, textV2ColdBatchMaxDocs)
			docIDSlab := make([]byte, 0, 4096)
			docBodySlab := make([]byte, 0, 64<<10)
			nextOrdinal := uint64(1)

			for it.Valid() {
				if err := ctx.Err(); err != nil {
					return err
				}
				rawBatch = rawBatch[:0]
				docIDSlab = docIDSlab[:0]
				docBodySlab = docBodySlab[:0]
				batchBytes := 0
				for it.Valid() && len(rawBatch) < textV2ColdBatchMaxDocs && (len(rawBatch) == 0 || batchBytes < textV2ColdBatchMaxBytes) {
					if it.IsDeleted() {
						it.Next()
						continue
					}
					idOff := len(docIDSlab)
					docIDSlab = append(docIDSlab, it.UnsafeKey()...)
					rawVal := it.UnsafeValue()
					if materializeOnReader {
						var matErr error
						rawVal, matErr = materializeTextBackfillDocumentJSON(rawVal, input.PlannerOpts)
						if matErr != nil {
							return matErr
						}
					}
					bodyOff := len(docBodySlab)
					docBodySlab = append(docBodySlab, rawVal...)
					rawBatch = append(rawBatch, coldRawDoc{
						ordinal: nextOrdinal,
						docID:   docIDSlab[idOff:len(docIDSlab)],
						rawDoc:  docBodySlab[bodyOff:len(docBodySlab)],
					})
					batchBytes += (len(docIDSlab) - idOff) + (len(docBodySlab) - bodyOff)
					nextOrdinal++
					it.Next()
				}
				nDocs := len(rawBatch)
				if nDocs == 0 {
					break
				}
				if workers == 1 || nDocs == 1 {
					for i := 0; i < nDocs; i++ {
						if err := workerPool[0].analyzeDoc(rawBatch[i], &analyzedBatch[i]); err != nil {
							return err
						}
					}
				} else {
					activeWorkers := workers
					if activeWorkers > nDocs {
						activeWorkers = nDocs
					}
					workerErrs := make([]error, activeWorkers)
					var wg sync.WaitGroup
					wg.Add(activeWorkers)
					for wi := 0; wi < activeWorkers; wi++ {
						start := (wi * nDocs) / activeWorkers
						end := ((wi + 1) * nDocs) / activeWorkers
						go func(workerIdx, s, e int) {
							defer wg.Done()
							w := workerPool[workerIdx]
							for i := s; i < e; i++ {
								if err := w.analyzeDoc(rawBatch[i], &analyzedBatch[i]); err != nil {
									workerErrs[workerIdx] = err
									return
								}
							}
						}(wi, start, end)
					}
					wg.Wait()
					for _, werr := range workerErrs {
						if werr != nil {
							return werr
						}
					}
				}

				for i := 0; i < nDocs; i++ {
					doc := &analyzedBatch[i]
					docMeta.appendDoc(doc.docID, doc.fieldLengths)
					for fi := 0; fi < fieldCount; fi++ {
						if doc.fieldPresent[fi] {
							fieldDocCounts[fi]++
							fieldTotalTokens[fi] += uint64(doc.fieldLengths[fi])
						}
					}
					if input.Def.StorePositions && len(doc.posEntries) > 0 {
						slab := doc.posSlab
						for _, e := range doc.posEntries {
							kEnd := e.keyOff + e.keyLen
							vEnd := e.valOff + e.valLen
							if err := emit(slab[e.keyOff:kEnd:kEnd], slab[e.valOff:vEnd:vEnd], page.ValuePtr{}, node.FlagInline, 0); err != nil {
								return err
							}
							stage1PosEntries++
							stage1PosBytes += uint64(e.keyLen) + uint64(e.valLen)
						}
					}
					for _, t := range doc.terms {
						termBytes := doc.termArena[t.termOff : t.termOff+t.termLen]
						freqs := doc.fieldFreqs[int(t.freqOff) : int(t.freqOff)+fieldCount]
						window.addPosting(termBytes, doc.ordinal, freqs)
					}
					if window.shouldFlush() {
						if seg := window.sealRun(); seg != nil {
							runs = append(runs, seg)
						}
					}
					docsScanned++
				}
			}
			if err := it.Error(); err != nil {
				return err
			}
			if seg := window.sealRun(); seg != nil {
				runs = append(runs, seg)
			}
			// Release mutable window memory immediately before Stages 2 & 3.
			window = nil
			return nil
		},
	})
	if err != nil {
		return textV2ColdBackfillResult{}, err
	}
	rootIDs[idxPositions] = posRootID
	stats.DocumentsScanned = docsScanned
	stats.V2FormatRecords++
	stats.V2StatusFormatBytes += stage1FormatBytes
	stats.EncodedBytes += stage1FormatBytes
	stats.V2PositionEntries = stage1PosEntries
	stats.V2PositionBytes = stage1PosBytes
	stats.EncodedBytes += stage1PosBytes

	if err := ctx.Err(); err != nil {
		return textV2ColdBackfillResult{}, err
	}

	// Stage 2: Build docid, docmap, and norm-blocks from flat docMeta (0 primary re-reads).
	var (
		docIDFormatBytes uint64
		docIDEntries     int
		docIDBytes       uint64

		docMapFormatBytes uint64
		docMapBlocks      int
		docMapBytes       uint64

		normFormatBytes uint64
		normBlocks      int
		normBytes       uint64
	)

	buildDocID := func() error {
		entryHint := 1 + docMeta.count()
		id, err := group.BuildNativeOrderedRootColdScan(backenddb.OrderedRootColdScanPublishInput{
			StoragePolicy:        policies[idxDocID],
			EntryCount:           entryHint,
			CheckInlineThreshold: input.CheckInlineThreshold,
			ImmutableSlices:      false,
			ImmutableForBuild:    false,
			Scan: func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
				fmtKey := encodeTextV2FormatKey()
				fmtVal := formatValueFor(families[idxDocID])
				if err := emit(fmtKey, fmtVal, page.ValuePtr{}, node.FlagInline, 0); err != nil {
					return err
				}
				docIDFormatBytes = uint64(len(fmtKey) + len(fmtVal))
				n := docMeta.count()
				for i := 0; i < n; i++ {
					if i&0xff == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					k := encodeTextV2DocIDKey(docMeta.docIDAt(i))
					v := encodeTextV2DocIDValue(textV2DocIDValue{Ordinal: uint64(i + 1), Generation: 1})
					if err := emit(k, v, page.ValuePtr{}, node.FlagInline, 0); err != nil {
						return err
					}
					docIDEntries++
					docIDBytes += uint64(len(k) + len(v))
				}
				return nil
			},
		})
		if err != nil {
			return err
		}
		rootIDs[idxDocID] = id
		return nil
	}

	buildDocMap := func() error {
		bs := int(textV2DefaultDocMapBlockSize)
		blockHint := 1 + (docMeta.count()+bs-1)/bs
		id, err := group.BuildNativeOrderedRootColdScan(backenddb.OrderedRootColdScanPublishInput{
			StoragePolicy:        policies[idxDocMap],
			EntryCount:           blockHint,
			CheckInlineThreshold: input.CheckInlineThreshold,
			ImmutableSlices:      false,
			ImmutableForBuild:    false,
			Scan: func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
				fmtKey := encodeTextV2FormatKey()
				fmtVal := formatValueFor(families[idxDocMap])
				if err := emit(fmtKey, fmtVal, page.ValuePtr{}, node.FlagInline, 0); err != nil {
					return err
				}
				docMapFormatBytes = uint64(len(fmtKey) + len(fmtVal))
				n := docMeta.count()
				entries := make([]textV2DocMapEntry, 0, bs)
				for start := 0; start < n; start += bs {
					if err := ctx.Err(); err != nil {
						return err
					}
					end := start + bs
					if end > n {
						end = n
					}
					blockStart := textV2OrdinalBlockStart(uint64(start+1), textV2DefaultDocMapBlockSize)
					entries = entries[:0]
					for i := start; i < end; i++ {
						entries = append(entries, textV2DocMapEntry{
							Ordinal:    uint64(i + 1),
							Generation: 1,
							DocumentID: docMeta.docIDAt(i),
						})
					}
					k := encodeTextV2BlockKey(blockStart)
					v := encodeTextV2DocMapBlockValue(textV2DocMapBlockValue{
						BlockStart: blockStart,
						BlockSize:  textV2DefaultDocMapBlockSize,
						Entries:    entries,
					})
					if err := emit(k, v, page.ValuePtr{}, node.FlagInline, 0); err != nil {
						return err
					}
					docMapBlocks++
					docMapBytes += uint64(len(k) + len(v))
				}
				return nil
			},
		})
		if err != nil {
			return err
		}
		rootIDs[idxDocMap] = id
		return nil
	}

	buildNormBlocks := func() error {
		bs := int(textV2DefaultNormBlockSize)
		blockHint := 1 + (docMeta.count()+bs-1)/bs
		id, err := group.BuildNativeOrderedRootColdScan(backenddb.OrderedRootColdScanPublishInput{
			StoragePolicy:        policies[idxNormBlocks],
			EntryCount:           blockHint,
			CheckInlineThreshold: input.CheckInlineThreshold,
			ImmutableSlices:      false,
			ImmutableForBuild:    false,
			Scan: func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
				fmtKey := encodeTextV2FormatKey()
				fmtVal := formatValueFor(families[idxNormBlocks])
				if err := emit(fmtKey, fmtVal, page.ValuePtr{}, node.FlagInline, 0); err != nil {
					return err
				}
				normFormatBytes = uint64(len(fmtKey) + len(fmtVal))
				n := docMeta.count()
				entries := make([]textV2NormBlockEntry, 0, bs)
				for start := 0; start < n; start += bs {
					if err := ctx.Err(); err != nil {
						return err
					}
					end := start + bs
					if end > n {
						end = n
					}
					blockStart := textV2OrdinalBlockStart(uint64(start+1), textV2DefaultNormBlockSize)
					entries = entries[:0]
					for i := start; i < end; i++ {
						entries = append(entries, textV2NormBlockEntry{
							Ordinal:      uint64(i + 1),
							Generation:   1,
							FieldLengths: docMeta.fieldLengthsAt(i),
						})
					}
					k := encodeTextV2BlockKey(blockStart)
					v := encodeTextV2NormBlockValue(textV2NormBlockValue{
						BlockStart: blockStart,
						BlockSize:  textV2DefaultNormBlockSize,
						FieldCount: uint32(fieldCount),
						Entries:    entries,
					})
					if err := emit(k, v, page.ValuePtr{}, node.FlagInline, 0); err != nil {
						return err
					}
					normBlocks++
					normBytes += uint64(len(k) + len(v))
				}
				return nil
			},
		})
		if err != nil {
			return err
		}
		rootIDs[idxNormBlocks] = id
		return nil
	}

	concurrentBuilds := false
	if cb, ok := group.(nativeConcurrentOrderedRootBuilder); ok {
		concurrentBuilds = cb.SupportsConcurrentNativeOrderedRootBuilds()
	}
	if concurrentBuilds {
		var wg sync.WaitGroup
		stage2Errs := make([]error, 3)
		stage2Fns := [3]func() error{buildDocID, buildDocMap, buildNormBlocks}
		wg.Add(3)
		for i := 0; i < 3; i++ {
			go func(idx int) {
				defer wg.Done()
				stage2Errs[idx] = stage2Fns[idx]()
			}(i)
		}
		wg.Wait()
		for _, sErr := range stage2Errs {
			if sErr != nil {
				return textV2ColdBackfillResult{}, sErr
			}
		}
	} else {
		if err := buildDocID(); err != nil {
			return textV2ColdBackfillResult{}, err
		}
		if err := buildDocMap(); err != nil {
			return textV2ColdBackfillResult{}, err
		}
		if err := buildNormBlocks(); err != nil {
			return textV2ColdBackfillResult{}, err
		}
	}

	stats.V2FormatRecords += 3
	stats.V2StatusFormatBytes += docIDFormatBytes + docMapFormatBytes + normFormatBytes
	stats.EncodedBytes += docIDFormatBytes + docMapFormatBytes + normFormatBytes
	stats.V2DocIDEntries = docIDEntries
	stats.V2DocIDBytes = docIDBytes
	stats.EncodedBytes += docIDBytes
	stats.V2DocMapBlocks = docMapBlocks
	stats.V2DocMapBytes = docMapBytes
	stats.EncodedBytes += docMapBytes
	stats.V2NormBlocks = normBlocks
	stats.V2NormBlockBytes = normBytes
	stats.EncodedBytes += normBytes

	if err := ctx.Err(); err != nil {
		return textV2ColdBackfillResult{}, err
	}

	// Stage 3A: Streaming K-way merge into posting-blocks with inline tight summaries.
	cursors := make([]*textV2PostingRunCursor, len(runs))
	for i, seg := range runs {
		cursors[i] = &textV2PostingRunCursor{seg: seg, runIdx: i}
	}

	var (
		pbFormatBytes      uint64
		totalPostingBlocks int
		totalPostingBytes  uint64
		termBlockCounts    []uint32
	)

	pbRootID, err := group.BuildNativeOrderedRootColdScan(backenddb.OrderedRootColdScanPublishInput{
		StoragePolicy:        policies[idxPostingBlocks],
		EntryCount:           max(1, 1+docMeta.count()),
		CheckInlineThreshold: input.CheckInlineThreshold,
		ImmutableSlices:      false,
		ImmutableForBuild:    false,
		Scan: func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
			fmtKey := encodeTextV2FormatKey()
			fmtVal := formatValueFor(families[idxPostingBlocks])
			if err := emit(fmtKey, fmtVal, page.ValuePtr{}, node.FlagInline, 0); err != nil {
				return err
			}
			pbFormatBytes = uint64(len(fmtKey) + len(fmtVal))

			if len(cursors) == 0 {
				return nil
			}
			h := make(textV2RunCursorHeap, 0, len(cursors))
			for _, c := range cursors {
				if err := c.reset(); err != nil {
					return err
				}
				if c.valid {
					h = append(h, c)
				}
			}
			heap.Init(&h)

			const target = int(textV2PostingBlockTargetPostings)
			blockEntries := make([]textV2PostingBlockEntry, 0, target)
			blockFreqArena := make([]uint32, target*fieldCount)
			matched := make([]*textV2PostingRunCursor, 0, len(cursors))
			var termBuf []byte
			pbValBuf := make([]byte, 0, 8192)
			pbKeyBuf := make([]byte, 0, 256)

			emitOneBlock := func(termStr string, blockID uint64, entries []textV2PostingBlockEntry) (int, error) {
				chunkLen := len(entries)
				for {
					candidate, err := newTextV2PostingBlockValueFromSorted(textV2PostingBlockKindSealed, entries[:chunkLen], uint32(fieldCount), blockID)
					if err != nil {
						return 0, err
					}
					populateTextV2PostingBlockTightSummary(&candidate, uint32(fieldCount), docMeta.lookup)
					pbValBuf = appendEncodedTextV2PostingBlockValueFromSorted(pbValBuf[:0], candidate, candidate.Entries)
					if len(pbValBuf) <= textV2PostingBlockMaxValueBytes && (len(pbValBuf) <= textV2PostingBlockInlineTargetBytes || chunkLen == 1) {
						pbKeyBuf = append(pbKeyBuf[:0], textV2KeyVersion, textV2KeyKindPostingBlock)
						pbKeyBuf = appendTextString(pbKeyBuf, termStr)
						var suffix [16]byte
						binary.BigEndian.PutUint64(suffix[0:8], candidate.BlockStart)
						binary.BigEndian.PutUint64(suffix[8:16], candidate.BlockID)
						pbKeyBuf = append(pbKeyBuf, suffix[:]...)
						if err := emit(pbKeyBuf, pbValBuf, page.ValuePtr{}, node.FlagInline, 0); err != nil {
							return 0, err
						}
						totalPostingBlocks++
						totalPostingBytes += uint64(len(pbKeyBuf) + len(pbValBuf))
						return chunkLen, nil
					}
					if chunkLen == 1 {
						return 0, errMalformedTextStorage("text-v2 posting block encoded bytes %d exceed max %d", len(pbValBuf), textV2PostingBlockMaxValueBytes)
					}
					chunkLen = max(1, chunkLen/2)
				}
			}

			shiftBlockEntries := func(consumed int) {
				rem := len(blockEntries) - consumed
				if rem <= 0 {
					blockEntries = blockEntries[:0]
					return
				}
				for i := 0; i < rem; i++ {
					src := blockEntries[consumed+i]
					dstFreqs := blockFreqArena[i*fieldCount : (i+1)*fieldCount]
					copy(dstFreqs, src.FieldFrequencies)
					src.FieldFrequencies = dstFreqs
					blockEntries[i] = src
				}
				blockEntries = blockEntries[:rem]
			}

			var termIter uint32
			for len(h) > 0 {
				if termIter&0xff == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				termIter++
				first := heap.Pop(&h).(*textV2PostingRunCursor)
				termBuf = append(termBuf[:0], first.termBuf...)
				termStr := unsafe.String(unsafe.SliceData(termBuf), len(termBuf))
				matched = append(matched[:0], first)
				for len(h) > 0 && bytes.Equal(h[0].termBuf, termBuf) {
					matched = append(matched, heap.Pop(&h).(*textV2PostingRunCursor))
				}
				// Ensure cursors are drained in strictly ascending runIdx (ordinal) order.
				if len(matched) > 1 {
					slices.SortFunc(matched, func(a, b *textV2PostingRunCursor) int {
						return a.runIdx - b.runIdx
					})
				}

				blockEntries = blockEntries[:0]
				blockID := uint64(1)
				blocksForTerm := uint32(0)

				for _, c := range matched {
					for c.remPostings > 0 {
						idx := len(blockEntries)
						dstFreqs := blockFreqArena[idx*fieldCount : (idx+1)*fieldCount]
						ord, tf, ok, err := c.nextPosting(dstFreqs)
						if err != nil {
							return err
						}
						if !ok {
							break
						}
						blockEntries = append(blockEntries, textV2PostingBlockEntry{
							Ordinal:          ord,
							Generation:       1,
							TermFrequency:    tf,
							FieldFrequencies: dstFreqs,
						})
						if len(blockEntries) == target {
							consumed, err := emitOneBlock(termStr, blockID, blockEntries)
							if err != nil {
								return err
							}
							blocksForTerm++
							blockID++
							shiftBlockEntries(consumed)
						}
					}
					if err := c.advanceTerm(); err != nil {
						return err
					}
					if c.valid {
						heap.Push(&h, c)
					}
				}
				for len(blockEntries) > 0 {
					consumed, err := emitOneBlock(termStr, blockID, blockEntries)
					if err != nil {
						return err
					}
					blocksForTerm++
					blockID++
					shiftBlockEntries(consumed)
				}
				termBlockCounts = append(termBlockCounts, blocksForTerm)
			}
			return nil
		},
	})
	if err != nil {
		return textV2ColdBackfillResult{}, err
	}
	rootIDs[idxPostingBlocks] = pbRootID
	stats.V2FormatRecords++
	stats.V2StatusFormatBytes += pbFormatBytes
	stats.EncodedBytes += pbFormatBytes
	stats.V2PostingBlocks = totalPostingBlocks
	stats.V2PostingBlockBytes = totalPostingBytes
	stats.EncodedBytes += totalPostingBytes

	// docMeta is no longer needed after posting-blocks completes.
	docMeta = nil

	if err := ctx.Err(); err != nil {
		return textV2ColdBackfillResult{}, err
	}

	// Stage 3B: Streaming K-way merge into terms root (0x00 Format, 0x02 CorpusStats, 0x03 FieldStats, 0x04 TermStats).
	uniqueFields := make([]int, 0, fieldCount)
	seenFieldNames := make(map[string]struct{}, fieldCount)
	for fi, fieldDef := range input.Def.Fields {
		if _, ok := seenFieldNames[fieldDef.Field]; ok {
			continue
		}
		seenFieldNames[fieldDef.Field] = struct{}{}
		uniqueFields = append(uniqueFields, fi)
	}
	slices.SortFunc(uniqueFields, func(a, b int) int {
		return compareEncodedTextString(input.Def.Fields[a].Field, input.Def.Fields[b].Field)
	})

	var (
		termsFormatBytes uint64
		statsEntries     int
		statsBytes       uint64
	)

	termsRootID, err := group.BuildNativeOrderedRootColdScan(backenddb.OrderedRootColdScanPublishInput{
		StoragePolicy:        policies[idxTerms],
		EntryCount:           2 + len(uniqueFields) + len(termBlockCounts),
		CheckInlineThreshold: input.CheckInlineThreshold,
		ImmutableSlices:      false,
		ImmutableForBuild:    false,
		Scan: func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
			fmtKey := encodeTextV2FormatKey()
			fmtVal := formatValueFor(families[idxTerms])
			if err := emit(fmtKey, fmtVal, page.ValuePtr{}, node.FlagInline, 0); err != nil {
				return err
			}
			termsFormatBytes = uint64(len(fmtKey) + len(fmtVal))

			// 0x02: CorpusStats
			corpusKey := encodeTextV2CorpusStatsKey()
			corpusVal := encodeTextV2CorpusStatsValue(textV2CorpusStatsValue{
				StatsGeneration: 1,
				DocumentCount:   uint64(docsScanned),
			})
			if err := emit(corpusKey, corpusVal, page.ValuePtr{}, node.FlagInline, 0); err != nil {
				return err
			}
			statsEntries++
			statsBytes += uint64(len(corpusKey) + len(corpusVal))

			// 0x03: FieldStats sorted by compareEncodedTextString
			for _, fi := range uniqueFields {
				fk := encodeTextV2FieldStatsKey(input.Def.Fields[fi].Field)
				fv := encodeTextV2FieldStatsValue(textV2FieldStatsValue{
					StatsGeneration: 1,
					DocumentCount:   fieldDocCounts[fi],
					TotalTokenCount: fieldTotalTokens[fi],
				})
				if err := emit(fk, fv, page.ValuePtr{}, node.FlagInline, 0); err != nil {
					return err
				}
				statsEntries++
				statsBytes += uint64(len(fk) + len(fv))
			}

			// 0x04: TermStats sorted by compareEncodedTextString
			if len(cursors) == 0 {
				return nil
			}
			h := make(textV2RunCursorHeap, 0, len(cursors))
			for _, c := range cursors {
				if err := c.reset(); err != nil {
					return err
				}
				if c.valid {
					h = append(h, c)
				}
			}
			heap.Init(&h)

			discardFreqs := make([]uint32, fieldCount)
			matched := make([]*textV2PostingRunCursor, 0, len(cursors))
			var termBuf []byte
			termIdx := 0

			for len(h) > 0 {
				if termIdx&0xff == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				first := heap.Pop(&h).(*textV2PostingRunCursor)
				termBuf = append(termBuf[:0], first.termBuf...)
				termStr := unsafe.String(unsafe.SliceData(termBuf), len(termBuf))
				matched = append(matched[:0], first)
				for len(h) > 0 && bytes.Equal(h[0].termBuf, termBuf) {
					matched = append(matched, heap.Pop(&h).(*textV2PostingRunCursor))
				}

				var docFreq, totalTF uint64
				for _, c := range matched {
					for c.remPostings > 0 {
						_, tf, ok, err := c.nextPosting(discardFreqs)
						if err != nil {
							return err
						}
						if !ok {
							break
						}
						docFreq++
						totalTF += uint64(tf)
					}
					if err := c.advanceTerm(); err != nil {
						return err
					}
					if c.valid {
						heap.Push(&h, c)
					}
				}
				if termIdx >= len(termBlockCounts) {
					return errMalformedTextStorage("text-v2 cold term stats count mismatch")
				}
				tk := encodeTextV2TermStatsKey(termStr)
				tv := encodeTextV2TermStatsValue(textV2TermStatsValue{
					StatsGeneration:    1,
					DocumentFrequency:  docFreq,
					TotalTermFrequency: totalTF,
					PostingBlockCount:  uint64(termBlockCounts[termIdx]),
				})
				if err := emit(tk, tv, page.ValuePtr{}, node.FlagInline, 0); err != nil {
					return err
				}
				statsEntries++
				statsBytes += uint64(len(tk) + len(tv))
				termIdx++
			}
			return nil
		},
	})
	if err != nil {
		return textV2ColdBackfillResult{}, err
	}
	rootIDs[idxTerms] = termsRootID
	stats.V2FormatRecords++
	stats.V2StatusFormatBytes += termsFormatBytes
	stats.EncodedBytes += termsFormatBytes
	stats.V2TermStats = statsEntries
	stats.StatsEntries = statsEntries
	stats.V2TermStatsBytes = statsBytes
	stats.EncodedBytes += statsBytes

	// Release runs and cursors before building generations.
	runs = nil
	cursors = nil
	termBlockCounts = nil

	// Stage 3C: Build generations root (0x00 Format, 0x01 Status).
	var genFormatBytes, statusBytes uint64
	nextOrdinal := uint64(docsScanned) + 1
	genRootID, err := group.BuildNativeOrderedRootColdScan(backenddb.OrderedRootColdScanPublishInput{
		StoragePolicy:        policies[idxGenerations],
		EntryCount:           2,
		CheckInlineThreshold: input.CheckInlineThreshold,
		ImmutableSlices:      false,
		ImmutableForBuild:    false,
		Scan: func(emit func(key, val []byte, ptr page.ValuePtr, flags byte, rev page.EntryRevision) error) error {
			fmtKey := encodeTextV2FormatKey()
			fmtVal := formatValueFor(families[idxGenerations])
			if err := emit(fmtKey, fmtVal, page.ValuePtr{}, node.FlagInline, 0); err != nil {
				return err
			}
			genFormatBytes = uint64(len(fmtKey) + len(fmtVal))

			statusKey := encodeTextV2StatusKey()
			statusVal := encodeTextV2IndexStatusValue(textV2IndexStatusValue{
				FormatVersion:       textV2FormatVersion,
				RootGeneration:      1,
				StatsGeneration:     1,
				DocMapGeneration:    1,
				NormGeneration:      1,
				TermGeneration:      1,
				NextOrdinal:         nextOrdinal,
				LiveDocuments:       uint64(docsScanned),
				DeletedDocuments:    0,
				SealedPostingBlocks: uint64(totalPostingBlocks),
				MicroPostingBlocks:  0,
				DeltaPostingBlocks:  0,
				StalePostings:       0,
			})
			if err := emit(statusKey, statusVal, page.ValuePtr{}, node.FlagInline, 0); err != nil {
				return err
			}
			statusBytes = uint64(len(statusKey) + len(statusVal))
			return nil
		},
	})
	if err != nil {
		return textV2ColdBackfillResult{}, err
	}
	rootIDs[idxGenerations] = genRootID
	stats.V2FormatRecords++
	stats.V2StatusRecords = 1
	stats.V2NextOrdinal = nextOrdinal
	stats.V2RootGeneration = 1
	stats.V2StatusFormatBytes += genFormatBytes + statusBytes
	stats.EncodedBytes += genFormatBytes + statusBytes

	return textV2ColdBackfillResult{
		RootNames: rootNames,
		Policies:  policies,
		RootIDs:   rootIDs,
		Stats:     stats,
	}, nil
}
