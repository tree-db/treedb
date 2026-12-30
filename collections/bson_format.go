package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

const parallelBSONValidateMinDocs = 512

func prepareBSONInsertDocuments(documents [][]byte) ([][]byte, []templateV1Record, []templateV1LearnedTemplate, templateV1Resolver, error) {
	if len(documents) >= parallelBSONValidateMinDocs {
		workers := runtime.GOMAXPROCS(0)
		if maxWorkers := len(documents) / 256; workers > maxWorkers {
			workers = maxWorkers
		}
		if workers > 1 {
			errs := make([]error, workers)
			chunkSize := (len(documents) + workers - 1) / workers
			runChunk := func(workerIdx, lo, hi int) {
				for i := lo; i < hi; i++ {
					if err := validateBSONDocument(documents[i]); err != nil {
						errs[workerIdx] = fmt.Errorf("collections: BSON document %d: %w", i, err)
						return
					}
				}
			}
			var wg sync.WaitGroup
			for w := 1; w < workers; w++ {
				start := w * chunkSize
				if start >= len(documents) {
					break
				}
				end := start + chunkSize
				if end > len(documents) {
					end = len(documents)
				}
				wg.Add(1)
				go func(workerIdx, lo, hi int) {
					defer wg.Done()
					runChunk(workerIdx, lo, hi)
				}(w, start, end)
			}
			firstEnd := chunkSize
			if firstEnd > len(documents) {
				firstEnd = len(documents)
			}
			runChunk(0, 0, firstEnd)
			wg.Wait()
			for _, err := range errs {
				if err != nil {
					return nil, nil, nil, nil, err
				}
			}
			return documents, nil, nil, nil, nil
		}
	}
	for i, document := range documents {
		if err := validateBSONDocument(document); err != nil {
			return nil, nil, nil, nil, fmt.Errorf("collections: BSON document %d: %w", i, err)
		}
	}
	return documents, nil, nil, nil, nil
}

// ValidateBSONDocument performs a strict zero-allocation structural BSON check
// matching bson.Raw.Validate for standard BSON types, falling back to
// bson.Raw.Validate on malformed or uncommon legacy BSON types for exact error
// reporting.
func ValidateBSONDocument(document []byte) error {
	if validateBSONDocumentFast(document, 0) {
		return nil
	}
	if err := bson.Raw(document).Validate(); err != nil {
		return fmt.Errorf("invalid BSON: %w", err)
	}
	return nil
}

func validateBSONDocument(document []byte) error {
	return ValidateBSONDocument(document)
}

// validateBSONDocumentFast performs a strict, zero-allocation structural check
// matching bson.Raw.Validate for standard BSON types. It returns false on any
// malformed input or uncommon/legacy BSON type so the caller falls back to
// bson.Raw.Validate for exact validation and error reporting.
func validateBSONDocumentFast(doc []byte, depth int) bool {
	docLen := len(doc)
	if docLen < 5 || depth > 64 {
		return false
	}
	declaredLen := int(int32(binary.LittleEndian.Uint32(doc[:4])))
	if declaredLen != docLen || doc[docLen-1] != 0 {
		return false
	}
	pos := 4
	end := docLen - 1
	for pos < end {
		elemType := doc[pos]
		pos++
		// Scan CString key terminator inline to avoid bytes.IndexByte call overhead
		// on typical short BSON field names.
		for pos < end && doc[pos] != 0 {
			pos++
		}
		if pos >= end {
			return false
		}
		pos++ // skip NUL terminator
		switch bson.Type(elemType) {
		case bson.TypeDouble, bson.TypeDateTime, bson.TypeTimestamp, bson.TypeInt64:
			pos += 8
		case bson.TypeInt32:
			pos += 4
		case bson.TypeBoolean:
			if pos >= end || doc[pos] > 1 {
				return false
			}
			pos++
		case bson.TypeNull, bson.TypeUndefined, bson.TypeMinKey, bson.TypeMaxKey:
		case bson.TypeObjectID:
			pos += 12
		case bson.TypeDecimal128:
			pos += 16
		case bson.TypeString, bson.TypeJavaScript, bson.TypeSymbol:
			if pos+4 > end {
				return false
			}
			n := int(int32(binary.LittleEndian.Uint32(doc[pos : pos+4])))
			pos += 4
			if n < 1 || n > end-pos || doc[pos+n-1] != 0 {
				return false
			}
			pos += n
		case bson.TypeBinary:
			if pos+5 > end {
				return false
			}
			n := int(int32(binary.LittleEndian.Uint32(doc[pos : pos+4])))
			// Subtype 0x02 (deprecated binary) has an inner 4-byte length prefix;
			// defer to bson.Raw.Validate.
			if n < 0 || doc[pos+4] == 0x02 {
				return false
			}
			pos += 5
			if n > end-pos {
				return false
			}
			pos += n
		case bson.TypeEmbeddedDocument, bson.TypeArray:
			if pos+4 > end {
				return false
			}
			n := int(int32(binary.LittleEndian.Uint32(doc[pos : pos+4])))
			if n < 5 || n > end-pos {
				return false
			}
			if !validateBSONDocumentFast(doc[pos:pos+n], depth+1) {
				return false
			}
			pos += n
		default:
			return false
		}
		if pos > end {
			return false
		}
	}
	return true
}

type bsonScannedField struct {
	valStart uint32
	valEnd   uint32
	elemType byte
}

func readBSONValueLenFast(elemType byte, doc []byte, vStart, end int) (int, bool) {
	var vLen int
	switch bson.Type(elemType) {
	case bson.TypeDouble, bson.TypeDateTime, bson.TypeTimestamp, bson.TypeInt64:
		vLen = 8
	case bson.TypeInt32:
		vLen = 4
	case bson.TypeBoolean:
		vLen = 1
	case bson.TypeNull, bson.TypeUndefined, bson.TypeMinKey, bson.TypeMaxKey:
		vLen = 0
	case bson.TypeObjectID:
		vLen = 12
	case bson.TypeDecimal128:
		vLen = 16
	case bson.TypeString, bson.TypeJavaScript, bson.TypeSymbol:
		if end-vStart < 4 {
			return 0, false
		}
		n := int(int32(binary.LittleEndian.Uint32(doc[vStart : vStart+4])))
		if n < 1 || n > end-vStart-4 {
			return 0, false
		}
		vLen = 4 + n
	case bson.TypeEmbeddedDocument, bson.TypeArray:
		if end-vStart < 4 {
			return 0, false
		}
		n := int(int32(binary.LittleEndian.Uint32(doc[vStart : vStart+4])))
		if n < 5 {
			return 0, false
		}
		vLen = n
	case bson.TypeBinary:
		if end-vStart < 5 {
			return 0, false
		}
		n := int(int32(binary.LittleEndian.Uint32(doc[vStart : vStart+4])))
		if n < 0 || n > end-vStart-5 {
			return 0, false
		}
		vLen = 5 + n
	default:
		return 0, false
	}
	if vLen < 0 || vLen > end-vStart {
		return 0, false
	}
	return vLen, true
}

func bsonKeyBytesEqualString(a []byte, b string) bool {
	n := len(b)
	if len(a) != n {
		return false
	}
	if n >= 8 {
		if n <= 16 {
			return string(a[:8]) == b[:8] && string(a[n-8:]) == b[n-8:]
		}
		return string(a) == b
	}
	if n >= 4 {
		return string(a[:4]) == b[:4] && string(a[n-4:]) == b[n-4:]
	}
	switch n {
	case 3:
		return a[0] == b[0] && a[1] == b[1] && a[2] == b[2]
	case 2:
		return a[0] == b[0] && a[1] == b[1]
	case 1:
		return a[0] == b[0]
	default:
		return true
	}
}

func bsonOrderedIndexStateForDocumentWithArena(document []byte, runtimes []indexRuntime, opts collectionOptions, encoder *indexEncodeArena) (orderedDocumentIndexState, error) {
	raw := bson.Raw(document)
	state := encoder.appendState(len(runtimes))
	if len(runtimes) >= 1 && len(runtimes) <= 64 && len(document) >= 5 && len(document) <= math.MaxInt32 && document[len(document)-1] == 0 && encoder.bsonFieldPlan.ensure(runtimes) {
		var values [64]bsonScannedField
		var foundMask uint64
		foundCount := 0
		plan := &encoder.bsonFieldPlan
		pos := 4
		end := len(document) - 1
		parsedOK := true

		// Homogeneous field-order fast path: match expected field sequence directly
		// at its known length/NUL offset without scanning CStrings or hashing keys.
		if plan.orderReady {
			orderLen := plan.orderLen
			keyBuf := &plan.orderKeyBuf
			for elemIdx := 0; elemIdx < orderLen && pos < end && foundCount < len(runtimes); elemIdx++ {
				elemType := document[pos]
				rtIdx := plan.orderRuntimeIdx[elemIdx]
				var vStart int
				if rtIdx >= 0 {
					expected := plan.fieldNames[rtIdx]
					kLen := len(expected)
					if kLen >= end-pos-1 {
						break
					}
					kEnd := pos + 1 + kLen
					if document[kEnd] != 0 || !bsonKeyBytesEqualString(document[pos+1:kEnd], expected) {
						break
					}
					vStart = kEnd + 1
				} else {
					off := int(plan.orderKeyOff[elemIdx])
					kLen := int(plan.orderKeyLen[elemIdx])
					if kLen >= end-pos-1 {
						break
					}
					kEnd := pos + 1 + kLen
					if document[kEnd] != 0 {
						break
					}
					if kLen > 0 {
						if kLen <= 8 {
							if pos+9 <= len(document) && off+8 <= len(keyBuf) {
								mask := ^uint64(0) >> (64 - uint(kLen)*8)
								if (binary.LittleEndian.Uint64(document[pos+1:])^binary.LittleEndian.Uint64(keyBuf[off:]))&mask != 0 {
									break
								}
							} else if !bytes.Equal(document[pos+1:kEnd], keyBuf[off:off+kLen]) {
								break
							}
						} else if kLen <= 16 {
							if binary.LittleEndian.Uint64(document[pos+1:]) != binary.LittleEndian.Uint64(keyBuf[off:]) ||
								binary.LittleEndian.Uint64(document[kEnd-8:]) != binary.LittleEndian.Uint64(keyBuf[off+kLen-8:]) {
								break
							}
						} else if !bytes.Equal(document[pos+1:kEnd], keyBuf[off:off+kLen]) {
							break
						}
					}
					vStart = kEnd + 1
				}
				var vLen int
				switch bson.Type(elemType) {
				case bson.TypeString:
					if end-vStart < 4 {
						vLen = -1
					} else {
						n := int(int32(binary.LittleEndian.Uint32(document[vStart:])))
						if n < 1 || n > end-vStart-4 {
							vLen = -1
						} else {
							vLen = 4 + n
						}
					}
				case bson.TypeInt32:
					vLen = 4
				case bson.TypeInt64, bson.TypeDouble, bson.TypeDateTime, bson.TypeTimestamp:
					vLen = 8
				case bson.TypeBoolean:
					vLen = 1
				case bson.TypeObjectID:
					vLen = 12
				case bson.TypeNull:
					vLen = 0
				case bson.TypeEmbeddedDocument, bson.TypeArray:
					if end-vStart < 4 {
						vLen = -1
					} else {
						n := int(int32(binary.LittleEndian.Uint32(document[vStart:])))
						if n < 5 {
							vLen = -1
						} else {
							vLen = n
						}
					}
				default:
					var ok bool
					vLen, ok = readBSONValueLenFast(elemType, document, vStart, end)
					if !ok {
						vLen = -1
					}
				}
				if vLen < 0 || vLen > end-vStart {
					break
				}
				vEnd := vStart + vLen
				if rtIdx >= 0 {
					values[rtIdx] = bsonScannedField{
						valStart: uint32(vStart),
						valEnd:   uint32(vEnd),
						elemType: elemType,
					}
					foundMask |= uint64(1) << uint(rtIdx)
					foundCount++
				}
				pos = vEnd
			}
		}

		if pos < end && foundCount < len(runtimes) {
			canLearn := !plan.orderReady && plan.uniqueFields
			recLen := 0
			recBufLen := 0
			if plan.useHash {
				buckets := &plan.buckets
				next := &plan.next
				fieldNames := &plan.fieldNames
				for pos < end && foundCount < len(runtimes) {
					if end-pos < 2 {
						parsedOK = false
						break
					}
					elemType := document[pos]
					kStart := pos + 1
					kEnd := kStart
					for kEnd < end && document[kEnd] != 0 {
						kEnd++
					}
					if kEnd >= end {
						parsedOK = false
						break
					}
					vStart := kEnd + 1
					vLen, ok := readBSONValueLenFast(elemType, document, vStart, end)
					if !ok {
						parsedOK = false
						break
					}
					vEnd := vStart + vLen
					keyBytes := document[kStart:kEnd]
					keyLen := len(keyBytes)
					h := bsonFieldKeyHashBytes(keyBytes) & 127
					matchedIdx := -1
					dupIndexed := false
					for i := buckets[h]; i >= 0; i = next[i] {
						target := fieldNames[i]
						if keyLen == len(target) && string(keyBytes) == target {
							bit := uint64(1) << uint(i)
							if foundMask&bit != 0 {
								dupIndexed = true
								continue
							}
							values[i] = bsonScannedField{
								valStart: uint32(vStart),
								valEnd:   uint32(vEnd),
								elemType: elemType,
							}
							foundMask |= bit
							foundCount++
							matchedIdx = int(i)
						}
					}
					if canLearn {
						if dupIndexed {
							canLearn = false
						} else if matchedIdx >= 0 {
							if recLen < len(plan.orderRuntimeIdx) {
								plan.orderRuntimeIdx[recLen] = int8(matchedIdx)
								recLen++
							} else {
								canLearn = false
							}
						} else if recLen < len(plan.orderRuntimeIdx) && keyLen <= len(plan.orderKeyBuf)-recBufLen {
							plan.orderRuntimeIdx[recLen] = -1
							plan.orderKeyOff[recLen] = uint16(recBufLen)
							plan.orderKeyLen[recLen] = uint16(keyLen)
							copy(plan.orderKeyBuf[recBufLen:], keyBytes)
							recBufLen += keyLen
							recLen++
						} else {
							canLearn = false
						}
					}
					pos = vEnd
				}
			} else if len(runtimes) == 1 {
				target := plan.fieldNames[0]
				targetLen := len(target)
				for pos < end {
					if end-pos < 2 {
						parsedOK = false
						break
					}
					elemType := document[pos]
					kStart := pos + 1
					kEnd := kStart
					for kEnd < end && document[kEnd] != 0 {
						kEnd++
					}
					if kEnd >= end {
						parsedOK = false
						break
					}
					vStart := kEnd + 1
					vLen, ok := readBSONValueLenFast(elemType, document, vStart, end)
					if !ok {
						parsedOK = false
						break
					}
					vEnd := vStart + vLen
					keyBytes := document[kStart:kEnd]
					if len(keyBytes) == targetLen && string(keyBytes) == target {
						values[0] = bsonScannedField{
							valStart: uint32(vStart),
							valEnd:   uint32(vEnd),
							elemType: elemType,
						}
						foundMask = 1
						foundCount = 1
						if canLearn && recLen < len(plan.orderRuntimeIdx) {
							plan.orderRuntimeIdx[recLen] = 0
							recLen++
						} else {
							canLearn = false
						}
						break
					}
					if canLearn {
						if recLen < len(plan.orderRuntimeIdx) && len(keyBytes) <= len(plan.orderKeyBuf)-recBufLen {
							plan.orderRuntimeIdx[recLen] = -1
							plan.orderKeyOff[recLen] = uint16(recBufLen)
							plan.orderKeyLen[recLen] = uint16(len(keyBytes))
							copy(plan.orderKeyBuf[recBufLen:], keyBytes)
							recBufLen += len(keyBytes)
							recLen++
						} else {
							canLearn = false
						}
					}
					pos = vEnd
				}
			} else {
				fieldNames := &plan.fieldNames
				for pos < end && foundCount < len(runtimes) {
					if end-pos < 2 {
						parsedOK = false
						break
					}
					elemType := document[pos]
					kStart := pos + 1
					kEnd := kStart
					for kEnd < end && document[kEnd] != 0 {
						kEnd++
					}
					if kEnd >= end {
						parsedOK = false
						break
					}
					vStart := kEnd + 1
					vLen, ok := readBSONValueLenFast(elemType, document, vStart, end)
					if !ok {
						parsedOK = false
						break
					}
					vEnd := vStart + vLen
					keyBytes := document[kStart:kEnd]
					keyLen := len(keyBytes)
					matchedIdx := -1
					dupIndexed := false
					for i := range runtimes {
						target := fieldNames[i]
						if keyLen == len(target) && string(keyBytes) == target {
							bit := uint64(1) << uint(i)
							if foundMask&bit != 0 {
								dupIndexed = true
								continue
							}
							values[i] = bsonScannedField{
								valStart: uint32(vStart),
								valEnd:   uint32(vEnd),
								elemType: elemType,
							}
							foundMask |= bit
							foundCount++
							matchedIdx = i
						}
					}
					if canLearn {
						if dupIndexed {
							canLearn = false
						} else if matchedIdx >= 0 {
							if recLen < len(plan.orderRuntimeIdx) {
								plan.orderRuntimeIdx[recLen] = int8(matchedIdx)
								recLen++
							} else {
								canLearn = false
							}
						} else if recLen < len(plan.orderRuntimeIdx) && keyLen <= len(plan.orderKeyBuf)-recBufLen {
							plan.orderRuntimeIdx[recLen] = -1
							plan.orderKeyOff[recLen] = uint16(recBufLen)
							plan.orderKeyLen[recLen] = uint16(keyLen)
							copy(plan.orderKeyBuf[recBufLen:], keyBytes)
							recBufLen += keyLen
							recLen++
						} else {
							canLearn = false
						}
					}
					pos = vEnd
				}
			}
			if parsedOK && canLearn && recLen > 0 {
				plan.orderLen = recLen
				plan.orderReady = true
			}
		}

		if parsedOK {
			if encoder.admitBuf != nil {
				const minNumericNeed = 6 + (bsonIndexKeyNumericV2MaxDigits+1)/2
				need := 0
				for runtimeIdx := range runtimes {
					bit := uint64(1) << uint(runtimeIdx)
					if foundMask&bit == 0 {
						if runtimes[runtimeIdx].def.valueType == IndexValueBSONOrderedV2 {
							need += 16
						}
						continue
					}
					f := values[runtimeIdx]
					valLen := int(f.valEnd - f.valStart)
					switch bson.Type(f.elemType) {
					case bson.TypeNull:
						need += 2
					case bson.TypeBoolean:
						need += 3
					case bson.TypeObjectID:
						need += 14
					case bson.TypeDateTime, bson.TypeTimestamp:
						need += 10
					case bson.TypeInt32, bson.TypeInt64:
						need += 32
					case bson.TypeString:
						need += 2*valLen + 16
					case bson.TypeArray:
						need += max(4*valLen+16, minNumericNeed)
					default:
						need += max(2*valLen+16, minNumericNeed)
					}
				}
				if err := encoder.admitBuf(need); err != nil {
					return nil, err
				}
			}
			if cap(encoder.valueRefs)-len(encoder.valueRefs) < len(runtimes) {
				encoder.valueRefs = slices.Grow(encoder.valueRefs, len(runtimes))
			}
			for runtimeIdx := range runtimes {
				rt := &runtimes[runtimeIdx]
				bit := uint64(1) << uint(runtimeIdx)
				if foundMask&bit == 0 {
					if rt.def.valueType == IndexValueBSONOrderedV2 {
						var encoded []byte
						var err error
						encoder.buf, encoded, err = appendBSONIndexKeyComponentV2Fast(encoder.buf, 0, nil)
						if err != nil {
							return nil, err
						}
						refStart := len(encoder.valueRefs)
						encoder.valueRefs = append(encoder.valueRefs, encoded)
						state[runtimeIdx] = encoder.valueRefs[refStart : refStart+1 : refStart+1]
					}
					continue
				}
				f := values[runtimeIdx]
				valBytes := document[f.valStart:f.valEnd]
				elemType := bson.Type(f.elemType)
				if rt.def.valueType == IndexValueBSONOrderedV2 && elemType != bson.TypeArray {
					var encoded []byte
					var err error
					encoder.buf, encoded, err = appendBSONIndexKeyComponentV2Fast(encoder.buf, elemType, valBytes)
					if err != nil {
						return nil, err
					}
					refStart := len(encoder.valueRefs)
					encoder.valueRefs = append(encoder.valueRefs, encoded)
					state[runtimeIdx] = encoder.valueRefs[refStart : refStart+1 : refStart+1]
					continue
				}
				if err := appendBSONIndexValueToState(state, runtimeIdx, rt, bson.RawValue{Type: elemType, Value: valBytes}, opts, encoder); err != nil {
					return nil, err
				}
			}
			return state, nil
		}
	}
	if encoder.admitBuf != nil {
		perIdxNeed := max(4*len(document)+16, 6+(bsonIndexKeyNumericV2MaxDigits+1)/2)
		if err := encoder.admitBuf(len(runtimes) * perIdxNeed); err != nil {
			return nil, err
		}
	}
	for runtimeIdx := range runtimes {
		if err := appendBSONIndexRuntimeState(raw, state, runtimeIdx, runtimes[runtimeIdx], opts, encoder); err != nil {
			return nil, err
		}
	}
	return state, nil
}

// readBSONElementFast parses the next BSON element from rem without allocating
// or running bsoncore's general type dispatch for common scalar/document types,
// falling back to bsoncore.ReadElement for uncommon legacy BSON types.
func readBSONElementFast(rem []byte) (elemType byte, key, val, next []byte, ok bool) {
	nRem := len(rem)
	if nRem < 2 {
		return 0, nil, nil, nil, false
	}
	elemType = rem[0]
	// Inline CString scan avoids bytes.IndexByte call overhead on short BSON keys.
	pos := 1
	for pos < nRem && rem[pos] != 0 {
		pos++
	}
	if pos >= nRem {
		return 0, nil, nil, nil, false
	}
	key = rem[1:pos]
	vStart := pos + 1
	var vLen int
	switch bson.Type(elemType) {
	case bson.TypeDouble, bson.TypeDateTime, bson.TypeTimestamp, bson.TypeInt64:
		vLen = 8
	case bson.TypeInt32:
		vLen = 4
	case bson.TypeBoolean:
		vLen = 1
	case bson.TypeNull, bson.TypeUndefined, bson.TypeMinKey, bson.TypeMaxKey:
		vLen = 0
	case bson.TypeObjectID:
		vLen = 12
	case bson.TypeDecimal128:
		vLen = 16
	case bson.TypeString, bson.TypeJavaScript, bson.TypeSymbol:
		if vStart+4 > len(rem) {
			return 0, nil, nil, nil, false
		}
		n := int(int32(binary.LittleEndian.Uint32(rem[vStart : vStart+4])))
		if n < 1 {
			return 0, nil, nil, nil, false
		}
		vLen = 4 + n
	case bson.TypeEmbeddedDocument, bson.TypeArray:
		if vStart+4 > len(rem) {
			return 0, nil, nil, nil, false
		}
		n := int(int32(binary.LittleEndian.Uint32(rem[vStart : vStart+4])))
		if n < 5 {
			return 0, nil, nil, nil, false
		}
		vLen = n
	case bson.TypeBinary:
		if vStart+5 > len(rem) {
			return 0, nil, nil, nil, false
		}
		n := int(int32(binary.LittleEndian.Uint32(rem[vStart : vStart+4])))
		if n < 0 {
			return 0, nil, nil, nil, false
		}
		vLen = 5 + n
	default:
		elem, rest, ok := bsoncore.ReadElement(rem)
		if !ok {
			return 0, nil, nil, nil, false
		}
		v := elem.Value()
		return byte(v.Type), elem[1:pos], v.Data, rest, true
	}
	vEnd := vStart + vLen
	if vEnd > len(rem) || vEnd < vStart {
		return 0, nil, nil, nil, false
	}
	return elemType, key, rem[vStart:vEnd], rem[vEnd:], true
}

func appendBSONIndexRuntimeState(raw bson.Raw, state orderedDocumentIndexState, runtimeIdx int, runtime indexRuntime, opts collectionOptions, encoder *indexEncodeArena) error {
	if runtime.compiledPartial != nil {
		matched, err := runtime.compiledPartial.matchesBSON(raw)
		if err != nil {
			return err
		}
		if !matched {
			return nil
		}
	}
	if len(runtime.def.components) > 1 || (len(runtime.def.components) == 1 && runtime.def.components[0].Direction == IndexDirectionDescending) {
		return appendBSONCompoundIndexRuntimeState(raw, state, runtimeIdx, &runtime, opts, encoder)
	}
	if len(runtime.path) == 1 {
		value := raw.Lookup(runtime.path[0])
		if value.IsZero() || value.Type == bson.TypeNull {
			if runtime.def.sparse {
				return nil
			}
			if value.IsZero() {
				if runtime.def.valueType == IndexValueBSONOrderedV2 {
					return appendBSONIndexValueToState(state, runtimeIdx, &runtime, bson.RawValue{}, opts, encoder)
				}
				return nil
			}
		}
		return appendBSONIndexValueToState(state, runtimeIdx, &runtime, value, opts, encoder)
	}
	values, found, fromArray, err := bsonIndexValuesForPath(raw, runtime.path)
	if err != nil {
		return err
	}
	if !found {
		if runtime.def.sparse {
			return nil
		}
		if runtime.def.valueType == IndexValueBSONOrderedV2 {
			return appendBSONIndexValueToState(state, runtimeIdx, &runtime, bson.RawValue{}, opts, encoder)
		}
		return nil
	}
	if fromArray && !runtime.def.multiKey && !opts.allowArrayValuesInIndex {
		return fmt.Errorf("collections: array value not allowed for index")
	}
	var encodedInline [8][]byte
	encoded := encodedInline[:0]
	if len(values) > len(encodedInline) {
		encoded = make([][]byte, 0, len(values))
	}
	for _, value := range values {
		if runtime.def.sparse && (value.IsZero() || value.Type == bson.TypeNull) {
			continue
		}
		var next []byte
		var ok bool
		encoder.buf, next, ok, err = appendBSONIndexScalar(encoder.buf, runtime.def.valueType, value)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		encoded = append(encoded, next)
	}
	switch len(encoded) {
	case 0:
	case 1:
		state[runtimeIdx] = encoder.appendSingleValueRef(encoded[0])
	default:
		state[runtimeIdx] = normalizeOwnedEncodedIndexValues(encoded)
	}
	return nil
}

func appendBSONCompoundIndexRuntimeState(raw bson.Raw, state orderedDocumentIndexState, runtimeIdx int, runtime *indexRuntime, opts collectionOptions, encoder *indexEncodeArena) error {
	if runtime.def.valueType != IndexValueBSONOrderedV2 {
		return fmt.Errorf("collections: compound index requires BSON v2 key format")
	}
	type bsonCompSlot struct {
		values []bson.RawValue
	}
	var slots [maxCompoundIndexComponents]bsonCompSlot
	arrayIdx := -1
	for i, component := range runtime.def.components {
		path := runtime.componentPaths[i]
		values, found, fromArray, err := bsonIndexValuesForPath(raw, path)
		if err != nil {
			return err
		}
		if fromArray || len(values) > 1 {
			if !runtime.def.multiKey && !opts.allowArrayValuesInIndex {
				return fmt.Errorf("collections: array value not allowed for compound index component %q", component.Field)
			}
			if arrayIdx >= 0 {
				return fmt.Errorf("collections: compound multikey index %q cannot index multiple array-valued components (%q and %q)", runtime.def.name, runtime.def.components[arrayIdx].Field, component.Field)
			}
			arrayIdx = i
			if !found || len(values) == 0 {
				return nil
			}
			if runtime.def.sparse {
				filtered := make([]bson.RawValue, 0, len(values))
				for _, v := range values {
					if v.IsZero() || v.Type == bson.TypeNull {
						continue
					}
					filtered = append(filtered, v)
				}
				if len(filtered) == 0 {
					return nil
				}
				values = filtered
			}
			slots[i] = bsonCompSlot{values: values}
			continue
		}
		var value bson.RawValue
		if found && len(values) > 0 {
			value = values[0]
		}
		if runtime.def.sparse && (value.IsZero() || value.Type == bson.TypeNull) {
			return nil
		}
		slots[i] = bsonCompSlot{values: []bson.RawValue{value}}
	}
	if arrayIdx < 0 {
		start := len(encoder.buf)
		for i, component := range runtime.def.components {
			next, encoded, err := appendBSONIndexKeyComponentV2(encoder.buf, slots[i].values[0])
			if err != nil {
				return err
			}
			encoder.buf = next
			if component.Direction == IndexDirectionDescending {
				complementBSONIndexBytesV2(encoded)
			}
		}
		if len(encoder.buf)-start > bsonIndexKeyComponentV2MaxBytes {
			return errBSONIndexKeyV2TooLarge
		}
		state[runtimeIdx] = encoder.appendSingleValueRef(encoder.buf[start:])
		return nil
	}
	var fixedEncoded [maxCompoundIndexComponents][]byte
	for i, component := range runtime.def.components {
		if i == arrayIdx {
			continue
		}
		next, enc, err := appendBSONIndexKeyComponentV2(encoder.buf, slots[i].values[0])
		if err != nil {
			return err
		}
		encoder.buf = next
		if component.Direction == IndexDirectionDescending {
			complementBSONIndexBytesV2(enc)
		}
		fixedEncoded[i] = enc
	}
	arrVals := slots[arrayIdx].values
	encodedKeys := make([][]byte, 0, len(arrVals))
	for _, elem := range arrVals {
		start := len(encoder.buf)
		for i, component := range runtime.def.components {
			if i == arrayIdx {
				next, enc, err := appendBSONIndexKeyComponentV2(encoder.buf, elem)
				if err != nil {
					return err
				}
				encoder.buf = next
				if component.Direction == IndexDirectionDescending {
					complementBSONIndexBytesV2(enc)
				}
			} else {
				encoder.buf = append(encoder.buf, fixedEncoded[i]...)
			}
		}
		if len(encoder.buf)-start > bsonIndexKeyComponentV2MaxBytes {
			return errBSONIndexKeyV2TooLarge
		}
		encodedKeys = append(encodedKeys, encoder.buf[start:len(encoder.buf):len(encoder.buf)])
	}
	switch len(encodedKeys) {
	case 0:
		return nil
	case 1:
		state[runtimeIdx] = encoder.appendSingleValueRef(encodedKeys[0])
	default:
		state[runtimeIdx] = normalizeOwnedEncodedIndexValues(encodedKeys)
	}
	return nil
}

func appendBSONIndexValueToState(state orderedDocumentIndexState, runtimeIdx int, runtime *indexRuntime, value bson.RawValue, opts collectionOptions, encoder *indexEncodeArena) error {
	if value.Type == bson.TypeArray {
		if array, ok := value.ArrayOK(); ok {
			if !runtime.def.multiKey && !opts.allowArrayValuesInIndex {
				if err := array.Validate(); err != nil {
					return err
				}
				return fmt.Errorf("collections: array value not allowed for index")
			}
			values, err := array.Values()
			if err != nil {
				return err
			}
			var encodedInline [8][]byte
			encoded := encodedInline[:0]
			if len(values) > len(encodedInline) {
				encoded = make([][]byte, 0, len(values))
			}
			for _, item := range values {
				if runtime.def.sparse && (item.IsZero() || item.Type == bson.TypeNull) {
					continue
				}
				var next []byte
				var ok bool
				var err error
				encoder.buf, next, ok, err = appendBSONIndexScalar(encoder.buf, runtime.def.valueType, item)
				if err != nil {
					return err
				}
				if ok {
					encoded = append(encoded, next)
				}
			}
			switch len(encoded) {
			case 0:
				return nil
			case 1:
				state[runtimeIdx] = encoder.appendSingleValueRef(encoded[0])
			default:
				state[runtimeIdx] = normalizeOwnedEncodedIndexValues(encoded)
			}
			return nil
		}
	}
	var next []byte
	var ok bool
	var err error
	encoder.buf, next, ok, err = appendBSONIndexScalar(encoder.buf, runtime.def.valueType, value)
	if err != nil {
		return err
	}
	if ok {
		state[runtimeIdx] = encoder.appendSingleValueRef(next)
	}
	return nil
}

func bsonIndexValuesForPath(raw bson.Raw, path []string) ([]bson.RawValue, bool, bool, error) {
	if len(path) == 0 {
		return nil, false, false, nil
	}
	value := raw.Lookup(path[0])
	if value.IsZero() {
		return nil, false, false, nil
	}
	if len(path) == 1 {
		return bsonLeafIndexValues(value)
	}
	return bsonDescendantIndexValues(value, path[1:])
}

func bsonDescendantIndexValues(value bson.RawValue, path []string) ([]bson.RawValue, bool, bool, error) {
	if doc, ok := value.DocumentOK(); ok {
		return bsonIndexValuesForPath(doc, path)
	}
	array, ok := value.ArrayOK()
	if !ok {
		return nil, false, false, nil
	}
	values, err := array.Values()
	if err != nil {
		return nil, false, false, err
	}
	var out []bson.RawValue
	// Traversing an intermediate array is multikey even when no child matches
	// the remaining dotted path. Reporting it as missing would silently encode
	// a compound missing component instead of rejecting the unsupported shape.
	fromArray := true
	for _, item := range values {
		doc, ok := item.DocumentOK()
		if !ok {
			continue
		}
		itemValues, found, _, err := bsonIndexValuesForPath(doc, path)
		if err != nil {
			return nil, false, false, err
		}
		if found {
			out = append(out, itemValues...)
		}
	}
	return out, len(out) > 0, fromArray, nil
}

func bsonLeafIndexValues(value bson.RawValue) ([]bson.RawValue, bool, bool, error) {
	array, ok := value.ArrayOK()
	if !ok {
		return []bson.RawValue{value}, true, false, nil
	}
	values, err := array.Values()
	if err != nil {
		return nil, false, true, err
	}
	return values, true, true, nil
}

// appendBSONIndexKeyComponentV2Fast encodes common ascending BSON v2 scalar
// components using single-pass ASCII/UTF-8 validation and bulk copies while
// remaining bit-for-bit identical to appendBSONIndexKeyComponentV2 (falling
// back to appendBSONIndexKeyComponentV2 for rare types, NUL-containing strings,
// floating-point/decimal numbers, or malformed payloads).
func appendBSONIndexKeyComponentV2Fast(dst []byte, elemType bson.Type, valBytes []byte) ([]byte, []byte, error) {
	start := len(dst)
	if start > math.MaxInt-bsonIndexKeyComponentV2MaxBytes {
		return dst, nil, errBSONIndexKeyV2TooLarge
	}
	switch elemType {
	case bson.TypeString:
		if len(valBytes) < 5 {
			return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: elemType, Value: valBytes})
		}
		n := int(int32(binary.LittleEndian.Uint32(valBytes[:4])))
		if n < 1 || n != len(valBytes)-4 || valBytes[len(valBytes)-1] != 0 {
			return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: elemType, Value: valBytes})
		}
		text := valBytes[4 : len(valBytes)-1]
		if len(text) > bsonIndexKeyComponentV2MaxBytes-4 {
			return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: elemType, Value: valBytes})
		}
		if isASCIINoNulFast(text) || (!hasZeroByteFast(text) && utf8.Valid(text)) {
			need := len(text) + 4
			if cap(dst)-start < need {
				dst = slices.Grow(dst, need)
			}
			end := start + need
			dst = dst[:end]
			out := dst[start:end:end]
			out[0] = bsonIndexKeyComponentV2AscendingMarker
			out[1] = bsonIndexKeyTagStringV2
			copy(out[2:], text)
			out[need-2] = 0
			out[need-1] = 0
			return dst, out, nil
		}
		return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: elemType, Value: valBytes})
	case 0:
		if len(valBytes) != 0 {
			return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: elemType, Value: valBytes})
		}
		dst = append(dst, bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagMissingV2)
		return dst, dst[start:len(dst):len(dst)], nil
	case bson.TypeNull:
		if len(valBytes) != 0 {
			return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: elemType, Value: valBytes})
		}
		dst = append(dst, bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagNullV2)
		return dst, dst[start:len(dst):len(dst)], nil
	case bson.TypeInt32:
		if len(valBytes) != 4 {
			return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: elemType, Value: valBytes})
		}
		dst = append(dst, bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagNumberV2)
		var err error
		dst, err = appendBSONIndexIntegerV2(dst, int64(int32(binary.LittleEndian.Uint32(valBytes))))
		if err != nil {
			return dst[:start], nil, err
		}
		return dst, dst[start:len(dst):len(dst)], nil
	case bson.TypeInt64:
		if len(valBytes) != 8 {
			return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: elemType, Value: valBytes})
		}
		dst = append(dst, bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagNumberV2)
		var err error
		dst, err = appendBSONIndexIntegerV2(dst, int64(binary.LittleEndian.Uint64(valBytes)))
		if err != nil {
			return dst[:start], nil, err
		}
		return dst, dst[start:len(dst):len(dst)], nil
	case bson.TypeBoolean:
		if len(valBytes) != 1 || valBytes[0] > 1 {
			return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: elemType, Value: valBytes})
		}
		dst = append(dst, bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagBoolV2, valBytes[0])
		return dst, dst[start:len(dst):len(dst)], nil
	case bson.TypeObjectID:
		if len(valBytes) != 12 {
			return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: elemType, Value: valBytes})
		}
		const need = 14
		if cap(dst)-start < need {
			dst = slices.Grow(dst, need)
		}
		end := start + need
		dst = dst[:end]
		out := dst[start:end:end]
		out[0] = bsonIndexKeyComponentV2AscendingMarker
		out[1] = bsonIndexKeyTagObjectIDV2
		copy(out[2:], valBytes)
		return dst, out, nil
	case bson.TypeDateTime:
		if len(valBytes) != 8 {
			return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: elemType, Value: valBytes})
		}
		const need = 10
		if cap(dst)-start < need {
			dst = slices.Grow(dst, need)
		}
		end := start + need
		dst = dst[:end]
		out := dst[start:end:end]
		out[0] = bsonIndexKeyComponentV2AscendingMarker
		out[1] = bsonIndexKeyTagDateTimeV2
		ms := binary.LittleEndian.Uint64(valBytes)
		binary.BigEndian.PutUint64(out[2:], ms^(uint64(1)<<63))
		return dst, out, nil
	default:
		return appendBSONIndexKeyComponentV2(dst, bson.RawValue{Type: elemType, Value: valBytes})
	}
}

func appendBSONIndexScalar(dst []byte, valueType IndexValueType, value bson.RawValue) ([]byte, []byte, bool, error) {
	if value.Type == bson.TypeNull && valueType != IndexValueBSONOrderedV2 {
		return dst, nil, false, nil
	}
	start := len(dst)
	switch valueType {
	case IndexValueBSONOrderedV2:
		out, encoded, err := appendBSONIndexKeyComponentV2Fast(dst, value.Type, value.Value)
		if err != nil {
			return dst, nil, false, err
		}
		return out, encoded, true, nil
	case IndexValueString:
		out, ok := bsonRawStringBytes(value)
		if !ok {
			return dst, nil, false, fmt.Errorf("collections: indexed BSON value for type %q must be string, got %s", valueType, value.Type)
		}
		dst = appendIndexStringComponent(dst, out)
	case IndexValueBool:
		out, ok := value.BooleanOK()
		if !ok {
			return dst, nil, false, fmt.Errorf("collections: indexed BSON value for type %q must be bool, got %s", valueType, value.Type)
		}
		dst = appendIndexBoolComponent(dst, out)
	case IndexValueInt64:
		switch value.Type {
		case bson.TypeInt32:
			out, ok := value.Int32OK()
			if !ok {
				return dst, nil, false, fmt.Errorf("collections: invalid indexed BSON int32")
			}
			dst = appendIndexInt64Component(dst, int64(out))
		case bson.TypeInt64:
			out, ok := value.Int64OK()
			if !ok {
				return dst, nil, false, fmt.Errorf("collections: invalid indexed BSON int64")
			}
			dst = appendIndexInt64Component(dst, out)
		default:
			return dst, nil, false, fmt.Errorf("collections: indexed BSON value for type %q must be int32/int64, got %s", valueType, value.Type)
		}
	case IndexValueDouble:
		switch value.Type {
		case bson.TypeDouble:
			out, ok := value.DoubleOK()
			if !ok {
				return dst, nil, false, fmt.Errorf("collections: invalid indexed BSON double")
			}
			dst = appendIndexDoubleComponent(dst, out)
		case bson.TypeInt32:
			out, ok := value.Int32OK()
			if !ok {
				return dst, nil, false, fmt.Errorf("collections: invalid indexed BSON int32")
			}
			dst = appendIndexDoubleComponent(dst, float64(out))
		case bson.TypeInt64:
			out, ok := value.Int64OK()
			if !ok {
				return dst, nil, false, fmt.Errorf("collections: invalid indexed BSON int64")
			}
			doubleValue, err := int64IndexValueAsExactFloat64(out)
			if err != nil {
				return dst, nil, false, err
			}
			dst = appendIndexDoubleComponent(dst, doubleValue)
		default:
			return dst, nil, false, fmt.Errorf("collections: indexed BSON value for type %q must be double/int32/int64, got %s", valueType, value.Type)
		}
	default:
		return dst, nil, false, fmt.Errorf("collections: unsupported index value type %q", valueType)
	}
	return dst, dst[start:len(dst):len(dst)], true, nil
}

func bsonRawStringBytes(value bson.RawValue) ([]byte, bool) {
	if value.Type != bson.TypeString {
		return nil, false
	}
	if len(value.Value) < 5 {
		return nil, false
	}
	const lengthPrefixBytes = 4
	n32 := binary.LittleEndian.Uint32(value.Value[:lengthPrefixBytes])
	if n32 == 0 || n32 > uint32(len(value.Value)-lengthPrefixBytes) {
		return nil, false
	}
	n := int(n32)
	if value.Value[lengthPrefixBytes+n-1] != 0 {
		return nil, false
	}
	return value.Value[lengthPrefixBytes : lengthPrefixBytes+n-1], true
}

// countingBSONExtJSONWriter measures the exact Extended JSON output length
// with zero heap allocations while failing fast once output exceeds limit
// (allowing a single trailing '\n' emitted by bson.NewExtJSONValueWriter).
type countingBSONExtJSONWriter struct {
	limit    int64
	total    int64
	lastByte byte
}

func (w *countingBSONExtJSONWriter) Write(p []byte) (int, error) {
	if w.limit < 0 {
		return 0, ErrIndexedRawDocBudgetExceeded
	}
	if len(p) == 0 {
		return 0, nil
	}
	if w.total > w.limit {
		// A prior write already consumed the single trailing '\n' slot at
		// w.limit+1, so any further bytes exceed w.limit.
		return 0, ErrIndexedRawDocBudgetExceeded
	}
	// Guard against int64 overflow when w.limit is near math.MaxInt64.
	if int64(len(p)) > w.limit-w.total {
		if int64(len(p))-1 == w.limit-w.total && p[len(p)-1] == '\n' {
			w.total = w.limit + 1
			w.lastByte = '\n'
			return len(p), nil
		}
		return 0, ErrIndexedRawDocBudgetExceeded
	}
	w.total += int64(len(p))
	w.lastByte = p[len(p)-1]
	return len(p), nil
}

// boundedBSONExtJSONWriter streams Extended JSON bytes into a pre-sized buffer
// without growing past start + limit (stripping a single trailing '\n' emitted
// by bson.NewExtJSONValueWriter).
type boundedBSONExtJSONWriter struct {
	buf       []byte
	start     int
	limit     int64
	pendingNL bool
}

func (w *boundedBSONExtJSONWriter) Write(p []byte) (int, error) {
	if w.limit < 0 {
		return 0, ErrIndexedRawDocBudgetExceeded
	}
	origLen := len(p)
	if origLen == 0 {
		return 0, nil
	}
	if w.pendingNL {
		// Another write arrived after a deferred trailing newline at the exact
		// limit, so the newline was not trailing and output exceeds w.limit.
		return 0, ErrIndexedRawDocBudgetExceeded
	}
	written := int64(len(w.buf) - w.start)
	remaining := w.limit - written
	if remaining < 0 {
		return 0, ErrIndexedRawDocBudgetExceeded
	}
	if int64(len(p)) > remaining {
		// Allow a single trailing '\n' emitted by bson.NewExtJSONValueWriter
		// without growing w.buf past w.start + w.limit.
		if p[len(p)-1] == '\n' && int64(len(p)-1) == remaining {
			w.pendingNL = true
			p = p[:len(p)-1]
			if len(p) == 0 {
				return origLen, nil
			}
		} else {
			return 0, ErrIndexedRawDocBudgetExceeded
		}
	}
	if len(w.buf)+len(p) > cap(w.buf) {
		return 0, ErrIndexedRawDocBudgetExceeded
	}
	w.buf = append(w.buf, p...)
	return origLen, nil
}

// AppendBSONExtJSONWithMaxBytes appends canonical Extended JSON for raw BSON
// into dst while rejecting documents whose Extended JSON output exceeds
// maxBytes (when > 0) before buffering output.
func AppendBSONExtJSONWithMaxBytes(dst []byte, raw bson.Raw, maxBytes int64) ([]byte, error) {
	return appendBSONExtJSONWithMaxBytesMode(dst, raw, maxBytes, true)
}

// AppendBSONRelaxedExtJSONWithMaxBytes appends relaxed Extended JSON for raw
// BSON into dst while rejecting documents whose relaxed Extended JSON output
// exceeds maxBytes before buffering output.
func AppendBSONRelaxedExtJSONWithMaxBytes(dst []byte, raw bson.Raw, maxBytes int64) ([]byte, error) {
	return appendBSONExtJSONWithMaxBytesMode(dst, raw, maxBytes, false)
}

func appendBSONExtJSONWithMaxBytes(dst []byte, raw bson.Raw, maxBytes int64) ([]byte, error) {
	return appendBSONExtJSONWithMaxBytesMode(dst, raw, maxBytes, true)
}

func appendBSONExtJSONWithMaxBytesMode(dst []byte, raw bson.Raw, maxBytes int64, canonical bool) ([]byte, error) {
	if maxBytes < 0 {
		return nil, ErrIndexedRawDocBudgetExceeded
	}
	if bsonExtJSONMinLenExceedsMode(raw, maxBytes, canonical) {
		return nil, ErrIndexedRawDocBudgetExceeded
	}
	// Pass 1: measure the exact Extended JSON output length with zero output
	// buffer allocation so exact-limit payloads succeed without doubling
	// overshoot or rejecting undersized reusable buffers.
	cw := countingBSONExtJSONWriter{limit: maxBytes}
	cjw := bson.NewExtJSONValueWriter(&cw, canonical, false)
	if err := bson.NewEncoder(cjw).Encode(raw); err != nil {
		if errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			return nil, ErrIndexedRawDocBudgetExceeded
		}
		return nil, err
	}
	exactLen := cw.total
	if cw.total > 0 && cw.lastByte == '\n' {
		exactLen--
	}
	if exactLen > maxBytes || exactLen > int64(math.MaxInt-len(dst)) {
		return nil, ErrIndexedRawDocBudgetExceeded
	}
	start := len(dst)
	need := start + int(exactLen)
	if cap(dst) < need {
		buf := make([]byte, start, need)
		copy(buf, dst)
		dst = buf
	}
	// Pass 2: encode directly into the exact-capacity buffer without regrowth.
	w := boundedBSONExtJSONWriter{
		buf:   dst,
		start: start,
		limit: exactLen,
	}
	jw := bson.NewExtJSONValueWriter(&w, canonical, false)
	if err := bson.NewEncoder(jw).Encode(raw); err != nil {
		if errors.Is(err, ErrIndexedRawDocBudgetExceeded) {
			return nil, ErrIndexedRawDocBudgetExceeded
		}
		return nil, err
	}
	out := w.buf[w.start:]
	if len(out) > 0 && out[len(out)-1] == '\n' {
		w.buf = w.buf[:len(w.buf)-1]
		out = w.buf[w.start:]
	}
	if int64(len(out)) > maxBytes {
		return nil, ErrIndexedRawDocBudgetExceeded
	}
	return w.buf, nil
}

// bsonExtJSONMinLenExceeds reports whether canonical Extended JSON output for
// a validated BSON document is guaranteed to exceed maxBytes, scanning raw BSON
// bytes with zero heap allocations so oversized documents fail before
// bson.MarshalExtJSON allocates the expanded buffer.
func bsonExtJSONMinLenExceeds(raw bson.Raw, maxBytes int64) bool {
	return bsonExtJSONMinLenExceedsMode(raw, maxBytes, true)
}

func bsonExtJSONMinLenExceedsMode(raw bson.Raw, maxBytes int64, canonical bool) bool {
	if maxBytes < 0 {
		return true
	}
	var total int64
	return bsonExtJSONAccumDoc(raw, false, canonical, maxBytes, &total)
}

func bsonExtJSONAccumString(b []byte, maxBytes int64, total *int64) bool {
	// Opening and closing quotes.
	*total += 2
	if *total > maxBytes {
		return true
	}
	for _, c := range b {
		switch {
		case c == '"' || c == '\\' || c == '\b' || c == '\f' || c == '\n' || c == '\r' || c == '\t':
			*total += 2
		case c < 0x20:
			*total += 6 // \u00XX
		default:
			*total++
		}
		if *total > maxBytes {
			return true
		}
	}
	return false
}

func bsonExtJSONAccumDoc(raw []byte, isArray, canonical bool, maxBytes int64, total *int64) bool {
	if len(raw) < 5 {
		return false
	}
	// Opening and closing braces/brackets.
	*total += 2
	if *total > maxBytes {
		return true
	}
	rem := raw[4 : len(raw)-1]
	first := true
	for len(rem) > 0 {
		elem, rest, ok := bsoncore.ReadElement(rem)
		if !ok {
			return false
		}
		rem = rest
		if !first {
			*total++ // comma separator
			if *total > maxBytes {
				return true
			}
		}
		first = false
		if !isArray {
			keyBytes := elem.KeyBytes()
			if bsonExtJSONAccumString(keyBytes, maxBytes, total) {
				return true
			}
			*total++ // ':'
			if *total > maxBytes {
				return true
			}
		}
		val := elem.Value()
		switch val.Type {
		case bsoncore.TypeString:
			if s, _, ok := bsoncore.ReadString(val.Data); ok {
				if bsonExtJSONAccumString([]byte(s), maxBytes, total) {
					return true
				}
			}
		case bsoncore.TypeSymbol:
			if s, _, ok := bsoncore.ReadSymbol(val.Data); ok {
				*total += int64(len(`{"$symbol":}`))
				if *total > maxBytes || bsonExtJSONAccumString([]byte(s), maxBytes, total) {
					return true
				}
			}
		case bsoncore.TypeJavaScript:
			if s, _, ok := bsoncore.ReadJavaScript(val.Data); ok {
				*total += int64(len(`{"$code":}`))
				if *total > maxBytes || bsonExtJSONAccumString([]byte(s), maxBytes, total) {
					return true
				}
			}
		case bsoncore.TypeCodeWithScope:
			if code, scope, _, ok := bsoncore.ReadCodeWithScope(val.Data); ok {
				*total += int64(len(`{"$code":,"$scope":}`))
				if *total > maxBytes || bsonExtJSONAccumString([]byte(code), maxBytes, total) || bsonExtJSONAccumDoc(scope, false, canonical, maxBytes, total) {
					return true
				}
			}
		case bsoncore.TypeBinary:
			if _, binData, _, ok := bsoncore.ReadBinary(val.Data); ok {
				b64Len := int64((len(binData)+2)/3) * 4
				*total += int64(len(`{"$binary":{"base64":"","subType":"00"}}`)) + b64Len
				if *total > maxBytes {
					return true
				}
			}
		case bsoncore.TypeRegex:
			if pat, opts, _, ok := bsoncore.ReadRegex(val.Data); ok {
				*total += int64(len(`{"$regularExpression":{"pattern":,"options":}}`))
				if *total > maxBytes || bsonExtJSONAccumString([]byte(pat), maxBytes, total) || bsonExtJSONAccumString([]byte(opts), maxBytes, total) {
					return true
				}
			}
		case bsoncore.TypeEmbeddedDocument:
			if doc, _, ok := bsoncore.ReadDocument(val.Data); ok {
				if bsonExtJSONAccumDoc(doc, false, canonical, maxBytes, total) {
					return true
				}
			}
		case bsoncore.TypeArray:
			if arr, _, ok := bsoncore.ReadArray(val.Data); ok {
				if bsonExtJSONAccumDoc(arr, true, canonical, maxBytes, total) {
					return true
				}
			}
		case bsoncore.TypeInt32:
			if v, _, ok := bsoncore.ReadInt32(val.Data); ok {
				var numBuf [16]byte
				n := len(strconv.AppendInt(numBuf[:0], int64(v), 10))
				if canonical {
					*total += int64(len(`{"$numberInt":""}`)) + int64(n)
				} else {
					*total += int64(n)
				}
			}
		case bsoncore.TypeInt64:
			if v, _, ok := bsoncore.ReadInt64(val.Data); ok {
				var numBuf [24]byte
				n := len(strconv.AppendInt(numBuf[:0], v, 10))
				if canonical {
					*total += int64(len(`{"$numberLong":""}`)) + int64(n)
				} else {
					*total += int64(n)
				}
			}
		case bsoncore.TypeDouble:
			if f, _, ok := bsoncore.ReadDouble(val.Data); ok {
				var numLen int
				nonFinite := false
				switch {
				case math.IsNaN(f):
					numLen = len("NaN")
					nonFinite = true
				case math.IsInf(f, 1):
					numLen = len("Infinity")
					nonFinite = true
				case math.IsInf(f, -1):
					numLen = len("-Infinity")
					nonFinite = true
				default:
					var numBuf [32]byte
					b := strconv.AppendFloat(numBuf[:0], f, 'g', -1, 64)
					numLen = len(b)
					if !bytes.ContainsAny(b, ".eE") {
						numLen += 2 // ExtJSON appends ".0" to integral doubles
					}
				}
				if canonical || nonFinite {
					*total += int64(len(`{"$numberDouble":""}`)) + int64(numLen)
				} else {
					*total += int64(numLen)
				}
			}
		case bsoncore.TypeDecimal128:
			if h, l, _, ok := bsoncore.ReadDecimal128(val.Data); ok {
				d := bson.NewDecimal128(h, l)
				*total += int64(len(`{"$numberDecimal":""}`)) + int64(len(d.String()))
			}
		case bsoncore.TypeDateTime:
			if dt, _, ok := bsoncore.ReadDateTime(val.Data); ok {
				if !canonical && dt >= 0 && dt <= 253402300799999 {
					// Relaxed ISO-8601 date string length >= len(`{"$date":"1970-01-01T00:00:00Z"}`).
					*total += int64(len(`{"$date":"1970-01-01T00:00:00Z"}`))
				} else {
					var numBuf [24]byte
					n := len(strconv.AppendInt(numBuf[:0], dt, 10))
					*total += int64(len(`{"$date":{"$numberLong":""}}`)) + int64(n)
				}
			}
		case bsoncore.TypeTimestamp:
			if tSec, iInc, _, ok := bsoncore.ReadTimestamp(val.Data); ok {
				var numBuf [16]byte
				nt := len(strconv.AppendUint(numBuf[:0], uint64(tSec), 10))
				ni := len(strconv.AppendUint(numBuf[:0], uint64(iInc), 10))
				*total += int64(len(`{"$timestamp":{"t":,"i":}}`)) + int64(nt) + int64(ni)
			}
		case bsoncore.TypeObjectID:
			*total += int64(len(`{"$oid":"000000000000000000000000"}`))
		case bsoncore.TypeBoolean:
			if b, _, ok := bsoncore.ReadBoolean(val.Data); ok && !b {
				*total += 5 // "false"
			} else {
				*total += 4 // "true"
			}
		case bsoncore.TypeNull:
			*total += 4 // "null"
		case bsoncore.TypeUndefined:
			*total += int64(len(`{"$undefined":true}`))
		case bsoncore.TypeMinKey:
			*total += int64(len(`{"$minKey":1}`))
		case bsoncore.TypeMaxKey:
			*total += int64(len(`{"$maxKey":1}`))
		case bsoncore.TypeDBPointer:
			if ns, _, _, ok := bsoncore.ReadDBPointer(val.Data); ok {
				*total += int64(len(`{"$dbPointer":{"$ref":,"$id":{"$oid":"000000000000000000000000"}}}`))
				if *total > maxBytes || bsonExtJSONAccumString([]byte(ns), maxBytes, total) {
					return true
				}
			}
		default:
			// Conservative lower bound for any remaining legacy type.
			*total++
		}
		if *total > maxBytes {
			return true
		}
	}
	return false
}
