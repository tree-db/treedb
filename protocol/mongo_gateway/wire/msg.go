package wire

import (
	"encoding/binary"
	"fmt"
)

type MsgFlag uint32

const (
	MsgFlagChecksumPresent MsgFlag = 1 << 0
	MsgFlagMoreToCome      MsgFlag = 1 << 1
	MsgFlagExhaustAllowed  MsgFlag = 1 << 16
)

const (
	MsgSectionBody             byte = 0
	MsgSectionDocumentSequence byte = 1
)

type Msg struct {
	Flags     MsgFlag
	Body      Document
	Sequences []DocumentSequence
}

type DocumentSequence struct {
	Identifier string
	Documents  []Document
}

// MsgScratch holds caller-owned reusable slice storage for ParseMsgInto.
//
// Callers must not use a MsgScratch concurrently across goroutines, and must
// call Reset before releasing or reusing it so slice elements do not retain
// references to parsed message bodies.
type MsgScratch struct {
	Sequences []DocumentSequence
	Documents []Document
}

// Reset clears all retained slice headers without mutating underlying message
// bytes and resets lengths to zero while preserving backing capacity.
func (s *MsgScratch) Reset() {
	if s == nil {
		return
	}
	clear(s.Documents)
	s.Documents = s.Documents[:0]
	clear(s.Sequences)
	s.Sequences = s.Sequences[:0]
}

func ParseMsg(body []byte) (Msg, error) {
	return ParseMsgInto(body, nil)
}

// ParseMsgInto parses an OP_MSG body, optionally reusing slice storage from
// scratch for document sequences. The returned Msg's Sequences and sequence
// Documents slices borrow scratch until scratch.Reset() or another ParseMsgInto
// call. Document elements always alias body.
func ParseMsgInto(body []byte, scratch *MsgScratch) (Msg, error) {
	if len(body) < 5 {
		if scratch != nil {
			scratch.Reset()
		}
		return Msg{}, ErrMessageTooShort
	}
	flags := MsgFlag(binary.LittleEndian.Uint32(body[:4]))
	if err := validateMsgFlags(flags); err != nil {
		if scratch != nil {
			scratch.Reset()
		}
		return Msg{}, err
	}
	if scratch != nil {
		scratch.Reset()
	}
	rem := body[4:]
	msg := Msg{Flags: flags}
	if scratch != nil {
		msg.Sequences = scratch.Sequences[:0]
	}
	var seqRangesStack [4][2]int
	seqRanges := seqRangesStack[:0]
	for len(rem) > 0 {
		kind := rem[0]
		rem = rem[1:]
		switch kind {
		case MsgSectionBody:
			if msg.Body != nil {
				if scratch != nil {
					scratch.Reset()
				}
				return Msg{}, fmt.Errorf("%w: duplicate OP_MSG body section", ErrMalformed)
			}
			doc, next, err := readDocument(rem)
			if err != nil {
				if scratch != nil {
					scratch.Reset()
				}
				return Msg{}, err
			}
			if err := validateParsedDocument(doc); err != nil {
				if scratch != nil {
					scratch.Reset()
				}
				return Msg{}, err
			}
			msg.Body = doc
			rem = next
		case MsgSectionDocumentSequence:
			if scratch != nil {
				docStart := len(scratch.Documents)
				identifier, docs, next, err := readDocumentSequenceInto(rem, scratch.Documents)
				if err != nil {
					scratch.Documents = docs
					scratch.Sequences = msg.Sequences
					scratch.Reset()
					return Msg{}, err
				}
				scratch.Documents = docs
				docEnd := len(scratch.Documents)
				msg.Sequences = append(msg.Sequences, DocumentSequence{Identifier: identifier})
				seqRanges = append(seqRanges, [2]int{docStart, docEnd})
				rem = next
			} else {
				seq, next, err := readDocumentSequence(rem)
				if err != nil {
					return Msg{}, err
				}
				msg.Sequences = append(msg.Sequences, seq)
				rem = next
			}
		default:
			if scratch != nil {
				scratch.Sequences = msg.Sequences
				scratch.Reset()
			}
			return Msg{}, fmt.Errorf("%w: unknown OP_MSG section kind %d", ErrUnsupported, kind)
		}
	}
	if msg.Body == nil {
		if scratch != nil {
			scratch.Sequences = msg.Sequences
			scratch.Reset()
		}
		return Msg{}, fmt.Errorf("%w: OP_MSG missing kind 0 body section", ErrMalformed)
	}
	if scratch != nil {
		for i, r := range seqRanges {
			if r[0] == r[1] && scratch.Documents == nil {
				msg.Sequences[i].Documents = emptyDocuments
			} else {
				msg.Sequences[i].Documents = scratch.Documents[r[0]:r[1]:r[1]]
			}
		}
		scratch.Sequences = msg.Sequences
	}
	return msg, nil
}

func AppendMsgBody(dst []byte, flags MsgFlag, doc Document) ([]byte, error) {
	return AppendMsgBodyWithSequences(dst, flags, doc, nil)
}

func AppendMsgBodyWithSequences(dst []byte, flags MsgFlag, doc Document, sequences []DocumentSequence) ([]byte, error) {
	if err := validateMsgFlags(flags); err != nil {
		return nil, err
	}
	if err := ValidateDocument(doc); err != nil {
		return nil, err
	}
	if need := msgBodyEncodedLen(doc, sequences); need <= DefaultMaxMessageLength && cap(dst)-len(dst) < int(need) {
		grown := make([]byte, len(dst), len(dst)+int(need))
		copy(grown, dst)
		dst = grown
	}
	dst = appendInt32(dst, int32(flags))
	dst = append(dst, MsgSectionBody)
	dst = append(dst, doc...)
	for _, seq := range sequences {
		if err := validateCString(seq.Identifier); err != nil {
			return nil, err
		}
		if seq.Identifier == "" {
			return nil, fmt.Errorf("%w: OP_MSG document sequence identifier cannot be empty", ErrMalformed)
		}
		dst = append(dst, MsgSectionDocumentSequence)
		sizeOffset := len(dst)
		dst = appendInt32(dst, 0)
		dst = appendCString(dst, seq.Identifier)
		for _, doc := range seq.Documents {
			if err := ValidateDocument(doc); err != nil {
				return nil, err
			}
			dst = append(dst, doc...)
		}
		binary.LittleEndian.PutUint32(dst[sizeOffset:sizeOffset+4], uint32(len(dst)-sizeOffset))
	}
	return dst, nil
}

func msgBodyEncodedLen(doc Document, sequences []DocumentSequence) int64 {
	need := int64(5) + int64(len(doc))
	for _, seq := range sequences {
		need += 1 + 4 + int64(len(seq.Identifier)) + 1
		for _, d := range seq.Documents {
			need += int64(len(d))
		}
	}
	return need
}

func AppendMsgMessage(dst []byte, requestID, responseTo int32, flags MsgFlag, doc Document) ([]byte, error) {
	return AppendMsgMessageWithSequences(dst, requestID, responseTo, flags, doc, nil)
}

// AppendTrustedMsgMessage appends an OP_MSG frame whose body document is
// already known to be valid BSON (for example, a pre-encoded or gateway-authored
// response), skipping ValidateDocument on the hot path.
func AppendTrustedMsgMessage(dst []byte, requestID, responseTo int32, flags MsgFlag, doc Document) ([]byte, error) {
	if err := validateMsgFlags(flags); err != nil {
		return dst, err
	}
	base := len(dst)
	messageLength := HeaderLen + 5 + len(doc)
	if int64(messageLength) > maxInt32 {
		return dst, fmt.Errorf("%w: length=%d exceeds int32 max", ErrMessageTooLarge, messageLength)
	}
	if messageLength > DefaultMaxMessageLength {
		return dst, fmt.Errorf("%w: length=%d max=%d", ErrMessageTooLarge, messageLength, DefaultMaxMessageLength)
	}
	if cap(dst)-base < messageLength {
		grown := make([]byte, base, base+messageLength)
		copy(grown, dst)
		dst = grown
	}
	dst = appendInt32(dst, int32(messageLength))
	dst = appendInt32(dst, requestID)
	dst = appendInt32(dst, responseTo)
	dst = appendInt32(dst, int32(OpMsg))
	dst = appendInt32(dst, int32(flags))
	dst = append(dst, MsgSectionBody)
	dst = append(dst, doc...)
	return dst, nil
}

func AppendMsgMessageWithSequences(dst []byte, requestID, responseTo int32, flags MsgFlag, doc Document, sequences []DocumentSequence) ([]byte, error) {
	base := len(dst)
	need := int64(HeaderLen) + msgBodyEncodedLen(doc, sequences)
	if need <= DefaultMaxMessageLength && cap(dst)-base < int(need) {
		grown := make([]byte, base, base+int(need))
		copy(grown, dst)
		dst = grown
	}
	dst = appendInt32(dst, 0)
	dst = appendInt32(dst, requestID)
	dst = appendInt32(dst, responseTo)
	dst = appendInt32(dst, int32(OpMsg))
	dst, err := AppendMsgBodyWithSequences(dst, flags, doc, sequences)
	if err != nil {
		return dst[:base], err
	}
	messageLength := len(dst) - base
	if int64(messageLength) > maxInt32 {
		return dst[:base], fmt.Errorf("%w: length=%d exceeds int32 max", ErrMessageTooLarge, messageLength)
	}
	if messageLength > DefaultMaxMessageLength {
		return dst[:base], fmt.Errorf("%w: length=%d max=%d", ErrMessageTooLarge, messageLength, DefaultMaxMessageLength)
	}
	binary.LittleEndian.PutUint32(dst[base:base+4], uint32(messageLength))
	return dst, nil
}

var emptyDocuments = []Document{}

func readDocumentSequence(src []byte) (DocumentSequence, []byte, error) {
	identifier, docs, next, err := readDocumentSequenceInto(src, nil)
	if err != nil {
		return DocumentSequence{}, nil, err
	}
	if docs == nil {
		docs = emptyDocuments
	}
	return DocumentSequence{
		Identifier: identifier,
		Documents:  docs,
	}, next, nil
}

func readDocumentSequenceInto(src []byte, dst []Document) (string, []Document, []byte, error) {
	if len(src) < 4 {
		return "", dst, nil, ErrMessageTooShort
	}
	size := int(int32(binary.LittleEndian.Uint32(src[:4])))
	if size < 5 {
		return "", dst, nil, fmt.Errorf("%w: invalid OP_MSG document sequence size %d", ErrMalformed, size)
	}
	if size > len(src) {
		return "", dst, nil, fmt.Errorf("%w: truncated OP_MSG document sequence size=%d available=%d", ErrMessageTooShort, size, len(src))
	}
	section := src[4:size]
	identifier, rem, err := readDocumentSequenceIdentifier(section)
	if err != nil {
		return "", dst, nil, err
	}
	if identifier == "" {
		return "", dst, nil, fmt.Errorf("%w: OP_MSG document sequence identifier cannot be empty", ErrMalformed)
	}
	capHint := documentSequenceCapHint(rem)
	if capHint > 0 && cap(dst)-len(dst) < capHint {
		grown := make([]Document, len(dst), len(dst)+capHint)
		copy(grown, dst)
		dst = grown
	}
	for len(rem) > 0 {
		doc, next, err := readDocument(rem)
		if err != nil {
			return "", dst, nil, err
		}
		if err := validateParsedDocument(doc); err != nil {
			return "", dst, nil, err
		}
		dst = append(dst, doc)
		rem = next
	}
	return identifier, dst, src[size:], nil
}

func documentSequenceCapHint(rem []byte) int {
	if len(rem) == 0 {
		return 0
	}
	// Calibrate capacity from the first BSON document length so batches of
	// larger docs do not over-allocate 16,384 slots and small docs do not
	// repeatedly reallocate.
	unitEst := 128
	if len(rem) >= 5 {
		firstLen := int(int32(binary.LittleEndian.Uint32(rem[:4])))
		if firstLen >= 5 {
			unitEst = firstLen
		}
	}
	capHint := len(rem)/unitEst + 16
	if capHint < 4 {
		capHint = 4
	} else if capHint > 16384 {
		capHint = 16384
	}
	return capHint
}

func readDocumentSequenceIdentifier(src []byte) (string, []byte, error) {
	idx := 0
	for idx < len(src) && src[idx] != 0 {
		idx++
	}
	if idx == len(src) {
		return "", nil, fmt.Errorf("%w: missing cstring terminator", ErrMalformed)
	}
	raw := src[:idx]
	rem := src[idx+1:]
	switch string(raw) {
	case "documents":
		return "documents", rem, nil
	case "updates":
		return "updates", rem, nil
	case "deletes":
		return "deletes", rem, nil
	default:
		return string(raw), rem, nil
	}
}

func validateMsgFlags(flags MsgFlag) error {
	knownRequired := MsgFlagChecksumPresent | MsgFlagMoreToCome
	if unknownRequired := flags & 0xffff &^ knownRequired; unknownRequired != 0 {
		return fmt.Errorf("%w: unknown required OP_MSG flags %#x", ErrMalformed, uint32(unknownRequired))
	}
	if flags&MsgFlagChecksumPresent != 0 {
		return fmt.Errorf("%w: OP_MSG checksum", ErrUnsupported)
	}
	return nil
}
