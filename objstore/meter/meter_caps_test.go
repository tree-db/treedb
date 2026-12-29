package meter

import (
	"context"
	"io"
	"strings"
	"testing"

	"treedb.dev/objstore"
)

type testCapVR struct{}

func (testCapVR) GetRangeVerified(context.Context, string, int64, int64, int64, string) (objstore.RangeResponse, error) {
	return objstore.RangeResponse{}, nil
}

type testCapGWE struct{}

func (testCapGWE) GetWithETag(context.Context, string) ([]byte, string, error) { return nil, "", nil }

type testCapList struct{}

func (testCapList) List(context.Context, string, string, int) (objstore.ListPage, error) {
	return objstore.ListPage{}, nil
}

type testCapDelete struct{}

func (testCapDelete) Delete(context.Context, string) error { return nil }

type testCapCond struct{}

func (testCapCond) PutIfAbsent(context.Context, string, []byte, string) (string, error) {
	return `"etag"`, nil
}
func (testCapCond) PutIfMatch(context.Context, string, []byte, string, string) (string, error) {
	return `"etag"`, nil
}

type testCapSP struct{}

func (testCapSP) PutReader(context.Context, string, io.Reader, int64, string) (string, error) {
	return `"sp-etag"`, nil
}

type testCapCSP struct{}

func (testCapCSP) PutReaderIfAbsent(_ context.Context, _ string, r io.Reader, _ int64, _ string) (string, error) {
	if r != nil {
		if _, err := io.ReadAll(r); err != nil {
			return "", err
		}
	}
	return `"csp-etag"`, nil
}

func makeAll128CapStubs(base *minimalStubBackend) [bitAllCaps + 1]objstore.Backend {
	return [bitAllCaps + 1]objstore.Backend{
		0: &struct{ *minimalStubBackend }{base},
		1: &struct {
			*minimalStubBackend
			testCapVR
		}{base, testCapVR{}},
		2: &struct {
			*minimalStubBackend
			testCapGWE
		}{base, testCapGWE{}},
		3: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
		}{base, testCapVR{}, testCapGWE{}},
		4: &struct {
			*minimalStubBackend
			testCapList
		}{base, testCapList{}},
		5: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
		}{base, testCapVR{}, testCapList{}},
		6: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
		}{base, testCapGWE{}, testCapList{}},
		7: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
		}{base, testCapVR{}, testCapGWE{}, testCapList{}},
		8: &struct {
			*minimalStubBackend
			testCapDelete
		}{base, testCapDelete{}},
		9: &struct {
			*minimalStubBackend
			testCapVR
			testCapDelete
		}{base, testCapVR{}, testCapDelete{}},
		10: &struct {
			*minimalStubBackend
			testCapGWE
			testCapDelete
		}{base, testCapGWE{}, testCapDelete{}},
		11: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapDelete
		}{base, testCapVR{}, testCapGWE{}, testCapDelete{}},
		12: &struct {
			*minimalStubBackend
			testCapList
			testCapDelete
		}{base, testCapList{}, testCapDelete{}},
		13: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapDelete
		}{base, testCapVR{}, testCapList{}, testCapDelete{}},
		14: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapDelete
		}{base, testCapGWE{}, testCapList{}, testCapDelete{}},
		15: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapDelete
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapDelete{}},
		16: &struct {
			*minimalStubBackend
			testCapCond
		}{base, testCapCond{}},
		17: &struct {
			*minimalStubBackend
			testCapVR
			testCapCond
		}{base, testCapVR{}, testCapCond{}},
		18: &struct {
			*minimalStubBackend
			testCapGWE
			testCapCond
		}{base, testCapGWE{}, testCapCond{}},
		19: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapCond
		}{base, testCapVR{}, testCapGWE{}, testCapCond{}},
		20: &struct {
			*minimalStubBackend
			testCapList
			testCapCond
		}{base, testCapList{}, testCapCond{}},
		21: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapCond
		}{base, testCapVR{}, testCapList{}, testCapCond{}},
		22: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapCond
		}{base, testCapGWE{}, testCapList{}, testCapCond{}},
		23: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapCond
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapCond{}},
		24: &struct {
			*minimalStubBackend
			testCapDelete
			testCapCond
		}{base, testCapDelete{}, testCapCond{}},
		25: &struct {
			*minimalStubBackend
			testCapVR
			testCapDelete
			testCapCond
		}{base, testCapVR{}, testCapDelete{}, testCapCond{}},
		26: &struct {
			*minimalStubBackend
			testCapGWE
			testCapDelete
			testCapCond
		}{base, testCapGWE{}, testCapDelete{}, testCapCond{}},
		27: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapDelete
			testCapCond
		}{base, testCapVR{}, testCapGWE{}, testCapDelete{}, testCapCond{}},
		28: &struct {
			*minimalStubBackend
			testCapList
			testCapDelete
			testCapCond
		}{base, testCapList{}, testCapDelete{}, testCapCond{}},
		29: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapDelete
			testCapCond
		}{base, testCapVR{}, testCapList{}, testCapDelete{}, testCapCond{}},
		30: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapDelete
			testCapCond
		}{base, testCapGWE{}, testCapList{}, testCapDelete{}, testCapCond{}},
		31: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapDelete
			testCapCond
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapDelete{}, testCapCond{}},
		32: &struct {
			*minimalStubBackend
			testCapSP
		}{base, testCapSP{}},
		33: &struct {
			*minimalStubBackend
			testCapVR
			testCapSP
		}{base, testCapVR{}, testCapSP{}},
		34: &struct {
			*minimalStubBackend
			testCapGWE
			testCapSP
		}{base, testCapGWE{}, testCapSP{}},
		35: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapSP
		}{base, testCapVR{}, testCapGWE{}, testCapSP{}},
		36: &struct {
			*minimalStubBackend
			testCapList
			testCapSP
		}{base, testCapList{}, testCapSP{}},
		37: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapSP
		}{base, testCapVR{}, testCapList{}, testCapSP{}},
		38: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapSP
		}{base, testCapGWE{}, testCapList{}, testCapSP{}},
		39: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapSP
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapSP{}},
		40: &struct {
			*minimalStubBackend
			testCapDelete
			testCapSP
		}{base, testCapDelete{}, testCapSP{}},
		41: &struct {
			*minimalStubBackend
			testCapVR
			testCapDelete
			testCapSP
		}{base, testCapVR{}, testCapDelete{}, testCapSP{}},
		42: &struct {
			*minimalStubBackend
			testCapGWE
			testCapDelete
			testCapSP
		}{base, testCapGWE{}, testCapDelete{}, testCapSP{}},
		43: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapDelete
			testCapSP
		}{base, testCapVR{}, testCapGWE{}, testCapDelete{}, testCapSP{}},
		44: &struct {
			*minimalStubBackend
			testCapList
			testCapDelete
			testCapSP
		}{base, testCapList{}, testCapDelete{}, testCapSP{}},
		45: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapDelete
			testCapSP
		}{base, testCapVR{}, testCapList{}, testCapDelete{}, testCapSP{}},
		46: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapDelete
			testCapSP
		}{base, testCapGWE{}, testCapList{}, testCapDelete{}, testCapSP{}},
		47: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapDelete
			testCapSP
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapDelete{}, testCapSP{}},
		48: &struct {
			*minimalStubBackend
			testCapCond
			testCapSP
		}{base, testCapCond{}, testCapSP{}},
		49: &struct {
			*minimalStubBackend
			testCapVR
			testCapCond
			testCapSP
		}{base, testCapVR{}, testCapCond{}, testCapSP{}},
		50: &struct {
			*minimalStubBackend
			testCapGWE
			testCapCond
			testCapSP
		}{base, testCapGWE{}, testCapCond{}, testCapSP{}},
		51: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapCond
			testCapSP
		}{base, testCapVR{}, testCapGWE{}, testCapCond{}, testCapSP{}},
		52: &struct {
			*minimalStubBackend
			testCapList
			testCapCond
			testCapSP
		}{base, testCapList{}, testCapCond{}, testCapSP{}},
		53: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapCond
			testCapSP
		}{base, testCapVR{}, testCapList{}, testCapCond{}, testCapSP{}},
		54: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapCond
			testCapSP
		}{base, testCapGWE{}, testCapList{}, testCapCond{}, testCapSP{}},
		55: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapCond
			testCapSP
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapCond{}, testCapSP{}},
		56: &struct {
			*minimalStubBackend
			testCapDelete
			testCapCond
			testCapSP
		}{base, testCapDelete{}, testCapCond{}, testCapSP{}},
		57: &struct {
			*minimalStubBackend
			testCapVR
			testCapDelete
			testCapCond
			testCapSP
		}{base, testCapVR{}, testCapDelete{}, testCapCond{}, testCapSP{}},
		58: &struct {
			*minimalStubBackend
			testCapGWE
			testCapDelete
			testCapCond
			testCapSP
		}{base, testCapGWE{}, testCapDelete{}, testCapCond{}, testCapSP{}},
		59: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapDelete
			testCapCond
			testCapSP
		}{base, testCapVR{}, testCapGWE{}, testCapDelete{}, testCapCond{}, testCapSP{}},
		60: &struct {
			*minimalStubBackend
			testCapList
			testCapDelete
			testCapCond
			testCapSP
		}{base, testCapList{}, testCapDelete{}, testCapCond{}, testCapSP{}},
		61: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapDelete
			testCapCond
			testCapSP
		}{base, testCapVR{}, testCapList{}, testCapDelete{}, testCapCond{}, testCapSP{}},
		62: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapDelete
			testCapCond
			testCapSP
		}{base, testCapGWE{}, testCapList{}, testCapDelete{}, testCapCond{}, testCapSP{}},
		63: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapDelete
			testCapCond
			testCapSP
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapDelete{}, testCapCond{}, testCapSP{}},
		64: &struct {
			*minimalStubBackend
			testCapCSP
		}{base, testCapCSP{}},
		65: &struct {
			*minimalStubBackend
			testCapVR
			testCapCSP
		}{base, testCapVR{}, testCapCSP{}},
		66: &struct {
			*minimalStubBackend
			testCapGWE
			testCapCSP
		}{base, testCapGWE{}, testCapCSP{}},
		67: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapCSP{}},
		68: &struct {
			*minimalStubBackend
			testCapList
			testCapCSP
		}{base, testCapList{}, testCapCSP{}},
		69: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapCSP
		}{base, testCapVR{}, testCapList{}, testCapCSP{}},
		70: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapCSP
		}{base, testCapGWE{}, testCapList{}, testCapCSP{}},
		71: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapCSP{}},
		72: &struct {
			*minimalStubBackend
			testCapDelete
			testCapCSP
		}{base, testCapDelete{}, testCapCSP{}},
		73: &struct {
			*minimalStubBackend
			testCapVR
			testCapDelete
			testCapCSP
		}{base, testCapVR{}, testCapDelete{}, testCapCSP{}},
		74: &struct {
			*minimalStubBackend
			testCapGWE
			testCapDelete
			testCapCSP
		}{base, testCapGWE{}, testCapDelete{}, testCapCSP{}},
		75: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapDelete
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapDelete{}, testCapCSP{}},
		76: &struct {
			*minimalStubBackend
			testCapList
			testCapDelete
			testCapCSP
		}{base, testCapList{}, testCapDelete{}, testCapCSP{}},
		77: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapDelete
			testCapCSP
		}{base, testCapVR{}, testCapList{}, testCapDelete{}, testCapCSP{}},
		78: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapDelete
			testCapCSP
		}{base, testCapGWE{}, testCapList{}, testCapDelete{}, testCapCSP{}},
		79: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapDelete
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapDelete{}, testCapCSP{}},
		80: &struct {
			*minimalStubBackend
			testCapCond
			testCapCSP
		}{base, testCapCond{}, testCapCSP{}},
		81: &struct {
			*minimalStubBackend
			testCapVR
			testCapCond
			testCapCSP
		}{base, testCapVR{}, testCapCond{}, testCapCSP{}},
		82: &struct {
			*minimalStubBackend
			testCapGWE
			testCapCond
			testCapCSP
		}{base, testCapGWE{}, testCapCond{}, testCapCSP{}},
		83: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapCond
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapCond{}, testCapCSP{}},
		84: &struct {
			*minimalStubBackend
			testCapList
			testCapCond
			testCapCSP
		}{base, testCapList{}, testCapCond{}, testCapCSP{}},
		85: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapCond
			testCapCSP
		}{base, testCapVR{}, testCapList{}, testCapCond{}, testCapCSP{}},
		86: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapCond
			testCapCSP
		}{base, testCapGWE{}, testCapList{}, testCapCond{}, testCapCSP{}},
		87: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapCond
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapCond{}, testCapCSP{}},
		88: &struct {
			*minimalStubBackend
			testCapDelete
			testCapCond
			testCapCSP
		}{base, testCapDelete{}, testCapCond{}, testCapCSP{}},
		89: &struct {
			*minimalStubBackend
			testCapVR
			testCapDelete
			testCapCond
			testCapCSP
		}{base, testCapVR{}, testCapDelete{}, testCapCond{}, testCapCSP{}},
		90: &struct {
			*minimalStubBackend
			testCapGWE
			testCapDelete
			testCapCond
			testCapCSP
		}{base, testCapGWE{}, testCapDelete{}, testCapCond{}, testCapCSP{}},
		91: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapDelete
			testCapCond
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapDelete{}, testCapCond{}, testCapCSP{}},
		92: &struct {
			*minimalStubBackend
			testCapList
			testCapDelete
			testCapCond
			testCapCSP
		}{base, testCapList{}, testCapDelete{}, testCapCond{}, testCapCSP{}},
		93: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapDelete
			testCapCond
			testCapCSP
		}{base, testCapVR{}, testCapList{}, testCapDelete{}, testCapCond{}, testCapCSP{}},
		94: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapDelete
			testCapCond
			testCapCSP
		}{base, testCapGWE{}, testCapList{}, testCapDelete{}, testCapCond{}, testCapCSP{}},
		95: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapDelete
			testCapCond
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapDelete{}, testCapCond{}, testCapCSP{}},
		96: &struct {
			*minimalStubBackend
			testCapSP
			testCapCSP
		}{base, testCapSP{}, testCapCSP{}},
		97: &struct {
			*minimalStubBackend
			testCapVR
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapSP{}, testCapCSP{}},
		98: &struct {
			*minimalStubBackend
			testCapGWE
			testCapSP
			testCapCSP
		}{base, testCapGWE{}, testCapSP{}, testCapCSP{}},
		99: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapSP{}, testCapCSP{}},
		100: &struct {
			*minimalStubBackend
			testCapList
			testCapSP
			testCapCSP
		}{base, testCapList{}, testCapSP{}, testCapCSP{}},
		101: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapList{}, testCapSP{}, testCapCSP{}},
		102: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapSP
			testCapCSP
		}{base, testCapGWE{}, testCapList{}, testCapSP{}, testCapCSP{}},
		103: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapSP{}, testCapCSP{}},
		104: &struct {
			*minimalStubBackend
			testCapDelete
			testCapSP
			testCapCSP
		}{base, testCapDelete{}, testCapSP{}, testCapCSP{}},
		105: &struct {
			*minimalStubBackend
			testCapVR
			testCapDelete
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapDelete{}, testCapSP{}, testCapCSP{}},
		106: &struct {
			*minimalStubBackend
			testCapGWE
			testCapDelete
			testCapSP
			testCapCSP
		}{base, testCapGWE{}, testCapDelete{}, testCapSP{}, testCapCSP{}},
		107: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapDelete
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapDelete{}, testCapSP{}, testCapCSP{}},
		108: &struct {
			*minimalStubBackend
			testCapList
			testCapDelete
			testCapSP
			testCapCSP
		}{base, testCapList{}, testCapDelete{}, testCapSP{}, testCapCSP{}},
		109: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapDelete
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapList{}, testCapDelete{}, testCapSP{}, testCapCSP{}},
		110: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapDelete
			testCapSP
			testCapCSP
		}{base, testCapGWE{}, testCapList{}, testCapDelete{}, testCapSP{}, testCapCSP{}},
		111: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapDelete
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapDelete{}, testCapSP{}, testCapCSP{}},
		112: &struct {
			*minimalStubBackend
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapCond{}, testCapSP{}, testCapCSP{}},
		113: &struct {
			*minimalStubBackend
			testCapVR
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		114: &struct {
			*minimalStubBackend
			testCapGWE
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapGWE{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		115: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		116: &struct {
			*minimalStubBackend
			testCapList
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapList{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		117: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapList{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		118: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapGWE{}, testCapList{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		119: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		120: &struct {
			*minimalStubBackend
			testCapDelete
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapDelete{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		121: &struct {
			*minimalStubBackend
			testCapVR
			testCapDelete
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapDelete{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		122: &struct {
			*minimalStubBackend
			testCapGWE
			testCapDelete
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapGWE{}, testCapDelete{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		123: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapDelete
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapDelete{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		124: &struct {
			*minimalStubBackend
			testCapList
			testCapDelete
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapList{}, testCapDelete{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		125: &struct {
			*minimalStubBackend
			testCapVR
			testCapList
			testCapDelete
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapList{}, testCapDelete{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		126: &struct {
			*minimalStubBackend
			testCapGWE
			testCapList
			testCapDelete
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapGWE{}, testCapList{}, testCapDelete{}, testCapCond{}, testCapSP{}, testCapCSP{}},
		127: &struct {
			*minimalStubBackend
			testCapVR
			testCapGWE
			testCapList
			testCapDelete
			testCapCond
			testCapSP
			testCapCSP
		}{base, testCapVR{}, testCapGWE{}, testCapList{}, testCapDelete{}, testCapCond{}, testCapSP{}, testCapCSP{}},
	}
}

func TestWrapBackend_All128SubsetsExactParity(t *testing.T) {
	base := &minimalStubBackend{}
	stubs := makeAll128CapStubs(base)
	type capCheck struct {
		name  string
		bit   int
		check func(objstore.Backend) bool
	}
	checks := []capCheck{
		{name: "VerifiedRangeBackend", bit: bitVerifiedRange, check: func(b objstore.Backend) bool { _, ok := b.(objstore.VerifiedRangeBackend); return ok }},
		{name: "GetWithETagBackend", bit: bitGetWithETag, check: func(b objstore.Backend) bool { _, ok := b.(objstore.GetWithETagBackend); return ok }},
		{name: "ListBackend", bit: bitList, check: func(b objstore.Backend) bool { _, ok := b.(objstore.ListBackend); return ok }},
		{name: "DeleteBackend", bit: bitDelete, check: func(b objstore.Backend) bool { _, ok := b.(objstore.DeleteBackend); return ok }},
		{name: "ConditionalBackend", bit: bitConditional, check: func(b objstore.Backend) bool { _, ok := b.(objstore.ConditionalBackend); return ok }},
		{name: "StreamingPutBackend", bit: bitStreamingPut, check: func(b objstore.Backend) bool { _, ok := b.(objstore.StreamingPutBackend); return ok }},
		{name: "ConditionalStreamingPutBackend", bit: bitConditionalStreamingPut, check: func(b objstore.Backend) bool { _, ok := b.(objstore.ConditionalStreamingPutBackend); return ok }},
	}

	type transparentUnwrapper interface {
		UnwrapTransparentBackend() objstore.Backend
	}
	for mask, inner := range stubs {
		wrapped, mb := WrapBackend(inner, Meta{Provider: "subset"})
		if mb.Unwrap() != inner {
			t.Fatalf("mask=%d: Unwrap() mismatch", mask)
		}
		if _, ok := any(mb).(transparentUnwrapper); ok {
			t.Fatalf("mask=%d: *MeteredBackend must not implement UnwrapTransparentBackend", mask)
		}
		if _, ok := any(mb).(objstore.RoutedGetWithETagBackend); ok {
			t.Fatalf("mask=%d: *MeteredBackend must not implement RoutedGetWithETagBackend", mask)
		}
		if _, ok := any(mb).(objstore.RoutedStreamGetWithETagBackend); ok {
			t.Fatalf("mask=%d: *MeteredBackend must not implement RoutedStreamGetWithETagBackend", mask)
		}
		if _, ok := any(mb).(objstore.RoutedSinglePassVerifier); ok {
			t.Fatalf("mask=%d: *MeteredBackend must not implement RoutedSinglePassVerifier", mask)
		}
		if _, ok := any(mb).(objstore.RoutedVerifiedRangeBackend); ok {
			t.Fatalf("mask=%d: *MeteredBackend must not implement RoutedVerifiedRangeBackend", mask)
		}
		if _, ok := any(mb).(objstore.RoutedConditionalStreamingPutBackend); ok {
			t.Fatalf("mask=%d: *MeteredBackend must not implement RoutedConditionalStreamingPutBackend", mask)
		}
		uw, ok := wrapped.(transparentUnwrapper)
		if !ok || uw.UnwrapTransparentBackend() != inner {
			t.Fatalf("mask=%d: wrapped (%T) must implement UnwrapTransparentBackend returning inner", mask, wrapped)
		}
		if mask == 0 {
			if _, ok := wrapped.(*wrap000); !ok {
				t.Fatalf("mask=0: got %T, want *wrap000", wrapped)
			}
		}
		if mask == bitAllCaps {
			if _, ok := wrapped.(*fullMeteredBackend); !ok {
				t.Fatalf("mask=%d: got %T, want *fullMeteredBackend", mask, wrapped)
			}
		}
		for _, c := range checks {
			want := mask&c.bit != 0
			if got := c.check(wrapped); got != want {
				t.Fatalf("mask=%07b (%d) cap %s: got %v, want %v", mask, mask, c.name, got, want)
			}
		}
		if mask&bitConditionalStreamingPut != 0 {
			etag, err := wrapped.(objstore.ConditionalStreamingPutBackend).PutReaderIfAbsent(
				context.Background(), "k", strings.NewReader("hi"), 2, "text/plain",
			)
			if err != nil || etag != `"csp-etag"` {
				t.Fatalf("mask=%d: PutReaderIfAbsent = (%q, %v)", mask, etag, err)
			}
			st := mb.Snapshot().Ops[OpPutReaderIfAbsent]
			if st.Calls != 1 || st.BytesIn != 2 {
				t.Fatalf("mask=%d: unexpected OpPutReaderIfAbsent stats: %+v", mask, st)
			}
		}
	}
}
