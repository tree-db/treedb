package meter

import (
	"context"
	"io"

	"treedb.dev/objstore"
)

type fullMeteredBackend struct {
	*MeteredBackend
	capVerifiedRange
	capGetWithETag
	capList
	capDelete
	capConditional
	capStreamingPut
	capConditionalStreamingPut
}

func (w *fullMeteredBackend) UnwrapTransparentBackend() objstore.Backend {
	return w.Unwrap()
}

type wrap000 struct {
	*MeteredBackend
}

func (w *wrap000) UnwrapTransparentBackend() objstore.Backend {
	return w.Unwrap()
}

var (
	_ objstore.Backend                              = (*MeteredBackend)(nil)
	_ objstore.Backend                              = (*fullMeteredBackend)(nil)
	_ objstore.VerifiedRangeBackend                 = (*fullMeteredBackend)(nil)
	_ objstore.GetWithETagBackend                   = (*fullMeteredBackend)(nil)
	_ objstore.ListBackend                          = (*fullMeteredBackend)(nil)
	_ objstore.DeleteBackend                        = (*fullMeteredBackend)(nil)
	_ objstore.ConditionalBackend                   = (*fullMeteredBackend)(nil)
	_ objstore.StreamingPutBackend                  = (*fullMeteredBackend)(nil)
	_ objstore.ConditionalStreamingPutBackend       = (*fullMeteredBackend)(nil)
	_ objstore.RoutedConditionalStreamingPutBackend = (*fullMeteredBackend)(nil)
	_ objstore.AuthoritativeETagCapabilityBackend   = (*fullMeteredBackend)(nil)
)

const (
	bitVerifiedRange = 1 << iota
	bitGetWithETag
	bitList
	bitDelete
	bitConditional
	bitStreamingPut
	bitConditionalStreamingPut
	bitAllCaps = bitVerifiedRange | bitGetWithETag | bitList | bitDelete | bitConditional | bitStreamingPut | bitConditionalStreamingPut
)

// Static adapter structs for every non-empty, non-full subset (1..126) of the
// 7 optional objstore interfaces so type assertions match inner verbatim.
type (
	wrap001 struct {
		*MeteredBackend
		capVerifiedRange
	}
	wrap002 struct {
		*MeteredBackend
		capGetWithETag
	}
	wrap003 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
	}
	wrap004 struct {
		*MeteredBackend
		capList
	}
	wrap005 struct {
		*MeteredBackend
		capVerifiedRange
		capList
	}
	wrap006 struct {
		*MeteredBackend
		capGetWithETag
		capList
	}
	wrap007 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
	}
	wrap008 struct {
		*MeteredBackend
		capDelete
	}
	wrap009 struct {
		*MeteredBackend
		capVerifiedRange
		capDelete
	}
	wrap010 struct {
		*MeteredBackend
		capGetWithETag
		capDelete
	}
	wrap011 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capDelete
	}
	wrap012 struct {
		*MeteredBackend
		capList
		capDelete
	}
	wrap013 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capDelete
	}
	wrap014 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capDelete
	}
	wrap015 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capDelete
	}
	wrap016 struct {
		*MeteredBackend
		capConditional
	}
	wrap017 struct {
		*MeteredBackend
		capVerifiedRange
		capConditional
	}
	wrap018 struct {
		*MeteredBackend
		capGetWithETag
		capConditional
	}
	wrap019 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capConditional
	}
	wrap020 struct {
		*MeteredBackend
		capList
		capConditional
	}
	wrap021 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capConditional
	}
	wrap022 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capConditional
	}
	wrap023 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capConditional
	}
	wrap024 struct {
		*MeteredBackend
		capDelete
		capConditional
	}
	wrap025 struct {
		*MeteredBackend
		capVerifiedRange
		capDelete
		capConditional
	}
	wrap026 struct {
		*MeteredBackend
		capGetWithETag
		capDelete
		capConditional
	}
	wrap027 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capDelete
		capConditional
	}
	wrap028 struct {
		*MeteredBackend
		capList
		capDelete
		capConditional
	}
	wrap029 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capDelete
		capConditional
	}
	wrap030 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capDelete
		capConditional
	}
	wrap031 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capDelete
		capConditional
	}
	wrap032 struct {
		*MeteredBackend
		capStreamingPut
	}
	wrap033 struct {
		*MeteredBackend
		capVerifiedRange
		capStreamingPut
	}
	wrap034 struct {
		*MeteredBackend
		capGetWithETag
		capStreamingPut
	}
	wrap035 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capStreamingPut
	}
	wrap036 struct {
		*MeteredBackend
		capList
		capStreamingPut
	}
	wrap037 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capStreamingPut
	}
	wrap038 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capStreamingPut
	}
	wrap039 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capStreamingPut
	}
	wrap040 struct {
		*MeteredBackend
		capDelete
		capStreamingPut
	}
	wrap041 struct {
		*MeteredBackend
		capVerifiedRange
		capDelete
		capStreamingPut
	}
	wrap042 struct {
		*MeteredBackend
		capGetWithETag
		capDelete
		capStreamingPut
	}
	wrap043 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capDelete
		capStreamingPut
	}
	wrap044 struct {
		*MeteredBackend
		capList
		capDelete
		capStreamingPut
	}
	wrap045 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capDelete
		capStreamingPut
	}
	wrap046 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capDelete
		capStreamingPut
	}
	wrap047 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capDelete
		capStreamingPut
	}
	wrap048 struct {
		*MeteredBackend
		capConditional
		capStreamingPut
	}
	wrap049 struct {
		*MeteredBackend
		capVerifiedRange
		capConditional
		capStreamingPut
	}
	wrap050 struct {
		*MeteredBackend
		capGetWithETag
		capConditional
		capStreamingPut
	}
	wrap051 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capConditional
		capStreamingPut
	}
	wrap052 struct {
		*MeteredBackend
		capList
		capConditional
		capStreamingPut
	}
	wrap053 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capConditional
		capStreamingPut
	}
	wrap054 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capConditional
		capStreamingPut
	}
	wrap055 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capConditional
		capStreamingPut
	}
	wrap056 struct {
		*MeteredBackend
		capDelete
		capConditional
		capStreamingPut
	}
	wrap057 struct {
		*MeteredBackend
		capVerifiedRange
		capDelete
		capConditional
		capStreamingPut
	}
	wrap058 struct {
		*MeteredBackend
		capGetWithETag
		capDelete
		capConditional
		capStreamingPut
	}
	wrap059 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capDelete
		capConditional
		capStreamingPut
	}
	wrap060 struct {
		*MeteredBackend
		capList
		capDelete
		capConditional
		capStreamingPut
	}
	wrap061 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capDelete
		capConditional
		capStreamingPut
	}
	wrap062 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capDelete
		capConditional
		capStreamingPut
	}
	wrap063 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capDelete
		capConditional
		capStreamingPut
	}
	wrap064 struct {
		*MeteredBackend
		capConditionalStreamingPut
	}
	wrap065 struct {
		*MeteredBackend
		capVerifiedRange
		capConditionalStreamingPut
	}
	wrap066 struct {
		*MeteredBackend
		capGetWithETag
		capConditionalStreamingPut
	}
	wrap067 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capConditionalStreamingPut
	}
	wrap068 struct {
		*MeteredBackend
		capList
		capConditionalStreamingPut
	}
	wrap069 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capConditionalStreamingPut
	}
	wrap070 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capConditionalStreamingPut
	}
	wrap071 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capConditionalStreamingPut
	}
	wrap072 struct {
		*MeteredBackend
		capDelete
		capConditionalStreamingPut
	}
	wrap073 struct {
		*MeteredBackend
		capVerifiedRange
		capDelete
		capConditionalStreamingPut
	}
	wrap074 struct {
		*MeteredBackend
		capGetWithETag
		capDelete
		capConditionalStreamingPut
	}
	wrap075 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capDelete
		capConditionalStreamingPut
	}
	wrap076 struct {
		*MeteredBackend
		capList
		capDelete
		capConditionalStreamingPut
	}
	wrap077 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capDelete
		capConditionalStreamingPut
	}
	wrap078 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capDelete
		capConditionalStreamingPut
	}
	wrap079 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capDelete
		capConditionalStreamingPut
	}
	wrap080 struct {
		*MeteredBackend
		capConditional
		capConditionalStreamingPut
	}
	wrap081 struct {
		*MeteredBackend
		capVerifiedRange
		capConditional
		capConditionalStreamingPut
	}
	wrap082 struct {
		*MeteredBackend
		capGetWithETag
		capConditional
		capConditionalStreamingPut
	}
	wrap083 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capConditional
		capConditionalStreamingPut
	}
	wrap084 struct {
		*MeteredBackend
		capList
		capConditional
		capConditionalStreamingPut
	}
	wrap085 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capConditional
		capConditionalStreamingPut
	}
	wrap086 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capConditional
		capConditionalStreamingPut
	}
	wrap087 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capConditional
		capConditionalStreamingPut
	}
	wrap088 struct {
		*MeteredBackend
		capDelete
		capConditional
		capConditionalStreamingPut
	}
	wrap089 struct {
		*MeteredBackend
		capVerifiedRange
		capDelete
		capConditional
		capConditionalStreamingPut
	}
	wrap090 struct {
		*MeteredBackend
		capGetWithETag
		capDelete
		capConditional
		capConditionalStreamingPut
	}
	wrap091 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capDelete
		capConditional
		capConditionalStreamingPut
	}
	wrap092 struct {
		*MeteredBackend
		capList
		capDelete
		capConditional
		capConditionalStreamingPut
	}
	wrap093 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capDelete
		capConditional
		capConditionalStreamingPut
	}
	wrap094 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capDelete
		capConditional
		capConditionalStreamingPut
	}
	wrap095 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capDelete
		capConditional
		capConditionalStreamingPut
	}
	wrap096 struct {
		*MeteredBackend
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap097 struct {
		*MeteredBackend
		capVerifiedRange
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap098 struct {
		*MeteredBackend
		capGetWithETag
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap099 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap100 struct {
		*MeteredBackend
		capList
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap101 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap102 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap103 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap104 struct {
		*MeteredBackend
		capDelete
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap105 struct {
		*MeteredBackend
		capVerifiedRange
		capDelete
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap106 struct {
		*MeteredBackend
		capGetWithETag
		capDelete
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap107 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capDelete
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap108 struct {
		*MeteredBackend
		capList
		capDelete
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap109 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capDelete
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap110 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capDelete
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap111 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capDelete
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap112 struct {
		*MeteredBackend
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap113 struct {
		*MeteredBackend
		capVerifiedRange
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap114 struct {
		*MeteredBackend
		capGetWithETag
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap115 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap116 struct {
		*MeteredBackend
		capList
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap117 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap118 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap119 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capList
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap120 struct {
		*MeteredBackend
		capDelete
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap121 struct {
		*MeteredBackend
		capVerifiedRange
		capDelete
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap122 struct {
		*MeteredBackend
		capGetWithETag
		capDelete
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap123 struct {
		*MeteredBackend
		capVerifiedRange
		capGetWithETag
		capDelete
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap124 struct {
		*MeteredBackend
		capList
		capDelete
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap125 struct {
		*MeteredBackend
		capVerifiedRange
		capList
		capDelete
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
	wrap126 struct {
		*MeteredBackend
		capGetWithETag
		capList
		capDelete
		capConditional
		capStreamingPut
		capConditionalStreamingPut
	}
)

// WrapBackend wraps inner with per-operation mutex-guarded metering and returns
// an objstore.Backend whose static type implements the exact subset of optional
// interfaces (VerifiedRangeBackend, GetWithETagBackend, ListBackend,
// DeleteBackend, ConditionalBackend, StreamingPutBackend,
// ConditionalStreamingPutBackend) implemented by inner. WrapBackend counts
// logical objstore.Backend calls; use NewProviderMeteredBackend to also track
// wire HTTP attempts and throttled responses across retries and redirects.
func WrapBackend(inner objstore.Backend, meta Meta) (objstore.Backend, *MeteredBackend) {
	return wrapBackendWithMeter(inner, NewMeter(meta))
}

func wrapBackendWithMeter(inner objstore.Backend, meter *Meter) (objstore.Backend, *MeteredBackend) {
	if inner == nil {
		return nil, nil
	}
	if meter == nil {
		meter = NewMeter(Meta{})
	}
	base := &MeteredBackend{
		inner: inner,
		meter: meter,
	}

	var (
		mask int
		vr   capVerifiedRange
		gwe  capGetWithETag
		lst  capList
		del  capDelete
		cond capConditional
		sp   capStreamingPut
		csp  capConditionalStreamingPut
	)
	if v, ok := inner.(objstore.VerifiedRangeBackend); ok {
		mask |= bitVerifiedRange
		vr = capVerifiedRange{vr: v, vrMeter: meter}
	}
	if v, ok := inner.(objstore.GetWithETagBackend); ok {
		mask |= bitGetWithETag
		gwe = capGetWithETag{gwe: v, gweMeter: meter}
	}
	if v, ok := inner.(objstore.ListBackend); ok {
		mask |= bitList
		lst = capList{lst: v, lstMeter: meter}
	}
	if v, ok := inner.(objstore.DeleteBackend); ok {
		mask |= bitDelete
		del = capDelete{del: v, delMeter: meter}
	}
	if v, ok := inner.(objstore.ConditionalBackend); ok {
		mask |= bitConditional
		cond = capConditional{cond: v, condMeter: meter}
	}
	if v, ok := inner.(objstore.StreamingPutBackend); ok {
		mask |= bitStreamingPut
		sp = capStreamingPut{sp: v, spMeter: meter}
	}
	if v, ok := inner.(objstore.ConditionalStreamingPutBackend); ok {
		mask |= bitConditionalStreamingPut
		csp = capConditionalStreamingPut{csp: v, cspMeter: meter}
	}

	switch mask {
	case 0:
		return &wrap000{base}, base
	case bitAllCaps:
		return &fullMeteredBackend{base, vr, gwe, lst, del, cond, sp, csp}, base
	case 1:
		return &wrap001{base, vr}, base
	case 2:
		return &wrap002{base, gwe}, base
	case 3:
		return &wrap003{base, vr, gwe}, base
	case 4:
		return &wrap004{base, lst}, base
	case 5:
		return &wrap005{base, vr, lst}, base
	case 6:
		return &wrap006{base, gwe, lst}, base
	case 7:
		return &wrap007{base, vr, gwe, lst}, base
	case 8:
		return &wrap008{base, del}, base
	case 9:
		return &wrap009{base, vr, del}, base
	case 10:
		return &wrap010{base, gwe, del}, base
	case 11:
		return &wrap011{base, vr, gwe, del}, base
	case 12:
		return &wrap012{base, lst, del}, base
	case 13:
		return &wrap013{base, vr, lst, del}, base
	case 14:
		return &wrap014{base, gwe, lst, del}, base
	case 15:
		return &wrap015{base, vr, gwe, lst, del}, base
	case 16:
		return &wrap016{base, cond}, base
	case 17:
		return &wrap017{base, vr, cond}, base
	case 18:
		return &wrap018{base, gwe, cond}, base
	case 19:
		return &wrap019{base, vr, gwe, cond}, base
	case 20:
		return &wrap020{base, lst, cond}, base
	case 21:
		return &wrap021{base, vr, lst, cond}, base
	case 22:
		return &wrap022{base, gwe, lst, cond}, base
	case 23:
		return &wrap023{base, vr, gwe, lst, cond}, base
	case 24:
		return &wrap024{base, del, cond}, base
	case 25:
		return &wrap025{base, vr, del, cond}, base
	case 26:
		return &wrap026{base, gwe, del, cond}, base
	case 27:
		return &wrap027{base, vr, gwe, del, cond}, base
	case 28:
		return &wrap028{base, lst, del, cond}, base
	case 29:
		return &wrap029{base, vr, lst, del, cond}, base
	case 30:
		return &wrap030{base, gwe, lst, del, cond}, base
	case 31:
		return &wrap031{base, vr, gwe, lst, del, cond}, base
	case 32:
		return &wrap032{base, sp}, base
	case 33:
		return &wrap033{base, vr, sp}, base
	case 34:
		return &wrap034{base, gwe, sp}, base
	case 35:
		return &wrap035{base, vr, gwe, sp}, base
	case 36:
		return &wrap036{base, lst, sp}, base
	case 37:
		return &wrap037{base, vr, lst, sp}, base
	case 38:
		return &wrap038{base, gwe, lst, sp}, base
	case 39:
		return &wrap039{base, vr, gwe, lst, sp}, base
	case 40:
		return &wrap040{base, del, sp}, base
	case 41:
		return &wrap041{base, vr, del, sp}, base
	case 42:
		return &wrap042{base, gwe, del, sp}, base
	case 43:
		return &wrap043{base, vr, gwe, del, sp}, base
	case 44:
		return &wrap044{base, lst, del, sp}, base
	case 45:
		return &wrap045{base, vr, lst, del, sp}, base
	case 46:
		return &wrap046{base, gwe, lst, del, sp}, base
	case 47:
		return &wrap047{base, vr, gwe, lst, del, sp}, base
	case 48:
		return &wrap048{base, cond, sp}, base
	case 49:
		return &wrap049{base, vr, cond, sp}, base
	case 50:
		return &wrap050{base, gwe, cond, sp}, base
	case 51:
		return &wrap051{base, vr, gwe, cond, sp}, base
	case 52:
		return &wrap052{base, lst, cond, sp}, base
	case 53:
		return &wrap053{base, vr, lst, cond, sp}, base
	case 54:
		return &wrap054{base, gwe, lst, cond, sp}, base
	case 55:
		return &wrap055{base, vr, gwe, lst, cond, sp}, base
	case 56:
		return &wrap056{base, del, cond, sp}, base
	case 57:
		return &wrap057{base, vr, del, cond, sp}, base
	case 58:
		return &wrap058{base, gwe, del, cond, sp}, base
	case 59:
		return &wrap059{base, vr, gwe, del, cond, sp}, base
	case 60:
		return &wrap060{base, lst, del, cond, sp}, base
	case 61:
		return &wrap061{base, vr, lst, del, cond, sp}, base
	case 62:
		return &wrap062{base, gwe, lst, del, cond, sp}, base
	case 63:
		return &wrap063{base, vr, gwe, lst, del, cond, sp}, base
	case 64:
		return &wrap064{base, csp}, base
	case 65:
		return &wrap065{base, vr, csp}, base
	case 66:
		return &wrap066{base, gwe, csp}, base
	case 67:
		return &wrap067{base, vr, gwe, csp}, base
	case 68:
		return &wrap068{base, lst, csp}, base
	case 69:
		return &wrap069{base, vr, lst, csp}, base
	case 70:
		return &wrap070{base, gwe, lst, csp}, base
	case 71:
		return &wrap071{base, vr, gwe, lst, csp}, base
	case 72:
		return &wrap072{base, del, csp}, base
	case 73:
		return &wrap073{base, vr, del, csp}, base
	case 74:
		return &wrap074{base, gwe, del, csp}, base
	case 75:
		return &wrap075{base, vr, gwe, del, csp}, base
	case 76:
		return &wrap076{base, lst, del, csp}, base
	case 77:
		return &wrap077{base, vr, lst, del, csp}, base
	case 78:
		return &wrap078{base, gwe, lst, del, csp}, base
	case 79:
		return &wrap079{base, vr, gwe, lst, del, csp}, base
	case 80:
		return &wrap080{base, cond, csp}, base
	case 81:
		return &wrap081{base, vr, cond, csp}, base
	case 82:
		return &wrap082{base, gwe, cond, csp}, base
	case 83:
		return &wrap083{base, vr, gwe, cond, csp}, base
	case 84:
		return &wrap084{base, lst, cond, csp}, base
	case 85:
		return &wrap085{base, vr, lst, cond, csp}, base
	case 86:
		return &wrap086{base, gwe, lst, cond, csp}, base
	case 87:
		return &wrap087{base, vr, gwe, lst, cond, csp}, base
	case 88:
		return &wrap088{base, del, cond, csp}, base
	case 89:
		return &wrap089{base, vr, del, cond, csp}, base
	case 90:
		return &wrap090{base, gwe, del, cond, csp}, base
	case 91:
		return &wrap091{base, vr, gwe, del, cond, csp}, base
	case 92:
		return &wrap092{base, lst, del, cond, csp}, base
	case 93:
		return &wrap093{base, vr, lst, del, cond, csp}, base
	case 94:
		return &wrap094{base, gwe, lst, del, cond, csp}, base
	case 95:
		return &wrap095{base, vr, gwe, lst, del, cond, csp}, base
	case 96:
		return &wrap096{base, sp, csp}, base
	case 97:
		return &wrap097{base, vr, sp, csp}, base
	case 98:
		return &wrap098{base, gwe, sp, csp}, base
	case 99:
		return &wrap099{base, vr, gwe, sp, csp}, base
	case 100:
		return &wrap100{base, lst, sp, csp}, base
	case 101:
		return &wrap101{base, vr, lst, sp, csp}, base
	case 102:
		return &wrap102{base, gwe, lst, sp, csp}, base
	case 103:
		return &wrap103{base, vr, gwe, lst, sp, csp}, base
	case 104:
		return &wrap104{base, del, sp, csp}, base
	case 105:
		return &wrap105{base, vr, del, sp, csp}, base
	case 106:
		return &wrap106{base, gwe, del, sp, csp}, base
	case 107:
		return &wrap107{base, vr, gwe, del, sp, csp}, base
	case 108:
		return &wrap108{base, lst, del, sp, csp}, base
	case 109:
		return &wrap109{base, vr, lst, del, sp, csp}, base
	case 110:
		return &wrap110{base, gwe, lst, del, sp, csp}, base
	case 111:
		return &wrap111{base, vr, gwe, lst, del, sp, csp}, base
	case 112:
		return &wrap112{base, cond, sp, csp}, base
	case 113:
		return &wrap113{base, vr, cond, sp, csp}, base
	case 114:
		return &wrap114{base, gwe, cond, sp, csp}, base
	case 115:
		return &wrap115{base, vr, gwe, cond, sp, csp}, base
	case 116:
		return &wrap116{base, lst, cond, sp, csp}, base
	case 117:
		return &wrap117{base, vr, lst, cond, sp, csp}, base
	case 118:
		return &wrap118{base, gwe, lst, cond, sp, csp}, base
	case 119:
		return &wrap119{base, vr, gwe, lst, cond, sp, csp}, base
	case 120:
		return &wrap120{base, del, cond, sp, csp}, base
	case 121:
		return &wrap121{base, vr, del, cond, sp, csp}, base
	case 122:
		return &wrap122{base, gwe, del, cond, sp, csp}, base
	case 123:
		return &wrap123{base, vr, gwe, del, cond, sp, csp}, base
	case 124:
		return &wrap124{base, lst, del, cond, sp, csp}, base
	case 125:
		return &wrap125{base, vr, lst, del, cond, sp, csp}, base
	case 126:
		return &wrap126{base, gwe, lst, del, cond, sp, csp}, base
	default:
		return &wrap000{base}, base
	}
}

func (w *wrap001) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap002) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap003) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap004) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap005) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap006) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap007) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap008) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap009) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap010) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap011) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap012) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap013) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap014) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap015) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap016) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap017) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap018) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap019) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap020) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap021) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap022) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap023) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap024) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap025) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap026) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap027) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap028) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap029) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap030) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap031) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap032) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap033) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap034) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap035) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap036) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap037) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap038) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap039) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap040) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap041) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap042) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap043) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap044) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap045) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap046) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap047) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap048) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap049) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap050) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap051) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap052) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap053) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap054) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap055) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap056) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap057) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap058) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap059) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap060) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap061) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap062) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap063) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap064) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap065) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap066) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap067) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap068) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap069) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap070) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap071) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap072) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap073) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap074) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap075) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap076) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap077) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap078) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap079) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap080) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap081) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap082) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap083) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap084) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap085) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap086) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap087) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap088) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap089) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap090) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap091) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap092) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap093) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap094) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap095) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap096) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap097) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap098) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap099) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap100) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap101) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap102) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap103) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap104) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap105) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap106) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap107) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap108) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap109) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap110) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap111) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap112) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap113) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap114) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap115) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap116) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap117) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap118) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap119) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap120) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap121) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap122) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap123) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap124) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap125) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }
func (w *wrap126) UnwrapTransparentBackend() objstore.Backend { return w.Unwrap() }

// Routed ETag read forwarding lives on each unexported wrapper struct (never
// on exported *MeteredBackend) so embedding *MeteredBackend cannot promote
// them while independent Routed* interfaces work even when inner omits
// GetWithETagBackend.
func (w *fullMeteredBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *fullMeteredBackend) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *fullMeteredBackend) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap000) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap000) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap000) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap001) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap001) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap001) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap002) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap002) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap002) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap003) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap003) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap003) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap004) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap004) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap004) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap005) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap005) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap005) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap006) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap006) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap006) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap007) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap007) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap007) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap008) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap008) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap008) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap009) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap009) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap009) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap010) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap010) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap010) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap011) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap011) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap011) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap012) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap012) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap012) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap013) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap013) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap013) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap014) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap014) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap014) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap015) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap015) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap015) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap016) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap016) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap016) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap017) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap017) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap017) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap018) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap018) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap018) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap019) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap019) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap019) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap020) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap020) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap020) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap021) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap021) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap021) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap022) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap022) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap022) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap023) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap023) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap023) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap024) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap024) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap024) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap025) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap025) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap025) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap026) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap026) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap026) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap027) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap027) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap027) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap028) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap028) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap028) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap029) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap029) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap029) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap030) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap030) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap030) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap031) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap031) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap031) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap032) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap032) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap032) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap033) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap033) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap033) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap034) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap034) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap034) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap035) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap035) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap035) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap036) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap036) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap036) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap037) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap037) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap037) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap038) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap038) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap038) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap039) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap039) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap039) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap040) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap040) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap040) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap041) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap041) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap041) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap042) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap042) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap042) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap043) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap043) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap043) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap044) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap044) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap044) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap045) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap045) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap045) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap046) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap046) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap046) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap047) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap047) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap047) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap048) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap048) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap048) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap049) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap049) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap049) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap050) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap050) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap050) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap051) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap051) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap051) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap052) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap052) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap052) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap053) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap053) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap053) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap054) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap054) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap054) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap055) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap055) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap055) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap056) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap056) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap056) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap057) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap057) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap057) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap058) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap058) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap058) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap059) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap059) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap059) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap060) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap060) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap060) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap061) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap061) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap061) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap062) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap062) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap062) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap063) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap063) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap063) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap064) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap064) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap064) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap065) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap065) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap065) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap066) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap066) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap066) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap067) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap067) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap067) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap068) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap068) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap068) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap069) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap069) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap069) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap070) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap070) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap070) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap071) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap071) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap071) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap072) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap072) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap072) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap073) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap073) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap073) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap074) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap074) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap074) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap075) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap075) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap075) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap076) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap076) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap076) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap077) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap077) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap077) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap078) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap078) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap078) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap079) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap079) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap079) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap080) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap080) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap080) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap081) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap081) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap081) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap082) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap082) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap082) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap083) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap083) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap083) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap084) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap084) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap084) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap085) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap085) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap085) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap086) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap086) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap086) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap087) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap087) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap087) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap088) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap088) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap088) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap089) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap089) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap089) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap090) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap090) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap090) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap091) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap091) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap091) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap092) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap092) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap092) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap093) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap093) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap093) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap094) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap094) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap094) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap095) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap095) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap095) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap096) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap096) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap096) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap097) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap097) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap097) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap098) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap098) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap098) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap099) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap099) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap099) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap100) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap100) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap100) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap101) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap101) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap101) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap102) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap102) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap102) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap103) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap103) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap103) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap104) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap104) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap104) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap105) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap105) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap105) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap106) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap106) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap106) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap107) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap107) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap107) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap108) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap108) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap108) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap109) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap109) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap109) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap110) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap110) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap110) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap111) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap111) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap111) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap112) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap112) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap112) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap113) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap113) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap113) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap114) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap114) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap114) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap115) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap115) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap115) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap116) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap116) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap116) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap117) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap117) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap117) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap118) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap118) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap118) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap119) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap119) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap119) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap120) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap120) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap120) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap121) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap121) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap121) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap122) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap122) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap122) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap123) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap123) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap123) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap124) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap124) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap124) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap125) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap125) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap125) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}
func (w *wrap126) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.getWithETagRouted(ctx, key)
}
func (w *wrap126) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	return w.openGetWithETagRouted(ctx, key)
}
func (w *wrap126) SupportsAuthoritativeETagReads() bool {
	return w.supportsAuthoritativeETagReads()
}

func (w *fullMeteredBackend) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap000) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap001) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap002) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap003) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap004) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap005) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap006) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap007) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap008) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap009) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap010) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap011) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap012) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap013) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap014) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap015) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap016) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap017) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap018) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap019) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap020) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap021) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap022) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap023) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap024) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap025) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap026) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap027) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap028) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap029) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap030) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap031) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap032) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap033) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap034) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap035) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap036) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap037) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap038) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap039) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap040) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap041) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap042) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap043) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap044) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap045) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap046) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap047) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap048) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap049) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap050) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap051) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap052) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap053) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap054) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap055) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap056) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap057) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap058) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap059) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap060) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap061) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap062) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap063) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap064) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap065) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap066) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap067) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap068) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap069) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap070) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap071) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap072) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap073) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap074) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap075) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap076) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap077) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap078) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap079) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap080) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap081) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap082) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap083) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap084) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap085) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap086) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap087) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap088) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap089) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap090) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap091) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap092) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap093) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap094) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap095) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap096) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap097) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap098) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap099) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap100) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap101) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap102) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap103) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap104) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap105) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap106) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap107) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap108) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap109) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap110) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap111) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap112) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap113) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap114) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap115) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap116) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap117) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap118) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap119) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap120) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap121) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap122) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap123) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap124) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap125) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}
func (w *wrap126) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	return w.verifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
}

func (w *fullMeteredBackend) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap000) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap001) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap002) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap003) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap004) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap005) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap006) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap007) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap008) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap009) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap010) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap011) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap012) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap013) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap014) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap015) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap016) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap017) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap018) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap019) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap020) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap021) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap022) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap023) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap024) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap025) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap026) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap027) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap028) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap029) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap030) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap031) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap032) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap033) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap034) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap035) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap036) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap037) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap038) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap039) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap040) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap041) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap042) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap043) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap044) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap045) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap046) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap047) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap048) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap049) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap050) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap051) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap052) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap053) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap054) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap055) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap056) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap057) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap058) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap059) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap060) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap061) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap062) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap063) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap064) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap065) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap066) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap067) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap068) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap069) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap070) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap071) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap072) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap073) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap074) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap075) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap076) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap077) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap078) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap079) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap080) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap081) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap082) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap083) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap084) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap085) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap086) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap087) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap088) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap089) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap090) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap091) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap092) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap093) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap094) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap095) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap096) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap097) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap098) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap099) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap100) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap101) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap102) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap103) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap104) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap105) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap106) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap107) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap108) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap109) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap110) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap111) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap112) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap113) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap114) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap115) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap116) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap117) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap118) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap119) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap120) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap121) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap122) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap123) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap124) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap125) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}
func (w *wrap126) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return w.getRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}

// Routed conditional streaming put forwarding lives on each unexported
// wrapper struct (never on exported *MeteredBackend) so embedding
// *MeteredBackend cannot promote it while independent
// RoutedConditionalStreamingPutBackend works even when inner omits
// ConditionalStreamingPutBackend.
func (w *fullMeteredBackend) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap000) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap001) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap002) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap003) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap004) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap005) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap006) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap007) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap008) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap009) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap010) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap011) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap012) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap013) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap014) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap015) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap016) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap017) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap018) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap019) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap020) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap021) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap022) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap023) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap024) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap025) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap026) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap027) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap028) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap029) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap030) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap031) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap032) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap033) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap034) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap035) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap036) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap037) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap038) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap039) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap040) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap041) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap042) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap043) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap044) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap045) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap046) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap047) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap048) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap049) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap050) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap051) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap052) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap053) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap054) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap055) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap056) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap057) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap058) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap059) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap060) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap061) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap062) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap063) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap064) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap065) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap066) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap067) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap068) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap069) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap070) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap071) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap072) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap073) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap074) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap075) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap076) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap077) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap078) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap079) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap080) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap081) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap082) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap083) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap084) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap085) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap086) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap087) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap088) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap089) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap090) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap091) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap092) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap093) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap094) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap095) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap096) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap097) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap098) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap099) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap100) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap101) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap102) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap103) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap104) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap105) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap106) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap107) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap108) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap109) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap110) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap111) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap112) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap113) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap114) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap115) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap116) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap117) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap118) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap119) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap120) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap121) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap122) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap123) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap124) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap125) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}
func (w *wrap126) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return w.putReaderIfAbsentRouted(ctx, key, r, size, contentType)
}

// ForwardsVerifiedRange lives on each unexported wrapper struct (never on
// exported *MeteredBackend) so primarySupportsVerifiedRangeThroughTransparent
// unwraps meter wrappers to inspect the inner backend's actual verified-range
// capability (including routed-only implementations).
func (w *fullMeteredBackend) ForwardsVerifiedRange() bool { return true }
func (w *wrap000) ForwardsVerifiedRange() bool            { return true }
func (w *wrap001) ForwardsVerifiedRange() bool            { return true }
func (w *wrap002) ForwardsVerifiedRange() bool            { return true }
func (w *wrap003) ForwardsVerifiedRange() bool            { return true }
func (w *wrap004) ForwardsVerifiedRange() bool            { return true }
func (w *wrap005) ForwardsVerifiedRange() bool            { return true }
func (w *wrap006) ForwardsVerifiedRange() bool            { return true }
func (w *wrap007) ForwardsVerifiedRange() bool            { return true }
func (w *wrap008) ForwardsVerifiedRange() bool            { return true }
func (w *wrap009) ForwardsVerifiedRange() bool            { return true }
func (w *wrap010) ForwardsVerifiedRange() bool            { return true }
func (w *wrap011) ForwardsVerifiedRange() bool            { return true }
func (w *wrap012) ForwardsVerifiedRange() bool            { return true }
func (w *wrap013) ForwardsVerifiedRange() bool            { return true }
func (w *wrap014) ForwardsVerifiedRange() bool            { return true }
func (w *wrap015) ForwardsVerifiedRange() bool            { return true }
func (w *wrap016) ForwardsVerifiedRange() bool            { return true }
func (w *wrap017) ForwardsVerifiedRange() bool            { return true }
func (w *wrap018) ForwardsVerifiedRange() bool            { return true }
func (w *wrap019) ForwardsVerifiedRange() bool            { return true }
func (w *wrap020) ForwardsVerifiedRange() bool            { return true }
func (w *wrap021) ForwardsVerifiedRange() bool            { return true }
func (w *wrap022) ForwardsVerifiedRange() bool            { return true }
func (w *wrap023) ForwardsVerifiedRange() bool            { return true }
func (w *wrap024) ForwardsVerifiedRange() bool            { return true }
func (w *wrap025) ForwardsVerifiedRange() bool            { return true }
func (w *wrap026) ForwardsVerifiedRange() bool            { return true }
func (w *wrap027) ForwardsVerifiedRange() bool            { return true }
func (w *wrap028) ForwardsVerifiedRange() bool            { return true }
func (w *wrap029) ForwardsVerifiedRange() bool            { return true }
func (w *wrap030) ForwardsVerifiedRange() bool            { return true }
func (w *wrap031) ForwardsVerifiedRange() bool            { return true }
func (w *wrap032) ForwardsVerifiedRange() bool            { return true }
func (w *wrap033) ForwardsVerifiedRange() bool            { return true }
func (w *wrap034) ForwardsVerifiedRange() bool            { return true }
func (w *wrap035) ForwardsVerifiedRange() bool            { return true }
func (w *wrap036) ForwardsVerifiedRange() bool            { return true }
func (w *wrap037) ForwardsVerifiedRange() bool            { return true }
func (w *wrap038) ForwardsVerifiedRange() bool            { return true }
func (w *wrap039) ForwardsVerifiedRange() bool            { return true }
func (w *wrap040) ForwardsVerifiedRange() bool            { return true }
func (w *wrap041) ForwardsVerifiedRange() bool            { return true }
func (w *wrap042) ForwardsVerifiedRange() bool            { return true }
func (w *wrap043) ForwardsVerifiedRange() bool            { return true }
func (w *wrap044) ForwardsVerifiedRange() bool            { return true }
func (w *wrap045) ForwardsVerifiedRange() bool            { return true }
func (w *wrap046) ForwardsVerifiedRange() bool            { return true }
func (w *wrap047) ForwardsVerifiedRange() bool            { return true }
func (w *wrap048) ForwardsVerifiedRange() bool            { return true }
func (w *wrap049) ForwardsVerifiedRange() bool            { return true }
func (w *wrap050) ForwardsVerifiedRange() bool            { return true }
func (w *wrap051) ForwardsVerifiedRange() bool            { return true }
func (w *wrap052) ForwardsVerifiedRange() bool            { return true }
func (w *wrap053) ForwardsVerifiedRange() bool            { return true }
func (w *wrap054) ForwardsVerifiedRange() bool            { return true }
func (w *wrap055) ForwardsVerifiedRange() bool            { return true }
func (w *wrap056) ForwardsVerifiedRange() bool            { return true }
func (w *wrap057) ForwardsVerifiedRange() bool            { return true }
func (w *wrap058) ForwardsVerifiedRange() bool            { return true }
func (w *wrap059) ForwardsVerifiedRange() bool            { return true }
func (w *wrap060) ForwardsVerifiedRange() bool            { return true }
func (w *wrap061) ForwardsVerifiedRange() bool            { return true }
func (w *wrap062) ForwardsVerifiedRange() bool            { return true }
func (w *wrap063) ForwardsVerifiedRange() bool            { return true }
func (w *wrap064) ForwardsVerifiedRange() bool            { return true }
func (w *wrap065) ForwardsVerifiedRange() bool            { return true }
func (w *wrap066) ForwardsVerifiedRange() bool            { return true }
func (w *wrap067) ForwardsVerifiedRange() bool            { return true }
func (w *wrap068) ForwardsVerifiedRange() bool            { return true }
func (w *wrap069) ForwardsVerifiedRange() bool            { return true }
func (w *wrap070) ForwardsVerifiedRange() bool            { return true }
func (w *wrap071) ForwardsVerifiedRange() bool            { return true }
func (w *wrap072) ForwardsVerifiedRange() bool            { return true }
func (w *wrap073) ForwardsVerifiedRange() bool            { return true }
func (w *wrap074) ForwardsVerifiedRange() bool            { return true }
func (w *wrap075) ForwardsVerifiedRange() bool            { return true }
func (w *wrap076) ForwardsVerifiedRange() bool            { return true }
func (w *wrap077) ForwardsVerifiedRange() bool            { return true }
func (w *wrap078) ForwardsVerifiedRange() bool            { return true }
func (w *wrap079) ForwardsVerifiedRange() bool            { return true }
func (w *wrap080) ForwardsVerifiedRange() bool            { return true }
func (w *wrap081) ForwardsVerifiedRange() bool            { return true }
func (w *wrap082) ForwardsVerifiedRange() bool            { return true }
func (w *wrap083) ForwardsVerifiedRange() bool            { return true }
func (w *wrap084) ForwardsVerifiedRange() bool            { return true }
func (w *wrap085) ForwardsVerifiedRange() bool            { return true }
func (w *wrap086) ForwardsVerifiedRange() bool            { return true }
func (w *wrap087) ForwardsVerifiedRange() bool            { return true }
func (w *wrap088) ForwardsVerifiedRange() bool            { return true }
func (w *wrap089) ForwardsVerifiedRange() bool            { return true }
func (w *wrap090) ForwardsVerifiedRange() bool            { return true }
func (w *wrap091) ForwardsVerifiedRange() bool            { return true }
func (w *wrap092) ForwardsVerifiedRange() bool            { return true }
func (w *wrap093) ForwardsVerifiedRange() bool            { return true }
func (w *wrap094) ForwardsVerifiedRange() bool            { return true }
func (w *wrap095) ForwardsVerifiedRange() bool            { return true }
func (w *wrap096) ForwardsVerifiedRange() bool            { return true }
func (w *wrap097) ForwardsVerifiedRange() bool            { return true }
func (w *wrap098) ForwardsVerifiedRange() bool            { return true }
func (w *wrap099) ForwardsVerifiedRange() bool            { return true }
func (w *wrap100) ForwardsVerifiedRange() bool            { return true }
func (w *wrap101) ForwardsVerifiedRange() bool            { return true }
func (w *wrap102) ForwardsVerifiedRange() bool            { return true }
func (w *wrap103) ForwardsVerifiedRange() bool            { return true }
func (w *wrap104) ForwardsVerifiedRange() bool            { return true }
func (w *wrap105) ForwardsVerifiedRange() bool            { return true }
func (w *wrap106) ForwardsVerifiedRange() bool            { return true }
func (w *wrap107) ForwardsVerifiedRange() bool            { return true }
func (w *wrap108) ForwardsVerifiedRange() bool            { return true }
func (w *wrap109) ForwardsVerifiedRange() bool            { return true }
func (w *wrap110) ForwardsVerifiedRange() bool            { return true }
func (w *wrap111) ForwardsVerifiedRange() bool            { return true }
func (w *wrap112) ForwardsVerifiedRange() bool            { return true }
func (w *wrap113) ForwardsVerifiedRange() bool            { return true }
func (w *wrap114) ForwardsVerifiedRange() bool            { return true }
func (w *wrap115) ForwardsVerifiedRange() bool            { return true }
func (w *wrap116) ForwardsVerifiedRange() bool            { return true }
func (w *wrap117) ForwardsVerifiedRange() bool            { return true }
func (w *wrap118) ForwardsVerifiedRange() bool            { return true }
func (w *wrap119) ForwardsVerifiedRange() bool            { return true }
func (w *wrap120) ForwardsVerifiedRange() bool            { return true }
func (w *wrap121) ForwardsVerifiedRange() bool            { return true }
func (w *wrap122) ForwardsVerifiedRange() bool            { return true }
func (w *wrap123) ForwardsVerifiedRange() bool            { return true }
func (w *wrap124) ForwardsVerifiedRange() bool            { return true }
func (w *wrap125) ForwardsVerifiedRange() bool            { return true }
func (w *wrap126) ForwardsVerifiedRange() bool            { return true }
