// Package meter provides a zero-allocation (on the record path), per-operation
// mutex-guarded instrumentation wrapper around treedb.dev/objstore.Backend with
// capability-exact Go interface parity and estimated AWS S3 cost reporting.
package meter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"treedb.dev/objstore"
)

// Canonical operation names recorded in Snapshot.Ops.
const (
	OpPut               = "put"
	OpPutReader         = "put_reader"
	OpPutIfAbsent       = "put_if_absent"
	OpPutIfMatch        = "put_if_match"
	OpPutReaderIfAbsent = "put_reader_if_absent"
	OpGet               = "get"
	OpGetWithETag       = "get_with_etag"
	OpGetRange          = "get_range"
	OpGetRangeVerified  = "get_range_verified"
	OpStat              = "stat"
	OpList              = "list"
	OpDelete            = "delete"
)

// AWS S3 Standard (us-west-2) list pricing constants. DELETE is free.
const (
	S3StandardStorageUSDPerGiBMonth = 0.023
	S3StandardPutListUSDPer1000     = 0.005
	S3StandardGetHeadUSDPer1000     = 0.0004
	S3StandardEgressUSDPerGiB       = 0.09

	bytesPerGiB = 1024 * 1024 * 1024
)

type opID int

const (
	opPut opID = iota
	opPutReader
	opPutIfAbsent
	opPutIfMatch
	opPutReaderIfAbsent
	opGet
	opGetWithETag
	opGetRange
	opGetRangeVerified
	opStat
	opList
	opDelete
	opCount
)

var opNames = [opCount]string{
	opPut:               OpPut,
	opPutReader:         OpPutReader,
	opPutIfAbsent:       OpPutIfAbsent,
	opPutIfMatch:        OpPutIfMatch,
	opPutReaderIfAbsent: OpPutReaderIfAbsent,
	opGet:               OpGet,
	opGetWithETag:       OpGetWithETag,
	opGetRange:          OpGetRange,
	opGetRangeVerified:  OpGetRangeVerified,
	opStat:              OpStat,
	opList:              OpList,
	opDelete:            OpDelete,
}

// Meta describes non-secret identity metadata attached to a Meter.
type Meta struct {
	Provider string `json:"provider,omitempty"`
	Region   string `json:"region,omitempty"`
	Bucket   string `json:"bucket,omitempty"`
	Prefix   string `json:"prefix,omitempty"`
}

// OpStats holds cumulative counters and latency histogram buckets for one
// object-store operation.
//
// Bucket boundaries:
//   - [0]: < 10ms
//   - [1]: < 50ms
//   - [2]: < 100ms
//   - [3]: < 250ms
//   - [4]: < 1s
//   - [5]: >= 1s
type OpStats struct {
	Calls          uint64    `json:"calls"`
	Errors         uint64    `json:"errors"`
	NotFound       uint64    `json:"not_found"`
	Throttled      uint64    `json:"throttled"`
	BytesIn        uint64    `json:"bytes_in"`
	BytesOut       uint64    `json:"bytes_out"`
	TotalLatencyMs uint64    `json:"total_latency_ms"`
	Buckets        [6]uint64 `json:"buckets"`
}

// CostEstimate breaks down estimated AWS S3 Standard (us-west-2) cost.
type CostEstimate struct {
	StorageMonthlyPerGB float64 `json:"storage_monthly_per_gb"`
	StorageMonthlyUSD   float64 `json:"storage_monthly_usd"`
	PutListRequestsUSD  float64 `json:"put_list_requests_usd"`
	GetHeadRequestsUSD  float64 `json:"get_head_requests_usd"`
	EgressUSD           float64 `json:"egress_usd"`
	TotalEstimatedUSD   float64 `json:"total_estimated_usd"`
}

// Snapshot is an immutable point-in-time view of a Meter's counters.
type Snapshot struct {
	Provider       string             `json:"provider,omitempty"`
	Region         string             `json:"region,omitempty"`
	Bucket         string             `json:"bucket,omitempty"`
	Prefix         string             `json:"prefix,omitempty"`
	UptimeSec      float64            `json:"uptime_sec"`
	Ops            map[string]OpStats `json:"ops"`
	TotalCalls     uint64             `json:"total_calls"`
	TotalErrors    uint64             `json:"total_errors"`
	TotalNotFound  uint64             `json:"total_not_found"`
	TotalThrottled uint64             `json:"total_throttled"`
	TotalBytesUp   uint64             `json:"total_bytes_up"`
	TotalBytesDown uint64             `json:"total_bytes_down"`
	WireMetered    bool               `json:"wire_metered,omitempty"`
	// HTTPPutListAttempts and HTTPGetHeadAttempts count delegated RoundTrip
	// calls by request class regardless of response status or error. Retries
	// internal to the underlying http.RoundTripper are outside this wrapper's
	// visibility.
	HTTPPutListAttempts uint64 `json:"http_put_list_attempts,omitempty"`
	HTTPGetHeadAttempts uint64 `json:"http_get_head_attempts,omitempty"`
	// HTTPPutListBillable and HTTPGetHeadBillable count provider responses
	// billable under AWS S3 rules (HTTP status < 500) and drive
	// EstimateCostUSD when WireMetered is true.
	HTTPPutListBillable   uint64 `json:"http_put_list_billable,omitempty"`
	HTTPGetHeadBillable   uint64 `json:"http_get_head_billable,omitempty"`
	HTTPThrottledAttempts uint64 `json:"http_throttled_attempts,omitempty"`
	HTTPTransportErrors   uint64 `json:"http_transport_errors,omitempty"`
	// HTTPBytesOut counts wire response body bytes read directly from the
	// transport (excluding responses flagged resp.Uncompressed as already
	// decompressed by the transport). Custom http.RoundTrippers that perform
	// transparent decompression must set resp.Uncompressed = true.
	HTTPBytesOut uint64 `json:"http_bytes_out,omitempty"`
	// HTTPBodyBytesRead counts all response body bytes read after transport
	// processing (including bodies with resp.Uncompressed == true).
	HTTPBodyBytesRead uint64 `json:"http_body_bytes_read,omitempty"`
	// HTTPUnmeteredBodyBytesRead counts body bytes read without a matching
	// wire-byte measurement (resp.Uncompressed == true), keeping Delta
	// completeness accurate even when a baseline snapshot is taken after
	// RoundTrip returned and before the decoded body is read.
	HTTPUnmeteredBodyBytesRead uint64 `json:"http_unmetered_body_bytes_read,omitempty"`
	// HTTPBytesOutIncomplete counts responses whose wire egress could not be
	// measured completely (e.g. resp.Uncompressed == true, body read error, or
	// closed before EOF such as ignored Range responses).
	HTTPBytesOutIncomplete        uint64  `json:"http_bytes_out_incomplete,omitempty"`
	EgressEstimateIncomplete      bool    `json:"egress_estimate_incomplete,omitempty"`
	VerificationStatCalls         uint64  `json:"verification_stat_calls,omitempty"`
	VerificationRangeCalls        uint64  `json:"verification_range_calls,omitempty"`
	VerificationBytesDown         uint64  `json:"verification_bytes_down,omitempty"`
	VerificationCreditedCalls     uint64  `json:"verification_credited_calls,omitempty"`
	VerificationCreditedBytesDown uint64  `json:"verification_credited_bytes_down,omitempty"`
	EstimatedCostUSD              float64 `json:"estimated_cost_usd"`
}

type opCounters struct {
	mu    sync.Mutex
	stats OpStats
}

type httpCounters struct {
	putListAttempts    uint64
	getHeadAttempts    uint64
	putListBillable    uint64
	getHeadBillable    uint64
	throttledAttempts  uint64
	transportErrors    uint64
	bytesOut           uint64
	bodyBytesRead      uint64
	unmeteredBodyBytes uint64
	bytesOutIncomplete uint64
}

type verifyCounters struct {
	statCalls     uint64
	rangeCalls    uint64
	bytesDown     uint64
	creditedCalls uint64
	creditedBytes uint64
}

// Meter tracks per-operation coherent request, byte, error, throttle, and
// latency metrics for an objstore.Backend.
type Meter struct {
	meta        Meta
	startedAt   time.Time
	wireMetered bool
	ops         [opCount]opCounters
	httpMu      sync.Mutex
	http        httpCounters
	verifyMu    sync.Mutex
	verify      verifyCounters
}

// NewMeter constructs a new Meter with the given non-secret metadata.
func NewMeter(meta Meta) *Meter {
	return &Meter{
		meta:      meta,
		startedAt: time.Now(),
	}
}

// Meta returns the immutable metadata attached to m.
func (m *Meter) Meta() Meta {
	if m == nil {
		return Meta{}
	}
	return m.meta
}

func latencyBucket(d time.Duration) int {
	switch {
	case d < 10*time.Millisecond:
		return 0
	case d < 50*time.Millisecond:
		return 1
	case d < 100*time.Millisecond:
		return 2
	case d < 250*time.Millisecond:
		return 3
	case d < time.Second:
		return 4
	default:
		return 5
	}
}

func (m *Meter) record(op opID, bytesIn, bytesOut uint64, dur time.Duration, err error) {
	if m == nil || op < 0 || op >= opCount {
		return
	}
	if dur < 0 {
		dur = 0
	}
	ms := uint64(dur / time.Millisecond)
	bkt := latencyBucket(dur)
	isNF := err != nil && errors.Is(err, objstore.ErrNotFound)
	isErr := err != nil && !isNF
	isThrot := isErr && isThrottleError(err)

	c := &m.ops[op]
	c.mu.Lock()
	c.stats.Calls++
	c.stats.BytesIn += bytesIn
	c.stats.BytesOut += bytesOut
	c.stats.TotalLatencyMs += ms
	c.stats.Buckets[bkt]++
	if isNF {
		c.stats.NotFound++
	} else if isErr {
		c.stats.Errors++
		if isThrot {
			c.stats.Throttled++
		}
	}
	c.mu.Unlock()
}

// Snapshot returns a point-in-time Snapshot of m. Each operation's counters
// and latency histogram buckets are captured atomically under that operation's
// mutex so Calls == sum(Buckets) and Errors + NotFound <= Calls always hold.
func (m *Meter) Snapshot() Snapshot {
	if m == nil {
		return Snapshot{Ops: make(map[string]OpStats)}
	}
	uptime := time.Since(m.startedAt).Seconds()
	if uptime < 0 {
		uptime = 0
	}
	snap := Snapshot{
		Provider:  m.meta.Provider,
		Region:    m.meta.Region,
		Bucket:    m.meta.Bucket,
		Prefix:    m.meta.Prefix,
		UptimeSec: uptime,
		Ops:       make(map[string]OpStats, opCount),
	}
	for i := 0; i < int(opCount); i++ {
		c := &m.ops[i]
		c.mu.Lock()
		st := c.stats
		c.mu.Unlock()
		snap.Ops[opNames[i]] = st
		snap.TotalCalls += st.Calls
		snap.TotalErrors += st.Errors
		snap.TotalNotFound += st.NotFound
		snap.TotalThrottled += st.Throttled
		snap.TotalBytesUp += st.BytesIn
		snap.TotalBytesDown += st.BytesOut
	}
	m.httpMu.Lock()
	hc := m.http
	m.httpMu.Unlock()
	snap.WireMetered = m.wireMetered
	snap.HTTPPutListAttempts = hc.putListAttempts
	snap.HTTPGetHeadAttempts = hc.getHeadAttempts
	snap.HTTPPutListBillable = hc.putListBillable
	snap.HTTPGetHeadBillable = hc.getHeadBillable
	snap.HTTPThrottledAttempts = hc.throttledAttempts
	snap.HTTPTransportErrors = hc.transportErrors
	snap.HTTPBytesOut = hc.bytesOut
	snap.HTTPBodyBytesRead = hc.bodyBytesRead
	snap.HTTPUnmeteredBodyBytesRead = hc.unmeteredBodyBytes
	snap.HTTPBytesOutIncomplete = hc.bytesOutIncomplete
	snap.EgressEstimateIncomplete = snap.HTTPBytesOutIncomplete > 0 || snap.HTTPUnmeteredBodyBytesRead > 0
	m.verifyMu.Lock()
	vc := m.verify
	m.verifyMu.Unlock()
	snap.VerificationStatCalls = vc.statCalls
	snap.VerificationRangeCalls = vc.rangeCalls
	snap.VerificationBytesDown = vc.bytesDown
	snap.VerificationCreditedCalls = vc.creditedCalls
	snap.VerificationCreditedBytesDown = vc.creditedBytes
	snap.EstimatedCostUSD = EstimateCostUSD(snap, 0).TotalEstimatedUSD
	return snap
}

func subU64(a, b uint64) uint64 {
	if a >= b {
		return a - b
	}
	return 0
}

// Delta returns the counter difference between the current snapshot and prev,
// saturating at zero if prev is ahead of the current counters.
func (m *Meter) Delta(prev Snapshot) Snapshot {
	cur := m.Snapshot()
	uptime := cur.UptimeSec - prev.UptimeSec
	if uptime < 0 {
		uptime = 0
	}
	delta := Snapshot{
		Provider:  cur.Provider,
		Region:    cur.Region,
		Bucket:    cur.Bucket,
		Prefix:    cur.Prefix,
		UptimeSec: uptime,
		Ops:       make(map[string]OpStats, opCount),
	}
	for _, name := range opNames {
		c := cur.Ops[name]
		p := prev.Ops[name]
		st := OpStats{
			Calls:          subU64(c.Calls, p.Calls),
			Errors:         subU64(c.Errors, p.Errors),
			NotFound:       subU64(c.NotFound, p.NotFound),
			Throttled:      subU64(c.Throttled, p.Throttled),
			BytesIn:        subU64(c.BytesIn, p.BytesIn),
			BytesOut:       subU64(c.BytesOut, p.BytesOut),
			TotalLatencyMs: subU64(c.TotalLatencyMs, p.TotalLatencyMs),
		}
		for b := range st.Buckets {
			st.Buckets[b] = subU64(c.Buckets[b], p.Buckets[b])
		}
		delta.Ops[name] = st
		delta.TotalCalls += st.Calls
		delta.TotalErrors += st.Errors
		delta.TotalNotFound += st.NotFound
		delta.TotalThrottled += st.Throttled
		delta.TotalBytesUp += st.BytesIn
		delta.TotalBytesDown += st.BytesOut
	}
	delta.WireMetered = cur.WireMetered
	delta.HTTPPutListAttempts = subU64(cur.HTTPPutListAttempts, prev.HTTPPutListAttempts)
	delta.HTTPGetHeadAttempts = subU64(cur.HTTPGetHeadAttempts, prev.HTTPGetHeadAttempts)
	delta.HTTPPutListBillable = subU64(cur.HTTPPutListBillable, prev.HTTPPutListBillable)
	delta.HTTPGetHeadBillable = subU64(cur.HTTPGetHeadBillable, prev.HTTPGetHeadBillable)
	delta.HTTPThrottledAttempts = subU64(cur.HTTPThrottledAttempts, prev.HTTPThrottledAttempts)
	delta.HTTPTransportErrors = subU64(cur.HTTPTransportErrors, prev.HTTPTransportErrors)
	delta.HTTPBytesOut = subU64(cur.HTTPBytesOut, prev.HTTPBytesOut)
	delta.HTTPBodyBytesRead = subU64(cur.HTTPBodyBytesRead, prev.HTTPBodyBytesRead)
	delta.HTTPUnmeteredBodyBytesRead = subU64(cur.HTTPUnmeteredBodyBytesRead, prev.HTTPUnmeteredBodyBytesRead)
	delta.HTTPBytesOutIncomplete = subU64(cur.HTTPBytesOutIncomplete, prev.HTTPBytesOutIncomplete)
	delta.EgressEstimateIncomplete = delta.HTTPBytesOutIncomplete > 0 || delta.HTTPUnmeteredBodyBytesRead > 0
	delta.VerificationStatCalls = subU64(cur.VerificationStatCalls, prev.VerificationStatCalls)
	delta.VerificationRangeCalls = subU64(cur.VerificationRangeCalls, prev.VerificationRangeCalls)
	delta.VerificationBytesDown = subU64(cur.VerificationBytesDown, prev.VerificationBytesDown)
	delta.VerificationCreditedCalls = subU64(cur.VerificationCreditedCalls, prev.VerificationCreditedCalls)
	delta.VerificationCreditedBytesDown = subU64(cur.VerificationCreditedBytesDown, prev.VerificationCreditedBytesDown)
	delta.EstimatedCostUSD = EstimateCostUSD(delta, 0).TotalEstimatedUSD
	return delta
}

// EstimateCostUSD computes estimated AWS S3 Standard (us-west-2) cost for the
// request/egress volume in snap and the given storedBytes. When wire HTTP
// attempt counters are populated (via NewProviderMeteredBackend), billing uses
// exact wire attempts instead of logical Backend call counts.
func EstimateCostUSD(snap Snapshot, storedBytes int64) CostEstimate {
	var storageUSD float64
	if storedBytes > 0 {
		storageUSD = (float64(storedBytes) / bytesPerGiB) * S3StandardStorageUSDPerGiBMonth
	}

	var putListCalls uint64
	var getHeadCalls uint64
	wireActive := snap.WireMetered || snap.HTTPPutListBillable > 0 || snap.HTTPGetHeadBillable > 0
	if wireActive {
		putListCalls = snap.HTTPPutListBillable
		getHeadCalls = snap.HTTPGetHeadBillable
	} else {
		for op, st := range snap.Ops {
			switch op {
			case OpPut, OpPutReader, OpPutIfAbsent, OpPutIfMatch, OpPutReaderIfAbsent, OpList:
				putListCalls += st.Calls
			case OpGet, OpGetWithETag, OpGetRange, OpGetRangeVerified, OpStat:
				getHeadCalls += st.Calls
			case OpDelete:
				// DELETE requests are free on S3.
			}
		}
		verifyCalls := snap.VerificationStatCalls + snap.VerificationRangeCalls
		if verifyCalls > snap.VerificationCreditedCalls {
			getHeadCalls += verifyCalls - snap.VerificationCreditedCalls
		}
	}

	putListUSD := (float64(putListCalls) / 1000.0) * S3StandardPutListUSDPer1000
	getHeadUSD := (float64(getHeadCalls) / 1000.0) * S3StandardGetHeadUSDPer1000
	egressBytes := snap.TotalBytesDown
	if snap.WireMetered {
		egressBytes = snap.HTTPBytesOut
	} else if snap.VerificationBytesDown > snap.VerificationCreditedBytesDown {
		egressBytes += snap.VerificationBytesDown - snap.VerificationCreditedBytesDown
	}
	egressUSD := (float64(egressBytes) / bytesPerGiB) * S3StandardEgressUSDPerGiB

	return CostEstimate{
		StorageMonthlyPerGB: S3StandardStorageUSDPerGiBMonth,
		StorageMonthlyUSD:   storageUSD,
		PutListRequestsUSD:  putListUSD,
		GetHeadRequestsUSD:  getHeadUSD,
		EgressUSD:           egressUSD,
		TotalEstimatedUSD:   storageUSD + putListUSD + getHeadUSD + egressUSD,
	}
}

type httpStatusCoder interface {
	HTTPStatusCode() int
}

type statusCoder interface {
	StatusCode() int
}

func isThrottleStatus(code int) bool {
	return code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable
}

func stripFSPathError(err error) error {
	for depth := 0; depth < 16 && err != nil; depth++ {
		var pe *fs.PathError
		if errors.As(err, &pe) && pe.Err != nil {
			err = pe.Err
			continue
		}
		var le *os.LinkError
		if errors.As(err, &le) && le.Err != nil {
			err = le.Err
			continue
		}
		break
	}
	return err
}

func isThrottleError(err error) bool {
	if err == nil {
		return false
	}
	var hsc httpStatusCoder
	if errors.As(err, &hsc) {
		return isThrottleStatus(hsc.HTTPStatusCode())
	}
	var sc statusCoder
	if errors.As(err, &sc) {
		return isThrottleStatus(sc.StatusCode())
	}

	textErr := stripFSPathError(err)
	sanitized := strings.ToLower(stripQuotedValues(textErr.Error()))
	if hasThrottleHTTPStatus(sanitized) {
		return true
	}
	return strings.Contains(sanitized, "slowdown") ||
		strings.Contains(sanitized, "slow down") ||
		strings.Contains(sanitized, "throttl") ||
		strings.Contains(sanitized, "too many requests") ||
		strings.Contains(sanitized, "service unavailable")
}

// stripQuotedValues removes double-quoted segments (such as object keys and
// ETags formatted with %q in objstore errors) so digits or words inside keys
// never trigger throttle classification. Quoted values immediately following a
// "code" token (e.g. Code: "SlowDown") are preserved.
func stripQuotedValues(s string) string {
	if !strings.ContainsRune(s, '"') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	i := 0
	for i < len(s) {
		if s[i] != '"' {
			b.WriteByte(s[i])
			i++
			continue
		}
		keep := isPrecededByCodeToken(s[:i])
		start := i
		i++
		for i < len(s) {
			if s[i] == '\\' && i+1 < len(s) {
				i += 2
				continue
			}
			if s[i] == '"' {
				i++
				break
			}
			i++
		}
		if keep {
			b.WriteString(s[start:i])
		} else {
			b.WriteByte(' ')
		}
	}
	return b.String()
}

func isPrecededByCodeToken(prefix string) bool {
	end := len(prefix)
	for end > 0 && (prefix[end-1] == ' ' || prefix[end-1] == '\t' || prefix[end-1] == ':' || prefix[end-1] == '=') {
		end--
	}
	start := end
	for start > 0 && ((prefix[start-1] >= 'a' && prefix[start-1] <= 'z') || (prefix[start-1] >= 'A' && prefix[start-1] <= 'Z')) {
		start--
	}
	return strings.EqualFold(prefix[start:end], "code")
}

func hasThrottleHTTPStatus(lower string) bool {
	for _, prefix := range []string{"status ", "status=", "status:", "http ", "got "} {
		if matchStatusPrefix(lower, prefix) {
			return true
		}
	}
	// Match HTTP/<version> <code> (e.g. "http/1.1 503", "http/2 429").
	search := 0
	for {
		idx := strings.Index(lower[search:], "http/")
		if idx < 0 {
			return false
		}
		pos := search + idx + len("http/")
		verStart := pos
		for pos < len(lower) && (isASCIIDigit(lower[pos]) || lower[pos] == '.') {
			pos++
		}
		if pos > verStart && pos < len(lower) && lower[pos] == ' ' {
			if code, ok := parseStatusCodeAt(lower, pos+1); ok && isThrottleStatus(code) {
				return true
			}
		}
		search = verStart
	}
}

func isASCIIAlphaNum(b byte) bool {
	return isASCIIDigit(b) || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func matchStatusPrefix(lower, prefix string) bool {
	search := 0
	for {
		idx := strings.Index(lower[search:], prefix)
		if idx < 0 {
			return false
		}
		absIdx := search + idx
		pos := absIdx + len(prefix)
		if prefix == "got " && absIdx > 0 && isASCIIAlphaNum(lower[absIdx-1]) {
			search = pos
			continue
		}
		if code, ok := parseStatusCodeAt(lower, pos); ok && isThrottleStatus(code) {
			if prefix == "got " {
				after := pos
				for after < len(lower) && lower[after] == ' ' {
					after++
				}
				after += 3
				if strings.HasPrefix(lower[after:], " byte") {
					search = pos
					continue
				}
			}
			return true
		}
		search = pos
	}
}

func parseStatusCodeAt(s string, pos int) (int, bool) {
	for pos < len(s) && s[pos] == ' ' {
		pos++
	}
	if pos+3 > len(s) {
		return 0, false
	}
	val := 0
	n := 0
	for pos < len(s) && isASCIIDigit(s[pos]) {
		val = val*10 + int(s[pos]-'0')
		pos++
		n++
		if n > 3 {
			return 0, false
		}
	}
	if n != 3 {
		return 0, false
	}
	return val, true
}

func isASCIIDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

// MeteredBackend wraps only the 4 base objstore.Backend methods (Put, Get,
// GetRange, Stat) plus Unwrap, Snapshot, and Delta. Call WrapBackend so the
// returned objstore.Backend statically matches the exact optional-interface
// subset implemented by inner and carries transparent-unwrap opt-in without
// exposing UnwrapTransparentBackend to outer types that embed *MeteredBackend.
// WrapBackend counts logical objstore.Backend calls; use
// NewProviderMeteredBackend to also track wire HTTP attempts and throttled
// responses across retries and redirects.
type MeteredBackend struct {
	inner objstore.Backend
	meter *Meter
}

// Unwrap returns the wrapped inner objstore.Backend.
func (b *MeteredBackend) Unwrap() objstore.Backend {
	if b == nil {
		return nil
	}
	return b.inner
}

// Snapshot returns a point-in-time Snapshot of the meter counters.
func (b *MeteredBackend) Snapshot() Snapshot {
	if b == nil {
		return Snapshot{Ops: make(map[string]OpStats)}
	}
	return b.meter.Snapshot()
}

// Delta returns the counter difference since prev.
func (b *MeteredBackend) Delta(prev Snapshot) Snapshot {
	if b == nil {
		return Snapshot{Ops: make(map[string]OpStats)}
	}
	return b.meter.Delta(prev)
}

// Put delegates to inner.Put and records latency, bytes uploaded, and outcome.
func (b *MeteredBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	start := time.Now()
	err := b.inner.Put(ctx, key, data, contentType)
	var bytesIn uint64
	if err == nil {
		bytesIn = uint64(len(data))
	}
	b.meter.record(opPut, bytesIn, 0, time.Since(start), err)
	return err
}

// Get delegates to inner.Get and records latency, bytes downloaded, and outcome.
func (b *MeteredBackend) Get(ctx context.Context, key string) ([]byte, error) {
	start := time.Now()
	data, err := b.inner.Get(ctx, key)
	b.meter.record(opGet, 0, uint64(len(data)), time.Since(start), err)
	return data, err
}

// GetRange delegates to inner.GetRange and records latency, bytes downloaded, and outcome.
func (b *MeteredBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	start := time.Now()
	data, err := b.inner.GetRange(ctx, key, offset, length)
	b.meter.record(opGetRange, 0, uint64(len(data)), time.Since(start), err)
	return data, err
}

// Stat delegates to inner.Stat and records latency and outcome.
func (b *MeteredBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	start := time.Now()
	meta, err := b.inner.Stat(ctx, key)
	b.meter.record(opStat, 0, 0, time.Since(start), err)
	return meta, err
}

type capVerifiedRange struct {
	vr      objstore.VerifiedRangeBackend
	vrMeter *Meter
}

func (c capVerifiedRange) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	start := time.Now()
	rr, err := c.vr.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
	c.vrMeter.record(opGetRangeVerified, 0, uint64(len(rr.Data)), time.Since(start), err)
	return rr, err
}

type capGetWithETag struct {
	gwe      objstore.GetWithETagBackend
	gweMeter *Meter
}

func (c capGetWithETag) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	start := time.Now()
	data, etag, err := c.gwe.GetWithETag(ctx, key)
	c.gweMeter.record(opGetWithETag, 0, uint64(len(data)), time.Since(start), err)
	return data, etag, err
}

type meteredGetReadCloser struct {
	rc    io.ReadCloser
	meter *Meter
	start time.Time
	n     atomic.Int64
	mu    sync.Mutex
	err   error
	once  sync.Once
}

func (r *meteredGetReadCloser) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	if n > 0 {
		r.n.Add(int64(n))
	}
	if err != nil && err != io.EOF {
		r.mu.Lock()
		if r.err == nil {
			r.err = err
		}
		r.mu.Unlock()
	}
	return n, err
}

func (r *meteredGetReadCloser) Close() error {
	closeErr := r.rc.Close()
	r.once.Do(func() {
		r.mu.Lock()
		recErr := r.err
		r.mu.Unlock()
		if recErr == nil {
			recErr = closeErr
		}
		var out uint64
		if n := r.n.Load(); n > 0 {
			out = uint64(n)
		}
		r.meter.record(opGetWithETag, 0, out, time.Since(r.start), recErr)
	})
	return closeErr
}

var testOpenFSStreamHook func()

// verifyObjectSHA256Routed is invoked only by the unexported wrapper structs
// returned by WrapBackend (never promoted when a caller embeds
// *MeteredBackend). It forwards objstore.RoutedSinglePassVerifier or concrete
// *objstore.HTTPBackend or concrete *objstore.FSBackend (never promoted
// FSBackend.VerifyObjectSHA256 on custom key-rewriting wrappers) so
// verification runs in one bounded pass with zero pre-hash TOCTOU and meters
// exact bytes read (0 on Content-Length/size mismatch).
func (b *MeteredBackend) verifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	if rspv, ok := b.inner.(objstore.RoutedSinglePassVerifier); ok {
		start := time.Now()
		etag, n, err := rspv.VerifyObjectSHA256Routed(ctx, key, expectedSize, expectedSHA)
		if !errors.Is(err, errors.ErrUnsupported) {
			var out uint64
			if n > 0 {
				out = uint64(n)
			}
			b.meter.record(opGetWithETag, 0, out, time.Since(start), err)
		}
		return etag, n, err
	}
	if hb, ok := b.inner.(*objstore.HTTPBackend); ok {
		start := time.Now()
		etag, n, err := hb.VerifyObjectSHA256(ctx, key, expectedSize, expectedSHA)
		if !errors.Is(err, errors.ErrUnsupported) {
			var out uint64
			if n > 0 {
				out = uint64(n)
			}
			b.meter.record(opGetWithETag, 0, out, time.Since(start), err)
		}
		return etag, n, err
	}
	if fsb, ok := b.inner.(*objstore.FSBackend); ok {
		if testOpenFSStreamHook != nil {
			testOpenFSStreamHook()
		}
		start := time.Now()
		etag, n, err := fsb.VerifyObjectSHA256(ctx, key, expectedSize, expectedSHA)
		if !errors.Is(err, errors.ErrUnsupported) {
			var out uint64
			if n > 0 {
				out = uint64(n)
			}
			b.meter.record(opGetWithETag, 0, out, time.Since(start), err)
		}
		return etag, n, err
	}
	return "", 0, errors.ErrUnsupported
}

// getWithETagRouted is invoked only by the unexported wrapper structs returned
// by WrapBackend (never promoted when a caller embeds *MeteredBackend). It
// independently checks RoutedGetWithETagBackend even when inner does not
// implement GetWithETagBackend, and falls back to built-in GetWithETag.
func (b *MeteredBackend) supportsAuthoritativeETagReads() bool {
	if b == nil || b.inner == nil {
		return false
	}
	return objstore.SupportsAuthoritativeETagReads(b.inner)
}

func (b *MeteredBackend) getWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	if rgwe, ok := b.inner.(objstore.RoutedGetWithETagBackend); ok {
		start := time.Now()
		data, etag, err := rgwe.GetWithETagRouted(ctx, key)
		if !errors.Is(err, errors.ErrUnsupported) {
			b.meter.record(opGetWithETag, 0, uint64(len(data)), time.Since(start), err)
		}
		return data, etag, err
	}
	switch v := b.inner.(type) {
	case *objstore.HTTPBackend, *objstore.FSBackend, *objstore.MemoryBackend:
		gwe := v.(objstore.GetWithETagBackend)
		start := time.Now()
		data, etag, err := gwe.GetWithETag(ctx, key)
		b.meter.record(opGetWithETag, 0, uint64(len(data)), time.Since(start), err)
		return data, etag, err
	default:
		return nil, "", errors.ErrUnsupported
	}
}

// getRangeVerifiedRouted is invoked only by the unexported wrapper structs
// returned by WrapBackend (never promoted when a caller embeds
// *MeteredBackend). It forwards objstore.RoutedVerifiedRangeBackend or
// built-in *HTTPBackend/*FSBackend/*MemoryBackend verified range reads so
// staging can pin a strong ETag from 206 responses when a full GET omits one.
func (b *MeteredBackend) getRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	if rvr, ok := b.inner.(objstore.RoutedVerifiedRangeBackend); ok {
		start := time.Now()
		rr, err := rvr.GetRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
		if !errors.Is(err, errors.ErrUnsupported) {
			b.meter.record(opGetRangeVerified, 0, uint64(len(rr.Data)), time.Since(start), err)
			return rr, err
		}
	}
	if sv, ok := b.inner.(objstore.SelfVerifyingRangeBackend); ok && sv.SelfVerifiesRange() {
		if vr, hasVR := b.inner.(objstore.VerifiedRangeBackend); hasVR {
			start := time.Now()
			rr, err := vr.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
			if !errors.Is(err, errors.ErrUnsupported) {
				b.meter.record(opGetRangeVerified, 0, uint64(len(rr.Data)), time.Since(start), err)
			}
			return rr, err
		}
	}
	switch v := b.inner.(type) {
	case *objstore.HTTPBackend, *objstore.FSBackend, *objstore.MemoryBackend:
		vr := v.(objstore.VerifiedRangeBackend)
		start := time.Now()
		rr, err := vr.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
		b.meter.record(opGetRangeVerified, 0, uint64(len(rr.Data)), time.Since(start), err)
		return rr, err
	default:
		return objstore.RangeResponse{}, errors.ErrUnsupported
	}
}

// openGetWithETagRouted is invoked only by the unexported wrapper structs
// returned by WrapBackend (never promoted when a caller embeds
// *MeteredBackend). It independently checks RoutedStreamGetWithETagBackend and
// streams concrete *objstore.HTTPBackend, *objstore.FSBackend, and
// *objstore.MemoryBackend via OpenGetWithETag without buffering or draining on
// early close.
func (b *MeteredBackend) openGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	if rs, ok := b.inner.(objstore.RoutedStreamGetWithETagBackend); ok {
		start := time.Now()
		rc, etag, err := rs.OpenGetWithETagRouted(ctx, key)
		if err != nil {
			if !errors.Is(err, errors.ErrUnsupported) {
				b.meter.record(opGetWithETag, 0, 0, time.Since(start), err)
			}
			return nil, "", err
		}
		if rc == nil {
			err := errors.New("objstore/meter: streaming verification reader is nil")
			b.meter.record(opGetWithETag, 0, 0, time.Since(start), err)
			return nil, "", err
		}
		return &meteredGetReadCloser{rc: rc, meter: b.meter, start: start}, etag, nil
	}
	switch v := b.inner.(type) {
	case *objstore.HTTPBackend:
		start := time.Now()
		rc, etag, err := v.OpenGetWithETag(ctx, key)
		if err != nil {
			b.meter.record(opGetWithETag, 0, 0, time.Since(start), err)
			return nil, "", err
		}
		return &meteredGetReadCloser{rc: rc, meter: b.meter, start: start}, etag, nil
	case *objstore.FSBackend:
		if testOpenFSStreamHook != nil {
			testOpenFSStreamHook()
		}
		start := time.Now()
		rc, etag, err := v.OpenGetWithETag(ctx, key)
		if err != nil {
			b.meter.record(opGetWithETag, 0, 0, time.Since(start), err)
			return nil, "", err
		}
		return &meteredGetReadCloser{rc: rc, meter: b.meter, start: start}, etag, nil
	case *objstore.MemoryBackend:
		start := time.Now()
		rc, etag, err := v.OpenGetWithETag(ctx, key)
		if err != nil {
			b.meter.record(opGetWithETag, 0, 0, time.Since(start), err)
			return nil, "", err
		}
		return &meteredGetReadCloser{rc: rc, meter: b.meter, start: start}, etag, nil
	}
	return nil, "", errors.ErrUnsupported
}

type capList struct {
	lst      objstore.ListBackend
	lstMeter *Meter
}

func (c capList) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	start := time.Now()
	page, err := c.lst.List(ctx, prefix, cursor, maxKeys)
	c.lstMeter.record(opList, 0, 0, time.Since(start), err)
	return page, err
}

type capDelete struct {
	del      objstore.DeleteBackend
	delMeter *Meter
}

func (c capDelete) Delete(ctx context.Context, key string) error {
	start := time.Now()
	err := c.del.Delete(ctx, key)
	c.delMeter.record(opDelete, 0, 0, time.Since(start), err)
	return err
}

type capConditional struct {
	cond      objstore.ConditionalBackend
	condMeter *Meter
}

func (c capConditional) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	start := time.Now()
	etag, err := c.cond.PutIfAbsent(ctx, key, data, contentType)
	var bytesIn uint64
	if err == nil || errors.Is(err, objstore.ErrConditionalPutMissingETag) {
		bytesIn = uint64(len(data))
	}
	c.condMeter.record(opPutIfAbsent, bytesIn, 0, time.Since(start), err)
	return etag, err
}

func (c capConditional) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	start := time.Now()
	etag, err := c.cond.PutIfMatch(ctx, key, data, contentType, expectedETag)
	var bytesIn uint64
	if err == nil || errors.Is(err, objstore.ErrConditionalPutMissingETag) {
		bytesIn = uint64(len(data))
	}
	c.condMeter.record(opPutIfMatch, bytesIn, 0, time.Since(start), err)
	return etag, err
}

// readerCounter tracks bytes read from an io.Reader passed to PutReader.
//
// Plain non-seekable readers count total bytes returned by Read. Readers that
// implement io.Seeker and/or io.ReaderAt preserve those exact interfaces (and
// never advertise interfaces the input lacks) so HTTPBackend.PutReader can
// pre-hash and install req.GetBody for retries and same-origin 307/308
// redirects. For positional/seekable readers, bytesRead reports the high-water
// span read past the initial cursor (or [minOffset, maxEnd) for non-seekable
// ReaderAt) so SigV4 pre-hashing, rewinds, and redirect/retry replays do not
// double-count bytes.
type countingReader struct {
	r io.Reader
	n atomic.Int64
}

func (cr *countingReader) Read(p []byte) (int, error) {
	n, err := cr.r.Read(p)
	if n > 0 {
		cr.n.Add(int64(n))
	}
	return n, err
}

func (cr *countingReader) bytesRead() uint64 {
	if n := cr.n.Load(); n > 0 {
		return uint64(n)
	}
	return 0
}

type byteCounter interface {
	bytesRead() uint64
}

type seekSpanCounter struct {
	mu        sync.Mutex
	hasBase   bool
	baseOff   int64
	curOff    int64
	highWater int64
	seqBytes  int64
	hasAt     bool
	minAtOff  int64
	maxAtEnd  int64
}

func newSeekSpanCounter() *seekSpanCounter {
	return &seekSpanCounter{}
}

func (sc *seekSpanCounter) recordRead(n int) {
	if n <= 0 {
		return
	}
	sc.mu.Lock()
	if sc.hasBase {
		sc.curOff += int64(n)
		if sc.curOff > sc.highWater {
			sc.highWater = sc.curOff
		}
	} else {
		sc.seqBytes += int64(n)
	}
	sc.mu.Unlock()
}

func (sc *seekSpanCounter) recordSeek(offset, pos int64, whence int) {
	sc.mu.Lock()
	if !sc.hasBase {
		// Initialize lazily from the backend's own cursor seek so WrapBackend
		// never probes Seek on zero-length or already-canceled uploads. Ignore
		// SeekEnd probes when establishing the base cursor offset.
		if whence != io.SeekEnd {
			base := pos
			if whence == io.SeekCurrent {
				// Account for reads issued before the first Seek(offset, SeekCurrent)
				// so baseOff reflects the initial reader position.
				base = pos - offset - sc.seqBytes
				if base < 0 {
					base = 0
				}
			}
			sc.hasBase = true
			sc.baseOff = base
			sc.curOff = pos
			sc.highWater = pos
			if candidate := base + sc.seqBytes; candidate > sc.highWater {
				sc.highWater = candidate
			}
		}
	} else {
		sc.curOff = pos
	}
	sc.mu.Unlock()
}

func (sc *seekSpanCounter) recordReadAt(off int64, n int) {
	if n <= 0 {
		return
	}
	end := off + int64(n)
	sc.mu.Lock()
	if sc.hasBase {
		if end > sc.highWater {
			sc.highWater = end
		}
	} else {
		if !sc.hasAt || off < sc.minAtOff {
			sc.minAtOff = off
		}
		if !sc.hasAt || end > sc.maxAtEnd {
			sc.maxAtEnd = end
		}
		sc.hasAt = true
	}
	sc.mu.Unlock()
}

func (sc *seekSpanCounter) bytesRead() uint64 {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	best := sc.seqBytes
	if sc.hasBase {
		if span := sc.highWater - sc.baseOff; span > best {
			best = span
		}
	}
	if sc.hasAt {
		if span := sc.maxAtEnd - sc.minAtOff; span > best {
			best = span
		}
	}
	if best > 0 {
		return uint64(best)
	}
	return 0
}

type countingReadSeeker struct {
	r  io.Reader
	s  io.Seeker
	sc *seekSpanCounter
}

func (c *countingReadSeeker) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.sc.recordRead(n)
	return n, err
}

func (c *countingReadSeeker) Seek(offset int64, whence int) (int64, error) {
	pos, err := c.s.Seek(offset, whence)
	if err == nil {
		c.sc.recordSeek(offset, pos, whence)
	}
	return pos, err
}

func (c *countingReadSeeker) bytesRead() uint64 {
	return c.sc.bytesRead()
}

type countingReadAt struct {
	r  io.Reader
	ra io.ReaderAt
	sc seekSpanCounter
}

func (c *countingReadAt) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.sc.recordRead(n)
	return n, err
}

func (c *countingReadAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := c.ra.ReadAt(p, off)
	c.sc.recordReadAt(off, n)
	return n, err
}

func (c *countingReadAt) bytesRead() uint64 {
	return c.sc.bytesRead()
}

type countingReadAtSeeker struct {
	r  io.Reader
	ra io.ReaderAt
	s  io.Seeker
	sc *seekSpanCounter
}

func (c *countingReadAtSeeker) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.sc.recordRead(n)
	return n, err
}

func (c *countingReadAtSeeker) ReadAt(p []byte, off int64) (int, error) {
	n, err := c.ra.ReadAt(p, off)
	c.sc.recordReadAt(off, n)
	return n, err
}

func (c *countingReadAtSeeker) Seek(offset int64, whence int) (int64, error) {
	pos, err := c.s.Seek(offset, whence)
	if err == nil {
		c.sc.recordSeek(offset, pos, whence)
	}
	return pos, err
}

func (c *countingReadAtSeeker) bytesRead() uint64 {
	return c.sc.bytesRead()
}

// UnwrapBytePreservingReader exposes the wrapped reader so objstore can match
// precomputed SHA-256 hints bound to the original *os.File without falling back
// to UNSIGNED-PAYLOAD on metered >16 MiB uploads.
func (c *countingReadAtSeeker) UnwrapBytePreservingReader() (io.Reader, bool) {
	return c.r, true
}

func wrapPutReader(r io.Reader) (io.Reader, byteCounter) {
	ra, hasRA := r.(io.ReaderAt)
	s, hasSeek := r.(io.Seeker)
	switch {
	case hasRA && hasSeek:
		w := &countingReadAtSeeker{r: r, ra: ra, s: s, sc: newSeekSpanCounter()}
		return w, w
	case hasSeek:
		w := &countingReadSeeker{r: r, s: s, sc: newSeekSpanCounter()}
		return w, w
	case hasRA:
		w := &countingReadAt{r: r, ra: ra}
		return w, w
	default:
		w := &countingReader{r: r}
		return w, w
	}
}

type capStreamingPut struct {
	sp      objstore.StreamingPutBackend
	spMeter *Meter
}

func (c capStreamingPut) PutReader(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	start := time.Now()
	var (
		etag string
		err  error
		bc   byteCounter
	)
	if r != nil {
		var wrapped io.Reader
		wrapped, bc = wrapPutReader(r)
		etag, err = c.sp.PutReader(ctx, key, wrapped, size, contentType)
	} else {
		etag, err = c.sp.PutReader(ctx, key, nil, size, contentType)
	}
	var bytesIn uint64
	if err == nil {
		if size >= 0 {
			bytesIn = uint64(size)
		} else if bc != nil {
			bytesIn = bc.bytesRead()
		}
	}
	c.spMeter.record(opPutReader, bytesIn, 0, time.Since(start), err)
	return etag, err
}

type capConditionalStreamingPut struct {
	csp      objstore.ConditionalStreamingPutBackend
	cspMeter *Meter
}

func (c capConditionalStreamingPut) PutReaderIfAbsent(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	start := time.Now()
	var (
		etag string
		err  error
		bc   byteCounter
	)
	if r != nil {
		var wrapped io.Reader
		wrapped, bc = wrapPutReader(r)
		etag, err = c.csp.PutReaderIfAbsent(ctx, key, wrapped, size, contentType)
	} else {
		etag, err = c.csp.PutReaderIfAbsent(ctx, key, nil, size, contentType)
	}
	var bytesIn uint64
	if err == nil || errors.Is(err, objstore.ErrConditionalPutMissingETag) {
		if size >= 0 {
			bytesIn = uint64(size)
		} else if bc != nil {
			bytesIn = bc.bytesRead()
		}
	}
	c.cspMeter.record(opPutReaderIfAbsent, bytesIn, 0, time.Since(start), err)
	return etag, err
}

// putReaderIfAbsentRouted is invoked only by the unexported wrapper structs
// returned by WrapBackend (never promoted when a caller embeds
// *MeteredBackend). It forwards objstore.RoutedConditionalStreamingPutBackend
// independently of ConditionalStreamingPutBackend, as well as built-in
// *objstore.HTTPBackend, *objstore.FSBackend, and *objstore.MemoryBackend
// conditional streaming creates.
func (b *MeteredBackend) putReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	var fn func(context.Context, string, io.Reader, int64, string) (string, error)
	if rcsp, ok := b.inner.(objstore.RoutedConditionalStreamingPutBackend); ok {
		fn = rcsp.PutReaderIfAbsentRouted
	} else {
		switch v := b.inner.(type) {
		case *objstore.HTTPBackend, *objstore.FSBackend, *objstore.MemoryBackend:
			if csp, ok := v.(objstore.ConditionalStreamingPutBackend); ok {
				fn = csp.PutReaderIfAbsent
			}
		}
	}
	if fn == nil {
		return "", errors.ErrUnsupported
	}
	start := time.Now()
	var (
		etag string
		err  error
		bc   byteCounter
	)
	if r != nil {
		var wrapped io.Reader
		wrapped, bc = wrapPutReader(r)
		etag, err = fn(ctx, key, wrapped, size, contentType)
	} else {
		etag, err = fn(ctx, key, nil, size, contentType)
	}
	if !errors.Is(err, errors.ErrUnsupported) {
		var bytesIn uint64
		if err == nil || errors.Is(err, objstore.ErrConditionalPutMissingETag) {
			if size >= 0 {
				bytesIn = uint64(size)
			} else if bc != nil {
				bytesIn = bc.bytesRead()
			}
		}
		b.meter.record(opPutReaderIfAbsent, bytesIn, 0, time.Since(start), err)
	}
	return etag, err
}

// RecordTransparentRangeRead implements objstore.TransparentRangeMeter so
// CachedRangeReaderAt preserves outer metering when dispatching directly
// through an inner *objstore.FailoverBackend.
func (b *MeteredBackend) RecordTransparentRangeRead(verified bool, bytesOut uint64, elapsed time.Duration, err error) {
	op := opGetRange
	if verified {
		op = opGetRangeVerified
	}
	b.meter.record(op, 0, bytesOut, elapsed, err)
}

// RecordTransparentVerificationIO implements objstore.TransparentRangeMeter so
// non-wire cost estimates account for verification Stat/chunk calls and bytes
// downloaded (including partial work before failure) without double-counting
// logical range calls or overriding wire HTTP counters.
func (b *MeteredBackend) RecordTransparentVerificationIO(statCalls, rangeCalls, bytesDown, creditedCalls, creditedBytes int64) {
	if b == nil || b.meter == nil {
		return
	}
	b.meter.verifyMu.Lock()
	if statCalls > 0 {
		b.meter.verify.statCalls += uint64(statCalls)
	}
	if rangeCalls > 0 {
		b.meter.verify.rangeCalls += uint64(rangeCalls)
	}
	if bytesDown > 0 {
		b.meter.verify.bytesDown += uint64(bytesDown)
	}
	if creditedCalls > 0 {
		b.meter.verify.creditedCalls += uint64(creditedCalls)
	}
	if creditedBytes > 0 {
		b.meter.verify.creditedBytes += uint64(creditedBytes)
	}
	b.meter.verifyMu.Unlock()
}

type countingReadCloser struct {
	rc          io.ReadCloser
	meter       *Meter
	encoded     bool
	zeroLen     bool
	errRecorded bool
	incRecorded bool
	eofSeen     atomic.Bool
}

func (c *countingReadCloser) markIncompleteLocked() {
	if !c.incRecorded {
		c.incRecorded = true
		c.meter.http.bytesOutIncomplete++
	}
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	if err == io.EOF {
		c.eofSeen.Store(true)
	}
	if n > 0 || (err != nil && err != io.EOF) {
		c.meter.httpMu.Lock()
		if n > 0 {
			c.meter.http.bodyBytesRead += uint64(n)
			if c.encoded {
				c.meter.http.unmeteredBodyBytes += uint64(n)
			} else {
				c.meter.http.bytesOut += uint64(n)
			}
		}
		if err != nil && err != io.EOF {
			if !c.errRecorded {
				c.errRecorded = true
				c.meter.http.transportErrors++
			}
			c.markIncompleteLocked()
		}
		c.meter.httpMu.Unlock()
	}
	return n, err
}

func (c *countingReadCloser) Close() error {
	if !c.eofSeen.Load() && !c.zeroLen {
		c.meter.httpMu.Lock()
		c.markIncompleteLocked()
		c.meter.httpMu.Unlock()
	}
	return c.rc.Close()
}

// httpAttemptRoundTripper counts every delegated RoundTrip call by request
// class, separately tracks AWS S3 billable responses (HTTP status < 500),
// throttled responses, transport/body read errors, and response bytes under
// Meter.httpMu so Snapshot and Delta observe coherent attempt/billable totals.
// It sets Accept-Encoding: identity (on a cloned request) when absent on
// requests other than conditional PUTs so Go's transport does not silently
// gzip-decompress PUT/DELETE response bodies while conditional PUTs keep
// automatic gzip decoding for XML 409 ConditionalRequestConflict error bodies.
// Decoded (resp.Uncompressed) bytes are excluded from HTTPBytesOut, tracked in
// HTTPUnmeteredBodyBytesRead, and mark egress incomplete without draining;
// intact compressed bodies are still counted in HTTPBytesOut. Custom
// http.RoundTrippers performing transparent decompression must set
// resp.Uncompressed = true. Retries performed internally inside the underlying
// http.RoundTripper are outside this wrapper's visibility.
type httpAttemptRoundTripper struct {
	base  http.RoundTripper
	meter *Meter
}

func recordHTTPMethodCounterLocked(req *http.Request, putList, getHead *uint64) {
	switch req.Method {
	case http.MethodGet, http.MethodHead:
		if req.URL != nil && req.URL.Query().Get("list-type") == "2" {
			*putList++
		} else {
			*getHead++
		}
	case http.MethodPut, http.MethodPost:
		*putList++
	case http.MethodDelete:
		// DELETE requests are free on S3.
	}
}

func (rt *httpAttemptRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	isConditionalPut := req != nil && req.Method == http.MethodPut &&
		(req.Header.Get("If-None-Match") != "" || req.Header.Get("If-Match") != "")
	if req != nil && !isConditionalPut && req.Header.Get("Accept-Encoding") == "" {
		req = req.Clone(req.Context())
		req.Header.Set("Accept-Encoding", "identity")
	}
	if rt.meter != nil && req != nil {
		rt.meter.httpMu.Lock()
		recordHTTPMethodCounterLocked(req, &rt.meter.http.putListAttempts, &rt.meter.http.getHeadAttempts)
		rt.meter.httpMu.Unlock()
	}
	resp, err := rt.base.RoundTrip(req)
	if rt.meter == nil || req == nil {
		return resp, err
	}
	if resp == nil {
		rt.meter.httpMu.Lock()
		rt.meter.http.transportErrors++
		rt.meter.httpMu.Unlock()
		return nil, err
	}
	isEncoded := resp.Uncompressed
	hasBody := resp.Body != nil && resp.Body != http.NoBody && req.Method != http.MethodHead && resp.StatusCode != http.StatusNoContent
	rt.meter.httpMu.Lock()
	var incAlreadyRecorded bool
	if isEncoded {
		rt.meter.http.bytesOutIncomplete++
		incAlreadyRecorded = true
	}
	if isThrottleStatus(resp.StatusCode) {
		rt.meter.http.throttledAttempts++
	}
	// AWS S3 does not bill HTTP 5xx server error responses.
	if resp.StatusCode < http.StatusInternalServerError {
		recordHTTPMethodCounterLocked(req, &rt.meter.http.putListBillable, &rt.meter.http.getHeadBillable)
	}
	rt.meter.httpMu.Unlock()
	if hasBody {
		resp.Body = &countingReadCloser{
			rc:          resp.Body,
			meter:       rt.meter,
			encoded:     isEncoded,
			zeroLen:     resp.ContentLength == 0 && !isEncoded,
			incRecorded: incAlreadyRecorded,
		}
	}
	return resp, err
}

// ProviderOptions configures NewProviderMeteredBackend across supported
// S3-compatible object storage providers.
type ProviderOptions struct {
	Provider        string
	Bucket          string
	Region          string
	EndpointURL     string
	AccountID       string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	UsePathStyle    bool
	UseVirtualHost  bool
	Prefix          string
	HTTPClient      *http.Client
}

// NewProviderMeteredBackend constructs the requested S3-compatible objstore
// backend and wraps it with a capability-exact MeteredBackend. It clones
// opts.HTTPClient (never mutating the caller's client) and installs an
// attempt-counting RoundTripper that records delegated RoundTrip invocations
// separately from AWS S3 billable responses (HTTP status < 500) for accurate
// EstimateCostUSD billing. Retries performed internally inside the underlying
// http.RoundTripper are outside this wrapper's visibility.
func NewProviderMeteredBackend(opts ProviderOptions) (objstore.Backend, *MeteredBackend, error) {
	if opts.UsePathStyle && opts.UseVirtualHost {
		return nil, nil, errors.New("objstore/meter: UsePathStyle and UseVirtualHost are mutually exclusive")
	}
	provider := strings.ToLower(strings.TrimSpace(opts.Provider))
	bucket := strings.TrimSpace(opts.Bucket)
	region := strings.TrimSpace(opts.Region)
	endpoint := strings.TrimSpace(opts.EndpointURL)
	accountID := strings.TrimSpace(opts.AccountID)
	accessKey := strings.TrimSpace(opts.AccessKeyID)
	secretKey := strings.TrimSpace(opts.SecretAccessKey)
	sessionToken := strings.TrimSpace(opts.SessionToken)
	prefix := strings.TrimSpace(opts.Prefix)

	meta := Meta{
		Provider: provider,
		Region:   region,
		Bucket:   bucket,
		Prefix:   prefix,
	}
	m := NewMeter(meta)
	m.wireMetered = true

	var clonedClient http.Client
	if opts.HTTPClient != nil {
		clonedClient = *opts.HTTPClient
	}
	baseRT := clonedClient.Transport
	if baseRT == nil {
		baseRT = http.DefaultTransport
	}
	if baseRT == nil {
		baseRT = &http.Transport{}
	}
	clonedClient.Transport = &httpAttemptRoundTripper{base: baseRT, meter: m}

	var (
		inner objstore.Backend
		err   error
	)

	switch provider {
	case "s3":
		var popts []objstore.ProviderOption
		if endpoint != "" {
			popts = append(popts, objstore.WithEndpointURL(endpoint))
		}
		popts = append(popts, objstore.WithUsePathStyle(opts.UsePathStyle))
		if sessionToken != "" {
			popts = append(popts, objstore.WithSessionToken(sessionToken))
		}
		popts = append(popts, objstore.WithHTTPClient(&clonedClient))
		inner, err = objstore.NewS3Backend(region, bucket, accessKey, secretKey, popts...)

	case "r2":
		if region == "" {
			region = "auto"
		}
		var popts []objstore.ProviderOption
		if endpoint != "" {
			popts = append(popts, objstore.WithEndpointURL(endpoint))
		}
		if opts.UsePathStyle {
			popts = append(popts, objstore.WithUsePathStyle(true))
		} else if opts.UseVirtualHost {
			popts = append(popts, objstore.WithUsePathStyle(false))
		}
		if region != "" {
			popts = append(popts, objstore.WithRegion(region))
		}
		if sessionToken != "" {
			popts = append(popts, objstore.WithSessionToken(sessionToken))
		}
		popts = append(popts, objstore.WithHTTPClient(&clonedClient))
		inner, err = objstore.NewR2Backend(accountID, bucket, accessKey, secretKey, popts...)

	case "minio", "gcs", "custom":
		if provider == "gcs" {
			if endpoint == "" {
				endpoint = "https://storage.googleapis.com"
			}
			if region == "" {
				region = "auto"
			}
		}
		inner, err = objstore.NewS3CompatBackend(objstore.S3CompatConfig{
			EndpointURL:     endpoint,
			Bucket:          bucket,
			Region:          region,
			AccessKeyID:     accessKey,
			SecretAccessKey: secretKey,
			SessionToken:    sessionToken,
			UsePathStyle:    opts.UsePathStyle,
			HTTPClient:      &clonedClient,
		})

	default:
		return nil, nil, fmt.Errorf("objstore/meter: unsupported objstore provider %q (want s3, r2, minio, gcs, or custom)", opts.Provider)
	}

	if err != nil {
		return nil, nil, err
	}
	// Apply defaulted provider region (e.g. "auto" for r2/gcs) before exposing m.
	m.meta.Region = region
	wrapped, mb := wrapBackendWithMeter(inner, m)
	return wrapped, mb, nil
}
