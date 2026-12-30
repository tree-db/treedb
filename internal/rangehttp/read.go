// Package rangehttp validates responses before remote readers cache any bytes.
package rangehttp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
)

var (
	ErrStale           = errors.New("objstore: remote snapshot stale")
	ErrNotFound        = fmt.Errorf("%w: not found", ErrStale)
	ErrMissingETag     = fmt.Errorf("%w: missing ETag", ErrStale)
	ErrRangeIgnored    = fmt.Errorf("%w: expected HTTP 206, got 200", ErrStale)
	ErrContentEncoding = fmt.Errorf("%w: unexpected content encoding", ErrStale)
	ErrUnavailable     = errors.New("remote range unavailable")
)

type Result struct {
	Data      []byte
	TotalSize int64
	ETag      string
}

// Fetch returns a streaming response. A fresh attempt must bypass the HTTP
// cache without changing the requested byte range or the object identity.
type Fetch func(ctx context.Context, span string, fresh bool) (*http.Response, error)

// Read allows a single fresh retry on a missing object or server error.
// A request extending beyond EOF may return a shorter final span.
func Read(ctx context.Context, offset, length, size int64, etag string, fetch Fetch) (Result, error) {
	if offset < 0 || length <= 0 {
		return Result{}, fmt.Errorf("invalid range offset=%d length=%d", offset, length)
	}
	if length-1 > math.MaxInt64-offset {
		return Result{}, fmt.Errorf("range overflow offset=%d length=%d", offset, length)
	}
	end := offset + (length - 1)
	span := fmt.Sprintf("bytes=%d-%d", offset, end)
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		resp, err := fetch(ctx, span, attempt != 0)
		if err != nil {
			return Result{}, err
		}
		status := resp.StatusCode
		server := status >= 500 && status < 600
		if attempt == 0 && (status == 404 || server) {
			resp.Body.Close()
			continue
		}
		// Never drain ignored Range responses. A tiny request can otherwise
		// download the entire segment even though its bytes will be discarded.
		defer resp.Body.Close()
		if server {
			return Result{}, fmt.Errorf("%w: HTTP %d", ErrUnavailable, status)
		}
		if status == http.StatusOK {
			return Result{}, ErrRangeIgnored
		}
		if status == http.StatusNotFound {
			return Result{}, fmt.Errorf("%w: expected HTTP 206, got %d", ErrNotFound, status)
		}
		if status != http.StatusPartialContent {
			return Result{}, fmt.Errorf("%w: expected HTTP 206, got %d", ErrStale, status)
		}
		return validate(resp, offset, end, size, etag)
	}
}

func validate(resp *http.Response, offset, end, size int64, etag string) (Result, error) {
	if enc := resp.Header.Get("Content-Encoding"); resp.Uncompressed || enc != "" && !strings.EqualFold(enc, "identity") {
		return Result{}, fmt.Errorf("%w: %q", ErrContentEncoding, enc)
	}
	start, last, total, err := parseContentRange(resp.Header.Get("Content-Range"))
	if err != nil {
		return Result{}, fmt.Errorf("%w: %v", ErrStale, err)
	}
	if start != offset || last != min(end, total-1) || size >= 0 && total != size {
		return Result{}, fmt.Errorf("%w: unexpected Content-Range %d-%d/%d for %d-%d size %d", ErrStale, start, last, total, offset, end, size)
	}
	actual := strings.TrimSpace(resp.Header.Get("ETag"))
	if etag != "" {
		if actual == "" {
			return Result{}, fmt.Errorf("%w: expected %q", ErrMissingETag, etag)
		}
		if actual != etag {
			return Result{}, fmt.Errorf("%w: ETag %q != expected %q", ErrStale, actual, etag)
		}
	}
	n := last - start + 1
	if n == math.MaxInt64 {
		return Result{}, errors.New("range too large")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, n+1))
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		return Result{}, err
	}
	if err != nil || int64(len(data)) != n {
		return Result{}, fmt.Errorf("%w: body length %d, expected %d", ErrStale, len(data), n)
	}
	return Result{Data: data, TotalSize: total, ETag: actual}, nil
}
