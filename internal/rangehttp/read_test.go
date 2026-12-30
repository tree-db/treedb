package rangehttp

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestRead(t *testing.T) {
	for _, tc := range []struct {
		code       int
		span, body string
		calls      int
		err        error
	}{
		{404, "", "", 2, ErrStale}, {416, "", "", 1, ErrStale}, {502, "", "", 2, ErrUnavailable},
		{206, "bytes 0-0/2", "x", 1, ErrStale}, {206, "bytes 0-1/2", "x", 1, ErrStale}, {206, "bytes 0-1/2", "xyz", 1, ErrStale}, {206, "bytes 0-1/2", "xy", 1, nil},
	} {
		calls := 0
		_, err := Read(context.Background(), 0, 5, 2, "", func(_ context.Context, _ string, fresh bool) (*http.Response, error) {
			if fresh != (calls == 1) {
				t.Fatal("wrong cache mode")
			}
			calls++
			return &http.Response{StatusCode: tc.code, Header: http.Header{"Content-Range": {tc.span}}, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
		})
		if calls != tc.calls || !errors.Is(err, tc.err) {
			t.Fatalf("%+v calls=%d err=%v", tc, calls, err)
		}
	}
}
func TestCanceledRetry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	_, err := Read(ctx, 0, 1, 2, "", func(context.Context, string, bool) (*http.Response, error) {
		calls++
		cancel()
		return &http.Response{StatusCode: 404, Body: http.NoBody}, nil
	})
	if calls != 1 || !errors.Is(err, context.Canceled) {
		t.Fatal(calls, err)
	}
}

func TestReadMissingVsMismatchedETag(t *testing.T) {
	// Missing ETag when expected returns ErrMissingETag (which wraps ErrStale).
	_, err := Read(context.Background(), 0, 2, 2, `"expected"`, func(context.Context, string, bool) (*http.Response, error) {
		return &http.Response{
			StatusCode: 206,
			Header:     http.Header{"Content-Range": {"bytes 0-1/2"}},
			Body:       io.NopCloser(strings.NewReader("xy")),
		}, nil
	})
	if !errors.Is(err, ErrMissingETag) || !errors.Is(err, ErrStale) {
		t.Fatalf("missing ETag err=%v, want ErrMissingETag wrapping ErrStale", err)
	}

	// Mismatched non-empty ETag returns ErrStale and MUST NOT match ErrMissingETag.
	_, err = Read(context.Background(), 0, 2, 2, `"expected"`, func(context.Context, string, bool) (*http.Response, error) {
		hdr := make(http.Header)
		hdr.Set("Content-Range", "bytes 0-1/2")
		hdr.Set("ETag", `"other"`)
		return &http.Response{
			StatusCode: 206,
			Header:     hdr,
			Body:       io.NopCloser(strings.NewReader("xy")),
		}, nil
	})
	if !errors.Is(err, ErrStale) || errors.Is(err, ErrMissingETag) {
		t.Fatalf("mismatched ETag err=%v, want ErrStale and not ErrMissingETag", err)
	}
}
