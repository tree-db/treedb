package objstore_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"testing"

	"treedb.dev/objstore"
)

type rangeRoundTrip func(*http.Request) (*http.Response, error)

func (f rangeRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestIgnoredRangeDoesNotDrain(t *testing.T) {
	buf := bytes.NewBuffer(make([]byte, 1024*1024))
	c := &http.Client{Transport: rangeRoundTrip(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(buf)}, nil
	})}
	b := objstore.NewHTTPBackend("https://example.org", c, nil)
	_, err := b.GetRange(context.Background(), "data", 0, 1)
	if !errors.Is(err, objstore.ErrRemoteSnapshotStale) || buf.Len() != 1024*1024 {
		t.Fatalf("remaining=%d err=%v", buf.Len(), err)
	}
}
func TestRangeRetryAfterCachedMiss(t *testing.T) {
	calls := 0
	c := &http.Client{Transport: rangeRoundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return &http.Response{StatusCode: 404, Body: http.NoBody}, nil
		}
		if r.Header.Get("Cache-Control") == "" || r.Header.Get("Range") != "bytes=21626880-21757951" {
			t.Fatal(r.Header)
		}
		return &http.Response{StatusCode: 206, Header: http.Header{"Content-Range": {"bytes 21626880-21757951/21775909"}}, Body: io.NopCloser(bytes.NewReader(bytes.Repeat([]byte{42}, 131072)))}, nil
	})}
	b := objstore.NewHTTPBackend("https://example.org", c, nil)
	res, err := b.GetRangeVerified(context.Background(), "segment", 21626880, 131072, 21775909, "")
	if err != nil || calls != 2 || len(res.Data) != 131072 || res.Data[0] != 42 {
		t.Fatal(calls, err)
	}
}
