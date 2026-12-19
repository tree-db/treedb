//go:build js && wasm

package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"syscall/js"
)

// FetchTransport streams HTTP responses from a browser worker. It uses the
// Fetch cache option for cold retries, so cross-origin requests do not need
// permission to set Cache-Control. It never follows redirects or sends cookies.
type FetchTransport struct {
	// OnBytes reports bytes delivered from the response stream. It can run
	// concurrently. Do not block or call back into the database here.
	OnBytes func(int)
}

func awaitPromise(p js.Value) (js.Value, error) {
	type result struct {
		value js.Value
		err   error
	}
	done := make(chan result, 1)
	ok := js.FuncOf(func(_ js.Value, a []js.Value) any { done <- result{value: a[0]}; return nil })
	defer ok.Release()
	fail := js.FuncOf(func(_ js.Value, a []js.Value) any {
		done <- result{err: fmt.Errorf("fetch: %s", a[0].String())}
		return nil
	})
	defer fail.Release()
	p.Call("then", ok, fail)
	v := <-done
	return v.value, v.err
}

type fetchBody struct {
	ctx                context.Context
	reader, controller js.Value
	stop               func() bool
	chunk              js.Value
	pos                int
	onBytes            func(int)
}

func (t FetchTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet || req.Body != nil {
		return nil, errors.New("snapshot fetch requires GET without body")
	}
	ctx := req.Context()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ac := js.Global().Get("AbortController").New()
	b := &fetchBody{ctx: ctx, controller: ac, onBytes: t.OnBytes}
	b.stop = context.AfterFunc(ctx, func() { ac.Call("abort") })
	headers := map[string]any{}
	if r := req.Header.Get("Range"); r != "" {
		headers["Range"] = r
	}
	cache := "default"
	if req.Header.Get("Cache-Control") != "" {
		cache = "no-store"
	}
	resp, err := awaitPromise(js.Global().Call("fetch", req.URL.String(), map[string]any{
		"signal": ac.Get("signal"), "cache": cache, "credentials": "omit", "redirect": "error", "headers": headers,
	}))
	if err != nil {
		b.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	body := resp.Get("body")
	if body.Truthy() {
		b.reader = body.Call("getReader")
	} else if resp.Get("status").Int() == 206 || resp.Get("status").Int() == 200 {
		b.Close()
		return nil, errors.New("streaming Fetch required")
	}
	out := &http.Response{Request: req, Body: b, StatusCode: resp.Get("status").Int(), Header: make(http.Header), ContentLength: -1}
	for _, name := range []string{"Content-Range", "Content-Encoding", "Content-Length", "ETag"} {
		v := resp.Get("headers").Call("get", name)
		if v.Truthy() {
			out.Header.Set(name, v.String())
		}
	}
	if n, err := strconv.ParseInt(out.Header.Get("Content-Length"), 10, 64); err == nil {
		out.ContentLength = n
	}
	return out, nil
}

func (b *fetchBody) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if !b.reader.Truthy() {
		return 0, io.EOF
	}
	for !b.chunk.Truthy() || b.pos >= b.chunk.Length() {
		if err := b.ctx.Err(); err != nil {
			return 0, err
		}
		part, err := awaitPromise(b.reader.Call("read"))
		if err != nil {
			if b.ctx.Err() != nil {
				return 0, b.ctx.Err()
			}
			return 0, err
		}
		if part.Get("done").Bool() {
			return 0, io.EOF
		}
		b.chunk = part.Get("value")
		b.pos = 0
		if b.onBytes != nil {
			b.onBytes(b.chunk.Length())
		}
	}
	n := js.CopyBytesToGo(p, b.chunk.Call("subarray", b.pos, b.pos+len(p)))
	b.pos += n
	return n, nil
}

func (b *fetchBody) Close() error {
	b.stop()
	b.controller.Call("abort")
	if b.reader.Truthy() {
		b.reader.Call("releaseLock")
		b.reader = js.Undefined()
	}
	return nil
}

// Keep the native socket and TLS transport out of worker binaries.
func defaultTransport() http.RoundTripper { return FetchTransport{} }
