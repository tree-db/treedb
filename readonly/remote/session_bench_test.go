package remote_test

import (
	"context"
	"testing"

	"treedb.dev/readonly"
	"treedb.dev/readonly/remote"
)

func BenchmarkSessionGet(b *testing.B) {
	f := newSessionFixture(b, nil)
	ctx := context.Background()
	options := f.options
	options.CacheDir = ""
	key := []byte{1}
	get := func(db *readonly.DB) error {
		_, err := db.Get(key)
		return err
	}
	type comparison struct {
		name string
		open func(*testing.B) (func() error, func() remote.Stats, func() error)
	}
	cases := []comparison{
		{"Handle", func(b *testing.B) (func() error, func() remote.Stats, func() error) {
			h, err := remote.Open(ctx, options)
			if err != nil {
				b.Fatal(err)
			}
			return func() error { return get(h.DB) }, h.Stats, h.Close
		}},
		{"Session", func(b *testing.B) (func() error, func() remote.Stats, func() error) {
			s, err := remote.OpenSession(ctx, options)
			if err != nil {
				b.Fatal(err)
			}
			return func() error { return s.Read(ctx, get) }, func() remote.Stats { return s.Stats().Stats }, s.Close
		}},
	}
	for _, c := range cases {
		b.Run(c.name+"/Warm", func(b *testing.B) {
			read, stats, close := c.open(b)
			b.Cleanup(func() { _ = close() })
			if err := read(); err != nil {
				b.Fatal(err)
			}
			before := stats()
			b.ReportAllocs()
			for b.Loop() {
				if err := read(); err != nil {
					b.Fatal(err)
				}
			}
			after := stats()
			b.ReportMetric(float64(after.RangeCalls-before.RangeCalls)/float64(b.N), "req/op")
			b.ReportMetric(float64(after.OriginBytesRead-before.OriginBytesRead)/float64(b.N), "origin-B/op")
		})
		b.Run(c.name+"/Cold", func(b *testing.B) {
			var requests, originBytes int64
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				read, stats, close := c.open(b)
				b.StartTimer()
				err := read()
				b.StopTimer()
				if err != nil {
					_ = close()
					b.Fatal(err)
				}
				a := stats()
				requests += a.RangeCalls
				originBytes += a.OriginBytesRead
				if err := close(); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
			b.ReportMetric(float64(requests)/float64(b.N), "req/op")
			b.ReportMetric(float64(originBytes)/float64(b.N), "origin-B/op")
		})
	}
}
