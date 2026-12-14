package commitlog

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/tree-db/minlz"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func makeBSONColumnarBenchDocs(b *testing.B, n, extraIdx int) []CollectionDocument {
	b.Helper()
	cities := []string{"ny", "boston", "chicago", "denver", "miami", "seattle", "sanfrancisco", "atlanta"}
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"}
	notes := []string{
		"ok",
		"short order note",
		"standard fulfillment payload for warehouse batch processing",
		"extended fulfillment payload with carrier metadata and tracking reference 0123456789abcdef",
	}
	docs := make([]CollectionDocument, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("doc-%012d", i)
		oid := bson.ObjectID{byte(i), byte(i >> 8), byte(i >> 16), 1, 2, 3, 4, 5, 6, 7, 8, 9}
		d := bson.D{
			{Key: "_id", Value: id},
			{Key: "email", Value: fmt.Sprintf("user-%08d@example.com", i)},
			{Key: "city", Value: cities[i%len(cities)]},
			{Key: "region", Value: regions[i%len(regions)]},
			{Key: "age", Value: int64(18 + (i % 70))},
			{Key: "rank", Value: int32(i)},
			{Key: "active", Value: i%2 == 0},
			{Key: "score", Value: float64(i%1000) / 10.0},
			{Key: "oid", Value: oid},
			{Key: "created_at", Value: bson.DateTime(1700000000000 + int64(i)*1000)},
			{Key: "tags", Value: bson.A{cities[i%len(cities)], regions[i%len(regions)], fmt.Sprintf("bucket-%02d", i%32)}},
			{Key: "profile", Value: bson.D{{Key: "tier", Value: int32(i % 5)}, {Key: "bio", Value: "member-profile-standard-bio-padding"}}},
			{Key: "payload", Value: fmt.Sprintf("rec-%08d-%s-%s", i, cities[i%len(cities)], notes[i%len(notes)])},
		}
		for k := 0; k < extraIdx; k++ {
			d = append(d, bson.E{
				Key:   fmt.Sprintf("idx_f%02d", k),
				Value: fmt.Sprintf("v%02d-%08d", k, (i*31+k*17)%100000),
			})
		}
		raw, err := bson.Marshal(d)
		if err != nil {
			b.Fatalf("bson.Marshal(%d): %v", i, err)
		}
		docs[i] = CollectionDocument{ID: []byte(id), Document: raw}
	}
	return docs
}

func BenchmarkEncodeBSONColumnar(b *testing.B) {
	for _, extraIdx := range []int{0, 4, 16} {
		b.Run(fmt.Sprintf("idx=%d", extraIdx), func(b *testing.B) {
			docs := makeBSONColumnarBenchDocs(b, 2500, extraIdx)
			raw, err := EncodeCollectionInsertBatchByIDPayload("orders", docs)
			if err != nil {
				b.Fatalf("EncodeCollectionInsertBatchByIDPayload: %v", err)
			}
			rawTotal := len(raw)

			b.Run("buildBody", func(b *testing.B) {
				s := acquireBSONColumnarScratch()
				body, ok := buildBSONColumnarBody(s, "orders", docs, rawTotal)
				if !ok {
					b.Fatal("buildBSONColumnarBody returned ok=false")
				}
				bodyLen := len(body)
				releaseBSONColumnarScratch(s)

				b.SetBytes(int64(rawTotal))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					sc := acquireBSONColumnarScratch()
					body, ok = buildBSONColumnarBody(sc, "orders", docs, rawTotal)
					if !ok || len(body) != bodyLen {
						b.Fatalf("unexpected buildBSONColumnarBody result ok=%v len=%d", ok, len(body))
					}
					releaseBSONColumnarScratch(sc)
				}
				b.ReportMetric(float64(bodyLen), "body-B/op")
			})

			b.Run("minlz_prealloc", func(b *testing.B) {
				dst := make([]byte, 0, collectionBatchS2HeaderSize+rawTotal+64)
				out, ok := tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(dst[:0], "orders", docs, rawTotal)
				if !ok || binary.LittleEndian.Uint16(out[:2]) != collectionBatchPayloadVersionBSONColumnarMinLZ {
					b.Fatalf("tryEncodeCollectionInsertBatchBSONColumnarMinLZTo failed ok=%v", ok)
				}
				compLen := len(out)
				b.SetBytes(int64(rawTotal))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, ok = tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(dst[:0], "orders", docs, rawTotal)
					if !ok {
						b.Fatal("encode failed")
					}
				}
				b.ReportMetric(float64(compLen), "out-B/op")
				b.ReportMetric(float64(compLen)/float64(rawTotal), "ratio")
			})

			b.Run("minlz_dst_comp_cap", func(b *testing.B) {
				probe, ok := tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(nil, "orders", docs, rawTotal)
				if !ok {
					b.Fatal("probe failed")
				}
				compLen := len(probe)
				dst := make([]byte, 0, compLen+64)
				b.SetBytes(int64(rawTotal))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, ok := tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(dst[:0], "orders", docs, rawTotal)
					if !ok || len(out) != compLen {
						b.Fatalf("encode failed ok=%v len=%d", ok, len(out))
					}
				}
				b.ReportMetric(float64(compLen), "out-B/op")
				b.ReportMetric(float64(compLen)/float64(rawTotal), "ratio")
			})

			b.Run("minlz_dst_nil", func(b *testing.B) {
				probe, ok := tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(nil, "orders", docs, rawTotal)
				if !ok {
					b.Fatal("probe failed")
				}
				compLen := len(probe)
				b.SetBytes(int64(rawTotal))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, ok := tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(nil, "orders", docs, rawTotal)
					if !ok || len(out) != compLen {
						b.Fatalf("encode failed ok=%v len=%d", ok, len(out))
					}
				}
				b.ReportMetric(float64(compLen), "out-B/op")
				b.ReportMetric(float64(compLen)/float64(rawTotal), "ratio")
			})

			b.Run("zstd_prealloc", func(b *testing.B) {
				dst := make([]byte, 0, collectionBatchS2HeaderSize+rawTotal+64)
				out, ok := tryEncodeCollectionInsertBatchBSONColumnarZstdTo(dst[:0], "orders", docs, rawTotal)
				if !ok || binary.LittleEndian.Uint16(out[:2]) != collectionBatchPayloadVersionBSONColumnarZstd {
					b.Fatalf("tryEncodeCollectionInsertBatchBSONColumnarZstdTo failed ok=%v", ok)
				}
				compLen := len(out)
				b.SetBytes(int64(rawTotal))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, ok = tryEncodeCollectionInsertBatchBSONColumnarZstdTo(dst[:0], "orders", docs, rawTotal)
					if !ok {
						b.Fatal("encode failed")
					}
				}
				b.ReportMetric(float64(compLen), "out-B/op")
				b.ReportMetric(float64(compLen)/float64(rawTotal), "ratio")
			})

			b.Run("minlz_parallel", func(b *testing.B) {
				probe, ok := tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(nil, "orders", docs, rawTotal)
				if !ok {
					b.Fatal("probe failed")
				}
				compLen := len(probe)
				b.SetBytes(int64(rawTotal))
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					dst := make([]byte, 0, compLen+64)
					for pb.Next() {
						out, ok := tryEncodeCollectionInsertBatchBSONColumnarMinLZTo(dst[:0], "orders", docs, rawTotal)
						if !ok || len(out) != compLen {
							b.Fatalf("encode failed ok=%v len=%d", ok, len(out))
						}
					}
				})
				b.ReportMetric(float64(compLen), "out-B/op")
				b.ReportMetric(float64(compLen)/float64(rawTotal), "ratio")
			})
		})
	}
}

func BenchmarkMinLZLevelsBSONColumnar(b *testing.B) {
	levels := []struct {
		name  string
		level int
	}{
		{name: "LevelFastestSIMD", level: minlz.LevelFastestSIMD},
		{name: "LevelFastest", level: minlz.LevelFastest},
		{name: "LevelSuperFast", level: minlz.LevelSuperFast},
	}
	for _, extraIdx := range []int{0, 4, 16} {
		b.Run(fmt.Sprintf("idx=%d", extraIdx), func(b *testing.B) {
			docs := makeBSONColumnarBenchDocs(b, 2500, extraIdx)
			raw, err := EncodeCollectionInsertBatchByIDPayload("orders", docs)
			if err != nil {
				b.Fatalf("EncodeCollectionInsertBatchByIDPayload: %v", err)
			}
			rawTotal := len(raw)
			s := acquireBSONColumnarScratch()
			body, ok := buildBSONColumnarBody(s, "orders", docs, rawTotal)
			if !ok {
				b.Fatal("buildBSONColumnarBody returned ok=false")
			}
			bodyCopy := append([]byte(nil), body...)
			releaseBSONColumnarScratch(s)
			maxComp := minlz.MaxEncodedLen(len(bodyCopy))
			dst := make([]byte, maxComp)

			for _, lv := range levels {
				b.Run(lv.name, func(b *testing.B) {
					comp, err := minlz.Encode(dst[:maxComp], bodyCopy, lv.level)
					if err != nil {
						b.Fatalf("minlz.Encode: %v", err)
					}
					compLen := len(comp)
					b.SetBytes(int64(rawTotal))
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						comp, err = minlz.Encode(dst[:maxComp], bodyCopy, lv.level)
						if err != nil {
							b.Fatalf("minlz.Encode: %v", err)
						}
					}
					b.ReportMetric(float64(compLen), "out-B/op")
					b.ReportMetric(float64(compLen)/float64(rawTotal), "ratio")
				})
			}
		})
	}
}
