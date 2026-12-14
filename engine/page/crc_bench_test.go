package page

import (
	"fmt"
	"testing"
)

var benchmarkPageCRCSink uint32
var benchmarkPageBoolSink bool

func BenchmarkPageChecksumUpdateVerify(b *testing.B) {
	buf := deterministicPageCRCBuf(PageSize)
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	b.ResetTimer()
	var sum uint32
	var ok bool
	for i := 0; i < b.N; i++ {
		buf[16] = byte(i)
		sum ^= UpdateChecksum(buf)
		ok = VerifyChecksumNonMutating(buf)
		if !ok {
			b.Fatal("checksum verification failed")
		}
	}
	b.StopTimer()
	benchmarkPageCRCSink = sum
	benchmarkPageBoolSink = ok
}

func BenchmarkPageChecksumVerifyOnly(b *testing.B) {
	buf := deterministicPageCRCBuf(PageSize)
	UpdateChecksum(buf)
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	b.ResetTimer()
	var ok bool
	for i := 0; i < b.N; i++ {
		ok = VerifyChecksumNonMutating(buf)
		if !ok {
			b.Fatal("checksum verification failed")
		}
	}
	b.StopTimer()
	benchmarkPageBoolSink = ok
}

func BenchmarkCalculateChecksumWithZeroGap(b *testing.B) {
	cases := []struct {
		name      string
		totalSize int
		prefixLen int
		gapLen    int
	}{
		{name: "4KiB_gap_63B", totalSize: PageSize, prefixLen: 1024, gapLen: 63},
		{name: "4KiB_gap_64B", totalSize: PageSize, prefixLen: 1024, gapLen: 64},
		{name: "4KiB_gap_512B", totalSize: PageSize, prefixLen: 1024, gapLen: 512},
		{name: "4KiB_gap_1KiB_75pct", totalSize: PageSize, prefixLen: 1024, gapLen: 1024},
		{name: "4KiB_gap_2KiB_50pct", totalSize: PageSize, prefixLen: 512, gapLen: 2048},
		{name: "4KiB_gap_3KiB_25pct", totalSize: PageSize, prefixLen: 256, gapLen: 3072},
		{name: "4KiB_gap_3.5KiB", totalSize: PageSize, prefixLen: 128, gapLen: 3584},
		{name: "16KiB_gap_8KiB", totalSize: 4 * PageSize, prefixLen: 2048, gapLen: 8192},
	}

	for _, tc := range cases {
		suffixLen := tc.totalSize - tc.prefixLen - tc.gapLen
		if suffixLen < 0 {
			b.Fatalf("invalid benchmark case %s: prefix=%d gap=%d total=%d", tc.name, tc.prefixLen, tc.gapLen, tc.totalSize)
		}
		b.Run(fmt.Sprintf("%s", tc.name), func(b *testing.B) {
			buf := deterministicPageCRCBuf(tc.totalSize)
			clear(buf[tc.prefixLen : tc.prefixLen+tc.gapLen])
			prefix := buf[:tc.prefixLen]
			suffix := buf[tc.prefixLen+tc.gapLen:]

			b.SetBytes(int64(tc.totalSize))
			b.ReportAllocs()
			b.ResetTimer()
			var sum uint32
			for i := 0; i < b.N; i++ {
				prefix[16] = byte(i)
				sum ^= CalculateChecksumWithZeroGap(prefix, tc.gapLen, suffix)
			}
			b.StopTimer()
			benchmarkPageCRCSink = sum
		})
	}
}

func deterministicPageCRCBuf(size int) []byte {
	buf := make([]byte, size)
	var x uint32 = 0x9e3779b9
	for i := range buf {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		buf[i] = byte(x)
	}
	return buf
}
