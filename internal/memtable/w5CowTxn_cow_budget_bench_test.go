package memtable

import (
	"runtime"
	"testing"
)

func BenchmarkCOWBudget_AcquireResizeClose_Parallel64(b *testing.B) {
	budget, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		b.Fatal(err)
	}
	defer budget.Close()

	p := (64 + runtime.GOMAXPROCS(0) - 1) / runtime.GOMAXPROCS(0)
	if p < 1 {
		p = 1
	}
	b.SetParallelism(p)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			l1, err := budget.AcquireExternal(4096)
			if err != nil {
				b.Error(err)
				return
			}
			l2, err := budget.AcquireExternal(8192)
			if err != nil {
				l1.Close()
				b.Error(err)
				return
			}
			v1, err := budget.AcquireExternalValue(8192)
			if err != nil {
				l2.Close()
				l1.Close()
				b.Error(err)
				return
			}
			if err := l1.Resize(16 << 10); err != nil {
				v1.Close()
				l2.Close()
				l1.Close()
				b.Error(err)
				return
			}
			if err := l2.Resize(24 << 10); err != nil {
				v1.Close()
				l2.Close()
				l1.Close()
				b.Error(err)
				return
			}
			v1.Close()
			l2.Close()
			l1.Close()
		}
	})
}
