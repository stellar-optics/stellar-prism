package sink

import (
	"fmt"
	"testing"
)

func BenchmarkBroadcastEmitHistory(b *testing.B) {
	for _, capacity := range []int{16, 1024, 65536} {
		b.Run(fmt.Sprintf("history=%d", capacity), func(b *testing.B) {
			h := newBroadcastHubWithOptions(capacity, 0, 64)
			rec := broadcastRecord("0001", "C", "T")
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rec.ID = fmt.Sprintf("%08d", i+1)
				if err := h.emit(rec); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
