package loom

import (
	"fmt"
	"testing"
)

// These isolate the in-memory overhead from database/network latency. Ingest
// models both a trickle of appends and the reader's full catch-up batches.
func BenchmarkFanoutIngest(b *testing.B) {
	for _, size := range []int{1, 20, logBatch} {
		b.Run(fmt.Sprintf("batch=%d", size), func(b *testing.B) {
			f := &logFanout{}
			events := make([]*Event, size)
			for i := range events {
				events[i] = fanEvent(int64(i+1), "T")
			}
			warm := make([]*Event, fanoutBufCap)
			for i := range warm {
				warm[i] = fanEvent(int64(i+1), "T")
			}
			f.ingest(warm)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				f.ingest(events)
			}
		})
	}
}

func BenchmarkFanoutWake(b *testing.B) {
	for _, count := range []int{1, 20, 100} {
		b.Run(fmt.Sprintf("runners=%d", count), func(b *testing.B) {
			f := &logFanout{}
			for i := 0; i < count; i++ {
				f.register(fmt.Sprint(i), []string{fmt.Sprintf("T%d", i%10)})
			}
			types := map[string]bool{"T0": true}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				f.wake(types)
				for _, rw := range f.runners {
					select {
					case <-rw.ch:
					default:
					}
				}
			}
		})
	}
}

func BenchmarkWatchBroadcast(b *testing.B) {
	for _, count := range []int{1, 20, 100} {
		b.Run(fmt.Sprintf("watchers=%d", count), func(b *testing.B) {
			c := &Client{watchers: map[chan struct{}]bool{}}
			wakes := make([]<-chan struct{}, count)
			for i := range wakes {
				wakes[i], _ = c.Watch()
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c.broadcastLog()
				for _, ch := range wakes {
					<-ch
				}
			}
		})
	}
}
