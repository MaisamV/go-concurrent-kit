package pool

import (
	"sync"
	"testing"
	"time"
)

func BenchmarkWorkerPool_Write(b *testing.B) {
	wp, err := NewWorkerPool[string, int](1000, 5*time.Minute, 1*time.Minute, func(string, int) {})
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wp.Write("worker1", i)
	}
}

func BenchmarkWorkerPool_ConcurrentWrite(b *testing.B) {
	wp, err := NewWorkerPool[string, int](1000, 5*time.Minute, 1*time.Minute, func(string, int) {})
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			wp.Write("worker1", i)
			i++
		}
	})
}

func BenchmarkWorkerPool_MultipleWorkers(b *testing.B) {
	wp, err := NewWorkerPool[string, int](1000, 5*time.Minute, 1*time.Minute, func(string, int) {})
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			wp.Write("worker"+string(rune(i%10)), i)
			i++
		}
	})
}

func BenchmarkWorkerPool_Cleanup(b *testing.B) {
	idleTime := 100 * time.Millisecond
	cleanupCycle := 90 * time.Millisecond
	wp, err := NewWorkerPool[string, int](1000, idleTime, cleanupCycle, func(string, int) {})
	if err != nil {
		b.Fatal(err)
	}

	// Create some workers
	for i := 0; i < 10; i++ {
		wp.Write("worker"+string(rune(i)), i)
	}

	// Wait for workers to become idle
	time.Sleep(idleTime)
	b.ResetTimer()
	wp.cleanup()
}

func BenchmarkWorkerPool_Processing(b *testing.B) {
	var wg sync.WaitGroup
	wg.Add(b.N)
	wp, err := NewWorkerPool[string, int](1000, 5*time.Minute, 1*time.Minute, func(string, int) {
		wg.Done()
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wp.Write("worker1", i)
	}
	wg.Wait()
}

func BenchmarkWorkerPool_WorkerRecreation(b *testing.B) {
	idleTime := 0 * time.Nanosecond
	cleanupCycle := 50 * time.Second
	wp, err := NewWorkerPool[string, int](1000, idleTime, cleanupCycle, func(string, int) {})
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		wp.Write("worker1", i)
		wp.cleanup()
	}
}
