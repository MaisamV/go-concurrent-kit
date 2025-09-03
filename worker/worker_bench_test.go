package worker

import (
	"sync"
	"testing"
)

func BenchmarkWorker_Write(b *testing.B) {
	w, err := NewWorker[int](1000, 1, func(int) {})
	if err != nil {
		b.Fatal(err)
	}
	defer w.CloseAndWait()

	w.Start()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.Write(i)
	}
}

func BenchmarkWorker_ConcurrentWrite(b *testing.B) {
	w, err := NewWorker[int](1000, 1, func(int) {})
	if err != nil {
		b.Fatal(err)
	}
	defer w.CloseAndWait()

	w.Start()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			w.Write(i)
			i++
		}
	})
}

func BenchmarkWorker_MultipleWorkers(b *testing.B) {
	w, err := NewWorker[int](1000, 4, func(int) {})
	if err != nil {
		b.Fatal(err)
	}
	defer w.CloseAndWait()

	w.Start()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			w.Write(i)
			i++
		}
	})
}

func BenchmarkWorker_StartStop(b *testing.B) {
	for i := 0; i < b.N; i++ {
		w, err := NewWorker[int](1000, 1, func(int) {})
		if err != nil {
			b.Fatal(err)
		}
		w.Start()
		w.CloseAndWait()
	}
}

func BenchmarkWorker_Processing(b *testing.B) {
	var wg sync.WaitGroup
	wg.Add(b.N)
	w, err := NewWorker[int](1000, 1, func(int) {
		wg.Done()
	})
	if err != nil {
		b.Fatal(err)
	}
	defer w.CloseAndWait()

	w.Start()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.Write(i)
	}
	wg.Wait()
}
