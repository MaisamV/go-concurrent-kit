package channel

import (
	"testing"
)

func BenchmarkAtomicChannel_Write(b *testing.B) {
	ch, err := NewAtomicChannel[int](b.N)
	if err != nil {
		b.Fatal(err)
	}
	defer ch.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ch.Write(i)
	}
}

func BenchmarkAtomicChannel_Read(b *testing.B) {
	ch, err := NewAtomicChannel[int](b.N)
	if err != nil {
		b.Fatal(err)
	}
	defer ch.Close()

	// Fill the channel
	for i := 0; i < b.N; i++ {
		ch.Write(i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ch.Read()
	}
}

func BenchmarkAtomicChannel_WriteRead(b *testing.B) {
	ch, err := NewAtomicChannel[int](1)
	if err != nil {
		b.Fatal(err)
	}
	defer ch.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ch.Write(i)
		ch.Read()
	}
}

func BenchmarkAtomicChannel_ConcurrentWriteRead(b *testing.B) {
	ch, err := NewAtomicChannel[int](1000)
	if err != nil {
		b.Fatal(err)
	}
	defer ch.Close()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			ch.Write(i)
			ch.Read()
			i++
		}
	})
}

func BenchmarkAtomicChannel_Close(b *testing.B) {
	for i := 0; i < b.N; i++ {
		ch, err := NewAtomicChannel[int](1000)
		if err != nil {
			b.Fatal(err)
		}
		ch.Close()
	}
}
