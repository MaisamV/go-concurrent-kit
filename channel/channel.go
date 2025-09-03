// Package channel provides a thread-safe wrapper around Go's built-in channels
// with additional features like atomic operations and panic recovery.
package channel

import (
	"errors"
	"fmt"
	"iter" //can be used only in Go 1.23+
	"sync/atomic"
)

// ErrInvalidBufferSize is returned when the buffer size is negative
var ErrInvalidBufferSize = errors.New("buffer size cannot be negative")

// AtomicChannel is a thread-safe wrapper around Go's built-in channels.
// It provides atomic operations for closing and writing to the channel,
// and includes panic recovery for write operations.
type AtomicChannel[T interface{}] struct {
	c      chan T
	isOpen *atomic.Bool
}

// NewAtomicChannel creates a new AtomicChannel with the specified buffer size.
// Returns an error if the buffer size is negative.
func NewAtomicChannel[T interface{}](bufferSize int) (*AtomicChannel[T], error) {
	if bufferSize < 0 {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidBufferSize, bufferSize)
	}

	c := make(chan T, bufferSize)
	isOpen := atomic.Bool{}
	isOpen.Store(true)

	channel := AtomicChannel[T]{
		c:      c,
		isOpen: &isOpen,
	}
	return &channel, nil
}

// Close closes the channel if it's not already closed.
// Returns true if the channel was open and is now closed,
// false if the channel was already closed.
func (channel *AtomicChannel[T]) Close() (isSuccessful bool) {
	isOpen := channel.isOpen.Swap(false)
	if isOpen {
		close(channel.c)
	}
	return isOpen
}

// Write attempts to write data to the channel if it's open.
// Returns true if the write was successful, false if the channel is closed.
// Includes panic recovery to handle writes to closed channels.
func (channel *AtomicChannel[T]) Write(data T) (isSent bool) {
	isOpen := channel.isOpen.Load()
	defer func() {
		if r := recover(); r != nil {
			channel.isOpen.Store(false)
			isOpen = false
		}
	}()
	if isOpen {
		channel.c <- data
	}
	return isOpen
}

// Read reads a value from the channel.
// Returns the value and a boolean indicating whether the read was successful.
// The boolean will be false if the channel is closed and empty.
func (channel *AtomicChannel[T]) Read() (input T, exists bool) {
	data, ok := <-channel.c
	return data, ok
}

// ReadAll returns an iterator that can be used in a for range loop,
// similar to a built-in channel. Can only be used in Go 1.23+.
// The iterator will stop when the channel is closed or when the yield function returns false.
func (channel *AtomicChannel[T]) ReadAll() iter.Seq[T] {
	return func(yield func(T) bool) {
		for v := range channel.c {
			if !yield(v) {
				return
			}
		}
	}
}

// ExampleAtomicChannel Example usage of AtomicChannel
//
//	ch, err := channel.NewAtomicChannel[int](10)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	ch.Write(42)
//	value, ok := ch.Read()
//	fmt.Println(value, ok)
func ExampleAtomicChannel() {
	ch, _ := NewAtomicChannel[int](2)
	ch.Write(1)
	ch.Write(2)
	ch.Close()
	for v := range ch.ReadAll() {
		println(v)
	}
}
