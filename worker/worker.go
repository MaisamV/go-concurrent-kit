// Package worker provides a thread-safe worker pool implementation
// that processes items from a channel using multiple goroutines.
package worker

import (
	"errors"
	"fmt"
	"github.com/MaisamV/go-concurrent-kit/channel"
	"sync"
	"sync/atomic"
)

// ErrInvalidWorkerCount is returned when the worker count is not positive
var ErrInvalidWorkerCount = errors.New("worker count must be positive")

// ErrInvalidBufferSize is returned when the buffer size is negative
var ErrInvalidBufferSize = errors.New("buffer size cannot be negative")

// ErrNilProcessor is returned when the processor function is nil
var ErrNilProcessor = errors.New("processor function cannot be nil")

// Worker represents a pool of goroutines that process items from a channel.
// It provides thread-safe operations for starting, stopping, and writing to the worker pool.
type Worker[T any] struct {
	c             *channel.AtomicChannel[T]
	isStarted     *atomic.Bool
	consume       func(T)
	onDone        func()
	consumerNum   int32
	cwg           *sync.WaitGroup
	processingNum *atomic.Int32
}

// NewWorker creates a new Worker with the specified buffer size and number of workers.
// Returns an error if any of the parameters are invalid.
func NewWorker[T any](bufferSize int, consumerNum int32, consume func(T)) (*Worker[T], error) {
	if bufferSize < 0 {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidBufferSize, bufferSize)
	}
	c, err := channel.NewAtomicChannel[T](bufferSize)
	if err != nil {
		return nil, fmt.Errorf("failed to create channel: %w", err)
	}

	if consumerNum <= 0 {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidWorkerCount, consumerNum)
	}
	if consume == nil {
		return nil, ErrNilProcessor
	}

	cNum := int(consumerNum)
	cwg := &sync.WaitGroup{}
	runningConsumersNum := &atomic.Int32{}
	cwg.Add(cNum)
	runningConsumersNum.Add(consumerNum)

	isStarted := atomic.Bool{}
	isStarted.Store(false)

	consumer := Worker[T]{
		c:             c,
		isStarted:     &isStarted,
		consume:       consume,
		consumerNum:   consumerNum,
		cwg:           cwg,
		processingNum: runningConsumersNum,
	}
	return &consumer, nil
}

// SetOnDone sets the callback function that will be called when all workers are done.
func (w *Worker[T]) SetOnDone(onDone func()) {
	w.onDone = onDone
}

// Start starts the worker pool if it hasn't been started already.
// Returns true if the worker pool was started, false if it was already running.
func (w *Worker[T]) Start() (started bool) {
	isStarted := !w.isStarted.Swap(true)
	if isStarted {
		cNum := int(w.consumerNum)
		for i := 0; i < cNum; i++ {
			go w.workerLoop(w.c)
		}
	}
	return isStarted
}

// Close closes the worker pool and stops accepting new items.
// Returns true if the worker pool was closed, false if it was already closed.
func (w *Worker[T]) Close() (isClosed bool) {
	return w.c.Close()
}

// CloseAndWait closes the worker pool and waits for all workers to finish.
func (w *Worker[T]) CloseAndWait() {
	w.Close()
	w.cwg.Wait()
}

// IsStarted returns whether the worker pool has been started.
func (w *Worker[T]) IsStarted() (isStarted bool) {
	return w.isStarted.Load()
}

// IsDone returns whether all workers have finished processing.
func (w *Worker[T]) IsDone() (isFinished bool) {
	return w.processingNum.Load() == 0
}

// Write attempts to write data to the worker pool.
// Returns true if the write was successful, false if the worker pool is closed.
func (w *Worker[T]) Write(data T) (isSent bool) {
	return w.c.Write(data)
}

// workerLoop is the main processing loop for each worker.
// It reads items from the channel and processes them until the channel is closed.
func (w *Worker[T]) workerLoop(c *channel.AtomicChannel[T]) {
	for input := range c.ReadAll() {
		w.consume(input)
	}
	processingNum := w.processingNum.Add(-1)
	w.cwg.Done()
	if processingNum == 0 && w.onDone != nil {
		w.onDone()
	}
}

// ExampleWorker Example usage of Worker
//
//	w, err := worker.NewWorker[int](10, 2, func(val int) {
//	    fmt.Println(val)
//	})
//	if err != nil {
//	    log.Fatal(err)
//	}
//	w.Start()
//	w.Write(42)
//	w.CloseAndWait()
func ExampleWorker() {
	w, _ := NewWorker[int](2, 2, func(val int) {
		println(val)
	})
	w.Start()
	w.Write(1)
	w.Write(2)
	w.CloseAndWait()
}
