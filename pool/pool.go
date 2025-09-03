// Package pool provides a thread-safe registry of workers that can be created,
// managed, and cleaned up automatically based on activity.
package pool

import (
	"errors"
	"go/types"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MaisamV/go-concurrent-kit/worker"
)

// ErrNilProcessor is returned when the processor function is nil
var ErrNilProcessor = errors.New("processor function cannot be nil")

// Define a sentinel value to represent nil
var nilSentinel = types.Nil{}

// WorkerPool represents a thread-safe registry of workers that can be created,
// managed, and cleaned up automatically based on activity.
//
// The pool automatically creates workers as needed and cleans up idle workers
// based on the configured idle timeout and cleanup cycle.
//
// Example usage:
//
//	wp, err := NewWorkerPool[string, int](1000, 5*time.Minute, 1*time.Minute, func(key string, value int) {
//	    // Process the value
//	})
//	if err != nil {
//	    // Handle error
//	}
//	wp.Write("worker1", 42)
type WorkerPool[K comparable, T any] struct {
	// cleanupTicker triggers periodic cleanup of idle workers
	cleanupTicker *time.Ticker
	// cleanupMutex synchronize access to cleanupTicker
	cleanupMutex *sync.Mutex
	// isCleanupEnabled shows that the auto cleanup of idle workers is active or not
	isCleanupEnabled bool
	// idleTime is the duration after which an inactive worker is considered idle
	idleTime time.Duration
	// cleanupCycle is the interval between cleanup operations
	cleanupCycle time.Duration
	// bufferSize is the size of the channel buffer for each worker
	bufferSize int
	// asyncWorkers is a thread-safe map storing active workers
	asyncWorkers *sync.Map
	// workerCount tracks the total number of active workers
	workerCount *atomic.Int64
	// latestInput tracks the last activity time for each worker
	latestInput *sync.Map
	// task is the function that processes items for each worker
	task func(K, T)
}

// NewWorkerPool creates a new WorkerPool with the specified processor function.
// Returns an error if the processor function is nil.
func NewWorkerPool[K comparable, T any](bufferSize int, idleTime time.Duration, cleanupCycle time.Duration, task func(K, T)) (*WorkerPool[K, T], error) {
	if task == nil {
		return nil, ErrNilProcessor
	}

	workerCount := &atomic.Int64{}
	workerCount.Store(0)
	return &WorkerPool[K, T]{
		cleanupMutex:     &sync.Mutex{},
		bufferSize:       bufferSize,
		isCleanupEnabled: idleTime >= 0 && cleanupCycle > 0,
		idleTime:         idleTime,
		cleanupCycle:     cleanupCycle,
		task:             task,
		workerCount:      workerCount,
		asyncWorkers:     &sync.Map{},
		latestInput:      &sync.Map{},
	}, nil
}

// Write writes data to a worker with the specified ID.
// If the worker doesn't exist, it will be created.
func (wp *WorkerPool[K, T]) Write(key K, channelData T) {
	c := wp.getOrCreateWorker(key)
	if !c.Write(channelData) {
		//the worker deleted because of idle time
		c = wp.createWorker(key) //creating new worker
		c.Write(channelData)
	}
}

// startCleanupWorker starts a goroutine that periodically cleans up idle workers.
func (wp *WorkerPool[K, T]) startCleanupWorker() {
	startCleanup := wp.createTicker()
	if startCleanup {
		for range wp.cleanupTicker.C {
			wp.cleanup()
		}
	}
}

func (wp *WorkerPool[K, T]) createTicker() bool {
	wp.cleanupMutex.Lock()
	defer wp.cleanupMutex.Unlock()
	startCleanup := wp.cleanupTicker == nil
	if startCleanup {
		wp.cleanupTicker = time.NewTicker(wp.cleanupCycle)
	}
	return startCleanup
}

// cleanup removes idle workers that haven't been used for the idle timeout duration.
func (wp *WorkerPool[K, T]) cleanup() {
	if wp.isCleanupEnabled {
		idleKeys := wp.getIdleChannels()

		for _, key := range idleKeys {
			wp.deleteWorker(key)
		}
		wp.stopTickerIfNoWorker()
	}
}

func (wp *WorkerPool[K, T]) stopTickerIfNoWorker() {
	wp.cleanupMutex.Lock()
	defer wp.cleanupMutex.Unlock()
	if wp.cleanupTicker != nil && wp.workerCount.Load() == 0 {
		wp.cleanupTicker.Stop()
		wp.cleanupTicker = nil
	}
}

// getOrCreateWorker gets an existing worker or creates a new one if it doesn't exist.
func (wp *WorkerPool[K, T]) getOrCreateWorker(key K) *worker.Worker[T] {
	c, exists := wp.getWorker(key)
	if !exists {
		c = wp.createWorker(key)
	}
	return c
}

// getWorker gets an existing worker by ID.
func (wp *WorkerPool[K, T]) getWorker(key K) (*worker.Worker[T], bool) {

	c, loaded := wp.asyncWorkers.LoadOrStore(key, nilSentinel)
	var w *worker.Worker[T]
	if loaded && c != nilSentinel {
		w = c.(*worker.Worker[T])
	} else {
		loaded = false
	}
	return w, loaded
}

// createWorker creates a new worker with the specified ID.
func (wp *WorkerPool[K, T]) createWorker(key K) *worker.Worker[T] {
	c, _ := worker.NewWorker(wp.bufferSize, 1, func(input T) {
		wp.latestInput.Store(key, time.Now())
		wp.task(key, input)
	})
	swapped := wp.asyncWorkers.CompareAndSwap(key, nilSentinel, c)
	if swapped {
		c.SetOnDone(func() {
			wp.workerCount.Add(-1)
		})
		c.Start()
		if wp.workerCount.Add(1) == 1 && wp.isCleanupEnabled {
			go wp.startCleanupWorker()
		}
		wp.latestInput.Store(key, time.Now())
	} else {
		newConsumer, loaded := wp.asyncWorkers.LoadOrStore(key, nilSentinel)
		if loaded {
			c = newConsumer.(*worker.Worker[T])
		} else {
			panic("In createWorker, the value did not swapped and when loaded no value was stored.")
		}
	}
	return c
}

// deleteWorker deletes a worker with the specified ID.
func (wp *WorkerPool[K, T]) deleteWorker(key K) {
	if c, exists := wp.asyncWorkers.LoadAndDelete(key); exists && (c != nilSentinel) {
		c.(*worker.Worker[T]).Close()
	}
	wp.latestInput.Delete(key)
}

// getIdleChannels returns a list of worker IDs that are currently idle.
func (wp *WorkerPool[K, T]) getIdleChannels() []K {
	var idleKeys []K
	if wp.idleTime >= 0 {
		index := 0
		count := wp.workerCount.Load()
		idleKeys = make([]K, count+10)
		cutoff := time.Now().Add(-1 * wp.idleTime)
		wp.latestInput.Range(func(key, value any) bool {
			lastInput := value.(time.Time)
			if lastInput.Before(cutoff) {
				idleKeys[index] = key.(K)
				index++
			}
			return true
		})
		idleKeys = idleKeys[:index]
	}
	return idleKeys
}

// ExampleWorkerPool Example usage of WorkerPool
//
//	wp, err := pool.NewWorkerPool[string, int](10, time.Second, time.Second, func(key string, val int) {
//	    fmt.Println(key, val)
//	})
//	if err != nil {
//	    log.Fatal(err)
//	}
//	wp.Write("foo", 42)
func ExampleWorkerPool() {
	wp, _ := NewWorkerPool[string, int](2, 1, 1, func(key string, val int) {
		println(key, val)
	})
	wp.Write("foo", 1)
	wp.Write("bar", 2)
	// Let the workers process
	time.Sleep(10 * time.Millisecond)
}
