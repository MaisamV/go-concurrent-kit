package pool

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestNewWorkerPool(t *testing.T) {
	tests := []struct {
		name         string
		bufferSize   int
		idleTime     time.Duration
		cleanupCycle time.Duration
		task         func(string, int)
		wantErr      bool
	}{
		{
			name:         "valid parameters",
			bufferSize:   1000,
			idleTime:     10 * time.Second,
			cleanupCycle: 1 * time.Minute,
			task:         func(string, int) {},
			wantErr:      false,
		},
		{
			name:         "nil task",
			bufferSize:   1000,
			idleTime:     10 * time.Second,
			cleanupCycle: 1 * time.Minute,
			task:         nil,
			wantErr:      true,
		},
		{
			name:         "zero buffer size",
			bufferSize:   0,
			idleTime:     10 * time.Second,
			cleanupCycle: 1 * time.Minute,
			task:         func(string, int) {},
			wantErr:      false,
		},
		{
			name:         "zero idle time",
			bufferSize:   1000,
			idleTime:     0,
			cleanupCycle: 1 * time.Minute,
			task:         func(string, int) {},
			wantErr:      false,
		},
		{
			name:         "zero cleanup cycle",
			bufferSize:   1000,
			idleTime:     10 * time.Second,
			cleanupCycle: 0,
			task:         func(string, int) {},
			wantErr:      false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wp, err := NewWorkerPool[string, int](tt.bufferSize, tt.idleTime, tt.cleanupCycle, tt.task)
			if (err != nil) != tt.wantErr {
				t.Errorf("NewWorkerPool() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr && wp == nil {
				t.Error("NewWorkerPool() returned nil pool when no error expected")
			}
		})
	}
}

func TestWorkerPool_Write(t *testing.T) {
	var processedItems sync.Map
	wp, err := NewWorkerPool[string, int](1000, 10*time.Millisecond, 50*time.Millisecond, func(key string, value int) {
		processedItems.Store(key, value)
	})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Test writing to multiple workers
	wp.Write("worker1", 1)
	wp.Write("worker2", 2)
	wp.Write("worker1", 3)

	// Wait for processing to complete
	time.Sleep(100 * time.Millisecond)

	// Verify that items were processed
	if val, ok := processedItems.Load("worker1"); !ok || val != 3 {
		t.Errorf("worker1 processed value = %v, want 3", val)
	}
	if val, ok := processedItems.Load("worker2"); !ok || val != 2 {
		t.Errorf("worker2 processed value = %v, want 2", val)
	}
}

func TestWorkerPool_Cleanup(t *testing.T) {
	idleTime := 10 * time.Millisecond
	wp, err := NewWorkerPool[string, int](1000, idleTime, 50*time.Millisecond, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Create some workers
	wp.Write("worker1", 1)
	wp.Write("worker2", 2)

	// Wait for workers to become idle
	time.Sleep(idleTime)

	// Get idle workers that need cleanup
	idleWorkers := wp.getIdleChannels()
	if len(idleWorkers) != 2 {
		t.Errorf("getIdleChannels() returned %d workers, want 2 (both workers should be idle)", len(idleWorkers))
	}

	// Verify that both workers are in the idle list
	workerMap := make(map[string]bool)
	for _, w := range idleWorkers {
		workerMap[w] = true
	}
	if !workerMap["worker1"] || !workerMap["worker2"] {
		t.Error("getIdleChannels() did not return all idle workers")
	}

	// Now trigger cleanup
	wp.cleanup()

	// After cleanup, there should be no idle workers
	idleWorkers = wp.getIdleChannels()
	if len(idleWorkers) > 0 {
		t.Errorf("After cleanup, getIdleChannels() returned %d workers, want 0", len(idleWorkers))
	}
}

func TestWorkerPool_GetIdleChannels(t *testing.T) {
	idleTime := 10 * time.Millisecond
	wp, err := NewWorkerPool[string, int](1000, idleTime, 50*time.Millisecond, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Create some workers
	wp.Write("worker1", 1)
	wp.Write("worker2", 2)

	// Wait for workers to become idle
	time.Sleep(idleTime)

	// Get idle workers
	idleWorkers := wp.getIdleChannels()
	if len(idleWorkers) != 2 {
		t.Errorf("getIdleChannels() returned %d workers, want 2", len(idleWorkers))
	}

	// Verify that both workers are in the idle list
	workerMap := make(map[string]bool)
	for _, w := range idleWorkers {
		workerMap[w] = true
	}
	if !workerMap["worker1"] || !workerMap["worker2"] {
		t.Error("getIdleChannels() did not return all idle workers")
	}
}

func TestWorkerPool_DeleteWorker(t *testing.T) {
	wp, err := NewWorkerPool[string, int](1000, 10*time.Millisecond, 50*time.Millisecond, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Create a worker
	wp.Write("worker1", 1)

	// Delete the worker
	wp.deleteWorker("worker1")

	// Verify that the worker was deleted
	if _, exists := wp.getWorker("worker1"); exists {
		t.Error("deleteWorker() did not delete the worker")
	}
}

func TestWorkerPool_GetOrCreateWorker(t *testing.T) {
	wp, err := NewWorkerPool[string, int](1000, 10*time.Millisecond, 50*time.Millisecond, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Test creating a new worker
	w1 := wp.getOrCreateWorker("worker1")
	if w1 == nil {
		t.Error("getOrCreateWorker() returned nil worker")
	}

	// Test getting an existing worker
	w2 := wp.getOrCreateWorker("worker1")
	if w2 != w1 {
		t.Error("getOrCreateWorker() returned different worker for same key")
	}
}

func TestWorkerPool_CleanupCycle(t *testing.T) {
	idleTime := 500 * time.Millisecond
	cleanupCycle := 50 * time.Millisecond
	wp, err := NewWorkerPool(1000, idleTime, cleanupCycle, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Create a worker
	wp.Write("worker1", 1)

	// Wait for half the idle time
	time.Sleep(idleTime / 2)

	// Worker should not be idle yet
	idleWorkers := wp.getIdleChannels()
	if len(idleWorkers) > 0 {
		t.Error("Worker was incorrectly marked as idle before idle time")
	}

	// Wait for the full idle time
	time.Sleep(idleTime)

	// Wait for at least one cleanup cycle
	time.Sleep(cleanupCycle)

	// Worker should be cleaned up by now
	if _, exists := wp.getWorker("worker1"); exists {
		t.Error("Worker was not cleaned up after idle time and cleanup cycle")
	}
}

func TestWorkerPool_CleanupWithActiveWorker(t *testing.T) {
	idleTime := 500 * time.Millisecond
	cleanupCycle := 50 * time.Millisecond
	wp, err := NewWorkerPool[string, int](1000, idleTime, cleanupCycle, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Create two workers
	wp.Write("worker1", 1)
	wp.Write("worker2", 2)

	// Wait for half the idle time
	time.Sleep(idleTime / 2)

	// Write to worker1 to keep it active
	wp.Write("worker1", 3)

	// Worker should not be idle yet
	idleWorkers := wp.getIdleChannels()
	if len(idleWorkers) > 0 {
		t.Error("Worker was incorrectly marked as idle before idle time")
	}

	// Wait for the full idle time
	time.Sleep(idleTime / 2)

	// Wait for at least one cleanup cycle
	time.Sleep(cleanupCycle)

	// Verify that worker1 still exists and worker2 is gone
	if _, exists := wp.getWorker("worker1"); !exists {
		t.Error("Active worker1 was incorrectly cleaned up")
	}
	if _, exists := wp.getWorker("worker2"); exists {
		t.Error("Idle worker2 was not cleaned up")
	}
}

func TestWorkerPool_CleanupWithContinuousActivity(t *testing.T) {
	idleTime := 500 * time.Millisecond
	cleanupCycle := 50 * time.Millisecond
	wp, err := NewWorkerPool[string, int](1000, idleTime, cleanupCycle, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Create a worker
	wp.Write("worker1", 1)

	// Keep the worker active by writing to it periodically
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(idleTime / 4)
		defer ticker.Stop()
		for i := 0; i < 5; i++ {
			select {
			case <-ticker.C:
				wp.Write("worker1", i)
			case <-done:
				return
			}
		}
	}()

	// Wait for a few cleanup cycles
	time.Sleep(cleanupCycle * 3)

	// Get idle workers
	idleWorkers := wp.getIdleChannels()
	if len(idleWorkers) > 0 {
		t.Errorf("getIdleChannels() returned %d workers, want 0 (worker should be active)", len(idleWorkers))
	}

	// Stop the continuous activity
	close(done)

	// Wait for the worker to become idle and be cleaned up
	time.Sleep(idleTime + cleanupCycle)

	// Verify that the worker is gone
	if _, exists := wp.getWorker("worker1"); exists {
		t.Error("Worker was not cleaned up after becoming idle")
	}
}

func TestWorkerPool_CleanupWithMultipleWorkers(t *testing.T) {
	idleTime := 500 * time.Millisecond
	cleanupCycle := 50 * time.Millisecond
	wp, err := NewWorkerPool[string, int](1000, idleTime, cleanupCycle, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Create multiple workers
	workers := []string{"worker1", "worker2", "worker3", "worker4", "worker5"}
	for _, w := range workers {
		wp.Write(w, 1)
	}

	// Wait for half the idle time
	time.Sleep(idleTime / 2)

	// Keep some workers active
	activeWorkers := []string{"worker1", "worker3", "worker5"}
	for _, w := range activeWorkers {
		wp.Write(w, 2)
	}

	// Wait for the full idle time and a cleanup cycle
	time.Sleep((idleTime / 2) + cleanupCycle)

	// Verify that active workers still exist and idle workers are gone
	for _, w := range workers {
		_, exists := wp.getWorker(w)
		shouldExist := contains(activeWorkers, w)
		if exists != shouldExist {
			t.Errorf("Worker %s %s when it should %s", w,
				map[bool]string{true: "exists", false: "does not exist"}[exists],
				map[bool]string{true: "exist", false: "not exist"}[shouldExist])
		}
	}
}

// Helper function to check if a string is in a slice
func contains(slice []string, str string) bool {
	for _, s := range slice {
		if s == str {
			return true
		}
	}
	return false
}

func TestWorkerPool_ConcurrentWrite(t *testing.T) {
	var processedItems sync.Map
	wp, _ := NewWorkerPool[string, int](1000, 50*time.Millisecond, 500*time.Millisecond, func(key string, value int) {
		processedItems.Store(key, value)
	})
	// Concurrently write to the same worker
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			wp.Write("worker1", i)
			defer wg.Done()
		}(i)
	}
	wg.Wait()

	// Wait for processing to complete
	time.Sleep(100 * time.Millisecond)
	// Verify that the last value was processed
	if val, ok := processedItems.Load("worker1"); !ok {
		t.Error("No value was processed for worker1")
	} else if val.(int) < 0 || val.(int) >= 100 {
		t.Errorf("Processed value %v is out of expected range [0, 10)", val)
	}
}

func TestWorkerPool_NegativeIdleTime(t *testing.T) {
	wp, err := NewWorkerPool[string, int](1000, -1, 2*time.Millisecond, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Create a worker
	wp.Write("worker1", 1)

	// Workers should never be considered idle with zero idle time
	time.Sleep(100 * time.Millisecond)
	idleWorkers := wp.getIdleChannels()
	if idleWorkers != nil && len(idleWorkers) > 0 {
		t.Error("Workers were incorrectly marked as idle with negative idle time")
	}
}

func TestWorkerPool_ZeroCleanupCycle(t *testing.T) {
	wp, err := NewWorkerPool[string, int](1000, 10*time.Millisecond, 0, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Create a worker
	wp.Write("worker1", 1)

	// Wait for worker to become idle
	time.Sleep(12 * time.Millisecond)

	// Cleanup should not happen with zero cleanup cycle
	idleWorkers := wp.getIdleChannels()
	if len(idleWorkers) == 0 {
		t.Error("Workers were incorrectly cleaned up with zero cleanup cycle")
	}
}

func TestWorkerPool_ConcurrentWorkerCreation(t *testing.T) {
	wp, err := NewWorkerPool[string, int](1000, 50*time.Millisecond, 10*time.Millisecond, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Concurrently create workers with the same key
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			wp.Write("worker1", 1)
			wg.Done()
		}()
	}
	wg.Wait()

	// Verify that only one worker was created
	time.Sleep(10 * time.Millisecond)
	if wp.workerCount.Load() != 1 {
		t.Errorf("Expected 1 worker, got %d", wp.workerCount.Load())
	}
}

func TestWorkerPool_WorkerRecreationAfterCleanup(t *testing.T) {
	idleTime := 1000 * time.Millisecond
	cleanupCycle := 50 * time.Millisecond
	wp, err := NewWorkerPool[string, int](1000, idleTime, cleanupCycle, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Create and use a worker
	wp.Write("worker1", 1)

	// Wait for worker to become idle and be cleaned up
	time.Sleep(idleTime + cleanupCycle + 100*time.Millisecond)

	// Verify that the worker was removed
	if wp.workerCount.Load() != 0 {
		t.Errorf("Expected 0 worker after cleanup, got %d", wp.workerCount.Load())
	}

	// Try to write to the same worker again
	wp.Write("worker1", 2)

	// Verify that a new worker was created
	//time.Sleep(100 * time.Millisecond)
	if wp.workerCount.Load() != 1 {
		t.Errorf("Expected 1 worker after recreation, got %d", wp.workerCount.Load())
	}
}

func TestWorkerPool_ConcurrentCleanup(t *testing.T) {
	idleTime := 1000 * time.Millisecond
	cleanupCycle := 50 * time.Millisecond
	wp, err := NewWorkerPool[string, int](1000, idleTime, cleanupCycle, func(string, int) {})
	if err != nil {
		t.Fatalf("Failed to create worker pool: %v", err)
	}

	// Create multiple workers
	for i := 0; i < 10; i++ {
		wp.Write(fmt.Sprintf("worker%d", i), i)
	}

	// Wait for workers to become idle
	time.Sleep(idleTime)

	// Concurrently write to some workers while cleanup is happening
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			wp.Write("worker"+string(rune(i)), i)
			wg.Done()
		}(i)
	}
	wg.Wait()

	// Wait for cleanup cycle
	time.Sleep(cleanupCycle + 100*time.Millisecond)

	// Verify that active workers still exist and idle workers are gone
	for i := 0; i < 10; i++ {
		key := "worker" + string(rune(i))
		_, exists := wp.getWorker(key)
		shouldExist := i < 5 // Only first 5 workers should exist
		if exists != shouldExist {
			t.Errorf("Worker %s %s when it should %s", key,
				map[bool]string{true: "exists", false: "does not exist"}[exists],
				map[bool]string{true: "exist", false: "not exist"}[shouldExist])
		}
	}
}
