package worker

import (
	"sync"
	"testing"
	"time"
)

func TestNewWorker(t *testing.T) {
	tests := []struct {
		name        string
		bufferSize  int
		workerCount int32
		processor   func(int)
		wantErr     bool
	}{
		{
			name:        "valid parameters",
			bufferSize:  10,
			workerCount: 2,
			processor:   func(int) {},
			wantErr:     false,
		},
		{
			name:        "negative buffer size",
			bufferSize:  -1,
			workerCount: 2,
			processor:   func(int) {},
			wantErr:     true,
		},
		{
			name:        "zero worker count",
			bufferSize:  10,
			workerCount: 0,
			processor:   func(int) {},
			wantErr:     true,
		},
		{
			name:        "nil processor",
			bufferSize:  10,
			workerCount: 2,
			processor:   nil,
			wantErr:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w, err := NewWorker[int](tt.bufferSize, tt.workerCount, tt.processor)
			if (err != nil) != tt.wantErr {
				t.Errorf("NewWorker() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr && w == nil {
				t.Error("NewWorker() returned nil worker when no error expected")
			}
		})
	}
}

func TestWorker_Start(t *testing.T) {
	w, err := NewWorker[int](10, 2, func(int) {})
	if err != nil {
		t.Fatalf("Failed to create worker: %v", err)
	}

	// Test first start
	if !w.Start() {
		t.Error("Start() returned false on first start")
	}

	// Test second start
	if w.Start() {
		t.Error("Start() returned true on second start")
	}
}

func TestWorker_Write(t *testing.T) {
	w, err := NewWorker[int](1, 1, func(int) {})
	if err != nil {
		t.Fatalf("Failed to create worker: %v", err)
	}

	// Start the worker
	w.Start()

	// Test successful write
	if !w.Write(1) {
		t.Error("Write() failed when worker should be open")
	}

	// Test write after close
	w.Close()
	if w.Write(2) {
		t.Error("Write() succeeded when worker should be closed")
	}
}

func TestWorker_CloseAndWait(t *testing.T) {
	var wg sync.WaitGroup
	wg.Add(1)

	w, err := NewWorker[int](1, 1, func(int) {
		time.Sleep(100 * time.Millisecond)
		wg.Done()
	})
	if err != nil {
		t.Fatalf("Failed to create worker: %v", err)
	}

	w.Start()
	w.Write(1)
	w.CloseAndWait()

	// Verify that the worker processed the item
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// Success
	case <-time.After(200 * time.Millisecond):
		t.Error("CloseAndWait() did not wait for worker to finish")
	}
}

func TestWorker_IsDone(t *testing.T) {
	w, err := NewWorker[int](1, 1, func(int) {})
	if err != nil {
		t.Fatalf("Failed to create worker: %v", err)
	}

	// Worker should not be done before starting
	if w.IsDone() {
		t.Error("IsDone() returned true before starting")
	}

	w.Start()

	// Worker should not be done immediately after starting
	if w.IsDone() {
		t.Error("IsDone() returned true immediately after starting")
	}

	// Close and wait for worker to finish
	w.CloseAndWait()

	// Worker should be done after closing
	if !w.IsDone() {
		t.Error("IsDone() returned false after closing")
	}
}

func TestWorker_SetOnDone(t *testing.T) {
	done := make(chan struct{})
	w, err := NewWorker[int](1, 1, func(int) {})
	if err != nil {
		t.Fatalf("Failed to create worker: %v", err)
	}

	w.SetOnDone(func() {
		close(done)
	})

	w.Start()
	w.Write(1)
	w.CloseAndWait()

	// Verify that onDone callback was called
	select {
	case <-done:
		// Success
	case <-time.After(100 * time.Millisecond):
		t.Error("onDone callback was not called")
	}
} 