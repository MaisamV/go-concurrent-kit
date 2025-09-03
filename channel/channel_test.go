package channel

import (
	"testing"
	"time"
)

func TestNewAtomicChannel(t *testing.T) {
	tests := []struct {
		name       string
		bufferSize int
		wantErr    bool
	}{
		{"valid buffer size", 10, false},
		{"zero buffer size", 0, false},
		{"negative buffer size", -1, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ch, err := NewAtomicChannel[int](tt.bufferSize)
			if (err != nil) != tt.wantErr {
				t.Errorf("NewAtomicChannel() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr && ch == nil {
				t.Error("NewAtomicChannel() returned nil channel when no error expected")
			}
		})
	}
}

func TestAtomicChannel_Write(t *testing.T) {
	ch, err := NewAtomicChannel[int](1)
	if err != nil {
		t.Fatalf("Failed to create channel: %v", err)
	}

	// Test successful write
	if !ch.Write(1) {
		t.Error("Write() failed when channel should be open")
	}

	// Test write after close
	ch.Close()
	if ch.Write(2) {
		t.Error("Write() succeeded when channel should be closed")
	}
}

func TestAtomicChannel_Read(t *testing.T) {
	ch, err := NewAtomicChannel[int](1)
	if err != nil {
		t.Fatalf("Failed to create channel: %v", err)
	}

	// Test read from empty channel
	go func() {
		time.Sleep(100 * time.Millisecond)
		ch.Write(1)
	}()

	val, ok := ch.Read()
	if !ok || val != 1 {
		t.Errorf("Read() = %v, %v, want 1, true", val, ok)
	}

	// Test read after close
	ch.Close()
	val, ok = ch.Read()
	if ok {
		t.Error("Read() succeeded when channel should be closed")
	}
}

func TestAtomicChannel_Close(t *testing.T) {
	ch, err := NewAtomicChannel[int](1)
	if err != nil {
		t.Fatalf("Failed to create channel: %v", err)
	}

	// Test first close
	if !ch.Close() {
		t.Error("Close() returned false on first close")
	}

	// Test second close
	if ch.Close() {
		t.Error("Close() returned true on second close")
	}
}

func TestAtomicChannel_ReadAll(t *testing.T) {
	ch, err := NewAtomicChannel[int](3)
	if err != nil {
		t.Fatalf("Failed to create channel: %v", err)
	}

	// Write some values
	ch.Write(1)
	ch.Write(2)
	ch.Write(3)
	ch.Close()

	// Read all values
	var values []int
	for v := range ch.ReadAll() {
		values = append(values, v)
	}

	// Verify values
	if len(values) != 3 {
		t.Errorf("ReadAll() read %d values, want 3", len(values))
	}
	for i, v := range values {
		if v != i+1 {
			t.Errorf("values[%d] = %d, want %d", i, v, i+1)
		}
	}
} 