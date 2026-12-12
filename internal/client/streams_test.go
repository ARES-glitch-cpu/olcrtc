package client

import (
	"context"
	"testing"
)

func TestStreamLimiterCapsConcurrentStreams(t *testing.T) {
	var snapshots [][2]int
	limiter := newStreamLimiter(2, func(active, limit int) {
		snapshots = append(snapshots, [2]int{active, limit})
	})

	if !limiter.acquire(context.Background()) || !limiter.acquire(context.Background()) {
		t.Fatal("acquire failed before the configured limit")
	}
	if active, limit := limiter.status(); active != 2 || limit != 2 {
		t.Fatalf("status = %d/%d, want 2/2", active, limit)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if limiter.acquire(ctx) {
		t.Fatal("acquire succeeded after the limit was reached and context canceled")
	}

	limiter.release()
	if !limiter.acquire(context.Background()) {
		t.Fatal("acquire failed after one slot was released")
	}
	limiter.release()
	limiter.release()

	if active, limit := limiter.status(); active != 0 || limit != 2 {
		t.Fatalf("final status = %d/%d, want 0/2", active, limit)
	}
	want := [][2]int{{1, 2}, {2, 2}, {1, 2}, {2, 2}, {1, 2}, {0, 2}}
	if len(snapshots) != len(want) {
		t.Fatalf("callback count = %d, want %d", len(snapshots), len(want))
	}
	for i := range want {
		if snapshots[i] != want[i] {
			t.Fatalf("callback[%d] = %v, want %v", i, snapshots[i], want[i])
		}
	}
}

func TestStreamLimiterDefaultAndUpperBound(t *testing.T) {
	if got := newStreamLimiter(0, nil).limit; got != defaultMaxTCPStreams {
		t.Fatalf("default limit = %d, want %d", got, defaultMaxTCPStreams)
	}
	if got := newStreamLimiter(defaultMaxTCPStreams+10, nil).limit; got != defaultMaxTCPStreams {
		t.Fatalf("upper bound = %d, want %d", got, defaultMaxTCPStreams)
	}
}
