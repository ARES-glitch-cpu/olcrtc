package client

import (
	"context"
	"sync/atomic"
)

const defaultMaxTCPStreams = 512

// StreamStatsFunc reports the number of active TCP CONNECT streams and the configured limit.
type StreamStatsFunc func(active, limit int)

type streamLimiter struct {
	slots    chan struct{}
	active   atomic.Int32
	limit    int
	onChange StreamStatsFunc
}

func newStreamLimiter(limit int, onChange StreamStatsFunc) *streamLimiter {
	if limit <= 0 {
		limit = defaultMaxTCPStreams
	}
	if limit > defaultMaxTCPStreams {
		limit = defaultMaxTCPStreams
	}
	return &streamLimiter{
		slots:    make(chan struct{}, limit),
		limit:    limit,
		onChange: onChange,
	}
}

func (l *streamLimiter) acquire(ctx context.Context) bool {
	select {
	case l.slots <- struct{}{}:
		active := int(l.active.Add(1))
		if l.onChange != nil {
			l.onChange(active, l.limit)
		}
		return true
	case <-ctx.Done():
		return false
	}
}

func (l *streamLimiter) release() {
	select {
	case <-l.slots:
		active := int(l.active.Add(-1))
		if l.onChange != nil {
			l.onChange(active, l.limit)
		}
	default:
		// A release without an acquired slot must not block deferred cleanup.
	}
}

func (l *streamLimiter) status() (active, limit int) {
	return int(l.active.Load()), l.limit
}
