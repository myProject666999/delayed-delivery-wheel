package wheel_test

import (
	"context"
	"sync"
	"testing"
	"time"

	wheel "delayed-delivery-wheel"
)

// recordedCall is one handler invocation captured by callLog. It contains
// only identity/timing fields plus the payload copy (test-side only; the
// library's own stats/metrics never carry payloads).
type recordedCall struct {
	ID         string
	Gen        uint64
	Seq        uint64
	Deadline   int64
	DeliveryAt int64
	Delay      int64
	CallAt     int64
	Duplicate  bool
	PayloadLen int
	Payload    []byte
	HandlerErr error
}

// callLog is a mutex-protected handler recorder driven by a FakeClock so
// CallAt records the clock value at invocation.
type callLog struct {
	mu     sync.Mutex
	calls  []recordedCall
	errFor func(*wheel.Message) error
}

func (l *callLog) handler(clock *wheel.FakeClock) wheel.Handler {
	return func(_ context.Context, m *wheel.Message) error {
		var herr error
		if l.errFor != nil {
			herr = l.errFor(m)
		}
		rec := recordedCall{
			ID:         m.ID,
			Gen:        m.Gen,
			Seq:        m.Seq,
			Deadline:   m.Deadline,
			DeliveryAt: m.DeliveryAt,
			Delay:      m.Delay,
			CallAt:     clock.NowMillis(),
			Duplicate:  m.Duplicate,
			PayloadLen: len(m.Payload),
			Payload:    append([]byte(nil), m.Payload...),
			HandlerErr: herr,
		}
		l.mu.Lock()
		l.calls = append(l.calls, rec)
		l.mu.Unlock()
		return herr
	}
}

func (l *callLog) snapshot() []recordedCall {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]recordedCall, len(l.calls))
	copy(out, l.calls)
	return out
}

func (l *callLog) len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.calls)
}

// newSchedDir builds a scheduler on an explicit directory. The scheduler is
// closed automatically at test end (a second explicit Close is harmless).
func newSchedDir(t *testing.T, dir string, clock wheel.Clock, h wheel.Handler, opts ...func(*wheel.Config)) *wheel.Scheduler {
	t.Helper()
	cfg := wheel.Config{
		DataDir: dir,
		Clock:   clock,
		Handler: h,
	}
	for _, o := range opts {
		o(&cfg)
	}
	s, err := wheel.New(cfg)
	if err != nil {
		t.Fatalf("wheel.New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// newSched builds a scheduler in a fresh temp directory.
func newSched(t *testing.T, clock wheel.Clock, h wheel.Handler, opts ...func(*wheel.Config)) *wheel.Scheduler {
	t.Helper()
	return newSchedDir(t, t.TempDir(), clock, h, opts...)
}

// waitSignal fails the test if ch is not signaled within d. Used only for
// test-side synchronization around fences; the library itself is sleep-free.
func waitSignal[T any](t *testing.T, ch <-chan T, d time.Duration, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(d):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}
