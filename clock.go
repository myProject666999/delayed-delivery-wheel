package wheel

import (
	"sync"
	"time"
)

// TickMillis is the fixed wheel tick length: 100 milliseconds.
//
// Every delivery boundary is a clock millisecond value divisible by
// TickMillis. A message whose deadline is D is rounded UP to the next such
// boundary (ceil(D/TickMillis)*TickMillis), so delivery never happens before
// the deadline and is at most one tick late relative to the rounded boundary.
const TickMillis int64 = 100

// Clock is the single source of time used by the scheduler. Production code
// injects SystemClock; tests inject FakeClock and advance it manually, so
// the library never depends on wall-clock sleeps for its timing.
type Clock interface {
	// NowMillis returns the current time on the clock's timeline, in
	// milliseconds. The timeline is absolute (epoch-like); only differences
	// and multiples of TickMillis matter.
	NowMillis() int64
}

// WakeClock is optionally implemented by clocks that can wake the scheduler
// driver when time moves. FakeClock implements it; a plain Clock (such as
// SystemClock) makes the driver fall back to a 100ms real ticker.
type WakeClock interface {
	Clock
	// WakeChan returns a channel that is closed whenever the clock is moved
	// forward/backward. The channel returned by successive calls may differ;
	// a closed channel is the broadcast signal.
	WakeChan() <-chan struct{}
}

// FakeClock is a deterministic manual clock for tests. Advancing it notifies
// every scheduler driven by it through the WakeClock mechanism.
type FakeClock struct {
	mu   sync.Mutex
	now  int64
	wake chan struct{}
}

// NewFakeClock creates a FakeClock starting at startMillis.
func NewFakeClock(startMillis int64) *FakeClock {
	return &FakeClock{now: startMillis, wake: make(chan struct{})}
}

// NowMillis implements Clock.
func (c *FakeClock) NowMillis() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward by deltaMillis (delta must be >= 0).
func (c *FakeClock) Advance(deltaMillis int64) {
	c.Set(c.NowMillis() + deltaMillis)
}

// Set moves the clock to an absolute value, including backwards (clock
// rollback). The wake channel is broadcast on every call.
func (c *FakeClock) Set(millis int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = millis
	close(c.wake)
	c.wake = make(chan struct{})
}

// WakeChan implements WakeClock.
func (c *FakeClock) WakeChan() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.wake
}

// SystemClock reads the real wall clock. It is the default Clock.
type SystemClock struct{}

// NowMillis implements Clock using time.Now.
func (SystemClock) NowMillis() int64 {
	return time.Now().UnixMilli()
}
