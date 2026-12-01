package wheel_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	wheel "delayed-delivery-wheel"
)

// TestClose_DoesNotFirePendingAndPreservesLog verifies Close stops the driver
// without firing far-future messages and leaves the WAL pending records for
// the next restart; after Close the Done channel is closed and no driver
// goroutine remains (Done closure is the observable exit).
func TestClose_DoesNotFirePendingAndPreservesLog(t *testing.T) {
	dir := t.TempDir()
	clock := wheel.NewFakeClock(0)
	log := &callLog{}
	s := newSchedDir(t, dir, clock, log.handler(clock))

	if _, err := s.Schedule("future", 10_000_000, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("driver did not exit after Close")
	}
	if n := log.len(); n != 0 {
		t.Fatalf("Close fired %d pending messages", n)
	}

	c2 := wheel.NewFakeClock(0)
	log2 := &callLog{}
	s2 := newSchedDir(t, dir, c2, log2.handler(c2))
	ids := s2.PendingIDs()
	if len(ids) != 1 || ids[0] != "future" {
		t.Fatalf("pending after reopen=%v want [future]", ids)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestClose_WaitsForRunningHandler verifies Close blocks until the in-flight
// handler returns, then exits cleanly.
func TestClose_WaitsForRunningHandler(t *testing.T) {
	clock := wheel.NewFakeClock(0)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	releaseHandler := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseHandler)

	s := newSched(t, clock, func(_ context.Context, m *wheel.Message) error {
		if m.ID == "slow" {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
		}
		return nil
	})
	if _, err := s.Schedule("slow", 100, nil); err != nil {
		t.Fatal(err)
	}
	clock.Advance(100)
	waitSignal(t, entered, 5*time.Second, "slow handler entry")

	closed := make(chan struct{})
	go func() {
		_ = s.Close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("Close returned while handler was still running")
	case <-time.After(100 * time.Millisecond):
	}
	releaseHandler()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after handler finished")
	}
}

// TestHandlerError_GoesToFailureListAndDispatcherSurvives checks that a
// handler error is recorded for query, not retried, and that later messages
// still deliver on the same dispatch goroutine.
func TestHandlerError_FailureListAndContinues(t *testing.T) {
	clock := wheel.NewFakeClock(0)
	var mu sync.Mutex
	var handled []string
	h := func(_ context.Context, m *wheel.Message) error {
		mu.Lock()
		handled = append(handled, m.ID)
		mu.Unlock()
		if m.ID == "bad" {
			return errors.New("handler boom")
		}
		return nil
	}
	s := newSched(t, clock, h)

	if _, err := s.Schedule("bad", 100, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Schedule("good", 200, nil); err != nil {
		t.Fatal(err)
	}
	clock.Advance(300) // ticks 1..3
	s.WaitIdle()

	fs := s.Failures()
	if len(fs) != 1 {
		t.Fatalf("failures=%+v want 1", fs)
	}
	f := fs[0]
	if f.ID != "bad" || f.Gen != 1 || !strings.Contains(f.Err, "handler boom") {
		t.Errorf("failure record=%+v", f)
	}
	if f.Delay != 0 { // deadline 100 -> tick1 boundary 100
		t.Errorf("failure delay=%d want 0", f.Delay)
	}
	if len(f.Err) > 0 && strings.Contains(f.Err, "payload") {
		t.Errorf("failure error leaks payload-ish text: %q", f.Err)
	}

	// No automatic retry: bad was invoked exactly once so far.
	mu.Lock()
	badCount := 0
	for _, id := range handled {
		if id == "bad" {
			badCount++
		}
	}
	mu.Unlock()
	if badCount != 1 {
		t.Fatalf("bad handler invoked %d times, want 1 (no auto retry)", badCount)
	}

	// Dispatcher still alive: a later message delivers.
	if _, err := s.Schedule("later", 500, nil); err != nil {
		t.Fatal(err)
	}
	clock.Advance(300) // 300 -> 600
	s.WaitIdle()

	mu.Lock()
	defer mu.Unlock()
	want := []string{"bad", "good", "later"}
	if len(handled) != len(want) {
		t.Fatalf("handled=%v want %v", handled, want)
	}
	for i, w := range want {
		if handled[i] != w {
			t.Errorf("handled order[%d]=%s want %s (all=%v)", i, handled[i], w, handled)
		}
	}
	if fs := s.Failures(); len(fs) != 1 {
		t.Fatalf("failure list grew to %d", len(fs))
	}
}

// TestClockRewind_NoRedeliveryAndWheelWaits checks the rollback semantics:
// delivered messages are not redelivered when the clock goes backwards and
// crosses the old position again; the wheel only advances past its current
// frontier.
func TestClockRewind_NoRedelivery(t *testing.T) {
	clock := wheel.NewFakeClock(0)
	log := &callLog{}
	s := newSched(t, clock, log.handler(clock))

	if _, err := s.Schedule("a", 100, nil); err != nil { // tick 1
		t.Fatal(err)
	}
	clock.Advance(100)
	s.WaitIdle()
	if n := log.len(); n != 1 {
		t.Fatalf("initial delivery count=%d want 1", n)
	}

	// Rewind to 0 and walk back over the already-serviced tick 1.
	clock.Set(0)
	clock.Advance(100) // back to 100: tick 1 already serviced
	s.WaitIdle()
	clock.Advance(100) // to 200: tick 2 empty
	s.WaitIdle()
	if n := log.len(); n != 1 {
		t.Fatalf("after rewind and re-crossing old position got %d calls, want 1", n)
	}

	// A new message scheduled while the clock is at 200 with deadline 50 must
	// wait for tick 3 (the wheel frontier is tick 2), i.e. delivery at 300.
	if _, err := s.Schedule("b", 50, nil); err != nil {
		t.Fatal(err)
	}
	clock.Advance(100) // 200 -> 300
	s.WaitIdle()

	calls := log.snapshot()
	if len(calls) != 2 {
		t.Fatalf("calls=%d want 2: %+v", len(calls), calls)
	}
	if calls[0].ID != "a" || calls[1].ID != "b" {
		t.Fatalf("order=%v want [a b]", callIDs(calls))
	}
	if calls[1].DeliveryAt != 300 {
		t.Errorf("rewind-era message delivered at %d want 300", calls[1].DeliveryAt)
	}
}

// TestHandlerPanic_DoesNotKillDispatcher ensures a panicking handler is
// converted into a failure and the single dispatch goroutine keeps running.
func TestHandlerPanic_DoesNotKillDispatcher(t *testing.T) {
	clock := wheel.NewFakeClock(0)
	var mu sync.Mutex
	var handled []string
	s := newSched(t, clock, func(_ context.Context, m *wheel.Message) error {
		mu.Lock()
		handled = append(handled, m.ID)
		mu.Unlock()
		if m.ID == "panic" {
			panic("boom in handler")
		}
		return nil
	})
	if _, err := s.Schedule("panic", 100, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Schedule("ok", 200, nil); err != nil {
		t.Fatal(err)
	}
	clock.Advance(300)
	s.WaitIdle()

	if fs := s.Failures(); len(fs) != 1 || !strings.Contains(fs[0].Err, "panic") {
		t.Fatalf("panic failures=%+v", fs)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(handled) != 2 || handled[0] != "panic" || handled[1] != "ok" {
		t.Fatalf("handled=%v want [panic ok]", handled)
	}
}
