package wheel_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	wheel "delayed-delivery-wheel"
)

// TestCancel_FenceBothOrders pins the dispatch goroutine at the required
// fence point (after dequeue, before the START record write) and exercises
// both linearization orders. In the start-first order a second barrier in
// AfterStart parks the goroutine after the START record is durable and the
// state is Started but before the handler runs, so Cancel deterministically
// observes the started state. In each order the Cancel result and the exact
// handler call count must agree.
func TestCancel_FenceBothOrders(t *testing.T) {
	for _, order := range []string{"cancel-first", "start-first"} {
		t.Run(order, func(t *testing.T) {
			clock := wheel.NewFakeClock(0)
			calls := make(chan string, 8)
			beforeEnter := make(chan struct{}, 1)
			releaseBefore := make(chan struct{})
			afterStartEnter := make(chan struct{}, 1)
			releaseAfterStart := make(chan struct{})
			var closeBeforeOnce, closeAfterOnce sync.Once
			closeBefore := func() { closeBeforeOnce.Do(func() { close(releaseBefore) }) }
			closeAfter := func() { closeAfterOnce.Do(func() { close(releaseAfterStart) }) }
			t.Cleanup(closeBefore)
			t.Cleanup(closeAfter)

			var hooks wheel.Hooks
			hooks.BeforeStart = func(m *wheel.Message) {
				if m.ID != "race" {
					return
				}
				select {
				case beforeEnter <- struct{}{}:
				default:
				}
				<-releaseBefore // the spec's fence: between dequeue and START write
			}
			hooks.AfterStart = func(m *wheel.Message) {
				if m.ID != "race" {
					return
				}
				select {
				case afterStartEnter <- struct{}{}:
				default:
				}
				<-releaseAfterStart // park after START durable, before handler
			}

			s := newSched(t, clock, func(_ context.Context, m *wheel.Message) error {
				calls <- m.ID
				return nil
			}, func(c *wheel.Config) { c.Hooks = hooks })

			if _, err := s.Schedule("race", 1000, nil); err != nil {
				t.Fatalf("schedule: %v", err)
			}
			clock.Advance(1000) // tick 10 -> the race message is due
			waitSignal(t, beforeEnter, 5*time.Second, "dispatch reaching BeforeStart fence")

			switch order {
			case "cancel-first":
				// Cancel while the dispatch goroutine is parked BEFORE the
				// START write: cancel wins the unique linearization.
				err := s.Cancel("race")
				if err != nil {
					t.Fatalf("Cancel before START write: unexpected error %v", err)
				}
				closeBefore() // release the fence; dispatch re-checks state and skips
				s.WaitIdle()

				// Cancel won: the handler must never be invoked.
				select {
				case id := <-calls:
					t.Fatalf("handler called (%s) after successful cancel", id)
				default:
				}
				if n := len(calls); n != 0 {
					t.Fatalf("handler call channel has %d buffered calls, want 0", n)
				}
				// The CANCEL record is durable and the id is reusable.
				if _, err := s.Schedule("race", 1_000_000, nil); err != nil {
					t.Fatalf("id should be reusable after cancel: %v", err)
				}

			case "start-first":
				// Release the pre-START fence and wait until the START record
				// is durable; the AfterStart barrier holds the goroutine before
				// the handler, so Cancel races only against the committed start.
				closeBefore()
				waitSignal(t, afterStartEnter, 5*time.Second, "AfterStart barrier")
				err := s.Cancel("race")
				if !errors.Is(err, wheel.ErrAlreadyDelivered) {
					t.Fatalf("Cancel after START write: err=%v, want ErrAlreadyDelivered", err)
				}
				closeAfter() // let the handler run
				s.WaitIdle()

				// Delivery won: exactly one handler call.
				id := waitSignal(t, calls, 5*time.Second, "handler call")
				if id != "race" {
					t.Fatalf("handler called with id %q", id)
				}
				if n := len(calls); n != 0 {
					t.Fatalf("handler called %d extra times", n)
				}
			}
		})
	}
}

// TestCancel_StressUniqueResult runs many messages with concurrent cancelers
// while the clock sweeps; every id must end in exactly one outcome:
// either Cancel succeeded and the handler ran zero times, or delivery won
// and the handler ran exactly once. No id may be delivered twice in-process.
func TestCancel_StressUniqueResult(t *testing.T) {
	clock := wheel.NewFakeClock(0)
	var mu sync.Mutex
	delivered := make(map[string]int)
	cancelOK := make(map[string]bool)

	s := newSched(t, clock, func(_ context.Context, m *wheel.Message) error {
		mu.Lock()
		delivered[m.ID]++
		mu.Unlock()
		return nil
	})

	const n = 300
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("m%04d", i)
		deadline := int64((i%200)+1) * 100 // ticks 1..200, spans L1 and L2
		if _, err := s.Schedule(id, deadline, nil); err != nil {
			t.Fatalf("schedule %s: %v", id, err)
		}
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := g; i < n; i += 8 {
				id := fmt.Sprintf("m%04d", i)
				if err := s.Cancel(id); err == nil {
					mu.Lock()
					cancelOK[id] = true
					mu.Unlock()
				}
			}
		}(g)
	}

	clock.Advance(20_000) // reach tick 200 (all deadlines)
	s.WaitIdle()
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("m%04d", i)
		d := delivered[id]
		c := cancelOK[id]
		if d > 1 {
			t.Errorf("%s delivered %d times in one run", id, d)
		}
		if c && d != 0 {
			t.Errorf("%s: Cancel succeeded but handler ran %d times", id, d)
		}
		if !c && d != 1 {
			t.Errorf("%s: unresolved outcome cancelOK=%v delivered=%d", id, c, d)
		}
	}
}

// TestCancel_UnknownAndClosed covers the error contract.
func TestCancel_UnknownAndClosed(t *testing.T) {
	clock := wheel.NewFakeClock(0)
	s := newSched(t, clock, func(context.Context, *wheel.Message) error { return nil })
	if err := s.Cancel("nope"); !errors.Is(err, wheel.ErrNotFound) {
		t.Fatalf("cancel unknown: err=%v want ErrNotFound", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Cancel("nope"); !errors.Is(err, wheel.ErrClosed) {
		t.Fatalf("cancel after close: err=%v want ErrClosed", err)
	}
	if _, err := s.Schedule("x", 1, nil); !errors.Is(err, wheel.ErrClosed) {
		t.Fatalf("schedule after close: err=%v want ErrClosed", err)
	}
}
