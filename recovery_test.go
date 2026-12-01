package wheel_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	wheel "delayed-delivery-wheel"
)

// TestRecovery_GenerationReuse is the exact log sequence from the spec:
// schedule x, complete x, schedule x again, then crash/restart. The second
// generation must still be pending and must deliver exactly once with Gen=2;
// the old generation's COMPLETE must not erase it.
func TestRecovery_GenerationReuse(t *testing.T) {
	dir := t.TempDir()

	clock1 := wheel.NewFakeClock(0)
	log1 := &callLog{}
	s1 := newSchedDir(t, dir, clock1, log1.handler(clock1))

	if _, err := s1.Schedule("x", 100, []byte("first")); err != nil {
		t.Fatal(err)
	}
	clock1.Advance(100) // tick 1 -> first generation delivered and completed
	s1.WaitIdle()
	if log1.len() != 1 || log1.snapshot()[0].Gen != 1 {
		t.Fatalf("first generation delivery: %+v", log1.snapshot())
	}

	// Reschedule same id after completion -> generation 2, far future.
	if _, err := s1.Schedule("x", 1_000_000, []byte("second")); err != nil {
		t.Fatalf("reschedule after complete: %v", err)
	}
	if err := s1.Close(); err != nil { // graceful close preserves pending log
		t.Fatal(err)
	}

	clock2 := wheel.NewFakeClock(0)
	log2 := &callLog{}
	s2 := newSchedDir(t, dir, clock2, log2.handler(clock2))

	ids := s2.PendingIDs()
	if len(ids) != 1 || ids[0] != "x" {
		t.Fatalf("after restart pending=%v, want [x]", ids)
	}

	clock2.Advance(1_000_100) // cover tick 10000 (deadline 1_000_000)
	s2.WaitIdle()

	calls := log2.snapshot()
	if len(calls) != 1 {
		t.Fatalf("restart deliveries=%d, want 1: %+v", len(calls), calls)
	}
	c := calls[0]
	if c.ID != "x" || c.Gen != 2 {
		t.Fatalf("recovered call id=%s gen=%d, want x/gen2", c.ID, c.Gen)
	}
	if c.DeliveryAt != 1_000_000 || c.Delay != 0 {
		t.Fatalf("gen2 deliveryAt=%d delay=%d", c.DeliveryAt, c.Delay)
	}
	if string(c.Payload) != "second" {
		t.Fatalf("gen2 payload=%q", c.Payload)
	}
}

// TestRecovery_ExpiredOrderOnRestart schedules messages, closes without
// delivering, then restarts with the clock already far ahead. The recovered
// expired batch must be delivered in (deadline, schedule order) order.
func TestRecovery_ExpiredOrderOnRestart(t *testing.T) {
	dir := t.TempDir()

	c1 := wheel.NewFakeClock(0)
	s1 := newSchedDir(t, dir, c1, func(context.Context, *wheel.Message) error { return nil })
	specs := []struct {
		id       string
		deadline int64
	}{
		{"p3", 50},   // tick 1, deadline 50
		{"p1", 100},  // tick 1, deadline 100
		{"p2", 200},  // tick 2
		{"p4", 6401}, // tick 65
	}
	for _, sp := range specs {
		if _, err := s1.Schedule(sp.id, sp.deadline, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	// Restart with the clock already at 10000ms: the startup sweep catches up.
	c2 := wheel.NewFakeClock(10_000)
	log2 := &callLog{}
	s2 := newSchedDir(t, dir, c2, log2.handler(c2))
	s2.WaitIdle() // startup pump reaches tick 100

	calls := log2.snapshot()
	wantOrder := []string{"p3", "p1", "p2", "p4"}
	if len(calls) != len(wantOrder) {
		t.Fatalf("delivered %d, want %d: %+v", len(calls), len(wantOrder), calls)
	}
	for i, want := range wantOrder {
		if calls[i].ID != want {
			t.Errorf("recovery order[%d]=%s, want %s (all=%v)", i, calls[i].ID, want, callIDs(calls))
		}
		if calls[i].Duplicate {
			t.Errorf("%s unexpectedly marked duplicate (no START records existed)", want)
		}
	}
}

// TestRecovery_CrashMidDeliveryMarksDuplicate simulates a process crashing
// while the handler is running (SCHED+START durable, no COMPLETE): the
// "crashed" scheduler is frozen inside its handler while a fresh scheduler
// replays the same WAL. The recovered instance must carry Duplicate=true and
// be delivered once by the new scheduler. Afterwards the frozen scheduler is
// released and closed cleanly.
func TestRecovery_CrashMidDeliveryMarksDuplicate(t *testing.T) {
	dir := t.TempDir()

	c1 := wheel.NewFakeClock(0)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	releaseHandler := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseHandler)

	s1 := newSchedDir(t, dir, c1, func(_ context.Context, m *wheel.Message) error {
		if m.ID == "dup" {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release // freeze as if the process crashed here
		}
		return nil
	})
	if _, err := s1.Schedule("dup", 100, []byte("payload")); err != nil {
		t.Fatal(err)
	}
	c1.Advance(100)
	waitSignal(t, entered, 5*time.Second, "frozen handler entry")

	// New process (scheduler) opens the same WAL and replays SCHED+START.
	c2 := wheel.NewFakeClock(0)
	log2 := &callLog{}
	s2 := newSchedDir(t, dir, c2, log2.handler(c2))
	if ids := s2.PendingIDs(); len(ids) != 1 || ids[0] != "dup" {
		t.Fatalf("recovered pending=%v", ids)
	}
	c2.Advance(100)
	s2.WaitIdle()

	calls := log2.snapshot()
	if len(calls) != 1 {
		t.Fatalf("recovery deliveries=%d want 1: %+v", len(calls), calls)
	}
	if !calls[0].Duplicate {
		t.Fatalf("recovered mid-delivery message not marked duplicate: %+v", calls[0])
	}
	if calls[0].PayloadLen != len("payload") {
		t.Fatalf("duplicate delivery payload len=%d", calls[0].PayloadLen)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}

	// Unfreeze the original "crashed" scheduler and let it wind down. Its
	// handler returns and its loop exits on Close.
	releaseHandler()
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	// A third replay must find the instance terminal (COMPLETE from the
	// recovery delivery is present; the frozen writer's late COMPLETE is a
	// valid same-generation frame and does not resurrect anything).
	c3 := wheel.NewFakeClock(0)
	log3 := &callLog{}
	s3 := newSchedDir(t, dir, c3, log3.handler(c3))
	if ids := s3.PendingIDs(); len(ids) != 0 {
		t.Fatalf("after full resolution pending=%v, want empty", ids)
	}
	c3.Advance(1000)
	s3.WaitIdle()
	if n := log3.len(); n != 0 {
		t.Fatalf("third restart delivered %d messages, want 0", n)
	}
}

// TestRecovery_MultipleRestartsKeepsExactlyOncePerGeneration exercises several
// close/reopen cycles with pending messages and ensures no duplication.
func TestRecovery_MultipleRestarts(t *testing.T) {
	dir := t.TempDir()
	clock := wheel.NewFakeClock(0)
	log := &callLog{}
	s := newSchedDir(t, dir, clock, log.handler(clock))
	for i := 0; i < 50; i++ {
		id := fmt.Sprintf("msg-%02d", i)
		if _, err := s.Schedule(id, int64(1000+i*100), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen twice without advancing; pending set must survive.
	for round := 0; round < 2; round++ {
		c := wheel.NewFakeClock(0)
		l := &callLog{}
		s = newSchedDir(t, dir, c, l.handler(c))
		if ids := s.PendingIDs(); len(ids) != 50 {
			t.Fatalf("round %d pending=%d want 50", round, len(ids))
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// Final open and sweep everything.
	c := wheel.NewFakeClock(0)
	finalLog := &callLog{}
	s = newSchedDir(t, dir, c, finalLog.handler(c))
	c.Advance(10_000) // deadlines up to 5900 -> ticks up to 59
	s.WaitIdle()
	calls := finalLog.snapshot()
	if len(calls) != 50 {
		t.Fatalf("final sweep calls=%d want 50", len(calls))
	}
	seen := map[string]int{}
	for _, cl := range calls {
		seen[cl.ID]++
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("%s delivered %d times", id, n)
		}
	}
}
