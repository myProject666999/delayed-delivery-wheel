package wheel_test

import (
	"context"
	"sync"
	"testing"

	wheel "delayed-delivery-wheel"
)

// acceptanceSpec is the exact clock-jump acceptance example from the spec:
// at t=0 schedule deadlines 50, 6400, 409601, 26214400; jump to 30000000.
var acceptanceSpecs = []struct {
	id         string
	deadline   int64
	wantDelay  int64
	wantCallAt int64 // clock value observed inside the handler on the step path
}{
	{"m50", 50, 50, 100},
	{"m6400", 6400, 0, 6400},
	{"m409601", 409601, 99, 409700},
	{"m26214400", 26214400, 0, 26214400},
}

func scheduleAcceptance(t *testing.T, s *wheel.Scheduler) {
	t.Helper()
	for _, sp := range acceptanceSpecs {
		if _, err := s.Schedule(sp.id, sp.deadline, []byte(sp.id)); err != nil {
			t.Fatalf("schedule %s: %v", sp.id, err)
		}
	}
}

func assertAcceptanceResult(t *testing.T, log *callLog) []recordedCall {
	t.Helper()
	calls := log.snapshot()
	if len(calls) != len(acceptanceSpecs) {
		t.Fatalf("got %d handler calls, want %d: %+v", len(calls), len(acceptanceSpecs), calls)
	}
	for i, sp := range acceptanceSpecs {
		c := calls[i]
		if c.ID != sp.id {
			t.Errorf("delivery order[%d]=%s, want %s (full order: %v)", i, c.ID, sp.id, callIDs(calls))
		}
		if c.Delay != sp.wantDelay {
			t.Errorf("%s delay=%d, want %d (deliveryAt=%d deadline=%d)",
				sp.id, c.Delay, sp.wantDelay, c.DeliveryAt, sp.deadline)
		}
		if c.Gen != 1 {
			t.Errorf("%s gen=%d, want 1", sp.id, c.Gen)
		}
	}
	return calls
}

func callIDs(calls []recordedCall) []string {
	ids := make([]string, len(calls))
	for i, c := range calls {
		ids[i] = c.ID
	}
	return ids
}

// TestAcceptance_JumpAndStepEquivalence runs the mandated example two ways
// and requires identical order/count/delay; only the clock value observed at
// the call may differ.
func TestAcceptance_JumpAndStepEquivalence(t *testing.T) {
	t.Run("single jump to 30000000", func(t *testing.T) {
		clock := wheel.NewFakeClock(0)
		log := &callLog{}
		s := newSched(t, clock, log.handler(clock))
		scheduleAcceptance(t, s)

		clock.Advance(30_000_000)
		s.WaitIdle()
		calls := assertAcceptanceResult(t, log)
		for _, c := range calls {
			if c.CallAt != 30_000_000 {
				t.Errorf("jump path %s observed clock=%d, want 30000000", c.ID, c.CallAt)
			}
		}

		// Ten more ticks after the jump: no further deliveries.
		for i := 0; i < 10; i++ {
			clock.Advance(100)
		}
		s.WaitIdle()
		if n := log.len(); n != 4 {
			t.Fatalf("after 10 extra ticks got %d calls, want 4", n)
		}
	})

	t.Run("one tick at a time to 30000000", func(t *testing.T) {
		clock := wheel.NewFakeClock(0)
		log := &callLog{}
		s := newSched(t, clock, log.handler(clock))
		scheduleAcceptance(t, s)

		// Synchronize only at the four ticks that deliver the spec messages
		// so the handler-observed clock equals the boundary time.
		syncTick := map[int64]int64{}
		for _, sp := range acceptanceSpecs {
			syncTick[sp.wantCallAt/100] = sp.wantCallAt
		}
		for tick := int64(1); tick <= 300_000; tick++ {
			clock.Advance(100)
			if wantAt, ok := syncTick[tick]; ok {
				s.WaitIdle()
				_ = wantAt
			}
		}
		s.WaitIdle()
		for i := 0; i < 10; i++ {
			clock.Advance(100)
		}
		s.WaitIdle()

		calls := assertAcceptanceResult(t, log)
		for i, sp := range acceptanceSpecs {
			if calls[i].CallAt != sp.wantCallAt {
				t.Errorf("step path %s call clock=%d, want boundary %d",
					sp.id, calls[i].CallAt, sp.wantCallAt)
			}
		}
	})

	// Cross-path comparison of the deterministic result fields.
	jump := runAcceptancePath(t, true)
	step := runAcceptancePath(t, false)
	if len(jump) != len(step) {
		t.Fatalf("path call count differs: jump=%d step=%d", len(jump), len(step))
	}
	for i := range jump {
		a, b := jump[i], step[i]
		if a.ID != b.ID || a.Gen != b.Gen || a.Seq != b.Seq ||
			a.Deadline != b.Deadline || a.DeliveryAt != b.DeliveryAt ||
			a.Delay != b.Delay || a.Duplicate != b.Duplicate {
			t.Errorf("paths diverge at position %d:\n jump=%+v\n step=%+v", i, a, b)
		}
	}
}

// runAcceptancePath runs the four-message scenario with one big jump
// (jump=true) or per-tick stepping (jump=false) and returns the recorded
// calls. Each run uses its own temp WAL and clock.
func runAcceptancePath(t *testing.T, jump bool) []recordedCall {
	t.Helper()
	clock := wheel.NewFakeClock(0)
	log := &callLog{}
	s := newSched(t, clock, log.handler(clock))
	scheduleAcceptance(t, s)
	if jump {
		clock.Advance(30_000_000)
		s.WaitIdle()
	} else {
		for tick := int64(1); tick <= 300_000; tick++ {
			clock.Advance(100)
		}
		s.WaitIdle()
	}
	return log.snapshot()
}

// TestRounding_BoundaryExamplesAtZero checks every rounding example given for
// a clock starting at 0.
func TestRounding_BoundaryExamplesAtZero(t *testing.T) {
	cases := []struct {
		id       string
		deadline int64
		wantAt   int64
	}{
		{"d1", 1, 100},
		{"d100", 100, 100},
		{"d101", 101, 200}, // delay must be 99
		{"d6400", 6400, 6400},
		{"d6401", 6401, 6500},
		{"d409600", 409600, 409600},
		{"d409601", 409601, 409700},
		{"d26214400", 26214400, 26214400},
	}
	clock := wheel.NewFakeClock(0)
	log := &callLog{}
	s := newSched(t, clock, log.handler(clock))
	for _, c := range cases {
		if _, err := s.Schedule(c.id, c.deadline, nil); err != nil {
			t.Fatal(err)
		}
	}
	clock.Advance(26_214_400)
	s.WaitIdle()

	calls := log.snapshot()
	if len(calls) != len(cases) {
		t.Fatalf("want %d calls, got %d", len(cases), len(calls))
	}
	byID := make(map[string]recordedCall, len(calls))
	for _, c := range calls {
		byID[c.ID] = c
	}
	for _, c := range cases {
		got, ok := byID[c.id]
		if !ok {
			t.Errorf("missing call for %s", c.id)
			continue
		}
		if got.DeliveryAt != c.wantAt {
			t.Errorf("%s deadline=%d delivered at %d, want %d", c.id, c.deadline, got.DeliveryAt, c.wantAt)
		}
		if wantDelay := c.wantAt - c.deadline; got.Delay != wantDelay {
			t.Errorf("%s delay=%d, want %d", c.id, got.Delay, wantDelay)
		}
	}
}

// TestRounding_ClockAt250_ExpiredWaitsForNextBoundary checks the t=250
// examples: deadlines 260 and 250 -> 300; already-expired deadline 200 also
// -> 300 and is not executed in the scheduling goroutine. Within the tick the
// order is deadline ascending.
func TestRounding_ClockAt250_ExpiredWaitsFor300(t *testing.T) {
	clock := wheel.NewFakeClock(250)
	log := &callLog{}
	s := newSched(t, clock, log.handler(clock))
	s.WaitIdle() // let the startup catch-up over ticks 1..2 settle

	cases := []struct {
		id       string
		deadline int64
	}{
		{"a260", 260},
		{"a250", 250},
		{"a200expired", 200},
	}
	for _, c := range cases {
		if _, err := s.Schedule(c.id, c.deadline, nil); err != nil {
			t.Fatal(err)
		}
	}

	// At clock 299 no boundary beyond 200 has been reached for these
	// messages; nothing may fire.
	clock.Advance(49) // 250 -> 299
	s.WaitIdle()
	if n := log.len(); n != 0 {
		t.Fatalf("messages delivered before 300 boundary: %d", n)
	}

	clock.Advance(1) // 299 -> 300
	s.WaitIdle()

	calls := log.snapshot()
	if len(calls) != 3 {
		t.Fatalf("want 3 calls at 300, got %d: %+v", len(calls), calls)
	}
	wantOrder := []string{"a200expired", "a250", "a260"}
	for i, want := range wantOrder {
		if calls[i].ID != want {
			t.Errorf("within-tick order[%d]=%s, want %s", i, calls[i].ID, want)
		}
		if calls[i].DeliveryAt != 300 {
			t.Errorf("%s DeliveryAt=%d, want 300", calls[i].ID, calls[i].DeliveryAt)
		}
	}
}

// TestStats_EmptyTicksReportZeroChecks exercises the hook contract on a small
// scenario: an empty tick reports Checked==0; the tick that fires a slot
// reports the slot size.
func TestStats_EmptyTicksReportZeroChecks(t *testing.T) {
	clock := wheel.NewFakeClock(0)
	var mu struct {
		sync.Mutex
		reports []wheel.TickReport
	}
	s := newSched(t, clock, func(_ context.Context, _ *wheel.Message) error { return nil },
		func(c *wheel.Config) {
			c.Stats = wheel.StatsFunc(func(r wheel.TickReport) {
				mu.Lock()
				mu.reports = append(mu.reports, r)
				mu.Unlock()
			})
		})
	if _, err := s.Schedule("only", 100, nil); err != nil { // tick 1
		t.Fatal(err)
	}
	clock.Advance(300) // ticks 1..3
	s.WaitIdle()

	mu.Lock()
	reports := append([]wheel.TickReport(nil), mu.reports...)
	mu.Unlock()

	byTick := map[int64]wheel.TickReport{}
	for _, r := range reports {
		byTick[r.Tick] = r
	}
	if r := byTick[2]; r.Checked != 0 {
		t.Errorf("empty tick 2 Checked=%d, want 0 (report=%+v)", r.Checked, r)
	}
	if r := byTick[3]; r.Checked != 0 {
		t.Errorf("empty tick 3 Checked=%d, want 0", r.Checked)
	}
	if r := byTick[1]; r.L1Fired != 1 || r.Checked != 1 {
		t.Errorf("tick 1 report=%+v, want L1Fired=1 Checked=1", r)
	}
}
