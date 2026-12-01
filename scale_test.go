package wheel_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	wheel "delayed-delivery-wheel"
)

// TestMillionMessages_StatsHook asserts the two scale guarantees from the
// spec with exactly 1,000,000 distinct deadlines:
//
//   - ticks with no due messages and no demotion scan report Checked == 0
//     (the wheel never scans all messages per tick);
//   - at the tick where a populated second-level slot is demoted, the hook's
//     checked count equals that slot's message count.
//
// The distribution places 5,000 messages in a single L2 slot (target ticks
// 129..178, so none is due at the demotion tick 128) and the remaining
// 995,000 in far L3 slots (deadlines 10_000_000+), which are untouched by
// the short sweep.
func TestMillionMessages_StatsHook(t *testing.T) {
	if testing.Short() {
		t.Skip("million-message scale test skipped in -short mode")
	}
	const total = 1_000_000
	const specialN = 5_000
	const bulkN = total - specialN

	clock := wheel.NewFakeClock(0)
	var recMu sync.Mutex
	reports := make([]wheel.TickReport, 0, 128)
	var delivered int64
	var delMu sync.Mutex

	s := newSched(t, clock, func(_ context.Context, _ *wheel.Message) error {
		delMu.Lock()
		delivered++
		delMu.Unlock()
		return nil
	}, func(c *wheel.Config) {
		c.Sync = wheel.SyncWrite // throughput policy; durability contract is tested elsewhere
		c.CompactThresholdBytes = -1
		c.Stats = wheel.StatsFunc(func(r wheel.TickReport) {
			recMu.Lock()
			reports = append(reports, r)
			recMu.Unlock()
		})
	})

	start := time.Now()
	for i := 0; i < specialN; i++ {
		id := fmt.Sprintf("special-%05d", i)
		deadline := int64(12801 + i) // 12801..17800 -> ticks 129..178, all in L2 slot 2
		if _, err := s.Schedule(id, deadline, nil); err != nil {
			t.Fatalf("schedule special %d: %v", i, err)
		}
	}
	for i := 0; i < bulkN; i++ {
		id := fmt.Sprintf("bulk-%07d", i)
		deadline := int64(10_000_000 + i) // distinct, ticks ~100000..109950 -> L3
		if _, err := s.Schedule(id, deadline, nil); err != nil {
			t.Fatalf("schedule bulk %d: %v", i, err)
		}
	}
	schedDur := time.Since(start)

	snap := s.WheelSnapshot()
	if snap.L2[2] != specialN {
		t.Fatalf("L2 slot 2 holds %d, want %d", snap.L2[2], specialN)
	}
	l3Total := 0
	for _, n := range snap.L3 {
		l3Total += n
	}
	if l3Total != bulkN {
		t.Fatalf("L3 total=%d want %d", l3Total, bulkN)
	}
	if snap.Overflow != 0 {
		t.Fatalf("overflow=%d want 0", snap.Overflow)
	}
	t.Logf("scheduled %d messages in %s; snapshot L2[2]=%d L3=%d", total, schedDur, snap.L2[2], l3Total)

	// Sweep ticks 1..20: every tick is an empty tick for this distribution.
	clock.Advance(2000)
	s.WaitIdle()

	recMu.Lock()
	got := append([]wheel.TickReport(nil), reports...)
	recMu.Unlock()
	byTick := map[int64]wheel.TickReport{}
	for _, r := range got {
		byTick[r.Tick] = r
	}
	for tick := int64(1); tick <= 20; tick++ {
		r, ok := byTick[tick]
		if !ok {
			t.Fatalf("missing report for tick %d", tick)
		}
		if r.Checked != 0 {
			t.Errorf("empty tick %d Checked=%d, want 0 (report=%+v)", tick, r.Checked, r)
		}
	}

	// Sweep through tick 128: the L2 slot 2 demotion happens here.
	clock.Advance(10_800) // 2000 -> 12800
	s.WaitIdle()

	recMu.Lock()
	got = append([]wheel.TickReport(nil), reports...)
	recMu.Unlock()
	var at128 *wheel.TickReport
	for i := range got {
		if got[i].Tick == 128 {
			at128 = &got[i]
		}
	}
	if at128 == nil {
		t.Fatal("no stats report for tick 128")
	}
	if at128.L2Demoted != specialN {
		t.Errorf("tick128 L2Demoted=%d want %d", at128.L2Demoted, specialN)
	}
	if at128.Checked != snap.L2[2] {
		t.Errorf("tick128 Checked=%d != demoted slot size %d (report=%+v)",
			at128.Checked, snap.L2[2], *at128)
	}
	if at128.L1Fired != 0 {
		t.Errorf("tick128 L1Fired=%d want 0 (all demoted messages target later ticks)", at128.L1Fired)
	}

	delMu.Lock()
	d := delivered
	delMu.Unlock()
	if d != 0 {
		t.Errorf("expected no deliveries during early sweep, got %d", d)
	}
	if fs := s.Failures(); len(fs) != 0 {
		t.Errorf("unexpected failures: %d", len(fs))
	}
	t.Logf("scale stats verified; total test setup+sweep took %s", time.Since(start))
}

// TestStats_DemotionCountsMatchSlotSizes is a fast deterministic companion
// that builds one known L2 slot and one known L3 slot and asserts the hook
// counts at the demotion ticks equal the populated slot sizes.
func TestStats_DemotionCountsMatchSlotSizes(t *testing.T) {
	clock := wheel.NewFakeClock(0)
	var mu sync.Mutex
	var reports []wheel.TickReport
	s := newSched(t, clock, func(_ context.Context, _ *wheel.Message) error { return nil },
		func(c *wheel.Config) {
			c.CompactThresholdBytes = -1
			c.Stats = wheel.StatsFunc(func(r wheel.TickReport) {
				mu.Lock()
				reports = append(reports, r)
				mu.Unlock()
			})
		})

	// 10 messages in L2 slot index 1 (block ticks 64..127), all targeting
	// ticks 65..74 so none is due at the demotion tick 64.
	for i := 0; i < 10; i++ {
		dl := int64(6401 + i*100) // 6401 -> tick65; 7301 -> tick74
		if _, err := s.Schedule(fmt.Sprintf("l2-%d", i), dl, nil); err != nil {
			t.Fatal(err)
		}
	}
	// 7 messages in L3 slot index 1 (block ticks 4096..8191), targeting
	// ticks 4097..4103; demoted at t=4096.
	for i := 0; i < 7; i++ {
		dl := int64(409601 + i*100) // -> ticks 4097..4103
		if _, err := s.Schedule(fmt.Sprintf("l3-%d", i), dl, nil); err != nil {
			t.Fatal(err)
		}
	}

	snap := s.WheelSnapshot()
	if snap.L2[1] != 10 || snap.L3[1] != 7 {
		t.Fatalf("snapshot L2[1]=%d L3[1]=%d", snap.L2[1], snap.L3[1])
	}

	clock.Advance(410_400) // through tick 4104 (covers all targets)
	s.WaitIdle()

	mu.Lock()
	rs := append([]wheel.TickReport(nil), reports...)
	mu.Unlock()
	find := func(tick int64) wheel.TickReport {
		for _, r := range rs {
			if r.Tick == tick {
				return r
			}
		}
		t.Fatalf("missing report tick %d", tick)
		return wheel.TickReport{}
	}
	r64 := find(64)
	if r64.L2Demoted != 10 || r64.Checked != 10 {
		t.Errorf("tick64 report=%+v want L2Demoted=Checked=10", r64)
	}
	r4096 := find(4096)
	if r4096.L3Demoted != 7 {
		t.Errorf("tick4096 L3Demoted=%d want 7 (report=%+v)", r4096.L3Demoted, r4096)
	}
	// At tick 4096 the L3 demotion routes the 7 messages to L1 slots
	// 4097..4103 (dist 1..7), and the same tick's L2 cascade rotates an
	// empty L2 slot; the firing L1 slot 0 is empty. Checked counts the L3
	// scan (7) plus the empty L2 scan and empty fire.
	if r4096.Checked < 7 {
		t.Errorf("tick4096 Checked=%d want >=7", r4096.Checked)
	}
	// Every message eventually delivered exactly once (handler no-op here;
	// count via metrics).
	if m := s.Metrics(); m.Completed != 17 {
		t.Errorf("completed=%d want 17 (metrics=%+v)", m.Completed, m)
	}
}
