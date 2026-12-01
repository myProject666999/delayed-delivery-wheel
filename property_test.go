package wheel_test

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"

	wheel "delayed-delivery-wheel"
)

// expectedTick mirrors the library's rounding for schedules at clock 0 with
// the initial wheel frontier 0 (deadline 0 is bumped to tick 1).
func expectedTick(deadline int64) int64 {
	d := deadline / wheel.TickMillis
	if deadline%wheel.TickMillis != 0 {
		d++
	}
	if d < 1 {
		d = 1
	}
	return d
}

type oracleMsg struct {
	id       string
	deadline int64
	tick     int64
	seq      uint64
}

// TestProperty_RandomOrderMatchesOracle compares the library's full delivery
// order and per-message delay against an independent brute-force oracle over
// random deadline distributions spanning L1, L2, L3 and the overflow area.
func TestProperty_RandomOrderMatchesOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(20261202))
	for iter := 0; iter < 6; iter++ {
		clock := wheel.NewFakeClock(0)
		log := &callLog{}
		s := newSched(t, clock, log.handler(clock))

		n := 200 + rng.Intn(400)
		oracle := make([]oracleMsg, 0, n)
		var maxTick int64
		for i := 0; i < n; i++ {
			var dl int64
			if rng.Intn(5) == 0 {
				// Overflow region: tick >= 262144.
				dl = 26_214_400 + rng.Int63n(200_000)
			} else {
				dl = rng.Int63n(2_000_000)
			}
			id := fmt.Sprintf("p%05d", i)
			if _, err := s.Schedule(id, dl, nil); err != nil {
				t.Fatalf("iter %d schedule: %v", iter, err)
			}
			tk := expectedTick(dl)
			oracle = append(oracle, oracleMsg{id: id, deadline: dl, tick: tk, seq: uint64(i + 1)})
			if tk > maxTick {
				maxTick = tk
			}
		}

		clock.Advance(maxTick*wheel.TickMillis + wheel.TickMillis)
		s.WaitIdle()

		calls := log.snapshot()
		if len(calls) != n {
			t.Fatalf("iter %d: %d calls, want %d", iter, len(calls), n)
		}

		want := append([]oracleMsg(nil), oracle...)
		sort.SliceStable(want, func(i, j int) bool {
			if want[i].tick != want[j].tick {
				return want[i].tick < want[j].tick
			}
			if want[i].deadline != want[j].deadline {
				return want[i].deadline < want[j].deadline
			}
			return want[i].seq < want[j].seq
		})
		for i, w := range want {
			c := calls[i]
			if c.ID != w.id {
				lo, hi := max(0, i-2), min(len(calls), i+3)
				t.Fatalf("iter %d order[%d]=%s, want %s (context: %v)",
					iter, i, c.ID, w.id, callIDs(calls)[lo:hi])
			}
			wantDelay := w.tick*wheel.TickMillis - w.deadline
			if c.Delay != wantDelay {
				t.Errorf("iter %d %s delay=%d, want %d", iter, w.id, c.Delay, wantDelay)
			}
			if c.Gen != 1 {
				t.Errorf("iter %d %s gen=%d want 1", iter, w.id, c.Gen)
			}
		}
	}
}
