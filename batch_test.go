package wheel_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	wheel "delayed-delivery-wheel"
)

// TestBatch_AllOrNothing covers the spec's batch failure: a three-item batch
// whose second id duplicates an active pending message must fail the whole
// batch with no WAL trace of any batch item and nothing in the wheel.
func TestBatch_AllOrNothing(t *testing.T) {
	dir := t.TempDir()
	clock := wheel.NewFakeClock(0)
	log := &callLog{}
	s := newSchedDir(t, dir, clock, log.handler(clock))

	if _, err := s.Schedule("dup", 100_000, []byte("old")); err != nil {
		t.Fatal(err)
	}

	batch := []wheel.ScheduleRequest{
		{ID: "batch-one", Deadline: 1000, Payload: []byte("one")},
		{ID: "dup", Deadline: 2000, Payload: []byte("collision")},
		{ID: "batch-three", Deadline: 3000, Payload: []byte("three")},
	}
	_, err := s.BatchSchedule(batch)
	if !errors.Is(err, wheel.ErrDuplicateID) {
		t.Fatalf("batch with duplicate: err=%v, want ErrDuplicateID", err)
	}

	// No memory traces of the rejected items.
	for _, id := range []string{"batch-one", "batch-three"} {
		if err := s.Cancel(id); !errors.Is(err, wheel.ErrNotFound) {
			t.Errorf("cancel rejected batch id %s: err=%v, want ErrNotFound", id, err)
		}
	}
	if ids := s.PendingIDs(); len(ids) != 1 || ids[0] != "dup" {
		t.Fatalf("pending after failed batch=%v, want [dup]", ids)
	}
	snap := s.WheelSnapshot()
	total := snap.Overflow
	for i := 0; i < 64; i++ {
		total += snap.L1[i] + snap.L2[i] + snap.L3[i]
	}
	if total != 1 {
		t.Fatalf("wheel holds %d messages after failed batch, want 1", total)
	}

	// No WAL trace of the rejected batch ids (records are plaintext-framed).
	raw, err := os.ReadFile(filepath.Join(dir, "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"batch-one", "batch-three"} {
		if bytes.Contains(raw, []byte(id)) {
			t.Errorf("WAL contains rejected batch id %q", id)
		}
	}

	// A batch with an internal duplicate id is likewise rejected wholesale.
	_, err = s.BatchSchedule([]wheel.ScheduleRequest{
		{ID: "inside", Deadline: 100},
		{ID: "inside", Deadline: 200},
	})
	if !errors.Is(err, wheel.ErrDuplicateID) {
		t.Fatalf("intra-batch duplicate: err=%v want ErrDuplicateID", err)
	}
	if bytes.Contains(raw, []byte("inside")) {
		t.Error("WAL contains intra-batch duplicate id")
	}

	// A valid batch of three is installed and delivered in order.
	ok, err := s.BatchSchedule([]wheel.ScheduleRequest{
		{ID: "b1", Deadline: 100, Payload: []byte("1")},
		{ID: "b2", Deadline: 200, Payload: []byte("2")},
		{ID: "b3", Deadline: 300, Payload: []byte("3")},
	})
	if err != nil {
		t.Fatalf("valid batch: %v", err)
	}
	if len(ok) != 3 || ok[0].Seq != 2 { // dup consumed seq 1 earlier
		t.Fatalf("prepared batch=%+v", ok)
	}
	clock.Advance(400) // ticks 1..4: b1/b2/b3 due; dup at tick 1000 not
	s.WaitIdle()

	calls := log.snapshot()
	if len(calls) != 3 {
		t.Fatalf("valid batch calls=%d want 3: %+v", len(calls), calls)
	}
	if got := callIDs(calls); fmt.Sprint(got) != "[b1 b2 b3]" {
		t.Fatalf("batch delivery order=%v want [b1 b2 b3]", got)
	}
	for i, wantPayload := range []string{"1", "2", "3"} {
		if string(calls[i].Payload) != wantPayload {
			t.Errorf("b%d payload=%q want %q", i+1, calls[i].Payload, wantPayload)
		}
	}
}

// TestBatch_EmptyAndClosed covers trivial batch contracts.
func TestBatch_EmptyAndClosed(t *testing.T) {
	s := newSched(t, wheel.NewFakeClock(0), func(context.Context, *wheel.Message) error { return nil })
	msgs, err := s.BatchSchedule(nil)
	if err != nil || msgs != nil {
		t.Fatalf("empty batch: msgs=%v err=%v", msgs, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = s.BatchSchedule([]wheel.ScheduleRequest{{ID: "x", Deadline: 1}})
	if !errors.Is(err, wheel.ErrClosed) {
		t.Fatalf("batch after close: err=%v want ErrClosed", err)
	}
}
