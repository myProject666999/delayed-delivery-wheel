package wheel_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	wheel "delayed-delivery-wheel"
)

// TestCompaction_RewritesPendingAndUpdatesPayloadPositions schedules a mix of
// small and >4KB payloads, compacts, then delivers in the live scheduler
// (proving in-memory position update + read-back through the renamed file),
// closes and reopens (proving the compacted file is the canonical state and
// large payloads read back from their new offsets).
func TestCompaction_RewritesPendingAndUpdatesPayloadPositions(t *testing.T) {
	dir := t.TempDir()
	clock := wheel.NewFakeClock(0)
	log := &callLog{}
	s := newSchedDir(t, dir, clock, log.handler(clock),
		func(c *wheel.Config) { c.LargePayloadThreshold = 4096 })

	big := make([]byte, 8192)
	for i := range big {
		big[i] = byte(i*7 + 1)
	}
	const n = 60
	bigIDs := map[string]bool{}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("m%03d", i)
		deadline := int64(1000 + i*500) // ticks 10..305
		if i%3 == 0 {
			bigIDs[id] = true
			p := append([]byte(nil), big...)
			p[i%len(p)] ^= byte(i) // make each payload distinct
			if _, err := s.Schedule(id, deadline, p); err != nil {
				t.Fatal(err)
			}
		} else {
			if _, err := s.Schedule(id, deadline, []byte(fmt.Sprintf("small-%d", i))); err != nil {
				t.Fatal(err)
			}
		}
	}

	if err := s.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != "wal.log" {
			t.Errorf("after compaction directory contains %q, want only wal.log", e.Name())
		}
	}
	// Compacted file still has the magic header and version 1.
	hdr, err := os.ReadFile(filepath.Join(dir, "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	if len(hdr) < 5 || string(hdr[:4]) != "DWAL" || hdr[4] != 1 {
		t.Fatalf("compacted header=%q", hdr[:5])
	}

	// Deliver everything through the compacted live handle.
	clock.Advance(int64(1000+(n-1)*500) + 100)
	s.WaitIdle()
	calls := log.snapshot()
	if len(calls) != n {
		t.Fatalf("live deliveries after compact=%d want %d", len(calls), n)
	}
	for _, c := range calls {
		if bigIDs[c.ID] {
			if c.PayloadLen != len(big) {
				t.Errorf("%s big payload len=%d want %d", c.ID, c.PayloadLen, len(big))
			}
			// Reconstruct the expected distinct payload.
			idx := 0
			for i := 0; i < n; i++ {
				id := fmt.Sprintf("m%03d", i)
				if id == c.ID {
					idx = i
					break
				}
			}
			want := append([]byte(nil), big...)
			want[idx%len(want)] ^= byte(idx)
			if !bytes.Equal(c.Payload, want) {
				t.Errorf("%s payload mismatch after compaction position update", c.ID)
			}
		} else if !bytes.HasPrefix(c.Payload, []byte("small-")) {
			t.Errorf("%s unexpected small payload %q", c.ID, c.Payload)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: all messages completed -> no pending, no redelivery.
	c2 := wheel.NewFakeClock(0)
	log2 := &callLog{}
	s2 := newSchedDir(t, dir, c2, log2.handler(c2))
	if ids := s2.PendingIDs(); len(ids) != 0 {
		t.Fatalf("after compact+complete reopen pending=%v", ids)
	}
	c2.Advance(100_000)
	s2.WaitIdle()
	if n := log2.len(); n != 0 {
		t.Fatalf("reopen delivered %d messages, want 0", n)
	}
}

// TestCompaction_CrashBeforeRenameLeavesCanonicalLog checks the window where
// the compaction temp file exists but the rename never happened: the
// canonical wal.log is the full history, the stale temp is removed on open,
// and the same pending set is recovered.
func TestCompaction_CrashBeforeRenameLeavesCanonicalLog(t *testing.T) {
	dir := t.TempDir()
	clock := wheel.NewFakeClock(0)
	s := newSchedDir(t, dir, clock, func(context.Context, *wheel.Message) error { return nil })
	for _, id := range []string{"keep1", "keep2", "keep3"} {
		if _, err := s.Schedule(id, 1_000_000, []byte(id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crashed compaction: a half-written temp file next to the
	// untouched canonical log.
	tmp := filepath.Join(dir, "wal.log.compact.tmp")
	if err := os.WriteFile(tmp, []byte("DWAL\x01partial-compacted-data"), 0o600); err != nil {
		t.Fatal(err)
	}

	c2 := wheel.NewFakeClock(0)
	log2 := &callLog{}
	s2 := newSchedDir(t, dir, c2, log2.handler(c2))
	ids := s2.PendingIDs()
	if len(ids) != 3 {
		t.Fatalf("recovered pending=%v want [keep1 keep2 keep3]", ids)
	}
	if _, err := os.Stat(tmp); !os.IsNotExist(err) {
		t.Errorf("stale compaction temp still present (stat err=%v)", err)
	}
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if e.Name() != "wal.log" {
			t.Errorf("unexpected file %q after recovery", e.Name())
		}
	}
	c2.Advance(1_000_100)
	s2.WaitIdle()
	if n := log2.len(); n != 3 {
		t.Fatalf("delivered %d want 3", n)
	}
}

// TestCompaction_CrashAfterRenameUsesCompactedFile checks the post-rename
// window: the compacted file is the only canonical state and replays the
// pending batch with payloads.
func TestCompaction_CrashAfterRenameUsesCompactedFile(t *testing.T) {
	dir := t.TempDir()
	clock := wheel.NewFakeClock(0)
	log := &callLog{}
	s := newSchedDir(t, dir, clock, log.handler(clock),
		func(c *wheel.Config) { c.LargePayloadThreshold = 4096 })
	big := bytes.Repeat([]byte("Z"), 5000)
	if _, err := s.Schedule("small", 500, []byte("hi")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Schedule("big", 600, big); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	// Simulate crash immediately after rename (before any further run): close.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	c2 := wheel.NewFakeClock(0)
	log2 := &callLog{}
	s2 := newSchedDir(t, dir, c2, log2.handler(c2),
		func(c *wheel.Config) { c.LargePayloadThreshold = 4096 })
	if ids := s2.PendingIDs(); len(ids) != 2 {
		t.Fatalf("pending=%v want 2", ids)
	}
	c2.Advance(700)
	s2.WaitIdle()
	calls := log2.snapshot()
	if len(calls) != 2 {
		t.Fatalf("calls=%d want 2: %+v", len(calls), calls)
	}
	byID := map[string]recordedCall{}
	for _, c := range calls {
		byID[c.ID] = c
	}
	if string(byID["small"].Payload) != "hi" {
		t.Errorf("small payload=%q", byID["small"].Payload)
	}
	if !bytes.Equal(byID["big"].Payload, big) {
		t.Errorf("big payload from compacted file len=%d want 5000", byID["big"].PayloadLen)
	}
}

// TestCompaction_AutoTriggerAtThreshold verifies size-based automatic
// compaction does not corrupt the log and keeps delivering.
func TestCompaction_AutoTriggerAtThreshold(t *testing.T) {
	dir := t.TempDir()
	clock := wheel.NewFakeClock(0)
	log := &callLog{}
	s := newSchedDir(t, dir, clock, log.handler(clock),
		func(c *wheel.Config) { c.CompactThresholdBytes = 4096 })
	for i := 0; i < 40; i++ {
		id := fmt.Sprintf("auto-%02d", i)
		if _, err := s.Schedule(id, int64(100+i*100), bytes.Repeat([]byte("p"), 200)); err != nil {
			t.Fatal(err)
		}
	}
	clock.Advance(5000)
	s.WaitIdle()
	if n := log.len(); n != 40 {
		t.Fatalf("auto-compact run deliveries=%d want 40", n)
	}
	if fs := s.Failures(); len(fs) != 0 {
		t.Fatalf("unexpected failures: %+v", fs)
	}
}
