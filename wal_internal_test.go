package wheel

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
)

func noopEvent(*Event) {}

func TestWAL_HeaderMagicAndVersion(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	w, err := OpenWAL(path, SyncWrite, noopEvent)
	if err != nil {
		t.Fatalf("OpenWAL create: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw[:5], []byte("DWAL\x01")) {
		t.Fatalf("header=% x want 4457414c01", raw[:5])
	}
}

func TestWAL_HigherVersionRejected(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	if err := os.WriteFile(path, []byte("DWAL\x02"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := OpenWAL(path, SyncWrite, noopEvent)
	if !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("version 2 open err=%v, want ErrUnsupportedVersion", err)
	}
}

func TestWAL_BadMagicRejected(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	if err := os.WriteFile(path, []byte("XXXX\x01"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := OpenWAL(path, SyncWrite, noopEvent)
	if !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("bad magic err=%v, want ErrCorruptLog", err)
	}
}

// TestWAL_HalfRecordDiscardedAndChainRestored writes one valid record, appends
// a half frame, reopens (half discarded + tail truncated) and appends again;
// a final replay must see the first and third records but not the half one.
func TestWAL_HalfRecordDiscardedAndChainRestored(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")

	w, err := OpenWAL(path, SyncWrite, noopEvent)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.Append(&Event{Type: EvSchedule, ID: "a", Gen: 1, Seq: 1, Deadline: 100, Tick: 1}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Append a torn frame: length prefix declares 100 body bytes but only 3
	// body bytes follow (plus a valid-looking prefix).
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	prefix := make([]byte, 8)
	binary.LittleEndian.PutUint32(prefix[0:4], 100)
	binary.LittleEndian.PutUint32(prefix[4:8], crc32.ChecksumIEEE(make([]byte, 100)))
	if _, err := f.Write(prefix); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{1, 2, 3}); err != nil { // partial body
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	var ids []string
	w2, err := OpenWAL(path, SyncWrite, func(e *Event) { ids = append(ids, e.ID) })
	if err != nil {
		t.Fatalf("reopen with half record: %v", err)
	}
	if len(ids) != 1 || ids[0] != "a" {
		t.Fatalf("replayed ids=%v want [a]", ids)
	}
	stat, _ := os.Stat(path)
	if stat.Size() != w2.Size() {
		t.Fatalf("torn tail not truncated: file size=%d wal size=%d", stat.Size(), w2.Size())
	}

	// Append a new record after recovery; the chain must be readable.
	if _, _, err := w2.Append(&Event{Type: EvSchedule, ID: "b", Gen: 1, Seq: 2, Deadline: 200, Tick: 2}); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}

	var ids2 []string
	if _, err := OpenWAL(path, SyncWrite, func(e *Event) { ids2 = append(ids2, e.ID) }); err != nil {
		t.Fatal(err)
	}
	if len(ids2) != 2 || ids2[0] != "a" || ids2[1] != "b" {
		t.Fatalf("final replay ids=%v want [a b]", ids2)
	}
}

// TestWAL_CRCFailureStopsReplay corrupts a frame body; the corrupt record
// and anything after it is treated as the tail.
func TestWAL_CRCFailureStopsReplay(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	w, err := OpenWAL(path, SyncWrite, noopEvent)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.Append(&Event{Type: EvSchedule, ID: "good1", Gen: 1, Seq: 1, Deadline: 1, Tick: 1}); err != nil {
		t.Fatal(err)
	}
	off, _, err := w.Append(&Event{Type: EvSchedule, ID: "bad", Gen: 1, Seq: 2, Deadline: 2, Tick: 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.Append(&Event{Type: EvSchedule, ID: "good2", Gen: 1, Seq: 3, Deadline: 3, Tick: 3}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// Flip a byte inside the bad frame's body (frame prefix is 8 bytes).
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0xff}, off+8+5); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	var ids []string
	if _, err := OpenWAL(path, SyncWrite, func(e *Event) { ids = append(ids, e.ID) }); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 1 || ids[0] != "good1" {
		t.Fatalf("CRC-corrupt tail replay ids=%v want [good1]", ids)
	}
}

// TestRecovery_DuplicateMarkerFromStartOnly crafts a log containing SCHED +
// START with no COMPLETE and verifies recovery marks Duplicate.
func TestRecovery_DuplicateMarkerFromStartOnly(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	w, err := OpenWAL(path, SyncWrite, noopEvent)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.Append(&Event{Type: EvSchedule, ID: "x", Gen: 1, Seq: 1, Deadline: 100, Tick: 1, Payload: []byte("hello")}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.Append(&Event{Type: EvStart, ID: "x", Gen: 1}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	clock := NewFakeClock(0)
	var calls int
	var sawDuplicate bool
	s, err := New(Config{
		DataDir: dir, Clock: clock, Sync: SyncWrite,
		Handler: func(_ context.Context, m *Message) error {
			calls++
			sawDuplicate = m.Duplicate
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(100)
	s.WaitIdle()
	if calls != 1 {
		t.Fatalf("calls=%d want 1", calls)
	}
	if !sawDuplicate {
		t.Fatal("START-without-COMPLETE recovered message was not marked Duplicate")
	}
	if fs := s.Failures(); len(fs) != 0 {
		t.Fatalf("unexpected failures: %+v", fs)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestLargePayload_ReadFailureEntersFailures verifies that a payload that
// cannot be read back (file truncated under the reference) produces a
// failure-list entry and the dispatch goroutine keeps delivering later
// messages.
func TestLargePayload_ReadFailureEntersFailures(t *testing.T) {
	dir := t.TempDir()
	clock := NewFakeClock(0)
	var handled []string
	s, err := New(Config{
		DataDir: dir, Clock: clock, Sync: SyncWrite,
		LargePayloadThreshold: 4096, CompactThresholdBytes: -1,
		Handler: func(_ context.Context, m *Message) error {
			handled = append(handled, m.ID)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	big := make([]byte, 8192)
	m, err := s.Schedule("big", 100, big) // tick 1
	if err != nil {
		t.Fatal(err)
	}
	if m.ref == nil {
		t.Fatal("large message should keep a payload reference")
	}
	// Inject a read-back failure: an offset far beyond the file makes
	// ReadAt return a short read/EOF, exactly the "payload unreadable"
	// condition the library must survive.
	m.ref.Offset = 1 << 60
	if _, err := s.Schedule("ok", 200, []byte("x")); err != nil { // tick 2
		t.Fatal(err)
	}

	clock.Advance(300) // ticks 1..3
	s.WaitIdle()

	fs := s.Failures()
	if len(fs) != 1 || fs[0].ID != "big" {
		t.Fatalf("failures=%+v want one big failure", fs)
	}
	if len(handled) != 1 || handled[0] != "ok" {
		t.Fatalf("handled=%v want [ok]; dispatcher must survive payload read failure", handled)
	}
	if m.State != StateStarted {
		t.Fatalf("failed payload message state=%s, want started (START written, no COMPLETE)", m.State)
	}

	// Scheduler still accepts and delivers.
	if _, err := s.Schedule("ok2", 300, []byte("y")); err != nil {
		t.Fatal(err)
	}
	clock.Advance(200) // 300 -> 500; ok2 effective tick bumped to 4
	s.WaitIdle()
	if len(handled) != 2 || handled[1] != "ok2" {
		t.Fatalf("handled=%v want [ok ok2]", handled)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}
