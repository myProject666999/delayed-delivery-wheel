// Package wheel implements an in-process, crash-recoverable delayed-delivery
// library built on a three-level hierarchical timing wheel.
//
// # Model
//
// A caller schedules a message with an ID, an absolute deadline in
// milliseconds and a payload via Scheduler.Schedule (or the atomic
// Scheduler.BatchSchedule). The library rounds the deadline UP to the fixed
// 100ms tick boundary and places the message in a 64-slot wheel with three
// levels plus an overflow area, classified by distance in ticks from the
// current frontier. A single dispatch goroutine services ticks driven by an
// injected Clock (tests use FakeClock and advance it manually; there is no
// sleep-based timing) and calls the registered Handler sequentially.
//
// Delivery semantics are at-least-once: every Schedule/Cancel/Start/Complete
// event is appended to a framed, CRC32-checked write-ahead log (file header
// "DWAL" + version 1). On restart the log is replayed; messages without a
// terminal Complete/Cancel are restored, and instances that have a Start
// record but no Complete are marked Message.Duplicate on redelivery.
//
// # Durability and the Start record
//
// By default Config.Sync is SyncAlways: each WAL frame is fsynced before the
// mutating call returns. The dispatch goroutine writes a Start record BEFORE
// invoking the handler and a Complete record after a successful return. This
// is a deliberate choice documented in DESIGN.md, which also describes the
// exact crash moment at which a Start-less design would misbehave.
//
// # Observability
//
// Config.Stats receives a TickReport for every serviced tick containing the
// number of messages actually inspected in each slot scan (the scale
// guarantees are asserted in the package tests). Config.Hooks provides
// deterministic barriers for cancel-race tests and lifecycle callbacks.
//
// # Typical usage
//
//	clock := wheel.NewFakeClock(0)
//	s, err := wheel.New(wheel.Config{
//	    DataDir: t.TempDir(), // or a real directory in production
//	    Clock:   clock,
//	    Handler: func(ctx context.Context, m *wheel.Message) error {
//	        // m.ID, m.Delay, m.Duplicate, m.Payload ...
//	        return nil
//	    },
//	})
//	if err != nil { panic(err) }
//	defer s.Close()
//
//	m, err := s.Schedule("order-123", 1_700_000_000_100, []byte("..."))
//
// In production inject wheel.SystemClock{} (the default); in tests advance
// the FakeClock and call Scheduler.WaitIdle to wait for the driver.
package wheel
