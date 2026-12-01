package wheel

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Scheduler is the in-process delayed-delivery library. A single dispatch
// goroutine services ticks from the injected Clock and invokes the registered
// Handler sequentially; all state and wheel mutations are serialized by mu.
//
// Durability: every Schedule/Cancel/Start/Complete event is appended to the
// WAL and (with the default SyncAlways policy) fsynced before the state
// transition becomes visible. A restart replays the log and restores all
// non-terminal instances.
type Scheduler struct {
	cfg     Config
	clock   Clock
	handler Handler

	wal *WAL

	mu     sync.Mutex
	closed bool
	stopCh chan struct{}
	// loopDone is closed when the single driver/dispatch goroutine exits.
	loopDone chan struct{}
	// idle is broadcast after each tick is fully serviced; WaitIdle uses it.
	idle *sync.Cond

	// ctx is cancelled on Close; it is passed to handlers.
	ctx       context.Context
	cancelCtx context.CancelFunc
	ticker    *time.Ticker // only for non-WakeClock clocks

	// wheel owns the three levels and overflow heap. Its cur field is the
	// last fully serviced tick and is the WaitIdle progress marker.
	wheel *timingWheel

	// messages maps the active ID to its current generation instance.
	// Entries are deleted on Completed/Cancelled/Failed.
	messages map[string]*Message
	// genByID tracks the latest per-ID generation assigned (also rebuilt
	// from the WAL on replay).
	genByID map[string]uint64
	// nextSeq is the globally increasing schedule order.
	nextSeq uint64

	failures []Failure

	// Counters guarded by mu.
	mScheduled      uint64
	mCancelled      uint64
	mStarted        uint64
	mCompleted      uint64
	mFailed         uint64
	mInternalErrors uint64
}

// New creates and starts a Scheduler, opening (and replaying) the WAL in
// cfg.WALPath or cfg.DataDir/wal.log. Recovered non-terminal messages are
// placed back into the wheel before the driver goroutine starts.
func New(cfg Config) (*Scheduler, error) {
	if err := cfg.withDefaults(); err != nil {
		return nil, err
	}
	s := &Scheduler{
		cfg:      cfg,
		clock:    cfg.Clock,
		handler:  cfg.Handler,
		stopCh:   make(chan struct{}),
		loopDone: make(chan struct{}),
		wheel:    newTimingWheel(),
		messages: make(map[string]*Message),
		genByID:  make(map[string]uint64),
	}
	s.idle = sync.NewCond(&s.mu)
	s.ctx, s.cancelCtx = context.WithCancel(context.Background())
	if _, ok := cfg.Clock.(WakeClock); !ok {
		s.ticker = time.NewTicker(time.Duration(TickMillis) * time.Millisecond)
	}

	// Replay state local to construction.
	type replayKey struct {
		id  string
		gen uint64
	}
	index := make(map[replayKey]*Message)
	var recovered []*Message
	var maxSeq uint64

	onEvent := func(ev *Event) {
		key := replayKey{id: ev.ID, gen: ev.Gen}
		switch ev.Type {
		case EvSchedule:
			m := &Message{
				ID:       ev.ID,
				Gen:      ev.Gen,
				Seq:      ev.Seq,
				Deadline: ev.Deadline,
				Tick:     ev.Tick,
				State:    StatePending,
			}
			if m.Tick <= 0 {
				m.Tick = 1
			}
			m.DeliveryAt = m.Tick * TickMillis
			m.Delay = m.DeliveryAt - m.Deadline
			if len(ev.Payload) > cfg.LargePayloadThreshold {
				// Keep only the log position; payload is read at delivery.
				m.ref = &PayloadRef{Offset: ev.PayloadOff, Length: len(ev.Payload)}
			} else {
				m.Payload = ev.Payload
			}
			index[key] = m
			recovered = append(recovered, m)
			if ev.Seq > maxSeq {
				maxSeq = ev.Seq
			}
			if ev.Gen > s.genByID[ev.ID] {
				s.genByID[ev.ID] = ev.Gen
			}
		case EvStart:
			if m := index[key]; m != nil {
				m.State = StateStarted
			}
		case EvComplete:
			if m := index[key]; m != nil {
				m.State = StateCompleted
			}
		case EvCancel:
			if m := index[key]; m != nil {
				m.State = StateCancelled
			}
		}
	}

	wal, err := OpenWAL(cfg.WALPath, cfg.Sync, onEvent)
	if err != nil {
		s.cancelCtx()
		if s.ticker != nil {
			s.ticker.Stop()
		}
		return nil, err
	}
	s.wal = wal
	s.nextSeq = maxSeq

	// Restore non-terminal instances into the wheel. A START without a
	// COMPLETE/CANCEL means a crash mid-delivery: mark Duplicate.
	for _, m := range recovered {
		switch m.State {
		case StateCompleted, StateCancelled:
			continue
		case StateStarted:
			m.Duplicate = true
			m.State = StatePending
		}
		s.messages[m.ID] = m
		s.wheel.place(m, s.wheel.cur)
	}

	go s.loop()
	return s, nil
}

// Schedule schedules one message. It is a convenience wrapper around
// BatchSchedule; on success the returned *Message carries its assigned
// generation and effective tick. The SCHEDULE record is durable according to
// the configured Sync policy before Schedule returns.
func (s *Scheduler) Schedule(id string, deadlineMillis int64, payload []byte) (*Message, error) {
	msgs, err := s.BatchSchedule([]ScheduleRequest{{ID: id, Deadline: deadlineMillis, Payload: payload}})
	if err != nil {
		return nil, err
	}
	return msgs[0], nil
}

// BatchSchedule schedules a batch atomically: either every request is
// validated, persisted and placed, or the call returns an error and leaves
// no trace in the WAL or the wheel (validation happens before any write;
// a write failure rolls the WAL back to the batch start). Batch items keep
// their request order as their Seq order.
func (s *Scheduler) BatchSchedule(reqs []ScheduleRequest) ([]*Message, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	// Validate the whole batch before touching the log or the wheel.
	seen := make(map[string]struct{}, len(reqs))
	for i, r := range reqs {
		if r.ID == "" {
			return nil, fmt.Errorf("%w: request %d has empty id", ErrInvalidConfig, i)
		}
		if r.Deadline < 0 {
			return nil, fmt.Errorf("%w: id %q has negative deadline", ErrInvalidConfig, r.ID)
		}
		if _, dup := seen[r.ID]; dup {
			return nil, fmt.Errorf("%w: id %q appears twice in the batch", ErrDuplicateID, r.ID)
		}
		seen[r.ID] = struct{}{}
		if _, active := s.messages[r.ID]; active {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateID, r.ID)
		}
	}

	now := s.clock.NowMillis()
	batchStart := s.wal.Size()
	prepared := make([]*Message, 0, len(reqs))

	for _, r := range reqs {
		s.nextSeq++
		gen := s.genByID[r.ID] + 1
		s.genByID[r.ID] = gen

		d := ceilTick(r.Deadline)
		// If the rounded boundary is already strictly behind the clock, the
		// message must wait for the next boundary (never run in the caller's
		// goroutine and never fire at a boundary the clock already crossed).
		if d < (now+TickMillis-1)/TickMillis {
			d = now/TickMillis + 1
		}
		// The wheel may already have serviced that tick (driver ahead of the
		// clock read or a schedule during/after a sweep).
		if d <= s.wheel.cur {
			d = s.wheel.cur + 1
		}

		m := &Message{
			ID:         r.ID,
			Gen:        gen,
			Seq:        s.nextSeq,
			Deadline:   r.Deadline,
			Tick:       d,
			DeliveryAt: d * TickMillis,
			Delay:      d*TickMillis - r.Deadline,
			State:      StatePending,
		}

		ev := &Event{
			Type:     EvSchedule,
			ID:       m.ID,
			Gen:      m.Gen,
			Seq:      m.Seq,
			Deadline: m.Deadline,
			Tick:     m.Tick,
			Payload:  r.Payload,
		}
		_, payloadOff, err := s.wal.Append(ev)
		if err != nil {
			// No memory was installed yet; remove any frames of this batch
			// so a failed batch leaves no log trace.
			_ = s.wal.Truncate(batchStart)
			return nil, fmt.Errorf("wheel: append schedule %q: %w", r.ID, err)
		}
		if len(r.Payload) > s.cfg.LargePayloadThreshold {
			m.ref = &PayloadRef{Offset: payloadOff, Length: len(r.Payload)}
		} else {
			m.Payload = append([]byte(nil), r.Payload...)
		}
		prepared = append(prepared, m)
	}

	// All records are durable: install into the index and wheel.
	for _, m := range prepared {
		s.messages[m.ID] = m
		s.wheel.place(m, s.wheel.cur)
		s.mScheduled++
	}
	s.maybeCompactLocked()
	return prepared, nil
}

// Cancel cancels the active instance of id. The race with delivery has a
// unique winner serialized by mu together with the START record write:
//
//   - if Cancel acquires the critical section first while the message is
//     Pending, the CANCEL record is appended and the message removed;
//     Cancel returns nil and the handler is never called;
//   - if the dispatch goroutine writes START (and marks Started) first,
//     Cancel returns ErrAlreadyDelivered and the handler runs exactly once.
func (s *Scheduler) Cancel(id string) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	m, ok := s.messages[id]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	if m.State != StatePending {
		s.mu.Unlock()
		return fmt.Errorf("%w: id=%q state=%s", ErrAlreadyDelivered, id, m.State)
	}
	if _, _, err := s.wal.Append(&Event{Type: EvCancel, ID: id, Gen: m.Gen}); err != nil {
		s.mInternalErrors++
		s.mu.Unlock()
		return fmt.Errorf("wheel: append cancel %q: %w", id, err)
	}
	m.State = StateCancelled
	s.wheel.remove(m)
	delete(s.messages, id)
	s.mCancelled++
	hook := s.cfg.Hooks.OnCancel
	gen := m.Gen
	s.mu.Unlock()

	if hook != nil {
		hook(id, gen)
	}
	return nil
}

// Compact rewrites the WAL with only the current pending instances as fresh
// SCHEDULE records in a new file and atomically renames it over wal.log. It
// is safe to call concurrently with the driver (serialized by mu); explicit
// compaction is also triggered automatically past CompactThresholdBytes.
func (s *Scheduler) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	return s.compactLocked()
}

// Failures returns a copy of the failure list (handler errors and payload
// read-back failures). Entries contain only id/generation/delay/error text,
// never payload bytes.
func (s *Scheduler) Failures() []Failure {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Failure, len(s.failures))
	copy(out, s.failures)
	return out
}

// WheelSnapshot returns slot occupancy and the current wheel tick.
func (s *Scheduler) WheelSnapshot() WheelSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.wheel.snapshot()
}

// PendingIDs returns the sorted IDs of messages currently in StatePending.
func (s *Scheduler) PendingIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.messages))
	for id, m := range s.messages {
		if m.State == StatePending {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}

// Metrics returns a point-in-time counter snapshot.
func (s *Scheduler) Metrics() Metrics {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Metrics{
		Scheduled:      s.mScheduled,
		Cancelled:      s.mCancelled,
		Started:        s.mStarted,
		Completed:      s.mCompleted,
		Failed:         s.mFailed,
		InternalErrors: s.mInternalErrors,
		TicksServiced:  s.wheel.cur,
	}
}

// WaitIdle blocks until the driver has serviced every tick up to the clock's
// current floor(Now/TickMillis) and finished all deliveries of those ticks.
// Tests use it instead of sleeping.
func (s *Scheduler) WaitIdle() {
	target := s.clock.NowMillis() / TickMillis
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.wheel.cur < target {
		s.idle.Wait()
	}
}

// Done returns a channel closed when the driver goroutine has exited (after
// Close).
func (s *Scheduler) Done() <-chan struct{} { return s.loopDone }

// Close stops the driver and closes the WAL. It waits for any handler
// currently executing to return; it does not fire messages whose ticks have
// not been reached. The pending log records are left intact for the next
// restart. After Close, no library goroutine remains.
func (s *Scheduler) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.stopCh)
	s.cancelCtx()
	s.mu.Unlock()

	<-s.loopDone

	if s.ticker != nil {
		s.ticker.Stop()
	}
	return s.wal.Close()
}

// ---- driver / dispatch ----

// loop is the single driver goroutine. It captures the clock wake channel
// BEFORE reading the time so an advance racing the iteration cannot be lost:
// an advance before the time read is reflected in the target; an advance
// after it closes the captured wake channel.
func (s *Scheduler) loop() {
	defer close(s.loopDone)

	if wc, ok := s.clock.(WakeClock); ok {
		for {
			wake := wc.WakeChan()
			now := s.clock.NowMillis()
			s.pumpTo(now / TickMillis)
			select {
			case <-s.stopCh:
				return
			case <-wake:
			}
		}
	}

	for {
		now := s.clock.NowMillis()
		s.pumpTo(now / TickMillis)
		select {
		case <-s.stopCh:
			return
		case <-s.ticker.C:
		}
	}
}

// pumpTo services ticks cur+1 .. target sequentially. A stop request is
// honored between ticks; a tick already in progress (including its handlers)
// runs to completion because delivery is synchronous on this goroutine.
func (s *Scheduler) pumpTo(target int64) {
	for {
		s.mu.Lock()
		cur := s.wheel.cur
		s.mu.Unlock()
		if cur >= target {
			return
		}
		select {
		case <-s.stopCh:
			return
		default:
		}
		s.serviceTick(cur + 1)
	}
}

// serviceTick runs the wheel scan for one tick, emits stats and delivers the
// ordered due batch sequentially.
func (s *Scheduler) serviceTick(t int64) {
	s.mu.Lock()
	rep, due := s.wheel.collectTick(t)
	stats := s.cfg.Stats
	s.mu.Unlock()

	if stats != nil {
		stats.OnTick(rep)
	}

	for _, m := range due {
		s.dispatchOne(m)
	}

	s.mu.Lock()
	s.wheel.cur = t
	s.idle.Broadcast()
	var compactErr error
	if s.cfg.CompactThresholdBytes > 0 && s.wal.Size() >= s.cfg.CompactThresholdBytes {
		compactErr = s.compactLocked()
		if compactErr != nil {
			s.mInternalErrors++
		}
	}
	hookInternal := s.cfg.Hooks.OnInternalError
	s.mu.Unlock()

	if compactErr != nil && hookInternal != nil {
		hookInternal("", 0, compactErr)
	}
}

// dispatchOne performs the unique Pending->Started->Completed (or failure)
// sequence for one dequeued message. The BeforeStart hook is the fence point
// used by the cancel-race tests; no lock is held while invoking it.
func (s *Scheduler) dispatchOne(m *Message) {
	if s.cfg.Hooks.BeforeStart != nil {
		s.cfg.Hooks.BeforeStart(m)
	}

	s.mu.Lock()
	if m.State != StatePending {
		// Cancel won the race while the message was parked at the fence.
		s.mu.Unlock()
		return
	}
	if _, _, err := s.wal.Append(&Event{Type: EvStart, ID: m.ID, Gen: m.Gen}); err != nil {
		s.mInternalErrors++
		s.mu.Unlock()
		if s.cfg.Hooks.OnInternalError != nil {
			s.cfg.Hooks.OnInternalError(m.ID, m.Gen, err)
		}
		s.failMessage(m, fmt.Errorf("write start record: %w", err))
		return
	}
	m.State = StateStarted
	s.mStarted++

	// Large payloads are read back from the WAL position while holding the
	// lock, so compaction cannot swap the file concurrently.
	if m.ref != nil {
		p, err := s.wal.ReadPayload(m.ref.Offset, m.ref.Length)
		if err != nil {
			s.mInternalErrors++
			s.mu.Unlock()
			if s.cfg.Hooks.OnInternalError != nil {
				s.cfg.Hooks.OnInternalError(m.ID, m.Gen, err)
			}
			s.failMessage(m, fmt.Errorf("read payload: %w", err))
			return
		}
		m.Payload = p
	}
	s.mu.Unlock()

	if s.cfg.Hooks.AfterStart != nil {
		s.cfg.Hooks.AfterStart(m)
	}

	var handlerErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				handlerErr = fmt.Errorf("handler panicked: %v", r)
			}
		}()
		handlerErr = s.handler(s.ctx, m)
	}()

	if handlerErr != nil {
		s.failMessage(m, handlerErr)
		return
	}
	s.completeMessage(m)
}

// failMessage records a handler/read-back failure in the failure list and
// removes the instance from the active index. No COMPLETE is written, so a
// restart recovers it (with the duplicate marker when a START exists).
func (s *Scheduler) failMessage(m *Message, err error) {
	s.mu.Lock()
	f := Failure{
		ID:         m.ID,
		Gen:        m.Gen,
		Seq:        m.Seq,
		Deadline:   m.Deadline,
		DeliveryAt: m.DeliveryAt,
		Delay:      m.Delay,
		Duplicate:  m.Duplicate,
		Err:        err.Error(),
		AtMillis:   s.clock.NowMillis(),
	}
	s.failures = append(s.failures, f)
	m.State = StateStarted
	delete(s.messages, m.ID)
	s.mFailed++
	hook := s.cfg.Hooks.OnFailure
	s.mu.Unlock()

	if hook != nil {
		hook(m, err)
	}
}

// completeMessage writes COMPLETE durably and transitions to Completed.
// A COMPLETE write failure is an internal error: the instance is marked
// completed in memory (the handler succeeded) but replay will redeliver it,
// preserving at-least-once.
func (s *Scheduler) completeMessage(m *Message) {
	s.mu.Lock()
	var completeErr error
	if _, _, err := s.wal.Append(&Event{Type: EvComplete, ID: m.ID, Gen: m.Gen}); err != nil {
		completeErr = err
		s.mInternalErrors++
	} else {
		s.mCompleted++
	}
	m.State = StateCompleted
	delete(s.messages, m.ID)
	hookComplete := s.cfg.Hooks.OnComplete
	hookInternal := s.cfg.Hooks.OnInternalError
	s.mu.Unlock()

	if completeErr != nil && hookInternal != nil {
		hookInternal(m.ID, m.Gen, completeErr)
	}
	if hookComplete != nil {
		hookComplete(m)
	}
}

// maybeCompactLocked runs compaction after a batch when the size threshold
// is crossed. Caller holds s.mu.
func (s *Scheduler) maybeCompactLocked() {
	if s.cfg.CompactThresholdBytes <= 0 {
		return
	}
	if s.wal.Size() < s.cfg.CompactThresholdBytes {
		return
	}
	if err := s.compactLocked(); err != nil {
		s.mInternalErrors++
		if s.cfg.Hooks.OnInternalError != nil {
			s.cfg.Hooks.OnInternalError("", 0, err)
		}
	}
}

// compactLocked rewrites all active instances as SCHEDULE records into
// wal.log.compact.tmp, fsyncs it, atomically renames it over wal.log and
// reopens the WAL handle. Large-payload references are updated to their new
// offsets. Caller holds s.mu.
//
// Crash analysis:
//   - crash before rename: canonical wal.log is untouched (full history);
//     the stale .compact.tmp is removed on the next OpenWAL; replay yields
//     exactly the same pending set.
//   - crash after rename: wal.log is the compacted file (header + pending
//     schedules); replay yields the same pending set. The old inode is
//     replaced and never read as canonical state (recovery opens only the
//     fixed wal.log path).
func (s *Scheduler) compactLocked() error {
	canonical := s.wal.Path()
	tmpPath := canonical + ".compact.tmp"

	f, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("compact: create temp: %w", err)
	}
	cleanupTmp := func() { _ = f.Close(); _ = os.Remove(tmpPath) }

	if err := writeFileHeader(f); err != nil {
		cleanupTmp()
		return fmt.Errorf("compact: header: %w", err)
	}

	msgs := make([]*Message, 0, len(s.messages))
	for _, m := range s.messages {
		msgs = append(msgs, m)
	}
	sort.Slice(msgs, func(i, j int) bool { return msgs[i].Seq < msgs[j].Seq })

	compactSize := headerSize
	for _, m := range msgs {
		e := &Event{
			Type:     EvSchedule,
			ID:       m.ID,
			Gen:      m.Gen,
			Seq:      m.Seq,
			Deadline: m.Deadline,
			Tick:     m.Tick,
		}
		if m.ref != nil {
			payload, rerr := s.wal.ReadPayload(m.ref.Offset, m.ref.Length)
			if rerr != nil {
				cleanupTmp()
				return fmt.Errorf("compact: read payload %q: %w", m.ID, rerr)
			}
			e.Payload = payload
		} else {
			e.Payload = m.Payload
		}
		frameLen, payloadOff, werr := writeFrameAt(f, e, compactSize)
		if werr != nil {
			cleanupTmp()
			return fmt.Errorf("compact: write record %q: %w", m.ID, werr)
		}
		if m.ref != nil {
			m.ref = &PayloadRef{Offset: payloadOff, Length: len(e.Payload)}
		}
		compactSize += int64(frameLen)
	}

	if err := f.Sync(); err != nil {
		cleanupTmp()
		return fmt.Errorf("compact: sync temp: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("compact: close temp: %w", err)
	}

	dir := filepath.Dir(canonical)
	syncDir(dir)
	if err := os.Rename(tmpPath, canonical); err != nil {
		return fmt.Errorf("compact: rename: %w", err)
	}
	syncDir(dir)
	if err := s.wal.ReplaceFile(canonical, compactSize); err != nil {
		return fmt.Errorf("compact: reopen: %w", err)
	}
	return nil
}
