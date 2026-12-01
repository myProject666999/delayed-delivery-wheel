package wheel

import (
	"context"
	"errors"
)

// Sentinel errors returned by the library. Callers should use errors.Is.
var (
	// ErrClosed is returned by Schedule/Cancel/Compact after Close.
	ErrClosed = errors.New("wheel: scheduler is closed")
	// ErrDuplicateID is returned when an ID already has an active message
	// (pending or in delivery) or when a batch repeats an ID.
	ErrDuplicateID = errors.New("wheel: duplicate message id")
	// ErrNotFound is returned by Cancel when no current message uses the id.
	ErrNotFound = errors.New("wheel: message id not found")
	// ErrAlreadyDelivered is returned by Cancel once the START record of a
	// message has been written: the cancel/delivery race has a unique winner
	// and delivery proceeds exactly once.
	ErrAlreadyDelivered = errors.New("wheel: message already started delivery")
	// ErrInvalidConfig is returned for invalid Options/requests.
	ErrInvalidConfig = errors.New("wheel: invalid configuration")
	// ErrUnsupportedVersion is returned when a WAL file carries a header
	// version newer than this library understands.
	ErrUnsupportedVersion = errors.New("wheel: unsupported WAL version")
	// ErrCorruptLog is returned when the WAL header or framing is invalid in
	// a way that prevents opening the log. Torn tails are discarded instead.
	ErrCorruptLog = errors.New("wheel: corrupt WAL")
)

// State is the lifecycle state of a message instance.
//
// The only legal transitions are:
//
//	Pending -> Started -> Completed
//	Pending -> Cancelled
//
// A handler returning an error leaves the instance Started (its START record
// exists, no COMPLETE is written) and the message is recorded in the failure
// list; it is not retried inside the running process. After a restart such an
// instance is recovered as a duplicate pending delivery.
type State int32

const (
	// StatePending means the SCHEDULE record is durable and the message is
	// waiting in the wheel (or queued in the delivery batch).
	StatePending State = iota
	// StateStarted means the START record is durable and the handler has been
	// invoked or is about to be invoked.
	StateStarted
	// StateCompleted means the handler returned success and the COMPLETE
	// record is durable.
	StateCompleted
	// StateCancelled means the CANCEL record is durable and the message was
	// removed from the wheel.
	StateCancelled
)

// String returns a stable textual name for the state (used in tests/docs).
func (s State) String() string {
	switch s {
	case StatePending:
		return "pending"
	case StateStarted:
		return "started"
	case StateCompleted:
		return "completed"
	case StateCancelled:
		return "cancelled"
	default:
		return "unknown"
	}
}

// Handler is the function invoked by the single dispatch goroutine when a
// message reaches its tick. Messages are delivered sequentially: a slow
// handler only delays later deliveries; ticks are never dropped.
//
// The passed *Message carries the payload (loaded back from the WAL for
// payloads larger than LargePayloadThreshold), the effective delivery tick,
// the computed Delay and the Duplicate recovery marker. The handler must be
// safe to call on the dispatch goroutine only; the library never calls it
// concurrently for two messages.
type Handler func(ctx context.Context, m *Message) error

// ScheduleRequest is one item of a BatchSchedule call.
type ScheduleRequest struct {
	// ID is the caller-assigned message number. IDs are unique among active
	// instances; an ID may be reused after the previous instance completed
	// or was cancelled.
	ID string
	// Deadline is the absolute deadline in clock milliseconds.
	Deadline int64
	// Payload is the arbitrary message body. It is persisted in the WAL.
	// Payloads larger than Config.LargePayloadThreshold are held in memory
	// only as a WAL position and read back at delivery time.
	Payload []byte
}

// SyncPolicy controls how aggressively WAL records are forced to disk before
// a scheduling/cancellation call returns.
type SyncPolicy int

const (
	// SyncAlways writes each frame and calls file Sync (fsync) before the
	// mutating call returns. This is the default and gives durability across
	// process crashes and OS/power loss.
	SyncAlways SyncPolicy = iota
	// SyncWrite writes each frame with a single Write syscall but does not
	// fsync. Records are visible to subsequent opens and survive a process
	// crash (page cache), but not a power loss. It is intended for high
	// throughput scenarios and tests that exercise wheel scale.
	SyncWrite
)

// TickReport is the per-tick statistics observation delivered to
// StatsListener.OnTick. All counters count message records actually inspected
// while servicing the tick; no payload content is ever included.
type TickReport struct {
	// Tick is the serviced tick index; its boundary time is Tick*100 ms.
	Tick int64
	// Checked is the total number of message records inspected across every
	// slot scan performed for this tick (fired L1 slot plus any demotion and
	// overflow-admission scans). A message moved through several levels in
	// one tick is counted at each scan it participates in.
	Checked int
	// L1Fired is the number of messages taken from the firing first-level
	// slot and ordered for delivery at this tick.
	L1Fired int
	// L2Demoted is the number of messages in the second-level slot rotated
	// into lower levels at this tick (0 unless Tick is a multiple of 64).
	L2Demoted int
	// L3Demoted is the number of messages in the third-level slot rotated
	// into lower levels at this tick (0 unless Tick is a multiple of 4096).
	L3Demoted int
	// OverflowAdmitted is the number of overflow-area messages brought back
	// into the three-level wheel at this tick.
	OverflowAdmitted int
}

// StatsListener receives one TickReport per serviced tick, including empty
// ticks. Implementations must be non-blocking; the callback runs on the
// dispatch goroutine.
type StatsListener interface {
	OnTick(TickReport)
}

// StatsFunc adapts a function to a StatsListener.
type StatsFunc func(TickReport)

// OnTick implements StatsListener.
func (f StatsFunc) OnTick(r TickReport) { f(r) }

// Hooks are optional deterministic synchronization/observation points. Every
// hook runs on the dispatch goroutine unless noted; they must not block for
// long in production. The fence tests use BeforeStart to park the dispatch
// goroutine between dequeue and the START record write.
type Hooks struct {
	// BeforeStart is invoked after a message has been dequeued and ordered,
	// with no scheduler lock held, immediately before the START record is
	// written. A test barrier blocking here pins the race window.
	BeforeStart func(m *Message)
	// AfterStart is invoked after the START record is durable and the message
	// state is Started, immediately before the handler is called.
	AfterStart func(m *Message)
	// OnComplete is invoked after a successful handler and the durable
	// COMPLETE record (or after a COMPLETE write failure, which is counted
	// as an internal error and recovered by replay).
	OnComplete func(m *Message)
	// OnFailure is invoked when the handler returns an error or the large
	// payload cannot be read back; the message has been added to Failures.
	OnFailure func(m *Message, err error)
	// OnCancel is invoked on the Cancel caller's goroutine after the CANCEL
	// record is durable and the state transition is complete.
	OnCancel func(id string, gen uint64)
	// OnInternalError is invoked for persistence/read-back/internal failures
	// that do not come from the handler itself.
	OnInternalError func(id string, gen uint64, err error)
}

// Config configures a Scheduler.
type Config struct {
	// DataDir is the directory holding wal.log. Required if WALPath is empty.
	DataDir string
	// WALPath overrides the WAL file path (default DataDir/wal.log). The
	// parent directory is created if missing.
	WALPath string
	// Clock is the injected time source. Defaults to SystemClock. Tests pass
	// a *FakeClock.
	Clock Clock
	// Handler is the delivery function. Required.
	Handler Handler
	// Sync selects the WAL durability policy. Defaults to SyncAlways.
	Sync SyncPolicy
	// CompactThresholdBytes triggers automatic compaction once the WAL file
	// reaches this size. Defaults to 64 MiB when zero; set to a negative
	// value to disable automatic compaction (explicit Compact still works).
	CompactThresholdBytes int64
	// LargePayloadThreshold is the payload size in bytes above which the
	// in-memory message keeps only a WAL position and the payload is read
	// back at delivery. Defaults to 4096.
	LargePayloadThreshold int
	// Stats receives per-tick reports. Optional.
	Stats StatsListener
	// Hooks provides test barriers and lifecycle callbacks. Optional.
	Hooks Hooks
}

func (c *Config) withDefaults() error {
	if c.Handler == nil {
		return errors.New("wheel: Config.Handler is required")
	}
	if c.Clock == nil {
		c.Clock = SystemClock{}
	}
	if c.LargePayloadThreshold <= 0 {
		c.LargePayloadThreshold = 4096
	}
	if c.CompactThresholdBytes == 0 {
		c.CompactThresholdBytes = 64 << 20 // 64 MiB
	}
	if c.DataDir == "" && c.WALPath == "" {
		return errors.New("wheel: Config.DataDir or Config.WALPath is required")
	}
	if c.WALPath == "" {
		c.WALPath = c.DataDir + "/wal.log"
	}
	return nil
}

// Failure is a queryable record of a message that could not be delivered
// successfully inside the running process. It never contains payload bytes.
type Failure struct {
	ID         string
	Gen        uint64
	Seq        uint64
	Deadline   int64
	DeliveryAt int64
	Delay      int64
	Duplicate  bool
	Err        string
	AtMillis   int64
}

// Metrics is a point-in-time counter snapshot. It contains no payload data.
type Metrics struct {
	Scheduled      uint64
	Cancelled      uint64
	Started        uint64
	Completed      uint64
	Failed         uint64
	InternalErrors uint64
	TicksServiced  int64
}
