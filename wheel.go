package wheel

import (
	"container/heap"
	"sort"
)

// Wheel geometry: three levels of 64 slots, tick = TickMillis (100ms).
//
// A message is placed by its distance in ticks from the current wheel
// frontier at insertion time:
//
//	dist < 64             -> level 1 (one slot per tick)
//	dist < 64*64 = 4096   -> level 2 (one slot per 64-tick block)
//	dist < 64^3 = 262144  -> level 3 (one slot per 4096-tick block)
//	otherwise             -> overflow min-heap, admitted back into level 3
//	                          once its range enters the 262144-tick window
//
// Rotation is driven by absolute tick boundaries: at every tick the overflow
// heap is admitted, then at multiples of 4096 a level-3 slot is demoted, at
// multiples of 64 a level-2 slot is demoted (top-down so a message due at
// the boundary tick cascades all the way into the firing slot in one tick),
// and finally the level-1 slot for t%64 fires. Work per tick is proportional
// to the messages actually moved/fired in that tick; empty ticks cost O(1)
// plus a heap peek. No per-message timer exists and no tick scans all
// messages.
const (
	wheelSlots       = 64
	ticksPerLevel2   = wheelSlots           // 64 ticks per level-2 block
	ticksPerLevel3   = wheelSlots * 64      // 4096 ticks per level-3 block
	ticksPerOverflow = wheelSlots * 64 * 64 // 262144 ticks to the overflow edge
)

// PayloadRef locates a payload inside the current WAL file. Messages larger
// than Config.LargePayloadThreshold keep only this reference in memory and
// read the payload back at delivery. Compaction rewrites the file and updates
// the reference to the new offset.
type PayloadRef struct {
	Offset int64
	Length int
}

// slotLoc records where a message currently lives in the wheel, enabling
// O(slot) cancellation removal.
type slotLoc struct {
	layer int // 1,2,3 for the levels; 0 for the overflow heap
	index int // slot index within the level (ignored for overflow)
}

// Message is one scheduled delivery instance. A new instance is created for
// every Schedule/BatchSchedule call; reusing an ID after completion/cancel
// creates a new instance with a fresh per-ID generation.
type Message struct {
	// ID is the caller-assigned number.
	ID string
	// Gen is the per-ID generation, starting at 1 and incremented on every
	// reschedule of the same ID. WAL terminal events carry it so an old
	// generation's COMPLETE/CANCEL can never erase a newer schedule.
	Gen uint64
	// Seq is the globally increasing scheduling order, used as the
	// tie-breaker for messages sharing a delivery tick.
	Seq uint64
	// Deadline is the absolute deadline in clock milliseconds.
	Deadline int64

	// Tick is the effective delivery tick (ceil-rounded, with the
	// already-passed-boundary bump applied at schedule time). Delivery
	// boundary time is Tick*TickMillis.
	Tick int64
	// DeliveryAt is the logical delivery boundary in milliseconds
	// (Tick*TickMillis); set when the tick is collected.
	DeliveryAt int64
	// Delay is DeliveryAt - Deadline; the metric defined by the spec.
	Delay int64

	// Duplicate is true when the instance was recovered from a START record
	// without a matching COMPLETE/CANCEL (a crash mid-delivery).
	Duplicate bool

	// State is the lifecycle state guarded by Scheduler.mu.
	State State

	// Payload holds inline payloads (size <= threshold). For large
	// payloads it is nil until delivery loads it through ref.
	Payload []byte

	ref *PayloadRef
	loc slotLoc
	// heapIdx is the index in overflowHeap (container/heap support).
	heapIdx int
}

// timingWheel is the three-level hierarchical wheel plus overflow heap.
// All fields are guarded by Scheduler.mu.
type timingWheel struct {
	// cur is the last fully serviced tick. Initially 0 (boundary at time 0).
	cur int64

	l1  [wheelSlots][]*Message
	l2  [wheelSlots][]*Message
	l3  [wheelSlots][]*Message
	ovf overflowHeap
}

func newTimingWheel() *timingWheel {
	w := &timingWheel{}
	heap.Init(&w.ovf)
	return w
}

// ceilTick rounds a non-negative deadline (ms) up to the tick index whose
// boundary is the first multiple of TickMillis not less than the deadline.
func ceilTick(deadline int64) int64 {
	if deadline <= 0 {
		return 0
	}
	t := deadline / TickMillis
	if deadline%TickMillis != 0 {
		t++
	}
	return t
}

// place inserts m into the wheel according to its distance from cur. It also
// records m.loc so Cancel can remove it.
func (w *timingWheel) place(m *Message, cur int64) {
	dist := m.Tick - cur
	switch {
	case dist < wheelSlots:
		idx := int(m.Tick % wheelSlots)
		m.loc = slotLoc{layer: 1, index: idx}
		w.l1[idx] = append(w.l1[idx], m)
	case dist < ticksPerLevel3:
		idx := int((m.Tick / ticksPerLevel2) % wheelSlots)
		m.loc = slotLoc{layer: 2, index: idx}
		w.l2[idx] = append(w.l2[idx], m)
	case dist < ticksPerOverflow:
		idx := int((m.Tick / ticksPerLevel3) % wheelSlots)
		m.loc = slotLoc{layer: 3, index: idx}
		w.l3[idx] = append(w.l3[idx], m)
	default:
		m.loc = slotLoc{layer: 0}
		heap.Push(&w.ovf, m)
	}
}

// remove detaches m from whichever wheel structure currently holds it. It is
// a no-op if m was already dequeued into a delivery batch (the slot was taken
// and nilled). Slot order is not preserved (swap-removal is fine because each
// firing slot is sorted by (Deadline, Seq) before delivery).
func (w *timingWheel) remove(m *Message) {
	switch m.loc.layer {
	case 1:
		removeMessageFromSlot(&w.l1[m.loc.index], m)
	case 2:
		removeMessageFromSlot(&w.l2[m.loc.index], m)
	case 3:
		removeMessageFromSlot(&w.l3[m.loc.index], m)
	case 0:
		if m.heapIdx >= 0 && m.heapIdx < len(w.ovf) && w.ovf[m.heapIdx] == m {
			heap.Remove(&w.ovf, m.heapIdx)
		}
	}
	m.loc = slotLoc{}
}

// removeMessageFromSlot swap-deletes m from the slice backing one wheel slot.
func removeMessageFromSlot(slot *[]*Message, m *Message) {
	list := *slot
	for i, candidate := range list {
		if candidate == m {
			last := len(list) - 1
			list[i] = list[last]
			list[last] = nil
			*slot = list[:last]
			return
		}
	}
}

// collectTick services exactly tick t: cascades, overflow admission and the
// L1 firing slot. It returns the per-tick statistics and the ordered due
// batch. The caller must hold Scheduler.mu (this method does not lock).
func (w *timingWheel) collectTick(t int64) (TickReport, []*Message) {
	rep := TickReport{Tick: t}

	// 1. Admit overflow messages whose target is now inside the 262144-tick
	// window: d - t < ticksPerOverflow  <=>  d <= t + ticksPerOverflow - 1.
	admitLimit := t + ticksPerOverflow - 1
	for w.ovf.Len() > 0 && w.ovf[0].Tick <= admitLimit {
		m := heap.Pop(&w.ovf).(*Message)
		rep.OverflowAdmitted++
		if m.Tick <= t {
			// Defensive catch-up: an overflow message at/past the current
			// tick goes straight into the firing slot.
			idx := int(t % wheelSlots)
			m.Tick = t
			m.loc = slotLoc{layer: 1, index: idx}
			w.l1[idx] = append(w.l1[idx], m)
		} else {
			w.place(m, t)
		}
	}
	rep.Checked += rep.OverflowAdmitted

	// 2. Demote the level-3 slot for the 4096-tick block starting at t.
	if t%ticksPerLevel3 == 0 {
		idx := int((t / ticksPerLevel3) % wheelSlots)
		slot := w.l3[idx]
		w.l3[idx] = nil
		rep.L3Demoted = len(slot)
		rep.Checked += len(slot)
		for _, m := range slot {
			w.place(m, t)
		}
	}

	// 3. Demote the level-2 slot for the 64-tick block starting at t.
	if t%ticksPerLevel2 == 0 {
		idx := int((t / ticksPerLevel2) % wheelSlots)
		slot := w.l2[idx]
		w.l2[idx] = nil
		rep.L2Demoted = len(slot)
		rep.Checked += len(slot)
		for _, m := range slot {
			w.place(m, t)
		}
	}

	// 4. Fire the first-level slot of tick t. All messages here target t
	// (mapping invariants guarantee it); stamp delivery metrics and order
	// by deadline ascending, then scheduling sequence ascending.
	idx := int(t % wheelSlots)
	due := w.l1[idx]
	w.l1[idx] = nil
	rep.L1Fired = len(due)
	rep.Checked += len(due)

	for _, m := range due {
		m.DeliveryAt = t * TickMillis
		m.Delay = m.DeliveryAt - m.Deadline
	}
	sort.SliceStable(due, func(i, j int) bool {
		if due[i].Deadline != due[j].Deadline {
			return due[i].Deadline < due[j].Deadline
		}
		return due[i].Seq < due[j].Seq
	})
	return rep, due
}

// WheelSnapshot is a point-in-time view of slot occupancies for tests and
// observability.
type WheelSnapshot struct {
	CurTick  int64
	L1       [wheelSlots]int
	L2       [wheelSlots]int
	L3       [wheelSlots]int
	Overflow int
}

// snapshot returns slot lengths. The caller must hold Scheduler.mu.
func (w *timingWheel) snapshot() WheelSnapshot {
	var snap WheelSnapshot
	snap.CurTick = w.cur
	for i := 0; i < wheelSlots; i++ {
		snap.L1[i] = len(w.l1[i])
		snap.L2[i] = len(w.l2[i])
		snap.L3[i] = len(w.l3[i])
	}
	snap.Overflow = w.ovf.Len()
	return snap
}

// overflowHeap is a min-heap of overflow messages ordered by target tick
// then scheduling sequence.
type overflowHeap []*Message

func (h overflowHeap) Len() int { return len(h) }

func (h overflowHeap) Less(i, j int) bool {
	if h[i].Tick != h[j].Tick {
		return h[i].Tick < h[j].Tick
	}
	return h[i].Seq < h[j].Seq
}

func (h overflowHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIdx = i
	h[j].heapIdx = j
}

func (h *overflowHeap) Push(x any) {
	m := x.(*Message)
	m.heapIdx = len(*h)
	*h = append(*h, m)
}

func (h *overflowHeap) Pop() any {
	old := *h
	n := len(old)
	m := old[n-1]
	old[n-1] = nil
	m.heapIdx = -1
	*h = old[:n-1]
	return m
}
