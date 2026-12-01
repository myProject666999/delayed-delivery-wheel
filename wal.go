package wheel

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// WAL on-disk format (version 1):
//
//	File header: magic "DWAL" (4 bytes) + version byte (1)            = 5 bytes
//	Record frame: u32 LE bodyLen | u32 LE crc32IEEE(body) | body[bodyLen]
//
// Event body (all integers little-endian):
//
//	Schedule (type=1): u8 type | u16 idLen | id bytes | u64 gen | u64 seq |
//	                   i64 deadline | i64 tick | u32 payloadLen | payload
//	Cancel/Start/Complete (type=2/3/4):
//	                   u8 type | u16 idLen | id bytes | u64 gen
//
// A torn/partial tail (fewer than the declared bytes, or a CRC mismatch) is
// discarded: replay stops at the last fully valid frame and the tail is
// truncated on open so later appends form a clean chain. A header version
// greater than WALVersion is refused with ErrUnsupportedVersion.
const (
	walMagic          = "DWAL"
	walVersion  byte  = 1
	headerSize  int64 = 5
	framePrefix int   = 8 // u32 length + u32 crc
	// maxBodyLen is a sanity bound against a corrupted length prefix causing
	// an unbounded allocation. Real records are far smaller.
	maxBodyLen = 256 << 20
)

// EventType identifies a WAL event.
type EventType byte

const (
	EvSchedule EventType = 1
	EvCancel   EventType = 2
	EvStart    EventType = 3
	EvComplete EventType = 4
)

// Event is one decoded WAL record.
type Event struct {
	Type     EventType
	ID       string
	Gen      uint64
	Seq      uint64
	Deadline int64
	Tick     int64
	Payload  []byte
	// PayloadOff is the absolute file offset of Payload bytes in the file
	// being replayed (valid for Schedule events with payload). It is used to
	// keep large payloads as a position reference instead of in memory.
	PayloadOff int64
}

// appendU16/U32/U64/I64 are small little-endian helpers.
func appendU16(b []byte, v uint16) []byte {
	var x [2]byte
	binary.LittleEndian.PutUint16(x[:], v)
	return append(b, x[:]...)
}

func appendU32(b []byte, v uint32) []byte {
	var x [4]byte
	binary.LittleEndian.PutUint32(x[:], v)
	return append(b, x[:]...)
}

func appendU64(b []byte, v uint64) []byte {
	var x [8]byte
	binary.LittleEndian.PutUint64(x[:], v)
	return append(b, x[:]...)
}

func appendI64(b []byte, v int64) []byte {
	return appendU64(b, uint64(v))
}

// scheduleBodyPrefixLen returns the number of body bytes preceding the
// payload for a Schedule event with the given id length.
func scheduleBodyPrefixLen(idLen int) int {
	// type(1) + idLen(2) + id + gen(8) + seq(8) + deadline(8) + tick(8) + payloadLen(4)
	return 1 + 2 + idLen + 8 + 8 + 8 + 8 + 4
}

// encodeEvent encodes an event body. For Schedule it also returns the offset
// of the payload within the body (and -1 for non-schedule events).
func encodeEvent(e *Event) (body []byte, payloadInBody int) {
	id := []byte(e.ID)
	if len(id) > 0xffff {
		// IDs are caller strings; cap keeps the u16 length field well-defined.
		// The scheduler rejects absurd IDs earlier; this is a hard guard.
		id = id[:0xffff]
	}
	switch e.Type {
	case EvSchedule:
		body = make([]byte, 0, scheduleBodyPrefixLen(len(id))+len(e.Payload))
		body = append(body, byte(EvSchedule))
		body = appendU16(body, uint16(len(id)))
		body = append(body, id...)
		body = appendU64(body, e.Gen)
		body = appendU64(body, e.Seq)
		body = appendI64(body, e.Deadline)
		body = appendI64(body, e.Tick)
		body = appendU32(body, uint32(len(e.Payload)))
		payloadInBody = len(body)
		body = append(body, e.Payload...)
		return body, payloadInBody
	default:
		body = make([]byte, 0, 1+2+len(id)+8)
		body = append(body, byte(e.Type))
		body = appendU16(body, uint16(len(id)))
		body = append(body, id...)
		body = appendU64(body, e.Gen)
		return body, -1
	}
}

// buildFrame wraps a body in a length+CRC frame.
func buildFrame(body []byte) []byte {
	frame := make([]byte, framePrefix+len(body))
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(body)))
	binary.LittleEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(body))
	copy(frame[framePrefix:], body)
	return frame
}

// decodeEvent decodes a validated frame body.
func decodeEvent(body []byte) (*Event, error) {
	if len(body) < 3 {
		return nil, fmt.Errorf("%w: body too short", ErrCorruptLog)
	}
	e := &Event{Type: EventType(body[0])}
	pos := 1
	idLen := int(binary.LittleEndian.Uint16(body[pos : pos+2]))
	pos += 2
	if pos+idLen > len(body) {
		return nil, fmt.Errorf("%w: id length out of range", ErrCorruptLog)
	}
	e.ID = string(body[pos : pos+idLen])
	pos += idLen
	switch e.Type {
	case EvSchedule:
		// gen, seq, deadline, tick, payloadLen
		if pos+32+4 > len(body) {
			return nil, fmt.Errorf("%w: schedule body truncated", ErrCorruptLog)
		}
		e.Gen = binary.LittleEndian.Uint64(body[pos : pos+8])
		pos += 8
		e.Seq = binary.LittleEndian.Uint64(body[pos : pos+8])
		pos += 8
		e.Deadline = int64(binary.LittleEndian.Uint64(body[pos : pos+8]))
		pos += 8
		e.Tick = int64(binary.LittleEndian.Uint64(body[pos : pos+8]))
		pos += 8
		payloadLen := int(binary.LittleEndian.Uint32(body[pos : pos+4]))
		pos += 4
		if pos+payloadLen > len(body) {
			return nil, fmt.Errorf("%w: payload length out of range", ErrCorruptLog)
		}
		e.Payload = body[pos : pos+payloadLen]
		return e, nil
	case EvCancel, EvStart, EvComplete:
		if pos+8 > len(body) {
			return nil, fmt.Errorf("%w: event body truncated", ErrCorruptLog)
		}
		e.Gen = binary.LittleEndian.Uint64(body[pos : pos+8])
		return e, nil
	default:
		return nil, fmt.Errorf("%w: unknown event type %d", ErrCorruptLog, e.Type)
	}
}

// WAL is an append-only framed log backed by one regular file. All methods
// are safe for concurrent use; the scheduler additionally serializes its
// state transitions with its own mutex so log order matches state order.
type WAL struct {
	mu   sync.Mutex
	path string
	f    *os.File
	size int64 // byte offset just past the last valid frame
	sync SyncPolicy
}

// Path returns the canonical WAL file path.
func (w *WAL) Path() string { return w.path }

// Size returns the number of valid bytes in the log (header + valid frames).
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

// OpenWAL opens (creating if needed) the WAL at path, validates the header,
// replays every complete frame through onEvent, discards/truncates any torn
// tail and returns the ready-to-append WAL. onEvent is called in log order
// before OpenWAL returns; it must not call back into the WAL.
func OpenWAL(path string, policy SyncPolicy, onEvent func(*Event)) (*WAL, error) {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("wal: create dir: %w", err)
		}
	}
	// A leftover compaction temp file is never canonical state; remove it so
	// a crash before rename cannot leave confusing artifacts.
	_ = os.Remove(path + ".compact.tmp")

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("wal: open %s: %w", path, err)
	}
	w := &WAL{path: path, f: f, sync: policy}

	stat, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if stat.Size() == 0 {
		hdr := []byte(walMagic)
		hdr = append(hdr, walVersion)
		if _, err := f.WriteAt(hdr, 0); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("wal: write header: %w", err)
		}
		if policy == SyncAlways {
			_ = f.Sync()
		}
		w.size = headerSize
		return w, nil
	}

	// Validate the fixed header.
	var hdr [headerSize]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("wal: read header: %w", err)
	}
	if string(hdr[:4]) != walMagic {
		_ = f.Close()
		return nil, fmt.Errorf("%w: bad magic %q", ErrCorruptLog, string(hdr[:4]))
	}
	version := hdr[4]
	if version > walVersion {
		_ = f.Close()
		return nil, fmt.Errorf("%w: file version %d > supported %d", ErrUnsupportedVersion, version, walVersion)
	}
	if version != walVersion {
		_ = f.Close()
		return nil, fmt.Errorf("%w: file version %d", ErrUnsupportedVersion, version)
	}
	w.size = headerSize

	// Replay frames with explicit offsets so payload positions are known.
	off := headerSize
	for {
		var prefix [framePrefix]byte
		n, err := f.ReadAt(prefix[:], off)
		if err != nil && err != io.EOF {
			_ = f.Close()
			return nil, fmt.Errorf("wal: read frame prefix at %d: %w", off, err)
		}
		if n < framePrefix {
			// Zero or partial prefix: half record / clean end. Discard tail.
			break
		}
		bodyLen := int(binary.LittleEndian.Uint32(prefix[0:4]))
		crcWant := binary.LittleEndian.Uint32(prefix[4:8])
		if bodyLen <= 0 || bodyLen > maxBodyLen {
			break // implausible length: treat the rest as corrupt tail
		}
		body := make([]byte, bodyLen)
		bodyOff := off + int64(framePrefix)
		n, err = f.ReadAt(body, bodyOff)
		if err != nil && err != io.EOF {
			_ = f.Close()
			return nil, fmt.Errorf("wal: read frame body at %d: %w", bodyOff, err)
		}
		if n < bodyLen {
			break // half body record
		}
		if crc32.ChecksumIEEE(body) != crcWant {
			break // CRC mismatch: torn or corrupted tail
		}
		ev, derr := decodeEvent(body)
		if derr != nil {
			break // undecodable frame: stop before it
		}
		if ev.Type == EvSchedule && len(ev.Payload) > 0 {
			// payload sits right after the fixed schedule prefix in the body.
			idLen := len(ev.ID)
			ev.PayloadOff = bodyOff + int64(scheduleBodyPrefixLen(idLen))
		}
		onEvent(ev)
		off = bodyOff + int64(bodyLen)
		w.size = off
	}

	// Discard any half/corrupt tail so future appends chain after valid data.
	if stat.Size() > w.size {
		if err := f.Truncate(w.size); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("wal: truncate torn tail: %w", err)
		}
		if policy == SyncAlways {
			_ = f.Sync()
		}
	}
	return w, nil
}

// Append encodes and durably appends one event. It returns the frame start
// offset and, for Schedule events, the absolute offset of the payload bytes.
func (w *WAL) Append(e *Event) (frameOff int64, payloadOff int64, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	body, payloadInBody := encodeEvent(e)
	frame := buildFrame(body)
	off := w.size
	n, werr := w.f.WriteAt(frame, off)
	if werr != nil {
		return 0, 0, fmt.Errorf("wal: append: %w", werr)
	}
	if n != len(frame) {
		return 0, 0, io.ErrShortWrite
	}
	w.size = off + int64(len(frame))
	if w.sync == SyncAlways {
		if serr := w.f.Sync(); serr != nil {
			return off, 0, fmt.Errorf("wal: sync: %w", serr)
		}
	}
	if e.Type == EvSchedule && payloadInBody >= 0 {
		payloadOff = off + int64(framePrefix) + int64(payloadInBody)
	}
	return off, payloadOff, nil
}

// ReadPayload reads exactly len(p) bytes at offset from the current log file.
func (w *WAL) ReadPayload(offset int64, length int) ([]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := make([]byte, length)
	n, err := w.f.ReadAt(p, offset)
	if err != nil && err != io.EOF {
		return nil, fmt.Errorf("wal: read payload at %d: %w", offset, err)
	}
	if n != length {
		return nil, fmt.Errorf("wal: short payload read at %d: got %d want %d", offset, n, length)
	}
	return p, nil
}

// Truncate discards all bytes beyond off. Used to roll back a failed batch.
func (w *WAL) Truncate(off int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.f.Truncate(off); err != nil {
		return fmt.Errorf("wal: truncate: %w", err)
	}
	w.size = off
	return nil
}

// ReplaceFile closes the current handle and reopens path for append after an
// atomic compaction rename. newSize is the size of the compacted file.
func (w *WAL) ReplaceFile(path string, newSize int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f != nil {
		_ = w.f.Close()
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("wal: reopen after compaction: %w", err)
	}
	w.f = f
	w.path = path
	w.size = newSize
	return nil
}

// Close closes the underlying file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}

// writeFileHeader writes the DWAL header to an open file at offset 0.
func writeFileHeader(f *os.File) error {
	hdr := []byte(walMagic)
	hdr = append(hdr, walVersion)
	_, err := f.WriteAt(hdr, 0)
	return err
}

// writeFrameAt encodes e and writes its frame at off on f. Returns the frame
// length and the absolute payload offset (or 0 for non-schedule events).
func writeFrameAt(f *os.File, e *Event, off int64) (frameLen int, payloadOff int64, err error) {
	body, payloadInBody := encodeEvent(e)
	frame := buildFrame(body)
	n, err := f.WriteAt(frame, off)
	if err != nil {
		return 0, 0, err
	}
	if n != len(frame) {
		return 0, 0, io.ErrShortWrite
	}
	if e.Type == EvSchedule && payloadInBody >= 0 {
		payloadOff = off + int64(framePrefix) + int64(payloadInBody)
	}
	return len(frame), payloadOff, nil
}

// syncDir fsyncs a directory so a rename is durable. Best effort.
func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}
