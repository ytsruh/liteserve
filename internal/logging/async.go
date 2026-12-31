package logging

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// Queue capacities per sink. Records our logger emits are small (fixed
// access-log fields, lifecycle messages), so these bound memory to a few
// MB even when a sink stalls completely.
const (
	bulkQueueSize     = 4096
	priorityQueueSize = 512
	// warnWait bounds how long a Warn+ producer waits for priority-queue
	// space before the record is dropped (and counted).
	warnWait = 100 * time.Millisecond
	// closeTimeout bounds shutdown draining in Close.
	closeTimeout = 10 * time.Second
)

var infoOpts = &slog.HandlerOptions{Level: slog.LevelInfo}

// Stats reports async-logging loss accounting. Drops happen only when a
// sink stalls long enough to fill its queues; write errors are sink
// failures the workers observed.
type Stats struct {
	FileDroppedInfo   int64
	FileDroppedWarn   int64
	StdoutDroppedInfo int64
	StdoutDroppedWarn int64
	FileWriteErrors   int64
	StdoutWriteErrors int64
}

// asyncState is shared by the handler (producers) and both workers.
type asyncState struct {
	// gate serialises producers against Close closing the channels:
	// producers hold a read lock while sending, Close takes the write
	// lock before closing them.
	gate   sync.RWMutex
	closed bool

	fileHi, fileLo     chan envelope
	stdoutHi, stdoutLo chan envelope

	fileDroppedInfo, fileDroppedWarn     atomic.Int64
	stdoutDroppedInfo, stdoutDroppedWarn atomic.Int64
	fileWriteErrors, stdoutWriteErrors   atomic.Int64

	closeTimeout time.Duration
}

// handlerOp replays a WithAttrs/WithGroup call onto a worker-local JSON
// handler at encode time.
type handlerOp func(slog.Handler) slog.Handler

type envelope struct {
	record slog.Record
	ops    []handlerOp
	day    string // record-time UTC day, for file routing
}

// AsyncLogger fans slog records out to a stdout worker and a file worker
// over bounded queues, so logging never blocks the caller on sink I/O
// (short of the bounded Warn+ wait). One worker per sink: a stalled
// stdout pipe cannot stall file logging, and vice versa. Ordering is
// preserved per sink. Bulk (Info) records drop first when queues fill;
// Warn+ records get priority draining and a bounded wait for space.
type AsyncLogger struct {
	handler    *asyncHandler
	logger     *slog.Logger
	state      *asyncState
	rotator    *Rotator
	closerOnce sync.Once
	wg         sync.WaitGroup
	closeErr   error
}

// NewAsync starts the stdout and file workers writing JSON (Info+) to
// stdout and to rotator (which may be nil to disable the file sink).
// The caller must Close it at shutdown to drain queued records.
func NewAsync(stdout io.Writer, rotator *Rotator) *AsyncLogger {
	return newAsync(stdout, rotator, bulkQueueSize, priorityQueueSize, closeTimeout)
}

func newAsync(stdout io.Writer, rotator *Rotator, bulkSize, prioSize int, timeout time.Duration) *AsyncLogger {
	st := &asyncState{
		fileHi:       make(chan envelope, prioSize),
		fileLo:       make(chan envelope, bulkSize),
		stdoutHi:     make(chan envelope, prioSize),
		stdoutLo:     make(chan envelope, bulkSize),
		closeTimeout: timeout,
	}
	a := &AsyncLogger{state: st, rotator: rotator}
	a.handler = &asyncHandler{state: st}
	a.logger = slog.New(a.handler)
	a.wg.Add(2)
	go a.fileLoop()
	go a.stdoutLoop(stdout)
	return a
}

// Logger returns the *slog.Logger bound to the async handler.
func (a *AsyncLogger) Logger() *slog.Logger { return a.logger }

// Stats returns a snapshot of the drop/write-error counters.
func (a *AsyncLogger) Stats() Stats {
	s := a.state
	return Stats{
		FileDroppedInfo:   s.fileDroppedInfo.Load(),
		FileDroppedWarn:   s.fileDroppedWarn.Load(),
		StdoutDroppedInfo: s.stdoutDroppedInfo.Load(),
		StdoutDroppedWarn: s.stdoutDroppedWarn.Load(),
		FileWriteErrors:   s.fileWriteErrors.Load(),
		StdoutWriteErrors: s.stdoutWriteErrors.Load(),
	}
}

// Close stops intake, closes the queues, and waits for both workers to
// drain and finish (closing the rotator). It returns after at most the
// configured timeout even if a worker is blocked in a sink write — a
// blocked syscall cannot be interrupted, so anything still queued at
// that point is abandoned as the process exits. Safe to call once;
// subsequent calls return the first result.
func (a *AsyncLogger) Close() error {
	a.closerOnce.Do(func() {
		st := a.state
		st.gate.Lock()
		st.closed = true
		close(st.fileHi)
		close(st.fileLo)
		close(st.stdoutHi)
		close(st.stdoutLo)
		st.gate.Unlock()

		done := make(chan struct{})
		go func() {
			a.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(st.closeTimeout):
		}
	})
	return a.closeErr
}

// -- handler (producer side) ------------------------------------------------

type asyncHandler struct {
	state *asyncState
	ops   []handlerOp
}

func (h *asyncHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= slog.LevelInfo
}

func (h *asyncHandler) Handle(_ context.Context, record slog.Record) error {
	day := record.Time.UTC().Format(dayLayout)
	h.state.enqueue(&h.state.fileHi, &h.state.fileLo, envelope{
		record: record.Clone(), ops: h.ops, day: day,
	}, record.Level, &h.state.fileDroppedInfo, &h.state.fileDroppedWarn)
	h.state.enqueue(&h.state.stdoutHi, &h.state.stdoutLo, envelope{
		record: record.Clone(), ops: h.ops, day: day,
	}, record.Level, &h.state.stdoutDroppedInfo, &h.state.stdoutDroppedWarn)
	return nil
}

func (h *asyncHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	ops := make([]handlerOp, len(h.ops), len(h.ops)+1)
	copy(ops, h.ops)
	return &asyncHandler{state: h.state, ops: append(ops, func(next slog.Handler) slog.Handler {
		return next.WithAttrs(attrs)
	})}
}

func (h *asyncHandler) WithGroup(name string) slog.Handler {
	ops := make([]handlerOp, len(h.ops), len(h.ops)+1)
	copy(ops, h.ops)
	return &asyncHandler{state: h.state, ops: append(ops, func(next slog.Handler) slog.Handler {
		return next.WithGroup(name)
	})}
}

// enqueue sends env to the priority or bulk queue. Info records never
// block; Warn+ records wait up to warnWait for a slot. Drops are counted
// in the supplied counters. After Close it silently discards.
func (s *asyncState) enqueue(hi, lo *chan envelope, env envelope, level slog.Level,
	droppedInfo, droppedWarn *atomic.Int64) {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed {
		return
	}
	if level >= slog.LevelWarn {
		select {
		case *hi <- env:
		case <-time.After(warnWait):
			droppedWarn.Add(1)
		}
		return
	}
	select {
	case *lo <- env:
	default:
		droppedInfo.Add(1)
	}
}

// enqueueSynthetic offers a worker-generated record to a queue without
// ever blocking or panicking after Close.
func (s *asyncState) enqueueSynthetic(hi *chan envelope, env envelope) {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed {
		return
	}
	select {
	case *hi <- env:
	default:
	}
}

// -- workers ------------------------------------------------------------------

// runWorker drains hi/lo with priority bias until both are closed and
// empty. process must be safe to call sequentially from this goroutine.
func runWorker(hi, lo chan envelope, process func(envelope)) {
	for hi != nil || lo != nil {
		if hi != nil {
			select {
			case env, ok := <-hi:
				if !ok {
					hi = nil
					continue
				}
				process(env)
				continue
			default:
			}
		}
		var hiCh, loCh chan envelope
		if hi != nil {
			hiCh = hi
		}
		if lo != nil {
			loCh = lo
		}
		select {
		case env, ok := <-hiCh:
			if !ok {
				hi = nil
				continue
			}
			process(env)
		case env, ok := <-loCh:
			if !ok {
				lo = nil
				continue
			}
			process(env)
		}
	}
}

func applyOps(h slog.Handler, ops []handlerOp) slog.Handler {
	for _, op := range ops {
		h = op(h)
	}
	return h
}

func syntheticRecord(msg string, attrs ...slog.Attr) slog.Record {
	r := slog.NewRecord(time.Now(), slog.LevelWarn, msg, 0)
	r.AddAttrs(attrs...)
	return r
}

// fileLoop encodes records to a buffer and routes each to its record-day
// file. Write failures are counted and reported once per failure streak
// to the stdout worker; recovered drops are reported to the file itself.
func (a *AsyncLogger) fileLoop() {
	defer a.wg.Done()
	var buf bytes.Buffer
	failed := false
	var reportedDrops int64

	write := func(record slog.Record, ops []handlerOp, day string) error {
		if a.rotator == nil {
			return nil
		}
		buf.Reset()
		h := applyOps(slog.NewJSONHandler(&buf, infoOpts), ops)
		if err := h.Handle(context.Background(), record); err != nil {
			return err
		}
		_, err := a.rotator.WriteDay(day, buf.Bytes())
		return err
	}
	stop := func() {
		if a.rotator != nil {
			a.closeErr = a.rotator.Close()
		}
	}
	defer stop()

	process := func(env envelope) {
		err := write(env.record, env.ops, env.day)
		if err != nil {
			a.state.fileWriteErrors.Add(1)
			if !failed {
				failed = true
				a.state.enqueueSynthetic(&a.state.stdoutHi, envelope{
					record: syntheticRecord("log file write failed; file records may be lost",
						slog.String("error", err.Error())),
					day: time.Now().UTC().Format(dayLayout),
				})
			}
		} else {
			failed = false
		}
		if drops := a.state.fileDroppedInfo.Load() + a.state.fileDroppedWarn.Load(); drops > reportedDrops {
			delta := drops - reportedDrops
			reportedDrops = drops
			rec := syntheticRecord("log records dropped (file sink queue full)",
				slog.Int64("dropped", delta))
			_ = write(rec, nil, rec.Time.UTC().Format(dayLayout))
		}
	}
	runWorker(a.state.fileHi, a.state.fileLo, process)
}

// stdoutLoop encodes records directly to stdout. Write failures are
// counted and reported once per failure streak to the file worker.
func (a *AsyncLogger) stdoutLoop(stdout io.Writer) {
	defer a.wg.Done()
	failed := false
	var reportedDrops int64

	write := func(record slog.Record, ops []handlerOp) error {
		h := applyOps(slog.NewJSONHandler(stdout, infoOpts), ops)
		return h.Handle(context.Background(), record)
	}
	process := func(env envelope) {
		err := write(env.record, env.ops)
		if err != nil {
			a.state.stdoutWriteErrors.Add(1)
			if !failed {
				failed = true
				a.state.enqueueSynthetic(&a.state.fileHi, envelope{
					record: syntheticRecord("stdout log write failed; stdout records may be lost",
						slog.String("error", err.Error())),
					day: time.Now().UTC().Format(dayLayout),
				})
			}
		} else {
			failed = false
		}
		if drops := a.state.stdoutDroppedInfo.Load() + a.state.stdoutDroppedWarn.Load(); drops > reportedDrops {
			delta := drops - reportedDrops
			reportedDrops = drops
			rec := syntheticRecord("log records dropped (stdout sink queue full)",
				slog.Int64("dropped", delta))
			_ = write(rec, nil)
		}
	}
	runWorker(a.state.stdoutHi, a.state.stdoutLo, process)
}
