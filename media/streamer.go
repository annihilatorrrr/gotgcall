package media

import (
	"context"
	"errors"
	stdio "io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/webrtc/v4/pkg/media"
)

// Writer consumes encoded samples. Implemented by pion's TrackLocalStaticSample
// and by test fakes. Sample.Data is only valid until the reader's next
// call: a Writer that keeps it past WriteSample must copy it.
type Writer interface {
	WriteSample(s media.Sample) error
}

// stallTimeout bounds how long a single src.Next() read can block before
// the streamer force-closes the source. Catches ffmpeg processes stuck on
// network I/O (e.g., HTTP source that dropped mid-stream) that would
// otherwise hang the streamer indefinitely — OnStreamEnd never fires, the
// bot never advances to the next song.
const stallTimeout = 30 * time.Second

// Streamer pulls Samples from a FrameReader at the sample's natural cadence
// and pushes them to a Writer. Mute (audio) skips WriteSample but keeps
// the clock advancing. Pause (set via SetPaused) blocks the pull loop on a
// channel without tearing down the underlying ffmpeg process — the OS pipe
// buffer absorbs ~1s of OGG bytes while paused; on resume the loop wakes
// and drains them at real-time pace.
type Streamer struct {
	src    FrameReader
	writer Writer

	ctx context.Context
	log *slog.Logger

	cancel context.CancelFunc
	done   chan struct{}

	// resume signals a paused→unpaused transition. Buffered, size 1.
	resume chan struct{}

	onEnd  func(err error)
	nsSent atomic.Uint64

	once sync.Once

	muted      atomic.Bool
	pausedGate atomic.Bool
}

func NewStreamer(parent context.Context, src FrameReader, writer Writer, log *slog.Logger, onEnd func(error)) *Streamer {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	ctx, cancel := context.WithCancel(parent)
	return &Streamer{
		src:    src,
		writer: writer,
		log:    log,
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
		resume: make(chan struct{}, 1),
		onEnd:  onEnd,
	}
}

// SetPaused gates the run loop without canceling the context or closing the
// source. While paused the pull loop blocks on a channel; ffmpeg keeps
// running and its stdout pipe buffers the next ~1s of frames. On resume
// the loop wakes and resumes at real time.
func (s *Streamer) SetPaused(p bool) {
	if p {
		s.pausedGate.Store(true)
		s.log.Debug("streamer: SetPaused", slog.Bool("to", true))
		return
	}
	if s.pausedGate.CompareAndSwap(true, false) {
		s.log.Debug("streamer: SetPaused", slog.Bool("to", false))
		// Wake the loop. Non-blocking — if a wake is already queued, fine.
		select {
		case s.resume <- struct{}{}:
		default:
		}
	}
}

// IsPaused reports whether the gate is currently blocking the loop.
func (s *Streamer) IsPaused() bool { return s.pausedGate.Load() }

// gate blocks while paused. ok is false if the context is canceled, so
// the loop can exit cleanly; waited reports whether it actually blocked.
func (s *Streamer) gate() (ok, waited bool) {
	if !s.pausedGate.Load() {
		return s.ctx.Err() == nil, false
	}
	// Drop any stale resume token left from a previous cycle.
	select {
	case <-s.resume:
	default:
	}
	for s.pausedGate.Load() {
		select {
		case <-s.resume:
		case <-s.ctx.Done():
			return false, true
		}
	}
	return s.ctx.Err() == nil, true
}

// Start kicks off the pacing goroutine. Returns immediately. The run loop
// services its own ctx cancellation via channel select — no separate
// cancel-watcher goroutine is needed.
func (s *Streamer) Start() { go s.run() }

func (s *Streamer) run() {
	defer close(s.done)
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("streamer: panic", slog.Any("recover", r))
			s.fireEnd(panicErr{v: r})
		}
		s.log.Debug("streamer: run exit", slog.Uint64("nsSent", s.nsSent.Load()))
	}()
	s.log.Debug("streamer: run start")

	// One timer for the entire loop — Reset each iteration. Go 1.23+
	// semantics: Stop/Reset cancel any pending fire and clear the channel,
	// so no manual drain is needed. Stop immediately so paused/early-exit
	// calls never fire a spurious tick.
	t := time.NewTimer(0)
	t.Stop()
	defer t.Stop()

	// Periodic monotonic watchdog (checks every 10 s instead of Reset/Stop
	// on every 20 ms frame). Detects stalled reads in 30-40 s with zero
	// extra goroutines and immunity to wall-clock/NTP jumps.
	origin := time.Now()
	var (
		readStart atomic.Int64 // monotonic ns since origin + 1; 0 = idle
		stallMu   sync.Mutex
		exited    bool
		stallT    *time.Timer
	)
	stallMu.Lock()
	stallT = time.AfterFunc(stallTimeout/3, func() {
		stallMu.Lock()
		defer stallMu.Unlock()
		if exited {
			return
		}
		if start := readStart.Load(); start != 0 {
			elapsed := max(int64(time.Since(origin)), 0) + 1
			if elapsed >= start && time.Duration(elapsed-start) >= stallTimeout {
				s.log.Warn("streamer: source read stalled, force-closing")
				_ = s.src.Close()
				return
			}
		}
		stallT.Reset(stallTimeout / 3)
	})
	stallMu.Unlock()
	defer func() {
		stallMu.Lock()
		exited = true
		stallT.Stop()
		stallMu.Unlock()
	}()
	next := origin
	for {
		if err := s.ctx.Err(); err != nil {
			s.fireEnd(err)
			return
		}
		ok, waited := s.gate()
		if !ok {
			s.fireEnd(s.ctx.Err())
			return
		}
		// Only a pause restarts the clock. Resetting on every pass would
		// throw away each timer's lateness and play slower than real time.
		if waited {
			next = time.Now()
		}
		readStart.Store(max(int64(time.Since(origin)), 0) + 1)
		sample, err := s.src.Next(s.ctx)
		readStart.Store(0)
		if err != nil {
			s.log.Debug("streamer: src.Next err", slog.Any("err", err), slog.Uint64("nsSent", s.nsSent.Load()))
			s.fireEnd(err)
			return
		}
		if !s.muted.Load() {
			if writeErr := s.writer.WriteSample(sample); writeErr != nil && !errors.Is(writeErr, stdio.ErrClosedPipe) {
				s.log.Debug("streamer: write sample failed", slog.Any("err", writeErr))
				s.fireEnd(writeErr)
				return
			}
		}
		s.nsSent.Add(uint64(sample.Duration))
		next = next.Add(sample.Duration)
		wait := time.Until(next)
		if wait <= 0 {
			next = time.Now()
			continue
		}
		t.Reset(wait)
		select {
		case <-t.C:
		case <-s.ctx.Done():
			s.fireEnd(s.ctx.Err())
			return
		}
	}
}

func (s *Streamer) fireEnd(err error) {
	if s.onEnd == nil {
		return
	}
	if errors.Is(err, context.Canceled) {
		err = nil
	}
	s.onEnd(err)
}

// Stop cancels the run loop and closes the underlying frame reader. Safe
// to call from any goroutine. Blocks until the run loop exits.
func (s *Streamer) Stop() {
	s.once.Do(func() {
		s.cancel()
		_ = s.src.Close()
	})
	<-s.done
}

// Done is closed when the streamer has finished (EOF, error, or Stop).
func (s *Streamer) Done() <-chan struct{} { return s.done }

func (s *Streamer) SetMuted(m bool) { s.muted.Store(m) }
func (s *Streamer) Muted() bool     { return s.muted.Load() }

// ElapsedMs returns cumulative ms of samples handed to the pacing loop.
// Tracked in nanoseconds internally and floored to ms so the value
// stays accurate at non-integer-ms frame rates (e.g. VP8 60fps = 16.666 ms).
func (s *Streamer) ElapsedMs() uint64 { return s.nsSent.Load() / uint64(time.Millisecond) }

type panicErr struct{ v any }

func (panicErr) Error() string { return "streamer panic" }
