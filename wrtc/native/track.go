package native

import (
	"crypto/rand"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4/pkg/media"
)

// RTPWriter is the minimum surface a Track needs from a write path —
// satisfied by *srtp.WriteStreamSRTP for session-based use and by our
// own srtpWriter shim for the encrypt-only path.
type RTPWriter interface {
	WriteRTP(header *rtp.Header, payload []byte) (int, error)
}

// Kind disambiguates audio and video tracks at construction.
type Kind int

const (
	KindAudio Kind = iota
	KindVideo
)

// Track is the send-only RTP writer for one media kind. WriteSample
// packetises a single encoded frame (Opus or VP8) into one or more RTP
// packets, stamps required header extensions, and emits each via the
// shared SRTP write stream. There are no per-track goroutines — every
// call to WriteSample / GeneratePadding executes synchronously on the
// caller's goroutine (the streamer pacer).
//
// Concurrency:
//   - writeStream is published once (Connect → AttachWriteStream) and
//     thereafter read-only from many goroutines. Stored in an
//     atomic.Pointer so the hot path reads it lock-free.
//   - writeMu covers packetise + write within a single Track, so the
//     streamer goroutine and the keepalive goroutine (GeneratePadding)
//     never mutate sequence/timestamp/firstAudio state, audioHdr, the
//     video packetizer, or absSendArr / extBuf concurrently, and padding
//     never lands between the packets of one frame (SetExtension stores
//     the slice by reference; pion/rtp marshals it during the subsequent
//     SRTP write, so both are in-flight until WriteRTP returns).
//   - The mutex is per-Track. Audio and video Tracks have independent
//     mutexes; the shared SRTP context further down still serializes
//     encryption across both via Stack.srtpWriteMu.
type Track struct {
	packetizer  rtp.Packetizer
	writeStream atomic.Pointer[writerSlot]
	extBuf      [3]rtp.Extension // backing array for every packet's Extensions
	midBuf      []byte
	audioHdr    rtp.Header
	kind        Kind
	writeMu     sync.Mutex
	audioTS     uint32
	ssrc        uint32
	clockRate   uint32
	audioSeq    uint16
	absSendArr  [3]byte
	pt          uint8
	firstAudio  bool
}

// writerSlot wraps the RTPWriter interface so it can sit inside an
// atomic.Pointer (which needs a struct, not an interface).
type writerSlot struct{ w RTPWriter }

// NewTrack constructs the packetiser side of a track. The SRTP write
// stream is wired in later via Track.AttachWriteStream once the SRTP
// session is up.
func NewTrack(kind Kind, ssrc uint32) *Track {
	t := &Track{
		kind: kind,
		ssrc: ssrc,
	}
	switch kind {
	case KindAudio:
		t.pt = 111
		t.clockRate = 48000
		t.midBuf = audioMidBuf
		var rbuf [6]byte
		_, _ = rand.Read(rbuf[:])
		t.audioSeq = binary.BigEndian.Uint16(rbuf[0:2])
		t.audioTS = binary.BigEndian.Uint32(rbuf[2:6])
		t.audioHdr = rtp.Header{
			Version:     2,
			PayloadType: t.pt,
			SSRC:        ssrc,
		}
		t.firstAudio = true
	case KindVideo:
		t.pt = 100
		t.clockRate = 90000
		t.midBuf = videoMidBuf
		t.packetizer = rtp.NewPacketizerWithOptions(
			1200,
			&codecs.VP8Payloader{EnablePictureID: true},
			rtp.NewRandomSequencer(),
			t.clockRate,
			rtp.WithSSRC(ssrc),
			rtp.WithPayloadType(t.pt),
		)
	}
	return t
}

// AttachWriteStream binds the SRTP write stream so subsequent
// WriteSample calls actually go out on the wire. Before this, the
// packetiser is built and waiting; samples written pre-attachment
// silently no-op (matches old TrackLocalStaticSample behavior
// pre-PeerConnection-Connected).
func (t *Track) AttachWriteStream(ws RTPWriter) {
	t.writeStream.Store(&writerSlot{w: ws})
}

// SSRC reports the SSRC this track packetises into.
func (t *Track) SSRC() uint32 { return t.ssrc }

// WriteSample packetises and sends one encoded frame.
func (t *Track) WriteSample(s media.Sample) error {
	// Round to nearest: VP8's time.Second/fps frames (33333333 ns) are
	// 3000 ticks, not 2999; Opus frame lengths stay exact.
	samples := uint32((s.Duration*time.Duration(t.clockRate) + time.Second/2) / time.Second)
	if t.kind == KindAudio {
		if len(s.Data) == 0 {
			return nil
		}
		t.writeMu.Lock()
		defer t.writeMu.Unlock()
		return t.writeAudioLocked(s.Data, samples)
	}
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	return t.writePacketsLocked(t.packetizer.Packetize(s.Data, samples))
}

// GeneratePadding emits N RTP padding packets — used by the keepalive
// loop to keep Telegram's SFU video SSRC binding warm. No payload is
// generated; the SFU strips the padding before forwarding.
func (t *Track) GeneratePadding(count uint32) error {
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	if t.packetizer == nil {
		return nil
	}
	return t.writePacketsLocked(t.packetizer.GeneratePadding(count))
}

// writeAudioLocked sends one Opus packet without going through pion's
// Packetizer (RFC 7587 maps one Opus frame directly to one RTP packet),
// avoiding per-frame slice/struct allocations.
func (t *Track) writeAudioLocked(payload []byte, samples uint32) error {
	slot := t.writeStream.Load()
	if slot == nil {
		return nil
	}
	h := &t.audioHdr
	h.SequenceNumber = t.audioSeq
	h.Timestamp = t.audioTS
	t.audioSeq++
	t.audioTS += samples

	t.fillAbsSendTime()
	t.stampExtensions(h, true)
	_, err := slot.w.WriteRTP(h, payload)
	return err
}

func (t *Track) writePacketsLocked(pkts []*rtp.Packet) error {
	if len(pkts) == 0 {
		return nil
	}
	slot := t.writeStream.Load()
	if slot == nil {
		return nil
	}
	ws := slot.w

	// Compute abs-send-time once per call: every packet from a single
	// sample shares the same send instant within the resolution we care
	// about. Reusing one 3-byte array inside writeMu avoids per-packet
	// heap traffic; pion/rtp marshals the slice into the wire header
	// during WriteRTP (still inside this lock), so reuse is safe.
	t.fillAbsSendTime()

	for i, pkt := range pkts {
		t.stampExtensions(&pkt.Header, i == 0)
		if _, err := ws.WriteRTP(&pkt.Header, pkt.Payload); err != nil {
			return err
		}
	}
	return nil
}

func (t *Track) fillAbsSendTime() {
	now := time.Now()
	abs := (uint64(now.Unix())<<18 | uint64(now.Nanosecond())*uint64(1<<18)/uint64(1e9)) & 0x00FFFFFF
	t.absSendArr[0] = byte(abs >> 16)
	t.absSendArr[1] = byte(abs >> 8)
	t.absSendArr[2] = byte(abs)
}

// stampExtensions writes the per-packet RTP header extensions Telegram
// requires. Audio packets carry ssrc-audio-level + abs-send-time + sdes-mid;
// video packets carry abs-send-time + sdes-mid. RFC-7587-correct marker
// bit handling: audio sets marker=true on the very first packet emitted
// from the track (silence boundary), false thereafter.
func (t *Track) stampExtensions(h *rtp.Header, firstOfFrame bool) {
	h.Extension = false
	h.Extensions = t.extBuf[:0]

	if t.kind == KindAudio {
		// audio-level: voice-activity bit (0x80) | level in -dBov (20).
		_ = h.SetExtension(ExtAudioLevelID, audioLevelConstBuf)
	}
	_ = h.SetExtension(ExtAbsSendTimeID, t.absSendArr[:])
	_ = h.SetExtension(ExtSdesMidID, t.midBuf)

	if t.kind == KindAudio {
		if firstOfFrame && t.firstAudio {
			t.firstAudio = false
			h.Marker = true
		} else {
			h.Marker = false
		}
	}
}

var (
	// audioLevelConstBuf is the constant ssrc-audio-level payload:
	// voice-activity bit (0x80) | level in -dBov (fixed at -20 dBov).
	// Shared across all tracks — it never mutates.
	audioLevelConstBuf = []byte{0x80 | 20}
	audioMidBuf        = []byte{'0'}
	videoMidBuf        = []byte{'1'}
)
