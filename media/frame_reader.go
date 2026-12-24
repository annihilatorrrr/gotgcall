package media

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	stdio "io"
	"time"

	"github.com/pion/webrtc/v4/pkg/media"
	"github.com/pion/webrtc/v4/pkg/media/ivfreader"

	"github.com/annihilatorrrr/gotgcall/models"
)

// frameReader is the internal interface the Streamer pulls from. It
// parses a byte stream (ogg or ivf) and yields one media.Sample per
// call. Closing it must close the underlying byte stream.
type frameReader interface {
	Next(ctx context.Context) (media.Sample, error)
	Close() error
}

// --- Opus -----------------------------------------------------------------

const (
	// Standard mono/stereo 120 ms Opus at 510 kbps is ~7,650 bytes. Capping
	// real audio packets at 8 KiB keeps per-call o.carry bounded in RAM
	// (RFC 6716 allows larger theoretical code-3 packets up to ~61.2 KB).
	maxOggAudioPacket = 8 << 10
	// OpusTags with cover art can run to several MB; bytes are skipped
	// without buffering, but capped so a hostile stream still fails.
	maxOggTagsPacket = 16 << 20
	// Max RFC 7845 OpusHead packet size: 21 + 255 bytes.
	maxOpusHeadBytes = 276
)

var (
	errOggChecksum = errors.New("expected and actual checksum do not match")
	errOggFormat   = errors.New("invalid ogg stream")
	opusTagsMagic  = [8]byte{'O', 'p', 'u', 's', 'T', 'a', 'g', 's'}
)

// validateOpusHead verifies a single BOS Ogg page carrying an RFC 7845
// family-0 mono/stereo OpusHead packet (with CRC-32) without allocating.
func validateOpusHead(hdr, segs, body []byte) (serial uint32, channels uint8, err error) {
	if len(hdr) != 27 || string(hdr[:4]) != "OggS" || hdr[4] != 0 {
		return 0, 0, errOggFormat
	}
	// Must be BOS (0x02), not continuation (0x01), not EOS (0x04).
	if hdr[5]&0x02 == 0 || hdr[5]&0x05 != 0 {
		return 0, 0, errOggFormat
	}
	if len(segs) == 0 || len(body) < 19 {
		return 0, 0, errOggFormat
	}
	// Page 1 must hold exactly one complete packet (RFC 7845 §3).
	sum := 0
	for i, l := range segs {
		sum += int(l)
		if i < len(segs)-1 && l < 255 {
			return 0, 0, errOggFormat
		}
		if i == len(segs)-1 && l == 255 {
			return 0, 0, errOggFormat
		}
	}
	if sum != len(body) {
		return 0, 0, errOggFormat
	}
	wantCRC := binary.LittleEndian.Uint32(hdr[22:26])
	var zeroed [27]byte
	copy(zeroed[:], hdr)
	clear(zeroed[22:26]) // the CRC field counts as zero in its own checksum
	if oggCRC(oggCRC(oggCRC(0, zeroed[:]), segs), body) != wantCRC {
		return 0, 0, errOggChecksum
	}
	if string(body[:8]) != "OpusHead" {
		return 0, 0, errors.New("not an opus stream")
	}
	if body[8] != 1 {
		return 0, 0, fmt.Errorf("unsupported opus version %d", body[8])
	}
	if body[18] != 0 {
		return 0, 0, fmt.Errorf("unsupported opus channel mapping family %d", body[18])
	}
	// Family 0 omits the channel mapping table (RFC 7845 §5.1.1.1).
	if len(body) != 19 {
		return 0, 0, errors.New("invalid family-0 opus head length")
	}
	if body[9] != 1 && body[9] != 2 {
		return 0, 0, fmt.Errorf("unsupported opus channel count %d", body[9])
	}
	return binary.LittleEndian.Uint32(hdr[14:18]), body[9], nil
}

func readOpusHeadPage(br *bufio.Reader) (uint32, uint8, error) {
	var (
		hdr     [27]byte
		segBuf  [255]byte
		bodyBuf [maxOpusHeadBytes]byte
	)
	if _, err := stdio.ReadFull(br, hdr[:]); err != nil {
		return 0, 0, err
	}
	// Fail fast on non-Ogg inputs before waiting for segment/body bytes.
	if string(hdr[:4]) != "OggS" || hdr[4] != 0 || hdr[5]&0x02 == 0 || hdr[5]&0x05 != 0 {
		return 0, 0, errOggFormat
	}
	segs := segBuf[:hdr[26]]
	if _, err := stdio.ReadFull(br, segs); err != nil {
		return 0, 0, err
	}
	size := 0
	for _, s := range segs {
		size += int(s)
	}
	if size < 19 || size > maxOpusHeadBytes {
		return 0, 0, errOggFormat
	}
	body := bodyBuf[:size]
	if _, err := stdio.ReadFull(br, body); err != nil {
		return 0, 0, err
	}
	return validateOpusHead(hdr[:], segs, body)
}

func newOpusFrameReader(r stdio.Reader) (frameReader, error) {
	// One buffered read covers many pages while keeping per-call RAM small.
	br := bufio.NewReaderSize(r, 8192)
	serial, _, err := readOpusHeadPage(br)
	if err != nil {
		if c, ok := r.(stdio.Closer); ok {
			_ = c.Close()
		}
		return nil, fmt.Errorf("%w: ogg parse: %v", models.ErrFile, err)
	}
	return &opusFrameReader{src: r, br: br, serial: serial}, nil
}

type opusFrameReader struct {
	src          stdio.Reader
	br           *bufio.Reader
	payload      []byte // body of the current page
	lacing       []byte // lacing values of the current page not consumed yet
	carry        []byte // an audio packet continued from the previous page (<= maxOggAudioPacket)
	off          int    // offset in payload of the next packet
	droppedBytes int
	serial       uint32
	header       [27]byte
	segments     [255]byte
	skippedTags  bool
	droppingTags bool
}

// Next returns one Opus packet per call, timed from its own TOC byte, so
// sources passed through with -c:a copy or direct Ogg-Opus (10/40/60 ms
// frames, several packets per page) pace as correctly as ffmpeg's 20 ms
// libopus output. Data aliases a reused buffer and is only valid until the
// following Next call.
func (o *opusFrameReader) Next(ctx context.Context) (media.Sample, error) {
	for {
		pkt, err := o.nextPacket(ctx)
		if err != nil {
			return media.Sample{}, err
		}
		dur := opusPacketDuration(pkt)
		if dur == 0 {
			continue // empty or malformed: nothing a decoder could play
		}
		return media.Sample{Data: pkt, Duration: dur}, nil
	}
}

// nextPacket returns the next whole Opus audio packet. A lacing value below
// 255 ends a packet, so one page may hold several packets and a packet may
// continue onto the next page (header flag 0x01). Packets inside one page
// are returned as slices of the page buffer, without copying. OpusTags is
// discarded without retaining its bytes in o.carry.
func (o *opusFrameReader) nextPacket(ctx context.Context) ([]byte, error) {
	o.carry = o.carry[:0]
	partial, orphan := false, false
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(o.lacing) == 0 {
			continued, err := o.nextPage()
			if err != nil {
				return nil, err
			}
			if !continued {
				// A packet or tag header cut off by a fresh page can't be completed.
				if o.droppingTags {
					o.droppingTags = false
					o.droppedBytes = 0
					o.skippedTags = true
				}
				o.carry, partial, orphan = o.carry[:0], false, false
			} else if !partial {
				// Tail of a packet whose start was never seen.
				orphan = true
			}
			continue
		}
		n, i, done := 0, 0, false
		for i < len(o.lacing) {
			v := o.lacing[i]
			i++
			n += int(v)
			if v < 255 {
				done = true
				break
			}
		}
		chunk := o.payload[o.off : o.off+n]
		o.off += n
		o.lacing = o.lacing[i:]

		if orphan {
			orphan = !done
			continue
		}
		if o.droppingTags {
			o.droppedBytes += n
			if o.droppedBytes > maxOggTagsPacket {
				return nil, fmt.Errorf("%w: ogg tags over %d bytes", models.ErrFile, maxOggTagsPacket)
			}
			if done {
				o.droppingTags = false
				o.droppedBytes = 0
				o.skippedTags = true
				o.carry = o.carry[:0]
				partial = false
			}
			continue
		}
		if !o.skippedTags {
			total := len(o.carry) + n
			if total < 8 {
				if !done {
					o.carry = append(o.carry, chunk...)
					partial = true
					continue
				}
				o.skippedTags = true
			} else {
				var head8 [8]byte
				k := copy(head8[:], o.carry)
				copy(head8[k:], chunk)
				if head8 == opusTagsMagic {
					o.droppedBytes = total
					if o.droppedBytes > maxOggTagsPacket {
						return nil, fmt.Errorf("%w: ogg tags over %d bytes", models.ErrFile, maxOggTagsPacket)
					}
					o.carry = o.carry[:0]
					if done {
						o.droppedBytes = 0
						o.skippedTags = true
						partial = false
					} else {
						o.droppingTags = true
						partial = true
					}
					continue
				}
				o.skippedTags = true
			}
		}

		switch {
		case !done:
			if len(o.carry)+n > maxOggAudioPacket {
				return nil, fmt.Errorf("%w: ogg opus packet over %d bytes", models.ErrFile, maxOggAudioPacket)
			}
			o.carry = append(o.carry, chunk...)
			partial = true
		case partial:
			if len(o.carry)+n > maxOggAudioPacket {
				return nil, fmt.Errorf("%w: ogg opus packet over %d bytes", models.ErrFile, maxOggAudioPacket)
			}
			o.carry = append(o.carry, chunk...)
			return o.carry, nil
		default:
			if n > maxOggAudioPacket {
				return nil, fmt.Errorf("%w: ogg opus packet over %d bytes", models.ErrFile, maxOggAudioPacket)
			}
			return chunk, nil
		}
	}
}

// nextPage reads one page into the reused buffers and reports whether it
// continues a packet from the previous page. Verifies OggS magic, version,
// bitstream serial, and CRC-32; treats a chained BOS page as clean EOF.
func (o *opusFrameReader) nextPage() (continued bool, err error) {
	h := o.header[:]
	if _, err = stdio.ReadFull(o.br, h); err != nil {
		return false, err
	}
	if string(h[:4]) != "OggS" || h[4] != 0 {
		return false, fmt.Errorf("%w: %v", models.ErrFile, errOggFormat)
	}
	// Chained logical bitstream ends cleanly instead of playing header bytes.
	if h[5]&0x02 != 0 {
		return false, stdio.EOF
	}
	if binary.LittleEndian.Uint32(h[14:18]) != o.serial {
		return false, fmt.Errorf("%w: unexpected ogg bitstream serial", models.ErrFile)
	}
	segs := o.segments[:h[26]]
	if _, err = stdio.ReadFull(o.br, segs); err != nil {
		return false, err
	}
	size := 0
	for _, s := range segs {
		size += int(s)
	}
	if cap(o.payload) < size {
		o.payload = make([]byte, size)
	}
	payload := o.payload[:size]
	if _, err = stdio.ReadFull(o.br, payload); err != nil {
		return false, err
	}
	want := binary.LittleEndian.Uint32(h[22:26])
	clear(h[22:26]) // the CRC field counts as zero in its own checksum
	if oggCRC(oggCRC(oggCRC(0, h), segs), payload) != want {
		return false, errOggChecksum
	}
	o.payload, o.lacing, o.off = payload, segs, 0
	return h[5]&0x01 != 0, nil
}

// opusFrameSize is the frame length of each TOC config (RFC 6716 §3.1).
var opusFrameSize = func() (t [32]time.Duration) {
	for c := range t {
		switch {
		case c < 12: // SILK
			t[c] = [4]time.Duration{10, 20, 40, 60}[c&3] * time.Millisecond
		case c < 16: // Hybrid
			t[c] = [2]time.Duration{10, 20}[c&1] * time.Millisecond
		default: // CELT
			t[c] = [4]time.Duration{2500, 5000, 10000, 20000}[c&3] * time.Microsecond
		}
	}
	return t
}()

// opusPacketDuration is the playback length of one Opus packet from its
// TOC byte (RFC 6716 §3.1-3.2), or 0 if it is empty or malformed.
func opusPacketDuration(p []byte) time.Duration {
	if len(p) == 0 {
		return 0
	}
	frame := opusFrameSize[p[0]>>3]
	var d time.Duration
	switch p[0] & 3 {
	case 0:
		d = frame
	case 1, 2:
		d = 2 * frame
	default:
		if len(p) < 2 {
			return 0
		}
		d = time.Duration(p[1]&0x3f) * frame
	}
	if d > 120*time.Millisecond {
		return 0
	}
	return d
}

// oggCRCTable is the Ogg CRC-32 (poly 0x04c11db7, unreflected, so
// hash/crc32 can't be used), built once per process.
var oggCRCTable = func() (t [256]uint32) {
	for i := range t {
		r := uint32(i) << 24
		for range 8 {
			if r&0x80000000 != 0 {
				r = r<<1 ^ 0x04c11db7
			} else {
				r <<= 1
			}
		}
		t[i] = r
	}
	return t
}()

func oggCRC(crc uint32, b []byte) uint32 {
	for _, v := range b {
		crc = crc<<8 ^ oggCRCTable[byte(crc>>24)^v]
	}
	return crc
}

func (o *opusFrameReader) Close() error {
	if c, ok := o.src.(stdio.Closer); ok {
		return c.Close()
	}
	return nil
}

// --- VP8 ------------------------------------------------------------------

func newVP8FrameReader(r stdio.Reader, fps int) (frameReader, error) {
	if fps <= 0 {
		fps = 30
	}
	ivf, _, err := ivfreader.NewWith(r)
	if err != nil {
		if c, ok := r.(stdio.Closer); ok {
			_ = c.Close()
		}
		return nil, fmt.Errorf("%w: ivf parse: %v", models.ErrFile, err)
	}
	return &vp8FrameReader{src: r, ivf: ivf, frameDur: time.Second / time.Duration(fps)}, nil
}

type vp8FrameReader struct {
	src      stdio.Reader
	ivf      *ivfreader.IVFReader
	frameDur time.Duration
}

func (v *vp8FrameReader) Next(ctx context.Context) (media.Sample, error) {
	if err := ctx.Err(); err != nil {
		return media.Sample{}, err
	}
	payload, _, err := v.ivf.ParseNextFrame()
	if err != nil {
		return media.Sample{}, err
	}
	return media.Sample{Data: payload, Duration: v.frameDur}, nil
}

func (v *vp8FrameReader) Close() error {
	if c, ok := v.src.(stdio.Closer); ok {
		return c.Close()
	}
	return nil
}

// NewOpusFrameReader exposes the internal opus reader for callers that
// have a raw ogg byte stream (e.g. instances/group_call). A returned
// Sample's Data aliases the reader's buffers and is only valid until the
// next call; copy it to keep it longer.
func NewOpusFrameReader(r stdio.Reader) (FrameReader, error) {
	fr, err := newOpusFrameReader(r)
	return fr, err
}

// NewVP8FrameReader exposes the internal vp8 reader.
func NewVP8FrameReader(r stdio.Reader, fps int) (FrameReader, error) {
	fr, err := newVP8FrameReader(r, fps)
	return fr, err
}

// FrameReader is the exported alias for the internal frameReader so
// other packages in the module can hold one.
type FrameReader = frameReader
