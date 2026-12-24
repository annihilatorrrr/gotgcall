package media

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	stdio "io"
	"os"
	"strconv"
	"strings"
	"time"

	gtio "github.com/annihilatorrrr/gotgcall/io"
	"github.com/annihilatorrrr/gotgcall/models"
)

// ErrNotSeekable is returned by OpenAt when the source has no seekable input.
var ErrNotSeekable = errors.New("media: source is not seekable")

// transcodeSource runs one or two ffmpeg processes to produce ogg/Opus and
// ivf/VP8 streams from a file or URL input. Local family-0 Ogg-Opus files
// bypass ffmpeg when opened from the start with matching channel options.
type transcodeSource struct {
	path      string   // plain file or URL; set => seekable
	inputArgs []string // ffmpeg args up through "-i <something>"
	opt       EncodeOptions
	isURL     bool // prevents FromURL from ever probing the local filesystem
}

func (s *transcodeSource) Tracks() Track { return s.opt.withDefaults().Tracks }

// SourcePath is implemented by Sources backed by a plain file path or
// URL. The RTMP transport uses this to feed ffmpeg directly without
// going through the Source.Open() OGG/IVF pipeline.
type SourcePath interface {
	InputPath() string
	InputArgs() []string
	EncodeOpts() EncodeOptions
}

func (s *transcodeSource) InputPath() string         { return s.path }
func (s *transcodeSource) InputArgs() []string       { return s.inputArgs }
func (s *transcodeSource) EncodeOpts() EncodeOptions { return s.opt.withDefaults() }

func (s *transcodeSource) Open(ctx context.Context) (*Streams, error) {
	return s.open(ctx, s.inputArgs, !s.isURL)
}

func (s *transcodeSource) OpenAt(ctx context.Context, offset time.Duration) (*Streams, error) {
	if s.path == "" {
		return nil, ErrNotSeekable
	}
	if offset <= 0 {
		return s.Open(ctx)
	}
	args := append(
		[]string{"-ss", strconv.FormatFloat(offset.Seconds(), 'f', 3, 64)},
		ffmpegInputPrefix(s.path)...,
	)
	args = append(args, "-i", s.path)
	return s.open(ctx, args, false)
}

func (s *transcodeSource) open(ctx context.Context, input []string, allowDirect bool) (*Streams, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	o := s.opt.withDefaults()
	var closers []stdio.Closer
	closeAll := func() error {
		var firstErr error
		for _, c := range closers {
			if err := c.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		return firstErr
	}
	start := func(args []string) (stdio.Reader, error) {
		r, err := gtio.NewShellReader(ctx, ffmpegPath(), args, getLogger(), StderrLogEnabled())
		if err != nil {
			return nil, err
		}
		closers = append(closers, r)
		return r, nil
	}
	st := &Streams{close: closeAll}
	if o.Tracks.Has(TrackAudio) {
		// Bypass ffmpeg for local mono/stereo Ogg-Opus files (zero subprocess,
		// zero pipe, zero decode/re-encode).
		if allowDirect {
			if f, ok := probeDirectOggOpus(s.path, s.opt); ok {
				closers = append(closers, f)
				st.Audio = f
			}
		}
		if st.Audio == nil {
			r, err := start(audioFFArgs(input, o))
			if err != nil {
				_ = closeAll()
				return nil, fmt.Errorf("%w: audio ffmpeg: %v", models.ErrFFmpegSpawn, err)
			}
			st.Audio = r
		}
	}
	if o.Tracks.Has(TrackVideo) {
		r, err := start(videoFFArgs(input, o))
		if err != nil {
			_ = closeAll()
			return nil, fmt.Errorf("%w: video ffmpeg: %v", models.ErrFFmpegSpawn, err)
		}
		st.Video = r
	}
	return st, nil
}

func isRemoteOrUNC(path string) bool {
	return path == "" || strings.Contains(path, "://") || strings.HasPrefix(path, `\\`)
}

func probeDirectOggOpus(path string, opt EncodeOptions) (*os.File, bool) {
	if isRemoteOrUNC(path) {
		return nil, false
	}
	f, ok := openRegularFile(path)
	if !ok {
		return nil, false
	}
	// Page 1 (27 header + 1 seg + 19 OpusHead = 47) + page 2 header (27) = 74 bytes.
	var buf [74]byte
	if _, err := stdio.ReadFull(f, buf[:]); err != nil {
		_ = f.Close()
		return nil, false
	}
	if buf[26] != 1 || buf[27] != 19 {
		_ = f.Close()
		return nil, false
	}
	serial, channels, err := validateOpusHead(buf[:27], buf[27:28], buf[28:47])
	if err != nil {
		_ = f.Close()
		return nil, false
	}
	// Reject multiplexed Ogg (e.g. Skeleton/video) and broken continuation flags
	// by requiring page 2 to be a non-BOS, non-continuation page of the same stream.
	p2 := buf[47:74]
	if string(p2[:4]) != "OggS" || p2[4] != 0 || p2[5]&0x03 != 0 || binary.LittleEndian.Uint32(p2[14:18]) != serial {
		_ = f.Close()
		return nil, false
	}
	// Honor explicit mono/stereo conversion requests via ffmpeg.
	// AudioBitrateKbps is intentionally passed through as-is (like -c:a copy).
	if opt.AudioChannels != 0 && opt.AudioChannels != int(channels) {
		_ = f.Close()
		return nil, false
	}
	if _, err = f.Seek(0, stdio.SeekStart); err != nil {
		_ = f.Close()
		return nil, false
	}
	return f, true
}

func audioFFArgs(input []string, o EncodeOptions) []string {
	args := []string{
		"-hide_banner", "-loglevel", "error", "-nostdin",
		"-threads", "1",
		// Drop corrupt input packets and ignore decode errors so a bad
		// frame in the source doesn't propagate into the OGG output
		// (which would fail OGG-page CRC validation downstream).
		"-fflags", "+discardcorrupt+genpts",
		"-err_detect", "ignore_err",
	}
	args = append(args, input...)
	args = append(args,
		// "?" makes mapping optional — if the source has no audio stream,
		// ffmpeg exits cleanly instead of failing with "Output file does
		// not contain any stream" (exit 234). startLocked sees an empty
		// reader and skips the audio track.
		"-map", "0:a?",
		"-vn", "-sn", "-dn",
		"-threads", "1",
		"-c:a", "libopus",
		"-b:a", fmt.Sprintf("%dk", o.AudioBitrateKbps),
		"-vbr", "on",
		"-compression_level", "10", // benchmark 5-8 if chasing PCM parity
		"-frame_duration", strconv.Itoa(models.OpusFrameDurationMs),
		// opusFrameReader splits multi-packet pages by lacing value and times
		// each packet from its TOC byte, so 100 ms pages cut pipe writes and
		// Ogg page overhead ~5x vs 20 ms pages with no extra steady-state RAM.
		"-page_duration", strconv.Itoa(models.OpusFrameDurationMs*1000),
		"-application", "audio",
		"-mapping_family", "0",
		"-ar", strconv.Itoa(models.OpusSampleRate),
		"-ac", strconv.Itoa(o.AudioChannels),
		"-f", "ogg",
		"pipe:1",
	)
	return args
}

func videoFFArgs(input []string, o EncodeOptions) []string {
	rate := fmt.Sprintf("%dk", o.VideoBitrateKbps)
	gop := strconv.Itoa(o.VideoFPS * 2)
	args := []string{
		"-hide_banner", "-loglevel", "error", "-nostdin", "-re",
		"-fflags", "+discardcorrupt+genpts",
		"-err_detect", "ignore_err",
	}
	args = append(args, input...)
	args = append(args,
		"-map", "0:v?",
		"-an", "-sn", "-dn",
		"-c:v", "libvpx",
		"-b:v", rate, "-minrate", rate, "-maxrate", rate, "-bufsize", rate,
		"-deadline", "realtime",
		"-cpu-used", "4",
		"-vf", fmt.Sprintf("scale=%d:%d", o.VideoWidth, o.VideoHeight),
		"-r", strconv.Itoa(o.VideoFPS),
		"-g", gop, "-keyint_min", gop,
		"-auto-alt-ref", "0",
		"-error-resilient", "1",
		"-f", "ivf",
		"pipe:1",
	)
	return args
}

// ffmpegInputPrefix replicates the m3u8/http/ts-specific flag logic from
// the user's prior constructFFmpegInput, expressed as []string.
func ffmpegInputPrefix(input string) []string {
	isM3U8 := strings.Contains(input, ".m3u8")
	isHTTP := strings.HasPrefix(input, "http://") || strings.HasPrefix(input, "https://")
	switch {
	case isM3U8:
		return []string{
			"-user_agent", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36",
			"-protocol_whitelist", "file,http,https,tcp,tls",
			"-rw_timeout", "10000000",
			"-http_persistent", "1",
			"-analyzeduration", "0",
			"-probesize", "32k",
		}
	case isHTTP:
		return []string{
			"-reconnect", "1",
			"-reconnect_at_eof", "1",
			"-reconnect_streamed", "1",
			"-reconnect_delay_max", "5",
			"-timeout", "10000000",
			"-analyzeduration", "0",
			"-probesize", "32k",
		}
	}
	// Local files: ffmpeg's defaults (analyzeduration=5s, probesize=5MB) add
	// ~1-2s of startup latency before the first OGG page is produced. For
	// common containers (mp3/m4a/webm/ogg/mp4) a 64k probe is plenty.
	return []string{
		"-analyzeduration", "0",
		"-probesize", "64k",
	}
}

// --- Constructors -------------------------------------------------------------

// FromFile streams any ffmpeg-decodable file (mp4, mkv, webm, mp3, wav, ...).
// Seekable. Pass EncodeOptions{} for defaults.
func FromFile(path string, opt EncodeOptions) Source {
	prefix := ffmpegInputPrefix(path)
	prefix = append(prefix, "-i", path)
	return &transcodeSource{inputArgs: prefix, path: path, opt: opt}
}

// FromURL streams from a URL (http(s), hls/.m3u8, rtmp, ...). Seekable.
// Pass EncodeOptions{} for defaults.
func FromURL(url string, opt EncodeOptions) Source {
	prefix := ffmpegInputPrefix(url)
	prefix = append(prefix, "-i", url)
	return &transcodeSource{inputArgs: prefix, path: url, opt: opt, isURL: true}
}
