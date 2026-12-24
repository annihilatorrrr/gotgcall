package native

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/dtls/v3"
	dtlsnet "github.com/pion/dtls/v3/pkg/net"
	"github.com/pion/ice/v4"
	"github.com/pion/rtp"
	"github.com/pion/srtp/v3"

	"github.com/annihilatorrrr/gotgcall/models"
	"github.com/annihilatorrrr/gotgcall/wrtc/jsonparams"
)

// preAcceptDelay is the hardcoded pause between AddRemoteCandidate and
// agent.Accept. See Stack.Connect for the rationale.
const preAcceptDelay = 250 * time.Millisecond

// ConnStateFn is invoked when the stack's high-level connection state
// transitions. Replaces pion/webrtc's OnConnectionStateChange.
type ConnStateFn func(models.ConnState)

// Stack drives one Telegram group-call connection end-to-end. It owns
// the ICE agent (role CONTROLLED — pion's Accept path), the DTLS server
// connection (role SSL_SERVER), the SRTP encryption context (send-only),
// and the audio + video Tracks that feed RTP packets through.
//
// Lifecycle:
//
//  1. NewStack — generates per-call ufrag/pwd, takes a cert from the
//     factory's pool, instantiates the ICE agent.
//  2. LocalParams — returns the JoinGroupCall blob (no SDP detour).
//  3. Connect(remoteJSON) — adds Telegram's candidates, runs ICE Accept
//     synchronously, then DTLS handshake, then derives SRTP keys, then
//     starts a single drain goroutine on the ICE conn.
//  4. AudioTrack / VideoTrack expose Tracks the caller pipes media into.
//  5. Close — tears down SRTP, DTLS, ICE in reverse order; cancels the
//     drain goroutine.
type Stack struct {
	drainCtx context.Context
	log      *slog.Logger

	cert *tls.Certificate

	audio *Track
	video *Track

	agent    *ice.Agent
	iceConn  *ice.Conn
	iceOnce  *onceCloseConn
	dtlsConn *dtls.Conn
	srtpCtx  *srtp.Context

	onStateChange ConnStateFn
	drainCancel   context.CancelFunc

	ufrag string
	pwd   string

	// reusable per-packet marshal + encryption buffers; allocated in
	// Connect, capped at maxReusableRTPBuf / maxReusableEncBuf, and
	// shared between audio + video writes under srtpWriteMu.
	plainBuf   []byte
	encryptBuf []byte

	onStateChangeMu sync.RWMutex

	closeOnce sync.Once

	// srtpWriteMu serialises raw writes onto iceConn so concurrent audio
	// and video send paths do not interleave encrypted SRTP bytes within
	// a UDP datagram.
	srtpWriteMu sync.Mutex

	audioSSRC uint32
	videoSSRC uint32

	state atomic.Int32

	closed atomic.Bool
}

// Options collects construction-time inputs for a Stack. NetworkTypes
// and the cert pool are factory-shared; the per-call SSRCs are
// caller-specified. ICE timing and STUN/TURN are handled internally.
type Options struct {
	UDPMux          ice.UDPMux
	Logger          *slog.Logger
	Cert            *tls.Certificate
	InterfaceFilter func(name string) bool
	IPFilter        func(ip net.IP) bool
	NetworkTypes    []ice.NetworkType

	AudioSSRC uint32
	VideoSSRC uint32
}

// NewStack creates a Stack ready to emit a JoinGroupCall blob. The ICE
// agent starts gathering host candidates eagerly so they are populated
// by the time Connect runs.
func NewStack(opts Options) (*Stack, error) {
	if opts.Cert == nil {
		return nil, fmt.Errorf("native: cert is required")
	}
	if opts.AudioSSRC == 0 {
		return nil, fmt.Errorf("native: audioSSRC is required")
	}
	log := opts.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	var agentOpts []ice.AgentOption
	if len(opts.NetworkTypes) > 0 {
		agentOpts = append(agentOpts, ice.WithNetworkTypes(opts.NetworkTypes))
	} else {
		agentOpts = append(agentOpts, ice.WithNetworkTypes([]ice.NetworkType{
			ice.NetworkTypeUDP4, ice.NetworkTypeUDP6,
		}))
	}
	if opts.UDPMux != nil {
		agentOpts = append(agentOpts, ice.WithUDPMux(opts.UDPMux))
	}
	if opts.InterfaceFilter != nil {
		agentOpts = append(agentOpts, ice.WithInterfaceFilter(opts.InterfaceFilter))
	}
	if opts.IPFilter != nil {
		agentOpts = append(agentOpts, ice.WithIPFilter(opts.IPFilter))
	}
	// Tune pion's connectivity-loss thresholds. Defaults (5s disconnected,
	// 25s failed) are tight for our setup — a brief flap during DTLS or
	// early media can trip Disconnected before recovery. 10s/30s gives
	// pion room to re-validate the nominated pair without flapping the
	// high-level state machine. KeepaliveInterval matches the default
	// but pinning it documents intent: 2s STUN bindings keep NAT mappings
	// warm without flooding.
	agentOpts = append(agentOpts,
		ice.WithDisconnectedTimeout(10*time.Second),
		ice.WithFailedTimeout(30*time.Second),
		ice.WithKeepaliveInterval(2*time.Second),
	)
	agent, err := ice.NewAgentWithOptions(agentOpts...)
	if err != nil {
		return nil, fmt.Errorf("native: new agent: %w", err)
	}
	// Pion auto-generates ufrag/pwd inside NewAgent; read them back so we
	// can emit them in LocalParams. There's no way to inject our own
	// credentials short of an ICE restart, which isn't worth the
	// complexity for our case.
	ufrag, pwd, err := agent.GetLocalUserCredentials()
	if err != nil {
		_ = agent.Close()
		return nil, fmt.Errorf("native: get local creds: %w", err)
	}
	audioTrack := NewTrack(KindAudio, opts.AudioSSRC)
	var videoTrack *Track
	if opts.VideoSSRC != 0 {
		videoTrack = NewTrack(KindVideo, opts.VideoSSRC)
	}
	s := &Stack{
		log:       log.With(slog.String("comp", "native")),
		cert:      opts.Cert,
		ufrag:     ufrag,
		pwd:       pwd,
		audioSSRC: opts.AudioSSRC,
		videoSSRC: opts.VideoSSRC,
		audio:     audioTrack,
		video:     videoTrack,
		agent:     agent,
	}
	s.state.Store(int32(models.Connecting))
	if err = agent.OnConnectionStateChange(s.onAgentState); err != nil {
		_ = agent.Close()
		return nil, fmt.Errorf("native: hook agent state: %w", err)
	}
	if err = agent.OnCandidate(func(c ice.Candidate) {
		if c == nil {
			s.log.Debug("ICE gather complete")
			return
		}
		s.log.Debug("ICE candidate gathered",
			slog.String("typ", c.Type().String()),
			slog.String("network", c.NetworkType().String()),
			slog.String("addr", c.Address()),
			slog.Int("port", c.Port()))
	}); err != nil {
		_ = agent.Close()
		return nil, fmt.Errorf("native: hook agent candidate: %w", err)
	}
	if err = agent.GatherCandidates(); err != nil {
		_ = agent.Close()
		return nil, fmt.Errorf("native: gather: %w", err)
	}
	return s, nil
}

// LocalParams returns the JoinGroupCall blob carrying our ufrag/pwd,
// DTLS fingerprint, SSRCs, codecs, and header extensions. No
// SetLocalDescription-style state transition exists here — Telegram
// learns our candidates peer-reflexively from the first STUN binding
// we emit during Accept.
func (s *Stack) LocalParams() (string, error) {
	if s.closed.Load() {
		return "", models.ErrClosed
	}
	fp, err := CertFingerprintSHA256(s.cert)
	if err != nil {
		return "", fmt.Errorf("native: fingerprint: %w", err)
	}
	js, err := buildLocalParamsJSON(s.ufrag, s.pwd, fp, s.audioSSRC, s.videoSSRC)
	if err != nil {
		return "", err
	}
	s.log.Debug("LocalParams emitted",
		slog.String("ufrag", s.ufrag),
		slog.Uint64("audioSSRC", uint64(s.audioSSRC)),
		slog.Uint64("videoSSRC", uint64(s.videoSSRC)))
	return js, nil
}

// Connect parses Telegram's response, registers remote candidates, runs
// ICE-Accept (we are the CONTROLLED peer), performs the DTLS handshake
// as SERVER, derives SRTP keys, and starts the inbound-drain goroutine.
// The audio and video tracks become live the moment SRTP is wired in.
func (s *Stack) Connect(ctx context.Context, remoteJSON string) error {
	if s.closed.Load() {
		return models.ErrClosed
	}
	rp, err := parseRemoteJSON(remoteJSON)
	if err != nil {
		if errors.Is(err, jsonparams.ErrUnsupportedMode) {
			return fmt.Errorf("%w: %w", models.ErrUnsupportedCallMode, err)
		}
		return fmt.Errorf("%w: %w", models.ErrInvalidParams, err)
	}
	for i, c := range rp.candidates {
		cand, addErr := buildICECandidate(c)
		if addErr != nil {
			s.log.Warn("skip malformed remote candidate", slog.Int("i", i), slog.Any("err", addErr))
			continue
		}
		if addErr = s.agent.AddRemoteCandidate(cand); addErr != nil {
			s.log.Warn("AddRemoteCandidate failed", slog.Int("i", i), slog.Any("err", addErr))
		}
	}
	// Brief pause before Accept: Telegram's SFU sometimes hasn't registered
	// our ufrag/pwd by the time JoinGroupCall returns. Without this gap,
	// pion's first STUN bindings get auth-fail responses, the SFU's later
	// DTLS path lags behind ICE nomination, and the symptom downstream is
	// "dtls handshake: context deadline exceeded" — even though ICE itself
	// eventually completed. 250 ms covers the typical 150-200 ms SFU
	// registration window; imperceptible to users, no caller knob (ntgcalls
	// doesn't expose one either).
	select {
	case <-time.After(preAcceptDelay):
	case <-ctx.Done():
		return ctx.Err()
	}
	// Accept = ICE-CONTROLLED. Pion sends checks outbound from our host
	// candidates; Telegram learns our post-NAT source peer-reflexively
	// and nominates the pair. Blocks until Connected (or failure).
	iceConn, err := s.agent.Accept(ctx, rp.ufrag, rp.pwd)
	if err != nil {
		return fmt.Errorf("%w: ice accept: %v", models.ErrConnectionFailed, err)
	}
	s.iceConn = iceConn
	// Wrap iceConn so its Close is idempotent. pion/dtls's handshake
	// spawns an internal watcher goroutine (Conn.handshake.func3) that
	// also calls c.nextConn.Close on connection teardown. Combined with
	// our own Stack.Close path, that's multiple closes hitting the
	// ice.Agent — and pion/ice v4.2.7's taskloop closes its `done`
	// channel without sync.Once, panicking on the second close. The
	// wrapper collapses all paths to a single underlying close.
	s.iceOnce = &onceCloseConn{Conn: iceConn}
	// DTLS handshake. We are the SERVER (setup=passive in the JoinGroupCall
	// payload). Telegram's SFU is DTLS-active and sends ClientHello.
	packetConn := dtlsnet.PacketConnFromConn(s.iceOnce)
	dtlsConn, err := dtls.ServerWithOptions(
		packetConn,
		iceConn.RemoteAddr(),
		dtls.WithCertificates(*s.cert),
		dtls.WithSRTPProtectionProfiles(
			dtls.SRTP_AEAD_AES_128_GCM,
			dtls.SRTP_AES128_CM_HMAC_SHA1_80,
		),
		dtls.WithExtendedMasterSecret(dtls.RequireExtendedMasterSecret),
		// Telegram's fingerprint validation rides on the JoinGroupCall blob
		// the caller already trusts (MTProto-authenticated). Cert-chain
		// validation would fail against self-signed peers anyway.
		dtls.WithInsecureSkipVerify(true),
	)
	if err != nil {
		return fmt.Errorf("%w: dtls server: %v", models.ErrConnectionFailed, err)
	}
	s.dtlsConn = dtlsConn
	hsCtx, hsCancel := context.WithTimeout(ctx, 10*time.Second)
	if err = dtlsConn.HandshakeContext(hsCtx); err != nil {
		hsCancel()
		return fmt.Errorf("%w: dtls handshake: %v", models.ErrConnectionFailed, err)
	}
	hsCancel()
	srtpCtx, _, err := deriveSRTPContext(dtlsConn)
	if err != nil {
		return fmt.Errorf("%w: srtp keys: %v", models.ErrConnectionFailed, err)
	}
	s.srtpCtx = srtpCtx
	// Allocate per-call SRTP scratch buffers lazily so pending/failed calls
	// pay zero bytes. 1520 covers Ethernet MTU + 16-byte GCM auth tag.
	s.plainBuf = make([]byte, 0, 1500)
	s.encryptBuf = make([]byte, 0, 1520)
	// Wire the SRTP write path into both tracks. We pass a shim that
	// adapts pion/srtp's Context (encrypt-only) to the WriteStreamSRTP
	// interface our Tracks expect.
	writeStream := &srtpWriter{stack: s}
	s.audio.AttachWriteStream(writeStream)
	if s.video != nil {
		s.video.AttachWriteStream(writeStream)
	}

	// Single drain goroutine: prevents the ICE Agent's internal receive
	// buffer from filling with packets we'll never decrypt (we are
	// send-only). Cheap — one Read loop on a hot socket.
	s.drainCtx, s.drainCancel = context.WithCancel(context.Background())
	go s.drainInbound()
	s.transitionTo(models.Connected)
	return nil
}

// AudioTrack returns the audio Track (Opus PT=111). Caller writes
// media.Sample frames via Track.WriteSample.
func (s *Stack) AudioTrack() *Track { return s.audio }

// VideoTrack returns the video Track (VP8 PT=100), or nil for audio-only calls.
func (s *Stack) VideoTrack() *Track { return s.video }

// AudioSSRC returns the audio synchronization source. Callers use this
// when sending the JoinGroupCall MTProto request — Telegram requires the
// participant SSRC to match the one in our LocalParams blob.
func (s *Stack) AudioSSRC() uint32 { return s.audioSSRC }

// VideoSSRC returns the video synchronization source.
func (s *Stack) VideoSSRC() uint32 { return s.videoSSRC }

// OnConnectionStateChange registers fn for high-level state transitions.
// The callback fires synchronously from inside the stack goroutine that
// drove the transition (the ice.Agent's, or this stack's Close).
func (s *Stack) OnConnectionStateChange(fn ConnStateFn) {
	s.onStateChangeMu.Lock()
	s.onStateChange = fn
	s.onStateChangeMu.Unlock()
}

// State returns the current high-level connection state.
func (s *Stack) State() models.ConnState {
	return models.ConnState(s.state.Load())
}

// Close tears the stack down idempotently. Drain goroutine exits when
// the iceConn closes from underneath it.
//
// Only the topmost installed layer is closed. Each pion layer's Close
// cascades to the layer below (dtls.Conn.Close → packet conn → ice.Conn
// → ice.Agent), so closing all three would re-enter ice.Agent.Close —
// and v4.2.7's taskloop.Close panics on the second close. The
// idempotent iceConn wrapper further guards against pion's own
// internal close paths (handshake.func3) racing this one.
//
// transitionTo(Closed) fires OUTSIDE closeOnce.Do because the user
// callback it invokes may itself call Stack.Close — sync.Once's
// recursive-call semantics would deadlock if that re-entered Do from
// within fn. Doing the transition after Do returns means the recursive
// Close is just a fast no-op.
func (s *Stack) Close() error {
	var (
		firstErr error
		fired    bool
	)
	s.closeOnce.Do(func() {
		fired = true
		s.closed.Store(true)
		if s.drainCancel != nil {
			s.drainCancel()
		}
		switch {
		case s.dtlsConn != nil:
			if err := s.dtlsConn.Close(); err != nil {
				firstErr = err
			}
		case s.iceOnce != nil:
			if err := s.iceOnce.Close(); err != nil {
				firstErr = err
			}
		case s.iceConn != nil:
			if err := s.iceConn.Close(); err != nil {
				firstErr = err
			}
		case s.agent != nil:
			if err := s.agent.Close(); err != nil {
				firstErr = err
			}
		}
	})
	if fired {
		s.transitionTo(models.Closed)
	}
	return firstErr
}

// onceCloseConn wraps a net.Conn so that Close fires at most once on
// the underlying conn. It exists because pion/ice v4.2.7's Agent close
// path is not idempotent (taskloop's `close(done)` lacks sync.Once) and
// multiple goroutines — pion/dtls's handshake watcher + our Stack.Close
// — both reach it through the connection-close cascade. The wrapper
// preserves net.Conn semantics by embedding (Read/Write/SetDeadline
// pass through unchanged).
type onceCloseConn struct {
	net.Conn
	err  error
	once sync.Once
}

func (c *onceCloseConn) Close() error {
	c.once.Do(func() { c.err = c.Conn.Close() })
	return c.err
}

// drainInbound is a single per-stack goroutine that reads + discards
// every byte coming up from the ICE conn after DTLS handshake. Without
// this the ice.Agent's internal receive buffer fills with SRTCP /
// re-handshake / rekey traffic we have no use for and back-pressure
// halts the agent's UDP read loop.
func (s *Stack) drainInbound() {
	buf := make([]byte, 1500)
	for {
		select {
		case <-s.drainCtx.Done():
			return
		default:
		}
		if s.iceConn == nil {
			return
		}
		if err := s.iceConn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return
		}
		_, err := s.iceConn.Read(buf)
		if err == nil {
			continue
		}
		if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() {
			continue
		}
		// Anything else (Close, EOF, agent-shutdown) is terminal.
		return
	}
}

func (s *Stack) onAgentState(state ice.ConnectionState) {
	s.log.Debug("ICE agent state", slog.String("state", state.String()))
	switch state {
	case ice.ConnectionStateConnected, ice.ConnectionStateCompleted:
		// Connected at ICE level is necessary but not sufficient — we
		// transition to models.Connected only once DTLS handshake +
		// SRTP key derivation succeed (inside Connect). Suppress here.
	case ice.ConnectionStateDisconnected:
		s.transitionTo(models.Disconnected)
	case ice.ConnectionStateFailed:
		s.transitionTo(models.Failed)
	case ice.ConnectionStateClosed:
		s.transitionTo(models.Closed)
	}
}

func (s *Stack) transitionTo(next models.ConnState) {
	prev := models.ConnState(s.state.Swap(int32(next)))
	if prev == next {
		return
	}
	s.onStateChangeMu.RLock()
	fn := s.onStateChange
	s.onStateChangeMu.RUnlock()
	if fn == nil {
		return
	}
	// Recover so a panic in user code (or a slow callback that races
	// teardown) cannot kill the pion ICE goroutine that called us via
	// onAgentState. The goroutine continuing past a bad callback means
	// later state notifications still arrive.
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("state callback panic", "state", next.String(), "panic", r)
		}
	}()
	fn(next)
}

// srtpWriter adapts the encrypt-only srtp.Context to the
// srtp.WriteStreamSRTP interface our Tracks consume. The session-level
// type pulls in a read loop + goroutine we have no use for; this shim
// stays synchronous and shares the plainBuf/encryptBuf scratch across packets.
type srtpWriter struct {
	stack *Stack
}

const (
	// Caps per-call retained scratch buffers so a rare oversized packet
	// cannot pin large memory for the life of the call.
	maxReusableRTPBuf = 1600
	maxReusableEncBuf = maxReusableRTPBuf + 16
	// Max IPv4 UDP payload (65507) minus AEAD_AES_128_GCM auth tag (16).
	maxUDPPayload = 65507 - 16
)

var (
	errSRTPNotReady = errors.New("srtp not ready")
	errRTPTooLarge  = errors.New("rtp packet exceeds UDP payload limit")
)

// WriteRTP marshals a single RTP packet, encrypts it via the SRTP
// context, and writes the ciphertext to the underlying ICE conn.
//
// Concurrency: Tracks may call WriteRTP from independent goroutines
// (audio streamer + video keepalive); srtpWriteMu serialises both the
// scratch-buffer reuse and the iceConn.Write call so a single UDP
// datagram is never partially-interleaved.
func (w *srtpWriter) WriteRTP(header *rtp.Header, payload []byte) (int, error) {
	s := w.stack
	if s.iceConn == nil || s.srtpCtx == nil {
		return 0, errSRTPNotReady
	}
	pkt := rtp.Packet{Header: *header, Payload: payload}
	size := pkt.MarshalSize()
	if size <= 0 || size > maxUDPPayload {
		return 0, errRTPTooLarge
	}
	// Rare oversized packet path: temporary buffers so s.plainBuf and
	// s.encryptBuf stay bounded in RAM.
	if size > maxReusableRTPBuf {
		plain := make([]byte, size)
		n, err := pkt.MarshalTo(plain)
		if err != nil {
			return 0, err
		}
		enc := make([]byte, 0, n+16)
		s.srtpWriteMu.Lock()
		cipher, err := s.srtpCtx.EncryptRTP(enc, plain[:n], header)
		if err != nil {
			s.srtpWriteMu.Unlock()
			return 0, err
		}
		n, err = s.iceConn.Write(cipher)
		s.srtpWriteMu.Unlock()
		return n, err
	}
	s.srtpWriteMu.Lock()
	if cap(s.plainBuf) < size {
		s.plainBuf = make([]byte, size)
	}
	plain := s.plainBuf[:size]
	if header.Padding {
		// Prevent stale bytes from a previous packet leaking into RTP padding.
		clear(plain)
	}
	n, err := pkt.MarshalTo(plain)
	if err != nil {
		s.srtpWriteMu.Unlock()
		return 0, err
	}
	if need := n + 16; cap(s.encryptBuf) < need {
		s.encryptBuf = make([]byte, 0, need)
	}
	cipher, err := s.srtpCtx.EncryptRTP(s.encryptBuf[:0], plain[:n], header)
	if err != nil {
		s.srtpWriteMu.Unlock()
		return 0, err
	}
	if cap(cipher) <= maxReusableEncBuf {
		s.encryptBuf = cipher
	}
	n, err = s.iceConn.Write(cipher)
	s.srtpWriteMu.Unlock()
	return n, err
}
