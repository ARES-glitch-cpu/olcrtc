package jitsi

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"
)

// ai-generated: whole file (Kontur Talk engine, Task 7).

func TestTURNRotationOffersOneHostAtATime(t *testing.T) {
	var r turnRotation
	got := urlsOf(r.offer(turnServers()))
	want := []string{"stun:s1:3478", "turn:h1:443?transport=udp", "turns:h1:443?transport=tcp"}
	if !slices.Equal(got, want) {
		t.Fatalf("offer %v, want %v", got, want)
	}
}

func TestTURNRotationSkipsTheHostThatFailed(t *testing.T) {
	var r turnRotation
	r.offer(turnServers())
	skipped, of := r.fail()
	if skipped != 1 || of != 2 {
		t.Fatalf("fail() = (%d, %d), want (1, 2)", skipped, of)
	}
	if got := r.skippedHosts(); !slices.Equal(got, []string{"h1"}) {
		t.Fatalf("skipped %v, want [h1]", got)
	}
	got := urlsOf(r.offer(turnServers()))
	want := []string{"stun:s1:3478", "turns:h2:443?transport=tcp"}
	if !slices.Equal(got, want) {
		t.Fatalf("next offer %v, want %v", got, want)
	}
}

func TestTURNRotationStartsOverWhenEveryHostFailed(t *testing.T) {
	var r turnRotation
	r.offer(turnServers())
	r.fail()
	r.offer(turnServers())
	r.fail()
	got := urlsOf(r.offer(turnServers()))
	if !slices.Contains(got, "turns:h1:443?transport=tcp") || slices.Contains(got, "turns:h2:443?transport=tcp") {
		t.Fatalf("offer %v, want h1 again", got)
	}
	if s := r.skippedHosts(); len(s) != 0 {
		t.Fatalf("skipped %v after starting over, want none", s)
	}
}

func TestTURNRotationWithoutTURNKeepsEverything(t *testing.T) {
	var r turnRotation
	in := []webrtc.ICEServer{{URLs: []string{"stun:s1:3478"}}, {URLs: []string{"stun:s2:3478"}}}
	if got := urlsOf(r.offer(in)); !slices.Equal(got, []string{"stun:s1:3478", "stun:s2:3478"}) {
		t.Fatalf("offer %v", got)
	}
	if skipped, of := r.fail(); skipped != 0 || of != 0 {
		t.Fatalf("fail() = (%d, %d) with nothing offered, want (0, 0)", skipped, of)
	}
	if len(r.skippedHosts()) != 0 || r.offered != "" {
		t.Fatalf("recorded something: %v %q", r.skippedHosts(), r.offered)
	}
}

// A fresh set of servers may name hosts never seen and drop a skipped one.
func TestTURNRotationFollowsAFreshSetOfServers(t *testing.T) {
	var r turnRotation
	r.offer(turnServers())
	r.fail() // h1 skipped
	fresh := []webrtc.ICEServer{{URLs: []string{"turns:h3:443?transport=tcp"}, Username: "u", Credential: "c"}}
	if got := urlsOf(r.offer(fresh)); !slices.Equal(got, []string{"turns:h3:443?transport=tcp"}) {
		t.Fatalf("offer %v, want h3", got)
	}
	if s := r.skippedHosts(); len(s) != 0 {
		t.Fatalf("a host no longer named is still skipped: %v", s)
	}
}

func TestTurnsOn443Only(t *testing.T) {
	in := []webrtc.ICEServer{
		{URLs: []string{"stun:s1:3478"}},
		{URLs: []string{"turn:h1:443", "turns:h1:5349", "turns:h1:443?transport=tcp"}, Username: "u", Credential: "c"},
	}
	got := urlsOf(turnsOn443Only(in))
	if !slices.Equal(got, []string{"turns:h1:443?transport=tcp"}) {
		t.Fatalf("got %v", got)
	}
}

func TestAPlainSessionOffersEveryTURNHost(t *testing.T) {
	s := newSilentSession(t)
	cfg := s.iceConfig(webrtc.Configuration{ICEServers: turnServers()})
	if !slices.Equal(urlsOf(cfg.ICEServers), urlsOf(turnServers())) {
		t.Fatalf("a plain session's servers changed: %v", urlsOf(cfg.ICEServers))
	}
	if cfg.ICETransportPolicy != webrtc.ICETransportPolicyAll {
		t.Fatalf("policy %v", cfg.ICETransportPolicy)
	}
}

func TestASignalSessionOffersOneTURNHost(t *testing.T) {
	s, _ := newSignalSession(t, fakeConference, nil)
	cfg := s.iceConfig(webrtc.Configuration{ICEServers: turnServers()})
	if slices.Contains(urlsOf(cfg.ICEServers), "turns:h2:443?transport=tcp") {
		t.Fatalf("both hosts offered: %v", urlsOf(cfg.ICEServers))
	}
}

// fakeRelayProbe answers what a peer connection would.
type fakeRelayProbe struct {
	typ         webrtc.ICECandidateType
	paired      bool
	connectedAt time.Time // zero: never
}

func (f fakeRelayProbe) localCandidateType() (webrtc.ICECandidateType, bool) { return f.typ, f.paired }
func (f fakeRelayProbe) sctpConnected() bool {
	return !f.connectedAt.IsZero() && !time.Now().Before(f.connectedAt)
}

func relayTestSession(t *testing.T, signal bool) *Session {
	t.Helper()
	var s *Session
	if signal {
		s, _ = newSignalSession(t, fakeConference, nil)
	} else {
		s = newSilentSession(t)
	}
	s.SetShouldReconnect(func() bool { return true })
	s.relayDeadline = 20 * time.Millisecond
	s.turns.offer(turnServers())
	s.sctpPending.Store(true)
	return s
}

func reconnectQueuedWithin(s *Session, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if s.Drain() {
			return true
		}
		time.Sleep(2 * time.Millisecond)
	}
	return false
}

func TestARelayPairWithoutSCTPRotatesAndRejoins(t *testing.T) {
	logs := captureLogs(t)
	s := relayTestSession(t, true)
	s.onICEConnected(t.Context(), fakeRelayProbe{typ: webrtc.ICECandidateTypeRelay, paired: true})
	if !reconnectQueuedWithin(s, 500*time.Millisecond) {
		t.Fatal("no reconnect queued")
	}
	if got := s.turns.skippedHosts(); !slices.Equal(got, []string{"h1"}) {
		t.Fatalf("skipped %v, want [h1]", got)
	}
	text := logs.String()
	for _, want := range []string{RelayPairLog, "another TURN host", "(1 of 2 left out)"} {
		if !strings.Contains(text, want) {
			t.Errorf("log lacks %q:\n%s", want, text)
		}
	}
	for _, bad := range []string{"h1", "h2", "s1"} {
		if strings.Contains(text, bad) {
			t.Errorf("log names %q:\n%s", bad, text)
		}
	}
	assertNone(t, "the log", text)
}

func TestARelayPairWithSCTPIsLeftAlone(t *testing.T) {
	s := relayTestSession(t, true)
	s.onICEConnected(t.Context(), fakeRelayProbe{
		typ: webrtc.ICECandidateTypeRelay, paired: true, connectedAt: time.Now().Add(10 * time.Millisecond)})
	if reconnectQueuedWithin(s, 200*time.Millisecond) {
		t.Fatal("a reconnect was queued")
	}
	if got := s.turns.skippedHosts(); len(got) != 0 {
		t.Fatalf("skipped %v", got)
	}
}

func TestADirectPairIsNotWatched(t *testing.T) {
	logs := captureLogs(t)
	s := relayTestSession(t, true)
	s.onICEConnected(t.Context(), fakeRelayProbe{typ: webrtc.ICECandidateTypeHost, paired: true})
	if reconnectQueuedWithin(s, 100*time.Millisecond) {
		t.Fatal("a reconnect was queued")
	}
	if text := logs.String(); !strings.Contains(text, "jitsi: ICE connected over a direct pair") ||
		strings.Contains(text, RelayPairLog) {
		t.Fatalf("log:\n%s", text)
	}
}

func TestAPlainSessionLogsThePairAndIsNotWatched(t *testing.T) {
	logs := captureLogs(t)
	s := relayTestSession(t, false)
	s.onICEConnected(t.Context(), fakeRelayProbe{typ: webrtc.ICECandidateTypeRelay, paired: true})
	if reconnectQueuedWithin(s, 100*time.Millisecond) {
		t.Fatal("a reconnect was queued")
	}
	if !strings.Contains(logs.String(), "jitsi: "+RelayPairLog) {
		t.Fatalf("log lacks the relay line:\n%s", logs.String())
	}
}

func TestTheWatchEndsWithThePC(t *testing.T) {
	s := relayTestSession(t, true)
	ctx, cancel := context.WithCancel(t.Context())
	s.relayDeadline = 100 * time.Millisecond
	s.onICEConnected(ctx, fakeRelayProbe{typ: webrtc.ICECandidateTypeRelay, paired: true})
	cancel()
	if reconnectQueuedWithin(s, 300*time.Millisecond) {
		t.Fatal("a reconnect was queued after the pc ended")
	}
	if got := s.turns.skippedHosts(); len(got) != 0 {
		t.Fatalf("skipped %v", got)
	}
}

func TestAFailedICEOnASignalSessionRotates(t *testing.T) {
	s := relayTestSession(t, true)
	s.handlePeerConnectionState(webrtc.PeerConnectionStateFailed)
	if got := s.turns.skippedHosts(); !slices.Equal(got, []string{"h1"}) {
		t.Fatalf("skipped %v, want [h1]", got)
	}
	if !reconnectQueuedWithin(s, 100*time.Millisecond) {
		t.Fatal("no reconnect queued")
	}
}

func TestAFailedICEOnAPlainSessionRotatesNothing(t *testing.T) {
	s := relayTestSession(t, false)
	s.handlePeerConnectionState(webrtc.PeerConnectionStateFailed)
	if got := s.turns.skippedHosts(); len(got) != 0 {
		t.Fatalf("skipped %v", got)
	}
}
