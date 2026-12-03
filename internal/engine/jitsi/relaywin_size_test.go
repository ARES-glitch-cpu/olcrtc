package jitsi

import (
	"testing"
	"time"

	"github.com/openlibrecommunity/olcrtc/internal/relaywin"
	"github.com/openlibrecommunity/olcrtc/internal/testhooks"
)

// ai-generated: the whole file (the Jitsi relay window sized per leg).

// The Jitsi window is the shared mechanism at SaluteJazz's numbers: a 192 KiB
// cap, 3 s of the leg's best rate in flight, 64 KiB until the leg is measured.
func TestTheJitsiWindowIsSizedPerLeg(t *testing.T) {
	if testhooks.RelayWindowFixed() != 0 {
		t.Skip("the fixed window hook is set in this environment")
	}
	want := relaywin.Timing{
		Window: 192 << 10, MarkEvery: 24 << 10,
		ProbeAfter: time.Second, DeadAfter: 30 * time.Second, Retry: relayRetry,
		Horizon: 3 * time.Second, MinWindow: relaywin.DefaultMinWindow,
	}
	if got := defaultRelayTiming(); got != want {
		t.Fatalf("defaultRelayTiming() = %+v, want %+v", got, want)
	}
	js := newSilentSession(t)
	js.relaySent("", relayTestFrame)
	if got := js.relayWins.Size(""); got != 64<<10 {
		t.Fatalf("the first window toward a peer is %d bytes, want %d", got, 64<<10)
	}
}

// The old window of 512 KiB queued past what a slow leg's bridge buffer holds
// without loss. On a leg of 200 kB/s the window now stays under its cap
// whatever the load, and nothing is dropped or reordered. The bound is the
// number: relayWindow is the cap itself and would not catch a cap that grew.
func TestASlowLegNeverHasMoreThanTheCapInFlight(t *testing.T) {
	m := newRelayModel(t)
	var got seqLog
	a, _ := joinPair(t, m, &got)
	m.slow("endpoint-b", 200_000)
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		sendFrames(t, a.Send, 1, relayTestLoad+1)
	}()
	closedWithin(t, sent, 60*time.Second, "the sender never finished on a slow leg")
	waitUntil(t, 60*time.Second, "the receiver never caught up", func() bool { return got.count() == relayTestLoad+1 })
	if peak := m.peakQueued("endpoint-b"); peak > 192<<10+relayTestFrame {
		t.Fatalf("%d bytes were queued toward the slow leg at the most, want at most %d", peak, 192<<10+relayTestFrame)
	}
	if n := m.dropped.Load(); n != 0 {
		t.Fatalf("the relay dropped %d frames", n)
	}
	if at, ok := got.inOrder(0, relayTestLoad+1); !ok {
		t.Fatalf("the receiver's frames depart from the order sent at %d", at)
	}
}

// A leg that carries 30 kB/s shrinks its window below the cap, and not below
// the least a window keeps.
func TestASlowLegShrinksTheWindow(t *testing.T) {
	m := newRelayModel(t)
	var got seqLog
	a, _ := joinPair(t, m, &got)
	m.slow("endpoint-b", 30_000)
	// The load outlives the test: the session closing ends it, and an error
	// from that is not a failure.
	go func() {
		for seq := uint64(1); seq <= relayTestLoad; seq++ {
			if a.Send(relayFrame(seq)) != nil {
				return
			}
		}
	}()
	time.Sleep(4 * time.Second)
	size := a.relayWins.Size("")
	if size >= relayWindow || size < relayMinWindow {
		t.Fatalf("the window toward a 30 kB/s leg is %d bytes, want from %d up to under %d", size, relayMinWindow, relayWindow)
	}
}

// With the hook the old fixed window comes back, for the live A/B.
func TestTheFixedWindowHookRestoresTheOldWindow(t *testing.T) {
	if !testhooks.Enabled {
		t.Skip("the hook is in the olcrtc_testhooks build only")
	}
	t.Setenv("OLCRTC_TEST_JITSI_RELAY_WINDOW", "524288")
	js := newSilentSession(t)
	if js.relayTiming.Window != 524288 || js.relayTiming.Horizon != 0 {
		t.Fatalf("timing %+v, want Window 524288 and no Horizon", js.relayTiming)
	}
	if got := js.relayWins.Size(""); got != 524288 {
		t.Fatalf("a window is %d bytes, want 524288", got)
	}
}
