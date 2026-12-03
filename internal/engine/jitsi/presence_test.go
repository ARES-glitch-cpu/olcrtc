package jitsi

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openlibrecommunity/olcrtc/internal/engine"
)

// ai-generated: whole file (Kontur Talk engine, Task 8).

const (
	presenceServer  = "srv00001"
	presenceClient  = "cli00002"
	presenceLeaveOf = "jitsi reconnect requested: the peer left the room"
)

// presenceRoom is a settable occupant list.
type presenceRoom struct{ list atomic.Pointer[[]string] }

func (r *presenceRoom) set(names ...string) { r.list.Store(&names) }

func (r *presenceRoom) occupants() []string {
	if l := r.list.Load(); l != nil {
		return append([]string(nil), (*l)...)
	}
	return nil
}

func latch(s *Session, name string) {
	if name == "" {
		s.peerEndpoint.Store(nil)
		return
	}
	s.peerEndpoint.Store(&name)
}

// watchedClient is a single-peer session with the watch's inputs set and the
// watch running, as Connect launches it.
func watchedClient(t *testing.T, r *presenceRoom, latched string) *Session {
	t.Helper()
	js := newSilentSession(t)
	js.SetShouldReconnect(func() bool { return true })
	js.bridgeReady.Store(true)
	js.presenceEvery = 10 * time.Millisecond
	js.occupants = r.occupants
	latch(js, latched)
	js.goLaunch(js.watchPeerPresence)
	return js
}

func presenceWithin(t *testing.T, within time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("not within %s: %s", within, what)
}

func TestAClientRejoinsWhenItsServerLeavesTheRoom(t *testing.T) {
	buf := captureLogs(t)
	r := &presenceRoom{}
	r.set(presenceServer, presenceClient)
	js := watchedClient(t, r, presenceServer)
	time.Sleep(50 * time.Millisecond)
	if reconnectQueued(js) {
		t.Fatal("a reconnect was queued while the server was in the room")
	}
	r.set(presenceClient)
	presenceWithin(t, 200*time.Millisecond, "a reconnect queued", func() bool { return reconnectQueued(js) })
	if !strings.Contains(buf.String(), presenceLeaveOf) {
		t.Fatalf("log lacks %q:\n%s", presenceLeaveOf, buf.String())
	}
}

func TestAPresenceFlapIsNotALeave(t *testing.T) {
	r := &presenceRoom{}
	r.set(presenceClient)
	js := watchedClient(t, r, presenceServer)
	// One poll absent, then present for ten polls: the count starts over.
	time.Sleep(5 * time.Millisecond)
	r.set(presenceServer, presenceClient)
	time.Sleep(120 * time.Millisecond)
	if reconnectQueued(js) {
		t.Fatal("one absent poll was taken for a leave")
	}
}

func TestAnotherOccupantLeavingIsNotTheServer(t *testing.T) {
	r := &presenceRoom{}
	r.set(presenceServer, presenceClient)
	js := watchedClient(t, r, presenceServer)
	time.Sleep(30 * time.Millisecond)
	r.set(presenceServer)
	time.Sleep(120 * time.Millisecond)
	if reconnectQueued(js) {
		t.Fatal("another occupant leaving was taken for the server")
	}
}

func TestNoLatchedPeerNoRejoin(t *testing.T) {
	r := &presenceRoom{}
	js := watchedClient(t, r, "")
	time.Sleep(120 * time.Millisecond)
	if reconnectQueued(js) {
		t.Fatal("a session with no latched server rejoined")
	}
}

func TestTheWatchFiresOncePerLeave(t *testing.T) {
	r := &presenceRoom{}
	r.set(presenceServer, presenceClient)
	js := watchedClient(t, r, presenceServer)
	r.set(presenceClient)
	presenceWithin(t, 200*time.Millisecond, "the first reconnect", func() bool { return reconnectQueued(js) })
	// The request marks the bridge down just after it queues.
	presenceWithin(t, 200*time.Millisecond, "the bridge marked down", func() bool { return !js.bridgeReady.Load() })
	js.bridgeReady.Store(true)
	time.Sleep(150 * time.Millisecond) // ten polls and more
	if reconnectQueued(js) {
		t.Fatal("the watch fired again for the same leave")
	}
	if js.peerEndpoint.Load() != nil {
		t.Fatal("the latch was not cleared at the leave")
	}
	r.set(presenceServer, presenceClient)
	latch(js, presenceServer)
	time.Sleep(30 * time.Millisecond)
	r.set(presenceClient)
	presenceWithin(t, 200*time.Millisecond, "the second reconnect", func() bool { return reconnectQueued(js) })
}

func TestAServerDoesNotWatchPresence(t *testing.T) {
	buf := captureLogs(t)
	sess, err := New(context.Background(), engine.Config{
		URL:        testHost,
		Extra:      map[string]string{credentialKeyRoom: testRoom},
		OnPeerData: func(string, []byte) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sess.Close() })
	js := sess.(*Session)
	js.SetShouldReconnect(func() bool { return true })
	js.bridgeReady.Store(true)
	js.presenceEvery = 10 * time.Millisecond
	js.occupants = func() []string { return nil }
	latch(js, presenceServer)
	returned := make(chan struct{})
	go func() { js.watchPeerPresence(); close(returned) }()
	select {
	case <-returned:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("a server's watch kept running")
	}
	time.Sleep(50 * time.Millisecond)
	if reconnectQueued(js) || strings.Contains(buf.String(), presenceLeaveOf) {
		t.Fatal("a server asked for a reconnect")
	}
}

func TestConnectStartsThePresenceWatch(t *testing.T) {
	buf := captureLogs(t)
	s, ft := newSignalSession(t, fakeConference, nil)
	ft.AcceptJoin()
	r := &presenceRoom{}
	r.set(presenceServer)
	s.presenceEvery = 10 * time.Millisecond
	s.occupants = r.occupants
	s.SetShouldReconnect(func() bool { return true })
	if err := s.Connect(t.Context()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	s.bridgeReady.Store(true)
	latch(s, presenceServer)
	time.Sleep(50 * time.Millisecond)
	r.set()
	presenceWithin(t, 200*time.Millisecond, "a reconnect queued", func() bool { return reconnectQueued(s) })
	if !strings.Contains(buf.String(), presenceLeaveOf) {
		t.Fatalf("log lacks %q:\n%s", presenceLeaveOf, buf.String())
	}
}

// What a leave seen while a reconnect is under way does. Documents the
// outcome: the request is dropped by requestReconnect, the latch is already
// cleared, and nothing else asks. The reconnect under way ends in
// finishReconnect, which clears the latch itself and waits for a server like
// any client does.
func TestALeaveDuringAReconnectIsDroppedAndLeavesTheClientWaiting(t *testing.T) {
	buf := captureLogs(t)
	r := &presenceRoom{}
	r.set(presenceClient)
	js := newSilentSession(t)
	js.SetShouldReconnect(func() bool { return true })
	js.reconnecting.Store(true)
	js.bridgeReady.Store(true)
	js.presenceEvery = 10 * time.Millisecond
	js.occupants = r.occupants
	latch(js, presenceServer)
	js.goLaunch(js.watchPeerPresence)
	presenceWithin(t, 200*time.Millisecond, "the latch cleared", func() bool { return js.peerEndpoint.Load() == nil })
	time.Sleep(50 * time.Millisecond)
	if reconnectQueued(js) {
		t.Fatal("a reconnect was queued during a reconnect")
	}
	if strings.Contains(buf.String(), presenceLeaveOf) {
		t.Fatal("the dropped request was logged as made")
	}
	if !js.bridgeReady.Load() {
		t.Fatal("the bridge was marked down by a dropped request")
	}
}
