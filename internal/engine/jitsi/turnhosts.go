package jitsi

import (
	"context"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/openlibrecommunity/olcrtc/internal/logger"
	"github.com/openlibrecommunity/olcrtc/internal/testhooks"
)

// ai-generated: whole file (Kontur Talk engine, Task 7).
//
// pion does not record which TURN server a relay candidate came from, so a
// signal session offers one TURN host per attempt: a relay pair is then that
// host's. A host whose relay pair never brought SCTP up is left out of the
// next attempts. The rotation lives on the Session and so outlives a rejoin;
// it is keyed by host name, so a fresh set of ICE servers that names hosts it
// never saw simply offers the first of them, and a skipped host the servers no
// longer name is forgotten at the next offer (it is tried again if it returns).

// relaySCTPDeadline is how long a relay pair may take to bring SCTP up.
const relaySCTPDeadline = 5 * time.Second

// RelayPairLog is the line (after "jitsi: ") a session writes when ICE
// connected over a relay pair. The gate reads it.
const RelayPairLog = "ICE connected over a relay pair"

const (
	directPairLog = "ICE connected over a direct pair"
	tlsPort443    = "443"
)

// turnRotation chooses the one TURN host an attempt offers.
type turnRotation struct {
	mu      sync.Mutex
	skipped map[string]bool
	offered string
	hosts   int
}

// turnURLHost is the host of a turn: or turns: URL, lowercased; "" for any
// other URL.
func turnURLHost(u string) string {
	host, _ := turnURLHostPort(u)
	return host
}

func turnURLHostPort(u string) (string, string) {
	scheme, rest, ok := strings.Cut(u, ":")
	if !ok || (!strings.EqualFold(scheme, "turn") && !strings.EqualFold(scheme, "turns")) {
		return "", ""
	}
	rest, _, _ = strings.Cut(rest, "?")
	host, port, err := net.SplitHostPort(rest)
	if err != nil {
		return strings.ToLower(rest), ""
	}
	return strings.ToLower(host), port
}

// offer keeps every non-TURN URL and the TURN URLs of one host: the first, in
// the order offered, that is not skipped. When every host is skipped the set
// is cleared and the first host is offered again.
func (r *turnRotation) offer(in []webrtc.ICEServer) []webrtc.ICEServer {
	var hosts []string
	for _, srv := range in {
		for _, u := range srv.URLs {
			if h := turnURLHost(u); h != "" && !slices.Contains(hosts, h) {
				hosts = append(hosts, h)
			}
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(hosts) == 0 {
		r.offered, r.hosts = "", 0
		return in
	}
	for h := range r.skipped {
		if !slices.Contains(hosts, h) {
			delete(r.skipped, h)
		}
	}
	chosen := ""
	for _, h := range hosts {
		if !r.skipped[h] {
			chosen = h
			break
		}
	}
	if chosen == "" {
		clear(r.skipped)
		chosen = hosts[0]
	}
	r.offered, r.hosts = chosen, len(hosts)
	return filterTURN(in, func(u string) bool { return turnURLHost(u) == chosen })
}

// filterTURN keeps every non-TURN URL and the TURN URLs keep accepts, and
// drops the servers left with no URL.
func filterTURN(in []webrtc.ICEServer, keep func(url string) bool) []webrtc.ICEServer {
	out := make([]webrtc.ICEServer, 0, len(in))
	for _, srv := range in {
		urls := make([]string, 0, len(srv.URLs))
		for _, u := range srv.URLs {
			if turnURLHost(u) == "" || keep(u) {
				urls = append(urls, u)
			}
		}
		if len(urls) == 0 {
			continue
		}
		srv.URLs = urls
		out = append(out, srv)
	}
	return out
}

// fail skips the host the attempt offered and reports how many hosts are now
// left out of how many were offered. offered itself changes at the next offer.
func (r *turnRotation) fail() (int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.offered == "" {
		return 0, 0
	}
	if r.skipped == nil {
		r.skipped = map[string]bool{}
	}
	r.skipped[r.offered] = true
	return len(r.skipped), r.hosts
}

// skippedHosts are the hosts now left out, sorted.
func (r *turnRotation) skippedHosts() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.skipped))
	for h := range r.skipped {
		out = append(out, h)
	}
	slices.Sort(out)
	return out
}

// turnsOn443Only keeps only the turns:<host>:443 URLs, whatever their
// transport, and drops every server left with none.
func turnsOn443Only(in []webrtc.ICEServer) []webrtc.ICEServer {
	out := make([]webrtc.ICEServer, 0, len(in))
	for _, srv := range in {
		var urls []string
		for _, u := range srv.URLs {
			if !strings.HasPrefix(strings.ToLower(u), "turns:") {
				continue
			}
			if _, port := turnURLHostPort(u); port == tlsPort443 {
				urls = append(urls, u)
			}
		}
		if len(urls) == 0 {
			continue
		}
		srv.URLs = urls
		out = append(out, srv)
	}
	return out
}

// iceConfig applies the session's ICE policy to the library's configuration:
// the test hook's relay-only turns:443 servers (any session), then, for a
// signal session only, the rotation's one TURN host. A plain session's
// servers are otherwise untouched.
func (s *Session) iceConfig(c webrtc.Configuration) webrtc.Configuration {
	if testhooks.ICERelayTURNS443() {
		c.ICEServers = turnsOn443Only(c.ICEServers)
		c.ICETransportPolicy = webrtc.ICETransportPolicyRelay
	}
	if s.signalSession() {
		c.ICEServers = s.turns.offer(c.ICEServers)
	}
	return c
}

// relayProbe is what the watch asks a peer connection.
type relayProbe interface {
	// localCandidateType is the type of the selected pair's local candidate;
	// false while no pair is selected.
	localCandidateType() (webrtc.ICECandidateType, bool)
	sctpConnected() bool
}

type pcProbe struct{ pc *webrtc.PeerConnection }

func (p pcProbe) localCandidateType() (webrtc.ICECandidateType, bool) {
	return selectedLocalType(p.pc)
}

func (p pcProbe) sctpConnected() bool {
	sctp := p.pc.SCTP()
	return sctp != nil && sctp.State() == webrtc.SCTPTransportStateConnected
}

// selectedLocalType is the local candidate type of pc's selected pair.
func selectedLocalType(pc *webrtc.PeerConnection) (webrtc.ICECandidateType, bool) {
	if pc == nil || pc.SCTP() == nil || pc.SCTP().Transport() == nil {
		return 0, false
	}
	ice := pc.SCTP().Transport().ICETransport()
	if ice == nil {
		return 0, false
	}
	pair, err := ice.GetSelectedCandidatePair()
	if err != nil || pair == nil || pair.Local == nil {
		return 0, false
	}
	return pair.Local.Typ, true
}

// onICEState is the peer connection's ICE state handler.
func (s *Session) onICEState(pc *webrtc.PeerConnection, state webrtc.ICEConnectionState) {
	logger.Debugf("jitsi ICE state: %s", state)
	if state != webrtc.ICEConnectionStateConnected {
		return
	}
	s.pcMu.Lock()
	pcCtx := s.pcCtx
	s.pcMu.Unlock()
	if pcCtx == nil {
		// installPeerConnectionState has not run yet, a window of a few
		// microseconds; the session's own lifetime bounds the watch then.
		pcCtx = s.runCtx
	}
	s.onICEConnected(pcCtx, pcProbe{pc})
}

// onICEConnected logs the kind of pair ICE connected over, candidate types
// only, never an address; a signal session still waiting for SCTP over a
// relay pair watches it.
func (s *Session) onICEConnected(pcCtx context.Context, p relayProbe) {
	typ, ok := p.localCandidateType()
	if !ok {
		return
	}
	if typ != webrtc.ICECandidateTypeRelay {
		logger.Infof("jitsi: %s", directPairLog)
		return
	}
	logger.Infof("jitsi: %s", RelayPairLog)
	if s.signalSession() && s.sctpPending.Load() {
		s.goLaunch(func() { s.watchRelayPair(pcCtx, p) })
	}
}

// watchRelayPair leaves the offered TURN host out of the next attempts and
// asks for a rejoin when the relay pair has carried no SCTP by the deadline.
func (s *Session) watchRelayPair(pcCtx context.Context, p relayProbe) {
	d := s.relayDeadline
	if d <= 0 {
		d = relaySCTPDeadline
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-pcCtx.Done():
		return
	case <-timer.C:
	}
	if pcCtx.Err() != nil || s.closed.Load() || p.sctpConnected() {
		return
	}
	skipped, of := s.turns.fail()
	logger.Warnf("jitsi: the relay pair carried no SCTP for %s - another TURN host next attempt (%d of %d left out)",
		d, skipped, of)
	s.requestReconnect("relay pair carried no SCTP")
}

// noteFailedICE leaves the offered TURN host out when an attempt's ICE failed
// before any pair was selected: with one host per attempt a dead host would
// otherwise be retried forever.
func (s *Session) noteFailedICE() {
	if !s.signalSession() {
		return
	}
	s.pcMu.Lock()
	pc := s.pc
	s.pcMu.Unlock()
	if _, paired := selectedLocalType(pc); paired {
		return
	}
	if skipped, of := s.turns.fail(); of > 0 {
		logger.Warnf("jitsi: ICE failed before any pair - another TURN host next attempt (%d of %d left out)",
			skipped, of)
	}
}
