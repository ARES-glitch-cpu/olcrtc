package jitsi

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openlibrecommunity/olcrtc/internal/engine"
)

// ai-generated: the whole file (Kontur Talk engine, Task 6).

var writeKtalkVectors = flag.Bool("olcrtc.write-ktalk-vectors", false,
	"write testdata/ktalk_frames.json from the table instead of checking it")

const (
	vectorFile = "testdata/ktalk_frames.json"

	clientEpoch uint32 = 0x0C0C0C0C
	serverEpoch uint32 = 0x5E5E5E5E
	secondEpoch uint32 = 0x0D0D0D0D
)

// The vectors, written from one table below and checked in so that a second
// implementation (the phone's client) can test itself against the same
// bytes. Every value is made up.

type vectorFrame struct {
	Name          string `json:"name"`
	Hex           string `json:"hex"`
	Valid         bool   `json:"valid"`
	Kind          byte   `json:"kind"`
	SenderEpoch   uint32 `json:"sender_epoch"`
	ReceiverEpoch uint32 `json:"receiver_epoch"`
	Seq           uint32 `json:"seq"`
	BodyHex       string `json:"body_hex"`
}

type vectorStream struct {
	Name       string   `json:"name"`
	Role       string   `json:"role"`
	LocalEpoch uint32   `json:"local_epoch"`
	PeerEpoch  uint32   `json:"peer_epoch"`
	Frames     []string `json:"frames"`
	Delivered  []string `json:"delivered"`
	Outcome    string   `json:"outcome"`
	ResetHex   string   `json:"reset_hex,omitempty"`
}

type vectors struct {
	Schema  int            `json:"schema"`
	Layout  string         `json:"layout"`
	Frames  []vectorFrame  `json:"frames"`
	Streams []vectorStream `json:"streams"`
}

func mustFrame(f seqFrame) string {
	b, err := encodeSeqFrame(f)
	if err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func validVector(name string, f seqFrame) vectorFrame {
	return vectorFrame{
		Name: name, Hex: mustFrame(f), Valid: true, Kind: f.kind,
		SenderEpoch: f.senderEpoch, ReceiverEpoch: f.receiverEpoch, Seq: f.seq, BodyHex: hex.EncodeToString(f.body),
	}
}

func invalidVector(name string, raw []byte) vectorFrame {
	return vectorFrame{Name: name, Hex: hex.EncodeToString(raw)}
}

// toServer and toClient are data frames addressed to the receiver of the stream.
func toServer(sender, seq uint32, body string) string {
	return mustFrame(seqFrame{senderEpoch: sender, receiverEpoch: serverEpoch, seq: seq, body: []byte(body)})
}

func toClient(seq uint32, body string) string {
	return mustFrame(seqFrame{senderEpoch: serverEpoch, receiverEpoch: clientEpoch, seq: seq, body: []byte(body)})
}

func ktalkVectors() vectors {
	hello := []byte{0x68, 0x65, 0x6c, 0x6c, 0x6f}
	data := func(seq uint32) seqFrame {
		return seqFrame{senderEpoch: clientEpoch, receiverEpoch: serverEpoch, seq: seq, body: hello}
	}
	plain := []byte{'O', 'L', 'R', '1'}
	plain = binary.BigEndian.AppendUint32(plain, clientEpoch)
	plain = binary.BigEndian.AppendUint32(plain, serverEpoch)
	plain = append(plain, hello...)
	valid := mustFrame(data(1))
	validBytes, _ := hex.DecodeString(valid)
	unknownKind := bytes.Clone(validBytes)
	unknownKind[12] = 2
	resetBody, _ := hex.DecodeString(mustFrame(seqFrame{kind: seqKindReset, senderEpoch: serverEpoch,
		receiverEpoch: clientEpoch, seq: 7}))
	resetBody = append(resetBody, 0x00)

	untargeted := func(seq uint32) string {
		return mustFrame(seqFrame{senderEpoch: clientEpoch, receiverEpoch: 0, seq: seq, body: []byte{byte(seq & 0xFF)}})
	}
	b := func(v ...byte) string { return hex.EncodeToString(v) }
	return vectors{
		Schema: 1,
		Layout: "magic OLR2 | sender_epoch u32be | receiver_epoch u32be | kind u8 (0 data, 1 reset) | seq u32be | body",
		Frames: []vectorFrame{
			validVector("data_first", data(1)),
			validVector("data_next", data(2)),
			validVector("data_last_before_wrap", data(0xFFFFFFFF)),
			validVector("keepalive", seqFrame{senderEpoch: clientEpoch}),
			validVector("reset", seqFrame{kind: seqKindReset, senderEpoch: serverEpoch, receiverEpoch: clientEpoch, seq: 7}),
			invalidVector("short_header", validBytes[:16]),
			invalidVector("plain_olr1", plain),
			invalidVector("unknown_kind_2", unknownKind),
			invalidVector("reset_with_body", resetBody),
		},
		Streams: []vectorStream{
			{Name: "in_order", Role: "client", LocalEpoch: clientEpoch, PeerEpoch: serverEpoch,
				Frames:    []string{toClient(1, "\x01"), toClient(2, "\x02"), toClient(3, "\x03")},
				Delivered: []string{b(1), b(2), b(3)}, Outcome: "none"},
			{Name: "client_gap", Role: "client", LocalEpoch: clientEpoch, PeerEpoch: serverEpoch,
				Frames:    []string{toClient(1, "\x01"), toClient(2, "\x02"), toClient(4, "\x04")},
				Delivered: []string{b(1), b(2)}, Outcome: "reconnect"},
			{Name: "server_gap", Role: "server", LocalEpoch: serverEpoch, PeerEpoch: clientEpoch,
				Frames:    []string{toServer(clientEpoch, 1, "\x01"), toServer(clientEpoch, 3, "\x03")},
				Delivered: []string{b(1)}, Outcome: "reset_sent",
				ResetHex: mustFrame(seqFrame{kind: seqKindReset, senderEpoch: serverEpoch, receiverEpoch: clientEpoch, seq: 1})},
			{Name: "first_to_my_epoch_not_one", Role: "client", LocalEpoch: clientEpoch, PeerEpoch: serverEpoch,
				Frames: []string{toClient(2, "\x02")}, Delivered: []string{}, Outcome: "reconnect"},
			{Name: "untargeted_starts_anywhere", Role: "server", LocalEpoch: serverEpoch, PeerEpoch: clientEpoch,
				Frames:    []string{untargeted(5), untargeted(6)},
				Delivered: []string{b(5), b(6)}, Outcome: "none"},
			// A stream that begins at 0xFFFFFFFE has to be one sent before the
			// sender knew us (receiver epoch 0): one to our epoch begins at 1.
			{Name: "wrap", Role: "server", LocalEpoch: serverEpoch, PeerEpoch: clientEpoch,
				Frames:    []string{untargeted(0xFFFFFFFE), untargeted(0xFFFFFFFF), untargeted(1)},
				Delivered: []string{b(0xFE), b(0xFF), b(1)}, Outcome: "none"},
			{Name: "keepalive_between", Role: "server", LocalEpoch: serverEpoch, PeerEpoch: clientEpoch,
				Frames: []string{
					toServer(clientEpoch, 1, "\x01"),
					mustFrame(seqFrame{senderEpoch: clientEpoch}),
					toServer(clientEpoch, 2, "\x02"),
				},
				Delivered: []string{b(1), b(2)}, Outcome: "none"},
			{Name: "new_sender_epoch_restarts", Role: "server", LocalEpoch: serverEpoch, PeerEpoch: clientEpoch,
				Frames: []string{
					toServer(clientEpoch, 1, "\x01"), toServer(clientEpoch, 2, "\x02"),
					toServer(secondEpoch, 1, "\x03"),
				},
				Delivered: []string{b(1), b(2), b(3)}, Outcome: "none"},
			{Name: "duplicate", Role: "client", LocalEpoch: clientEpoch, PeerEpoch: serverEpoch,
				Frames:    []string{toClient(1, "\x01"), toClient(1, "\x01")},
				Delivered: []string{b(1)}, Outcome: "reconnect"},
		},
	}
}

func readVectors(t *testing.T) vectors {
	t.Helper()
	raw, err := os.ReadFile(vectorFile)
	if err != nil {
		t.Fatal(err)
	}
	var v vectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

// capture is what a session under test handed up and put on the bridge.
type capture struct {
	mu        sync.Mutex
	delivered []string
	froms     []string
	sentTo    []string
	sent      [][]byte
}

func (c *capture) onData(data []byte) {
	c.mu.Lock()
	c.delivered = append(c.delivered, hex.EncodeToString(data))
	c.mu.Unlock()
}

func (c *capture) onPeer(from string, data []byte) {
	c.mu.Lock()
	c.delivered = append(c.delivered, hex.EncodeToString(data))
	c.froms = append(c.froms, from)
	c.mu.Unlock()
}

// hook records what goes on the bridge, but not the relay window's marks.
func (c *capture) hook(to string, frame []byte) error {
	if isWindowFrame(frame) {
		return nil
	}
	c.mu.Lock()
	c.sentTo = append(c.sentTo, to)
	c.sent = append(c.sent, bytes.Clone(frame))
	c.mu.Unlock()
	return nil
}

func (c *capture) deliveredNow() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string{}, c.delivered...)
}

func (c *capture) sentNow() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([][]byte{}, c.sent...)
}

// newModeSession is a session in the given frame mode, a server (peer mode)
// or a client (single peer), its bridge ready and its sends captured.
func newModeSession(t *testing.T, mode string, server bool, epoch uint32) (*Session, *capture) {
	t.Helper()
	c := &capture{}
	cfg := engine.Config{
		URL: testHost, Extra: map[string]string{credentialKeyRoom: testRoom, credentialKeyFrame: mode},
		OnData: c.onData, RequireTargetedPeer: !server,
	}
	if server {
		cfg.OnData = nil
		cfg.OnPeerData = c.onPeer
	}
	sess, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	js, ok := sess.(*Session)
	if !ok {
		t.Fatalf("sess type = %T", sess)
	}
	t.Cleanup(func() { _ = js.Close() })
	js.localEpoch.Store(epoch)
	js.bridgeReady.Store(true)
	js.backlogGauge = func() int { return 0 }
	js.sendHook = c.hook
	return js, c
}

func feed(t *testing.T, js *Session, from string, frame []byte) {
	t.Helper()
	js.deliverBridgeMessage(makeBridgeMessageFrom(from, map[string]any{
		"msgPayload": map[string]any{"raw": encodeForTest(t, frame)},
	}), true)
}

func mustDecodeHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

const (
	digits = "0123456789"
	lower  = "abcdefghij"
	upper  = "ABCDEFGHIJ"
)

// fakeClientName is a made-up endpoint id, the i-th.
func fakeClientName(i int) string { return fmt.Sprintf("cli%05d", i) }

func sequencedData(sender, receiver, seq uint32, body string) []byte {
	b, err := encodeSeqFrame(seqFrame{senderEpoch: sender, receiverEpoch: receiver, seq: seq, body: []byte(body)})
	if err != nil {
		panic(err)
	}
	return b
}

func TestKtalkFrameVectors(t *testing.T) {
	v := readVectors(t)
	if v.Schema != 1 || len(v.Frames) == 0 || len(v.Streams) == 0 {
		t.Fatalf("the vectors file is empty or of another schema: %d frames, %d streams", len(v.Frames), len(v.Streams))
	}
	for _, f := range v.Frames {
		t.Run("frame/"+f.Name, func(t *testing.T) {
			raw := mustDecodeHex(t, f.Hex)
			got, ok := parseSeqFrame(raw)
			if ok != f.Valid {
				t.Fatalf("parseSeqFrame valid = %v, want %v", ok, f.Valid)
			}
			if !f.Valid {
				return
			}
			if got.kind != f.Kind || got.senderEpoch != f.SenderEpoch || got.receiverEpoch != f.ReceiverEpoch ||
				got.seq != f.Seq || hex.EncodeToString(got.body) != f.BodyHex {
				t.Fatalf("parsed %+v, want %+v", got, f)
			}
			enc, err := encodeSeqFrame(seqFrame{
				kind: f.Kind, senderEpoch: f.SenderEpoch, receiverEpoch: f.ReceiverEpoch, seq: f.Seq,
				body: mustDecodeHex(t, f.BodyHex),
			})
			if err != nil || hex.EncodeToString(enc) != f.Hex {
				t.Fatalf("encoded %x (%v), want %s", enc, err, f.Hex)
			}
		})
	}
	for _, st := range v.Streams {
		t.Run("stream/"+st.Name, func(t *testing.T) {
			js, c := newModeSession(t, frameSequenced, st.Role == "server", st.LocalEpoch)
			if st.Role == "client" {
				js.peerEpoch.Store(st.PeerEpoch)
			}
			for _, h := range st.Frames {
				feed(t, js, map[string]string{"client": "srv00001", "server": "cli00001"}[st.Role], mustDecodeHex(t, h))
			}
			if got := c.deliveredNow(); !equalStrings(got, st.Delivered) {
				t.Fatalf("delivered %v, want %v", got, st.Delivered)
			}
			reconnect := reconnectQueued(js)
			var resets [][]byte
			for _, f := range c.sentNow() {
				if p, ok := parseSeqFrame(f); ok && p.kind == seqKindReset {
					resets = append(resets, f)
				}
			}
			switch st.Outcome {
			case "none":
				if reconnect || len(resets) != 0 {
					t.Fatalf("outcome none, but reconnect=%v resets=%d", reconnect, len(resets))
				}
			case "reconnect":
				if !reconnect || len(resets) != 0 {
					t.Fatalf("outcome reconnect, but reconnect=%v resets=%d", reconnect, len(resets))
				}
			case "reset_sent":
				if reconnect || len(resets) != 1 || hex.EncodeToString(resets[0]) != st.ResetHex {
					t.Fatalf("outcome reset_sent, but reconnect=%v resets=%x, want one %s", reconnect, resets, st.ResetHex)
				}
			default:
				t.Fatalf("unknown outcome %q", st.Outcome)
			}
		})
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestKtalkFrameVectorsFileIsCurrent(t *testing.T) {
	raw, err := json.MarshalIndent(ktalkVectors(), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	if *writeKtalkVectors {
		if werr := os.WriteFile(vectorFile, raw, 0o600); werr != nil {
			t.Fatal(werr)
		}
		return
	}
	have, err := os.ReadFile(vectorFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(have, raw) {
		t.Fatalf("%s is not what the table writes: rerun with -olcrtc.write-ktalk-vectors", vectorFile)
	}
}

func TestASequencedSessionDropsAPlainFrame(t *testing.T) {
	js, c := newModeSession(t, frameSequenced, false, clientEpoch)
	js.peerEpoch.Store(serverEpoch)
	plain := []byte("OLR1")
	plain = binary.BigEndian.AppendUint32(plain, serverEpoch)
	plain = binary.BigEndian.AppendUint32(plain, clientEpoch)
	plain = append(plain, "hello"...)
	feed(t, js, "srv00001", plain)
	if got := c.deliveredNow(); len(got) != 0 {
		t.Fatalf("a sequenced session delivered %v of a plain frame", got)
	}
	if reconnectQueued(js) {
		t.Fatal("a plain frame made a sequenced session reconnect")
	}
}

func TestAClientGapRequestsAReconnectAndDeliversNothingAfter(t *testing.T) {
	js, c := newModeSession(t, frameSequenced, false, clientEpoch)
	js.peerEpoch.Store(serverEpoch)
	for _, seq := range []uint32{1, 2, 4, 5} {
		feed(t, js, "srv00001", sequencedData(serverEpoch, clientEpoch, seq, digits[seq:seq+1]))
	}
	if got, want := c.deliveredNow(), []string{"31", "32"}; !equalStrings(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
	if !reconnectQueued(js) {
		t.Fatal("no reconnect was requested")
	}
	if reconnectQueued(js) {
		t.Fatal("more than one reconnect was requested")
	}
}

func TestAGapFromOnePeerResetsOnlyThatPeer(t *testing.T) {
	js, c := newModeSession(t, frameSequenced, true, serverEpoch)
	const first, second, third uint32 = 0x0C0C0C0C, 0x0C0C0C0D, 0x0C0C0C0E
	for _, seq := range []uint32{1, 3, 4} {
		feed(t, js, "cli00001", sequencedData(first, serverEpoch, seq, lower[seq:seq+1]))
	}
	for _, seq := range []uint32{1, 2, 3} {
		feed(t, js, "cli00002", sequencedData(second, serverEpoch, seq, upper[seq:seq+1]))
	}
	delivered := c.deliveredNow()
	want := []string{hex.EncodeToString([]byte("b")), hex.EncodeToString([]byte("B")),
		hex.EncodeToString([]byte("C")), hex.EncodeToString([]byte("D"))}
	if !equalStrings(delivered, want) {
		t.Fatalf("delivered %v, want %v", delivered, want)
	}
	sent := c.sentNow()
	if len(sent) != 1 {
		t.Fatalf("%d frames went out, want one reset", len(sent))
	}
	if r, ok := parseSeqFrame(sent[0]); !ok || r.kind != seqKindReset || r.receiverEpoch != first || r.seq != 1 ||
		r.senderEpoch != serverEpoch {
		t.Fatalf("the reset is %x (%+v)", sent[0], r)
	}
	if got := c.sentTo[0]; got != "cli00001" {
		t.Fatalf("the reset went to %q", got)
	}
	if reconnectQueued(js) {
		t.Fatal("the server asked for a reconnect")
	}
	feed(t, js, "cli00001", sequencedData(third, serverEpoch, 1, "z"))
	if got := c.deliveredNow(); len(got) != 5 || got[4] != hex.EncodeToString([]byte("z")) {
		t.Fatalf("a restarted endpoint was not delivered again: %v", got)
	}
}

func TestAResetFromTheServerMakesTheClientStartOver(t *testing.T) {
	js, _ := newModeSession(t, frameSequenced, false, clientEpoch)
	js.peerEpoch.Store(serverEpoch)
	reset := func(sender, receiver uint32) []byte {
		b, err := encodeSeqFrame(seqFrame{kind: seqKindReset, senderEpoch: sender, receiverEpoch: receiver, seq: 3})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	feed(t, js, "srv00001", reset(secondEpoch, clientEpoch)) // not the confirmed peer
	feed(t, js, "srv00001", reset(serverEpoch, secondEpoch)) // names another receiver
	if reconnectQueued(js) {
		t.Fatal("a reset that is not for this session started it over")
	}
	feed(t, js, "srv00001", reset(serverEpoch, clientEpoch))
	if !reconnectQueued(js) {
		t.Fatal("a reset from the confirmed peer did not start the session over")
	}
}

func TestAResetMeansNothingToAServer(t *testing.T) {
	js, _ := newModeSession(t, frameSequenced, true, serverEpoch)
	b, err := encodeSeqFrame(seqFrame{kind: seqKindReset, senderEpoch: clientEpoch, receiverEpoch: serverEpoch, seq: 1})
	if err != nil {
		t.Fatal(err)
	}
	feed(t, js, "cli00001", b)
	if reconnectQueued(js) {
		t.Fatal("a server reconnected for a reset")
	}
}

func TestTheSenderStampsAtSendTimeNotAtQueueTime(t *testing.T) {
	js, c := newModeSession(t, frameSequenced, false, clientEpoch)
	js.peerEpoch.Store(serverEpoch)
	first, err := js.encodeBridgeFrame([]byte("one"), "")
	if err != nil {
		t.Fatal(err)
	}
	second, _ := js.encodeBridgeFrame([]byte("two"), "")
	js.localEpoch.Store(secondEpoch)
	third, _ := js.encodeBridgeFrame([]byte("three"), "")
	for _, f := range [][]byte{first, second, third} {
		js.sendBridgeFrame("", f)
	}
	sent := c.sentNow()
	if len(sent) != 1 {
		t.Fatalf("%d frames reached the bridge, want the one that is not stale", len(sent))
	}
	if f, ok := parseSeqFrame(sent[0]); !ok || f.seq != 1 || f.senderEpoch != secondEpoch || string(f.body) != "three" {
		t.Fatalf("the frame on the bridge is %+v", f)
	}

	js.seqMu.Lock()
	js.seqOut[""].last = 0xFFFFFFFF
	js.seqMu.Unlock()
	next, _ := js.encodeBridgeFrame([]byte("four"), "")
	js.sendBridgeFrame("", next)
	sent = c.sentNow()
	if f, _ := parseSeqFrame(sent[len(sent)-1]); f.seq != 1 {
		t.Fatalf("after 0xFFFFFFFF the next number is %d, want 1", f.seq)
	}
}

func TestAPeerModeFrameToAnUnknownEpochGoesUnsequenced(t *testing.T) {
	js, c := newModeSession(t, frameSequenced, true, serverEpoch)
	frame, err := js.encodeBridgeFrame([]byte("hi"), "cli00009")
	if err != nil {
		t.Fatal(err)
	}
	js.sendBridgeFrame("cli00009", frame)
	js.peerEpochMu.Lock()
	js.peerEpochs["cli00009"] = clientEpoch
	js.peerEpochMu.Unlock()
	frame, _ = js.encodeBridgeFrame([]byte("hi"), "cli00009")
	js.sendBridgeFrame("cli00009", frame)
	sent := c.sentNow()
	if len(sent) != 2 {
		t.Fatalf("%d frames went out, want 2", len(sent))
	}
	if f, _ := parseSeqFrame(sent[0]); f.seq != 0 || f.receiverEpoch != 0 {
		t.Fatalf("a frame to an unknown epoch went out as %+v", f)
	}
	if f, _ := parseSeqFrame(sent[1]); f.seq != 1 || f.receiverEpoch != clientEpoch {
		t.Fatalf("a frame to a known epoch went out as %+v", f)
	}
}

func TestAnEmptyFrameAndAKeepaliveGoOutUnsequenced(t *testing.T) {
	js, c := newModeSession(t, frameSequenced, false, clientEpoch)
	js.peerEpoch.Store(serverEpoch)
	empty, _ := js.encodeBridgeFrame(nil, "")
	js.sendBridgeFrame("", empty)
	data, _ := js.encodeBridgeFrame([]byte("x"), "")
	js.sendBridgeFrame("", data)
	sent := c.sentNow()
	if f, _ := parseSeqFrame(sent[0]); f.seq != 0 || len(f.body) != 0 {
		t.Fatalf("the epoch announce went out as %+v", f)
	}
	if f, _ := parseSeqFrame(sent[1]); f.seq != 1 {
		t.Fatalf("the first data frame is numbered %d, want 1", f.seq)
	}
}

func TestStreamTablesAreBounded(t *testing.T) {
	js, c := newModeSession(t, frameSequenced, true, serverEpoch)
	for i := range maxPeerEpochs + 1 {
		from := fakeClientName(i)
		feed(t, js, from, sequencedData(clientEpoch+uint32(i), serverEpoch, 1, "x"))
	}
	js.seqMu.Lock()
	n := len(js.seqIn)
	js.seqMu.Unlock()
	if n != maxPeerEpochs {
		t.Fatalf("the stream table holds %d, want %d", n, maxPeerEpochs)
	}
	if got := len(c.deliveredNow()); got != maxPeerEpochs+1 {
		t.Fatalf("%d frames were delivered, want %d", got, maxPeerEpochs+1)
	}
}

func TestTheStreamUnseenLongestIsForgottenFirst(t *testing.T) {
	js, _ := newModeSession(t, frameSequenced, true, serverEpoch)
	name := fakeClientName
	for i := range maxPeerEpochs {
		feed(t, js, name(i), sequencedData(clientEpoch+uint32(i), serverEpoch, 1, "x"))
	}
	feed(t, js, name(0), sequencedData(clientEpoch, serverEpoch, 2, "x")) // 0 is seen again
	feed(t, js, name(maxPeerEpochs), sequencedData(clientEpoch+maxPeerEpochs, serverEpoch, 1, "x"))
	js.seqMu.Lock()
	defer js.seqMu.Unlock()
	if _, kept := js.seqIn[name(0)]; !kept {
		t.Fatal("the stream seen last was forgotten")
	}
	if _, kept := js.seqIn[name(1)]; kept {
		t.Fatal("the stream unseen longest was kept")
	}
}

func TestEveryEpochChangeDropsLanesAndStreams(t *testing.T) {
	js, _ := newModeSession(t, frameSequenced, true, serverEpoch)
	feed(t, js, "cli00001", sequencedData(clientEpoch, serverEpoch, 1, "x"))
	js.seqMu.Lock()
	js.seqOut["cli00001"] = &seqLane{last: 9}
	js.seqMu.Unlock()
	js.resetPeerEpochs()
	js.seqMu.Lock()
	defer js.seqMu.Unlock()
	if len(js.seqIn) != 0 || len(js.seqOut) != 0 {
		t.Fatalf("%d streams and %d lanes survived", len(js.seqIn), len(js.seqOut))
	}
}

func TestALostFrameOnTheRelayIsAResetNotDamage(t *testing.T) {
	m := newRelayModel(t)
	var got seqLog
	var dataFrames atomic.Int64
	m.dropData = func(from string, frame []byte) bool {
		if from != "endpoint-a" || len(frame) <= seqHeaderLen {
			return false
		}
		return dataFrames.Add(1) == 40
	}
	a, b := joinPair(t, m, &got, frameSequenced)
	sendFrames(t, a.Send, 1, 60)
	waitUntil(t, 5*time.Second, "the receiver never saw the hole", func() bool { return reconnectQueued(b) })
	// The first frame was data frame 1, so 39 went through before the lost one.
	if at, ok := got.inOrder(0, 39); !ok {
		t.Fatalf("the receiver's frames depart from the order sent at %d (it holds %d)", at, got.count())
	}
	time.Sleep(100 * time.Millisecond)
	if n := got.count(); n != 39 {
		t.Fatalf("%d frames reached onData, want the 39 before the hole", n)
	}
}

func TestSixPullsThroughAStallingRelayArriveWholeSequenced(t *testing.T) {
	sixPulls(t, frameSequenced)
}

func TestSequencedFrameSizeLimit(t *testing.T) {
	if _, err := encodeSeqFrame(seqFrame{body: make([]byte, bridgeMaxMessageSize-seqHeaderLen)}); err != nil {
		t.Fatalf("a body of %d bytes: %v", bridgeMaxMessageSize-seqHeaderLen, err)
	}
	if _, err := encodeSeqFrame(seqFrame{body: make([]byte, bridgeMaxMessageSize-seqHeaderLen+1)}); !errors.Is(err, ErrSendTooLarge) {
		t.Fatalf("one byte more: %v, want ErrSendTooLarge", err)
	}
	js, _ := newModeSession(t, frameSequenced, false, clientEpoch)
	if _, err := js.encodeBridgeFrame(make([]byte, bridgeMaxMessageSize-seqHeaderLen+1), ""); !errors.Is(err, ErrSendTooLarge) {
		t.Fatalf("a session's frame one byte too large: %v", err)
	}
}

func TestNewRefusesAnUnknownFrameMode(t *testing.T) {
	_, err := New(context.Background(), engine.Config{
		URL: testHost, Extra: map[string]string{credentialKeyRoom: testRoom, credentialKeyFrame: "seq9"},
		OnData: func([]byte) {},
	})
	if !errors.Is(err, ErrUnknownFrameMode) {
		t.Fatalf("New with frame mode seq9: %v, want ErrUnknownFrameMode", err)
	}
}

func TestARefreshDoesNotChangeTheFrameMode(t *testing.T) {
	for _, mode := range []string{"", frameSequenced} {
		js, _ := newModeSession(t, mode, false, clientEpoch)
		other := map[string]string{"": frameSequenced, frameSequenced: ""}[mode]
		js.refresh = func(context.Context) (engine.Credentials, error) {
			return engine.Credentials{URL: testHost, Extra: map[string]string{
				credentialKeyRoom: testRoom, credentialKeyFrame: other,
			}}, nil
		}
		if err := js.refreshCredentials(context.Background()); err != nil {
			t.Fatal(err)
		}
		if js.sequenced != (mode == frameSequenced) {
			t.Fatalf("a refresh changed the frame mode of a session started in %q", mode)
		}
	}
}
