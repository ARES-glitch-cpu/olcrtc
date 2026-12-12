package jitsi

import (
	"testing"

	"github.com/pion/webrtc/v4"
)

func TestTCPRelayICEServers(t *testing.T) {
	input := []webrtc.ICEServer{
		{URLs: []string{
			"stun:stun.example:3478",
			"turn:udp.example:3478?transport=udp",
			"turn:tcp.example:3478?transport=tcp",
		}},
		{URLs: []string{
			"turns:tls.example:443",
			"turns:tls-udp.example:443?transport=udp",
		}},
	}
	got := tcpRelayICEServers(input)
	if len(got) != 2 {
		t.Fatalf("server count = %d, want 2", len(got))
	}
	if len(got[0].URLs) != 1 || got[0].URLs[0] != "turn:tcp.example:3478?transport=tcp" {
		t.Fatalf("TCP TURN URLs = %#v", got[0].URLs)
	}
	if len(got[1].URLs) != 1 || got[1].URLs[0] != "turns:tls.example:443" {
		t.Fatalf("TLS TURN URLs = %#v", got[1].URLs)
	}
	if gotAgain := tcpRelayICEServers([]webrtc.ICEServer{{URLs: []string{"stun:stun.example:3478"}}}); len(gotAgain) != 0 {
		t.Fatalf("STUN-only server set survived: %#v", gotAgain)
	}
}
