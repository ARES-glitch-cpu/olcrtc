package client

import (
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/xtaci/smux"
)

func TestRetryableOpenStreamFailure(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "closed pipe text", err: errors.New("kcp write framed message: " + io.ErrClosedPipe.Error()), want: true},
		{name: "wrapped closed pipe", err: fmt.Errorf("kcp write framed message: %w", io.ErrClosedPipe), want: true},
		{name: "closed network connection", err: net.ErrClosed, want: true},
		{name: "remote host unreachable", err: errors.New("remote not ready (connect ack=0x04)"), want: false},
		{name: "ordinary stream error", err: errors.New("stream limit reached"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := retryableOpenStreamFailure(nil, tt.err); got != tt.want {
				t.Fatalf("retryableOpenStreamFailure() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestClosedSmuxSessionOpenFailureIsRetryable(t *testing.T) {
	conn, peer := net.Pipe()
	defer peer.Close()
	session, err := smux.Client(conn, testSmuxCfg())
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if !retryableOpenStreamFailure(session, errors.New("generic close error")) {
		t.Fatal("an error from a closed smux session should be retried after reconnect")
	}
}
