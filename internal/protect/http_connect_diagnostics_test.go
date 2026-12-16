package protect

import (
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
)

func TestProxyDialerIncludesCorporateProxyDiagnosticsOnCONNECTRejection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	t.Setenv("HTTPS_PROXY", "http://"+listener.Addr().String())
	t.Setenv("https_proxy", "")
	t.Setenv("HTTP_PROXY", "")
	t.Setenv("http_proxy", "")
	t.Setenv("OLCRTC_PROXY_USER", "corp-user")
	t.Setenv("OLCRTC_PROXY_PASSWORD", "super-secret")

	serverErr := make(chan error, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			serverErr <- acceptErr
			return
		}
		defer conn.Close()

		reader := make([]byte, 4096)
		for {
			n, readErr := conn.Read(reader)
			if readErr != nil {
				serverErr <- readErr
				return
			}
			if strings.Contains(string(reader[:n]), "\r\n\r\n") {
				break
			}
		}

		body := "blocked by policy; credential=super-secret"
		_, writeErr := fmt.Fprintf(conn,
			"HTTP/1.1 403 Forbidden\r\n"+
				"Server: Squid\r\n"+
				"Via: 1.1 corp-gateway\r\n"+
				"X-Squid-Error: ERR_ACCESS_DENIED 0\r\n"+
				"Proxy-Authenticate: Negotiate\r\n"+
				"Content-Type: text/plain\r\n"+
				"Content-Length: %d\r\n\r\n%s",
			len(body), body,
		)
		serverErr <- writeErr
	}()

	_, dialErr := NewProxyDialer().Dial("tcp", "203.0.113.7:443")
	if dialErr == nil {
		t.Fatal("Dial unexpectedly succeeded")
	}
	if err := <-serverErr; err != nil && err != io.EOF {
		t.Fatalf("proxy test server: %v", err)
	}

	message := dialErr.Error()
	for _, expected := range []string{
		"status=403",
		"target=203.0.113.7:443",
		"Server=Squid",
		"Via=1.1 corp-gateway",
		"X-Squid-Error=ERR_ACCESS_DENIED 0",
		"Proxy-Authenticate=Negotiate",
		"body=blocked by policy",
	} {
		if !strings.Contains(message, expected) {
			t.Errorf("error %q does not contain %q", message, expected)
		}
	}
	if strings.Contains(message, "super-secret") {
		t.Errorf("proxy diagnostic leaked a credential: %q", message)
	}
}
