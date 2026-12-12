package protect

import (
	"bufio"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
)

func TestProxyDialerUsesAuthenticatedHTTPConnect(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	t.Setenv("HTTPS_PROXY", "http://"+listener.Addr().String())
	t.Setenv("https_proxy", "")
	t.Setenv("HTTP_PROXY", "")
	t.Setenv("http_proxy", "")
	t.Setenv("OLCRTC_PROXY_USER", "corp user")
	t.Setenv("OLCRTC_PROXY_PASSWORD", "secret")

	serverErr := make(chan error, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			serverErr <- acceptErr
			return
		}
		defer conn.Close()
		reader := bufio.NewReader(conn)
		var headers strings.Builder
		for {
			line, readErr := reader.ReadString('\n')
			if readErr != nil {
				serverErr <- readErr
				return
			}
			headers.WriteString(line)
			if line == "\r\n" {
				break
			}
		}
		got := headers.String()
		if !strings.HasPrefix(got, "CONNECT 203.0.113.7:443 HTTP/1.1\r\n") {
			serverErr <- fmt.Errorf("unexpected CONNECT request: %q", got)
			return
		}
		wantAuth := "Proxy-Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte("corp user:secret"))
		if !strings.Contains(got, wantAuth+"\r\n") {
			serverErr <- fmt.Errorf("CONNECT request has no expected proxy authorization: %q", got)
			return
		}
		if _, writeErr := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\nhello"); writeErr != nil {
			serverErr <- writeErr
			return
		}
		serverErr <- nil
	}()

	conn, err := NewProxyDialer().Dial("tcp", "203.0.113.7:443")
	if err != nil {
		t.Fatalf("Dial = %v", err)
	}
	defer conn.Close()

	got := make([]byte, len("hello"))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("read tunneled bytes: %v", err)
	}
	if string(got) != "hello" {
		t.Fatalf("tunneled bytes = %q, want hello", got)
	}
	if err := <-serverErr; err != nil {
		t.Fatal(err)
	}
}

func TestProxyDialerDoesNotFallBackWhenProxyRejectsCONNECT(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	t.Setenv("HTTPS_PROXY", "http://"+listener.Addr().String())
	t.Setenv("https_proxy", "")
	t.Setenv("HTTP_PROXY", "")
	t.Setenv("http_proxy", "")
	t.Setenv("OLCRTC_PROXY_USER", "")
	t.Setenv("OLCRTC_PROXY_PASSWORD", "")

	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		reader := bufio.NewReader(conn)
		for {
			line, readErr := reader.ReadString('\n')
			if readErr != nil || line == "\r\n" {
				break
			}
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n")
	}()

	_, err = NewProxyDialer().Dial("tcp", "203.0.113.7:443")
	if err == nil || !strings.Contains(err.Error(), "status 407") {
		t.Fatalf("Dial error = %v, want HTTP 407 and no direct fallback", err)
	}
}

func TestProxyFromEnvironmentUsesSeparateCredentials(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://proxy.example:8080")
	t.Setenv("https_proxy", "")
	t.Setenv("HTTP_PROXY", "")
	t.Setenv("http_proxy", "")
	t.Setenv("OLCRTC_PROXY_USER", "corp user")
	t.Setenv("OLCRTC_PROXY_PASSWORD", "secret")

	req, err := http.NewRequest(http.MethodPost, "https://mts.example/join", nil)
	if err != nil {
		t.Fatal(err)
	}
	proxyURL, err := proxyFromEnvironment(req)
	if err != nil {
		t.Fatalf("proxyFromEnvironment = %v", err)
	}
	if proxyURL == nil || proxyURL.User == nil {
		t.Fatalf("proxy URL = %v, want credentials", proxyURL)
	}
	user := proxyURL.User.Username()
	gotPassword, _ := proxyURL.User.Password()
	if user != "corp user" || gotPassword != "secret" {
		t.Fatalf("proxy credentials = %q:%q", user, gotPassword)
	}
}

func TestProxyEnvironmentConfigured(t *testing.T) {
	for _, key := range []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"} {
		t.Setenv(key, "")
	}
	if ProxyEnvironmentConfigured() {
		t.Fatal("proxy reported configured when all proxy variables were empty")
	}
	t.Setenv("HTTPS_PROXY", "http://proxy.example:8080")
	if !ProxyEnvironmentConfigured() {
		t.Fatal("HTTPS_PROXY was not detected")
	}
}
