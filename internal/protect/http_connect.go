package protect

import (
	"bufio"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

var errProxyConnectRejected = errors.New("HTTP proxy rejected CONNECT")

// dialHTTPConnect honours the conventional proxy environment variables. ICE
// uses TCP sockets rather than HTTP requests, so it needs an explicit CONNECT
// handshake; http.ProxyFromEnvironment alone cannot carry these sockets.
func (d *ProxyDialer) dialHTTPConnect(network, target string) (net.Conn, error) {
	proxyURL, err := iceProxyFromEnvironment()
	if err != nil {
		return nil, err
	}
	if proxyURL == nil {
		return d.dialer.Dial(network, target)
	}

	proxyAddress := proxyURL.Host
	if _, _, splitErr := net.SplitHostPort(proxyAddress); splitErr != nil {
		port := "80"
		if proxyURL.Scheme == "https" {
			port = "443"
		}
		proxyAddress = net.JoinHostPort(proxyURL.Hostname(), port)
	}
	conn, err := d.dialer.Dial(network, proxyAddress)
	if err != nil {
		return nil, fmt.Errorf("dial corporate proxy: %w", err)
	}
	fail := func(err error) (net.Conn, error) {
		_ = conn.Close()
		return nil, err
	}

	if proxyURL.Scheme == "https" {
		tlsConn := tls.Client(conn, &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: proxyURL.Hostname(),
		})
		_ = tlsConn.SetDeadline(time.Now().Add(defaultTLSHandshake))
		if err := tlsConn.Handshake(); err != nil {
			return fail(fmt.Errorf("TLS handshake with corporate proxy: %w", err))
		}
		conn = tlsConn
	}

	_ = conn.SetDeadline(time.Now().Add(defaultResponseHeader))
	var request strings.Builder
	fmt.Fprintf(&request, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n", target, target)
	if auth := proxyAuthorization(proxyURL); auth != "" {
		fmt.Fprintf(&request, "Proxy-Authorization: %s\r\n", auth)
	}
	request.WriteString("Proxy-Connection: Keep-Alive\r\n\r\n")
	if _, err := conn.Write([]byte(request.String())); err != nil {
		return fail(fmt.Errorf("write HTTP CONNECT request: %w", err))
	}

	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, &http.Request{Method: http.MethodConnect})
	if err != nil {
		return fail(fmt.Errorf("read HTTP CONNECT response: %w", err))
	}
	if resp.StatusCode != http.StatusOK {
		return fail(proxyConnectRejectedError(resp, target, proxyAddress, proxyURL))
	}
	_ = conn.SetDeadline(time.Time{})
	if reader.Buffered() > 0 {
		return &bufferedProxyConn{Conn: conn, reader: reader}, nil
	}
	return conn, nil
}

func iceProxyFromEnvironment() (*url.URL, error) {
	for _, key := range []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"} {
		value := strings.TrimSpace(os.Getenv(key))
		if value == "" {
			continue
		}
		proxyURL, err := url.Parse(value)
		if err != nil || proxyURL.Host == "" || (proxyURL.Scheme != "http" && proxyURL.Scheme != "https") {
			return nil, fmt.Errorf("invalid %s corporate proxy URL", key)
		}
		return proxyURL, nil
	}
	return nil, nil
}

func proxyAuthorization(proxyURL *url.URL) string {
	user, password := "", ""
	if proxyURL.User != nil {
		user = proxyURL.User.Username()
		password, _ = proxyURL.User.Password()
	}
	// The desktop client passes credentials separately so they never need to
	// be embedded in a proxy URL or exposed in diagnostic output.
	if envUser := os.Getenv("OLCRTC_PROXY_USER"); envUser != "" {
		user = envUser
		password = os.Getenv("OLCRTC_PROXY_PASSWORD")
	}
	if user == "" && password == "" {
		return ""
	}
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+password))
}

type bufferedProxyConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedProxyConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

// proxyFromEnvironment is http.ProxyFromEnvironment with support for the
// desktop client's separately supplied credentials. The standard library
// still owns proxy selection and NO_PROXY handling.
func proxyFromEnvironment(req *http.Request) (*url.URL, error) {
	proxyURL, err := http.ProxyFromEnvironment(req)
	if err != nil || proxyURL == nil {
		return proxyURL, err
	}
	user := os.Getenv("OLCRTC_PROXY_USER")
	if user == "" {
		return proxyURL, nil
	}
	copyURL := *proxyURL
	copyURL.User = url.UserPassword(user, os.Getenv("OLCRTC_PROXY_PASSWORD"))
	return &copyURL, nil
}


// proxyConnectRejectedError preserves bounded diagnostics returned by the
// corporate proxy. It deliberately does not alter or disguise the CONNECT
// request; the details are for identifying the proxy's policy decision.
func proxyConnectRejectedError(resp *http.Response, target, proxyAddress string, proxyURL *url.URL) error {
	details := make([]string, 0, 7)
	for _, name := range []string{
		"Server",
		"Via",
		"Proxy-Agent",
		"X-Squid-Error",
		"Proxy-Authenticate",
	} {
		if value := sanitizeProxyDiagnostic(resp.Header.Get(name), proxyURL); value != "" {
			details = append(details, name+"="+value)
		}
	}
	if resp.Body != nil {
		if resp.ContentLength > 0 || len(resp.TransferEncoding) > 0 {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, defaultStatusBodyLimit))
			if value := sanitizeProxyDiagnostic(string(body), proxyURL); value != "" {
				details = append(details, "body="+value)
			}
		}
		_ = resp.Body.Close()
	}
	message := fmt.Sprintf("target=%s proxy=%s status=%d", target, proxyAddress, resp.StatusCode)
	if len(details) > 0 {
		message += " (" + strings.Join(details, "; ") + ")"
	}
	return fmt.Errorf("%w: %s", errProxyConnectRejected, message)
}

func sanitizeProxyDiagnostic(value string, proxyURL *url.URL) string {
	if proxyURL != nil && proxyURL.User != nil {
		if user := proxyURL.User.Username(); user != "" {
			value = strings.ReplaceAll(value, user, "[redacted]")
		}
		if password, ok := proxyURL.User.Password(); ok && password != "" {
			value = strings.ReplaceAll(value, password, "[redacted]")
		}
	}
	for _, secret := range []string{os.Getenv("OLCRTC_PROXY_USER"), os.Getenv("OLCRTC_PROXY_PASSWORD")} {
		if secret != "" {
			value = strings.ReplaceAll(value, secret, "[redacted]")
		}
	}
	value = strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace(value)
	value = strings.TrimSpace(value)
	if len(value) > 512 {
		value = value[:512] + "…"
	}
	return value
}
