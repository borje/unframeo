// SPDX-License-Identifier: GPL-3.0-or-later

package sdg

import (
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// startFakeProxy is a CONNECT proxy that records the request it was given
// and then either refuses or echoes whatever arrives through the tunnel.
// prefix is written into the tunnel before any echoed bytes, so a reply
// packet carrying tunnel bytes exercises the buffered reader.
func startFakeProxy(t *testing.T, refuse bool, prefix string) (string, chan *http.Request) {
	t.Helper()
	requests := make(chan *http.Request, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r
		if refuse {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		conn, br, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"+prefix)
		io.Copy(conn, br)
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://"), requests
}

// alwaysProxy is a proxyFor that proxies everything, for tests whose target
// is loopback and would otherwise be bypassed by the proxy rules.
func alwaysProxy(raw string) func(*http.Request) (*url.URL, error) {
	return func(*http.Request) (*url.URL, error) { return url.Parse(raw) }
}

func TestProxyDialerTunnelsWithAuth(t *testing.T) {
	proxyAddr, requests := startFakeProxy(t, false, "tunnel-")
	d := &proxyDialer{
		proxyFor: alwaysProxy("http://user:secret@" + proxyAddr),
		base:     &net.Dialer{Timeout: 5 * time.Second},
	}

	conn, err := d.DialContext(context.Background(), "tcp", "grid.example:443")
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	defer conn.Close()

	req := <-requests
	if req.Method != http.MethodConnect || req.Host != "grid.example:443" {
		t.Errorf("proxy was asked for %s %s, want CONNECT grid.example:443", req.Method, req.Host)
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:secret"))
	if got := req.Header.Get("Proxy-Authorization"); got != wantAuth {
		t.Errorf("Proxy-Authorization = %q, want %q", got, wantAuth)
	}

	// Bytes the proxy sent with its reply come first, then the echo.
	if _, err := io.WriteString(conn, "ping"); err != nil {
		t.Fatal(err)
	}
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, len("tunnel-ping"))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("reading through the tunnel: %v", err)
	}
	if string(buf) != "tunnel-ping" {
		t.Errorf("read %q, want %q", buf, "tunnel-ping")
	}
}

func TestProxyDialerReportsRefusal(t *testing.T) {
	proxyAddr, _ := startFakeProxy(t, true, "")
	d := &proxyDialer{
		proxyFor: alwaysProxy("http://" + proxyAddr),
		base:     &net.Dialer{Timeout: 5 * time.Second},
	}
	_, err := d.DialContext(context.Background(), "tcp", "grid.example:443")
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Errorf("err = %v, want the proxy's refusal", err)
	}
}

func TestProxyDialerRejectsHTTPSProxy(t *testing.T) {
	d := &proxyDialer{
		proxyFor: alwaysProxy("https://proxy.example:8443"),
		base:     &net.Dialer{Timeout: 5 * time.Second},
	}
	_, err := d.DialContext(context.Background(), "tcp", "grid.example:443")
	if err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Errorf("err = %v, want the scheme refused", err)
	}
}

// TestEnvProxyDialerGate covers only the on/off decision this package
// still owns. Which targets a proxy applies to is ProxyFromEnvironment's
// decision, and net/http tests it.
func TestEnvProxyDialerGate(t *testing.T) {
	t.Setenv("https_proxy", "")
	t.Setenv("HTTPS_PROXY", "")
	if d := envProxyDialer(); d != nil {
		t.Errorf("no proxy in the environment gave %v, want nil", d)
	}
	t.Setenv("https_proxy", "http://proxy.example:3128")
	if d := envProxyDialer(); d == nil {
		t.Error("https_proxy set gave nil")
	}
}
