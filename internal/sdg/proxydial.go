// SPDX-License-Identifier: GPL-3.0-or-later

package sdg

import (
	"bufio"
	"context"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// The grid protocol is raw TCP on port 443, not TLS, so a network that only
// lets traffic out through an HTTP proxy cannot carry it at all without a
// CONNECT tunnel. proxyDialer provides one: it asks the proxy for a tunnel
// to the grid or relay address and then speaks the protocol through it,
// unchanged. The tunnel handshake still verifies the grid server's pinned
// key before any identity is sent, so the proxy sees where the connection
// goes and how much flows, but not what is in it.
//
// Only grid and relay connections go through the proxy. A frame on the
// local network is dialled directly, as before: DialLocal never installs
// this dialer, and loopback and no_proxy hosts bypass it.

// envProxyDialer returns a CONNECT dialer when the environment names a
// proxy, or nil when it names none. The grid is reached over port 443, so
// https_proxy is the setting that applies. Which proxy a given address
// uses, and whether no_proxy exempts it, is net/http's own
// ProxyFromEnvironment decision, made by presenting the address as an
// https URL: the same rules a browser reaching that host would follow,
// with no second implementation of them to keep in step. (The x/net
// httpproxy package behind it would pull in x/text; the copy vendored
// into net/http does not.)
func envProxyDialer() *proxyDialer {
	if os.Getenv("https_proxy") == "" && os.Getenv("HTTPS_PROXY") == "" {
		return nil
	}
	return &proxyDialer{
		proxyFor: http.ProxyFromEnvironment,
		base:     &net.Dialer{Timeout: 15 * time.Second},
	}
}

type proxyDialer struct {
	proxyFor func(*http.Request) (*url.URL, error)
	base     *net.Dialer
}

func (d *proxyDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	proxy, err := d.proxyFor(&http.Request{URL: &url.URL{Scheme: "https", Host: addr}})
	if err != nil {
		return nil, fmt.Errorf("sdg: proxy for %s: %w", addr, err)
	}
	if proxy == nil {
		return d.base.DialContext(ctx, network, addr)
	}
	if proxy.Scheme != "http" {
		// An https proxy would need TLS to the proxy itself, with its own
		// certificate checks. Refusing beats silently dialling direct on a
		// network where direct does not work.
		return nil, fmt.Errorf("sdg: proxy scheme %q is not supported, only http", proxy.Scheme)
	}
	proxyAddr := proxy.Host
	if proxy.Port() == "" {
		proxyAddr = net.JoinHostPort(proxy.Hostname(), "80")
	}
	conn, err := d.base.DialContext(ctx, "tcp", proxyAddr)
	if err != nil {
		return nil, fmt.Errorf("sdg: dial proxy %s: %w", proxyAddr, err)
	}
	// The CONNECT exchange gets the base dialer's timeout, or the caller's
	// deadline when that is sooner. The deadline is cleared before the
	// tunnel is handed over; the connection's own step timeouts govern
	// what follows.
	deadline := time.Now().Add(d.base.Timeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	if err := conn.SetDeadline(deadline); err != nil {
		conn.Close()
		return nil, err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n", addr, addr)
	if proxy.User != nil {
		pw, _ := proxy.User.Password()
		cred := base64.StdEncoding.EncodeToString([]byte(proxy.User.Username() + ":" + pw))
		fmt.Fprintf(&b, "Proxy-Authorization: Basic %s\r\n", cred)
	}
	b.WriteString("\r\n")
	if _, err := conn.Write([]byte(b.String())); err != nil {
		conn.Close()
		return nil, fmt.Errorf("sdg: ask proxy %s for a tunnel to %s: %w", proxyAddr, addr, err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("sdg: proxy %s answering CONNECT %s: %w", proxyAddr, addr, err)
	}
	if resp.StatusCode != http.StatusOK {
		conn.Close()
		return nil, fmt.Errorf("sdg: proxy %s refused CONNECT %s: %s", proxyAddr, addr, resp.Status)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		conn.Close()
		return nil, err
	}
	// The proxy may have sent tunnel bytes in the same packet as its reply;
	// whatever the reader buffered belongs to the protocol, not the proxy.
	if br.Buffered() > 0 {
		return &bufferedConn{Conn: conn, r: br}, nil
	}
	return conn, nil
}

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }
