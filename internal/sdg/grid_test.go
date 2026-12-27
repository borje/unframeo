// SPDX-License-Identifier: GPL-3.0-or-later

package sdg_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/borje/unframeo/internal/sdg"
	"github.com/borje/unframeo/internal/sdg/sdgtest"
)

func testOptions() *sdg.Options {
	return &sdg.Options{
		PingInterval: 50 * time.Millisecond,
		StepTimeout:  5 * time.Second,
	}
}

// startGrid brings up an in-process grid and fails the test if any of its
// server-side checks were violated.
func startGrid(t *testing.T) *sdgtest.Grid {
	t.Helper()
	g, err := sdgtest.NewGrid()
	if err != nil {
		t.Fatalf("start fake grid: %v", err)
	}
	t.Cleanup(func() {
		if err := g.Close(); err != nil {
			t.Errorf("fake grid reported: %v", err)
		}
	})
	return g
}

func endpoints(g *sdgtest.Grid) []sdg.Endpoint {
	return []sdg.Endpoint{{Host: g.Host(), Port: g.Port()}}
}

func dial(t *testing.T, fake *sdgtest.Grid) *sdg.Grid {
	t.Helper()
	id, err := sdg.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	g, err := sdg.Dial(ctx, endpoints(fake), id, testOptions())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = g.Close() })
	return g
}

func TestDial(t *testing.T) {
	fake := startGrid(t)
	g := dial(t, fake)

	// Reaching this point means the version exchange and the first ping both
	// completed, which is what the reference client treats as connected.
	select {
	case <-g.Done():
		t.Fatalf("grid closed immediately: %v", g.Err())
	default:
	}
}

func TestDialKeepsPinging(t *testing.T) {
	fake := startGrid(t)
	g := dial(t, fake)

	deadline := time.After(3 * time.Second)
	for g.RTT() == 0 {
		select {
		case <-deadline:
			t.Fatal("no ping round trip was measured")
		case <-g.Done():
			t.Fatalf("grid closed: %v", g.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestDialRejectsEmptyServerList(t *testing.T) {
	id, _ := sdg.NewIdentity()
	if _, err := sdg.Dial(context.Background(), nil, id, nil); err == nil {
		t.Error("want an error with no servers")
	}
}

func TestDialTriesEveryServer(t *testing.T) {
	fake := startGrid(t)
	id, _ := sdg.NewIdentity()

	servers := []sdg.Endpoint{
		{Host: "127.0.0.1", Port: 1}, // nothing listens here
		{Host: fake.Host(), Port: fake.Port()},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	g, err := sdg.Dial(ctx, servers, id, testOptions())
	if err != nil {
		t.Fatalf("Dial should have fallen through to the working server: %v", err)
	}
	_ = g.Close()
}

func TestDialCancelled(t *testing.T) {
	fake := startGrid(t)
	id, _ := sdg.NewIdentity()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sdg.Dial(ctx, endpoints(fake), id, testOptions()); err == nil {
		t.Error("want an error from a cancelled context")
	}
}

func TestConnectEcho(t *testing.T) {
	fake := startGrid(t)
	peerID, err := fake.AddDevice(sdgtest.EchoDevice())
	if err != nil {
		t.Fatal(err)
	}
	g := dial(t, fake)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p, err := g.Connect(ctx, sdg.PeerID(peerID), "framedump")
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer p.Close()

	if got := p.ID(); got != sdg.PeerID(peerID) {
		t.Errorf("peer id = %s, want %s", got, sdg.PeerID(peerID))
	}

	for _, size := range []int{1, 100, 16416} {
		msg := bytes.Repeat([]byte{byte(size)}, size)
		if err := p.Send(ctx, msg); err != nil {
			t.Fatalf("Send %d bytes: %v", size, err)
		}
		got, err := p.Recv(ctx)
		if err != nil {
			t.Fatalf("Recv %d bytes: %v", size, err)
		}
		if !bytes.Equal(got, msg) {
			t.Errorf("echo of %d bytes came back changed", size)
		}
	}
}

func TestSendRejectsOversizeMessage(t *testing.T) {
	fake := startGrid(t)
	peerID, _ := fake.AddDevice(sdgtest.EchoDevice())
	g := dial(t, fake)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p, err := g.Connect(ctx, sdg.PeerID(peerID), "framedump")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	err = p.Send(ctx, make([]byte, sdg.FrameoMaxMessage+1))
	if !errors.Is(err, sdg.ErrMessageTooLarge) {
		t.Errorf("err = %v, want ErrMessageTooLarge", err)
	}
}

func TestConnectUnknownPeerRefused(t *testing.T) {
	fake := startGrid(t)
	g := dial(t, fake)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var unknown sdg.PeerID
	unknown[0] = 0xaa
	if _, err := g.Connect(ctx, unknown, "framedump"); !errors.Is(err, sdg.ErrRefused) {
		t.Errorf("err = %v, want ErrRefused", err)
	}
}

func TestConnectRelayError(t *testing.T) {
	fake := startGrid(t)
	fake.ForwardErrorCode = 4 // the peer never answered
	peerID, _ := fake.AddDevice(sdgtest.EchoDevice())
	g := dial(t, fake)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := g.Connect(ctx, sdg.PeerID(peerID), "framedump"); !errors.Is(err, sdg.ErrPeerTimeout) {
		t.Errorf("err = %v, want ErrPeerTimeout", err)
	}
}

func TestConnectToleratesRelayHoldFrames(t *testing.T) {
	fake := startGrid(t)
	fake.HoldFrames = 3
	peerID, _ := fake.AddDevice(sdgtest.EchoDevice())
	g := dial(t, fake)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p, err := g.Connect(ctx, sdg.PeerID(peerID), "framedump")
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer p.Close()

	if err := p.Send(ctx, []byte("hi")); err != nil {
		t.Fatal(err)
	}
	if got, err := p.Recv(ctx); err != nil || string(got) != "hi" {
		t.Errorf("Recv = %q, %v", got, err)
	}
}

// TestConnectWrongKey covers a grid that joins us to a device other than the
// one we asked for. The client must notice, because the peer id is the only
// thing that says this is our frame.
func TestConnectWrongKey(t *testing.T) {
	fake := startGrid(t)
	wanted, err := fake.AddDevice(sdgtest.EchoDevice())
	if err != nil {
		t.Fatal(err)
	}
	other, err := fake.AddDevice(sdgtest.EchoDevice())
	if err != nil {
		t.Fatal(err)
	}
	fake.MisrouteTo = &other
	g := dial(t, fake)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := g.Connect(ctx, sdg.PeerID(wanted), "framedump"); !errors.Is(err, sdg.ErrKeyMismatch) {
		t.Errorf("err = %v, want ErrKeyMismatch", err)
	}
}

func TestGridCloseFailsPendingWork(t *testing.T) {
	fake := startGrid(t)
	g := dial(t, fake)

	_ = g.Close()
	select {
	case <-g.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("Done was not closed")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var id sdg.PeerID
	if _, err := g.Connect(ctx, id, "framedump"); !errors.Is(err, sdg.ErrClosed) {
		t.Errorf("err = %v, want ErrClosed", err)
	}
}

func TestPeerOutlivesGrid(t *testing.T) {
	fake := startGrid(t)
	peerID, _ := fake.AddDevice(sdgtest.EchoDevice())
	g := dial(t, fake)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p, err := g.Connect(ctx, sdg.PeerID(peerID), "framedump")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// The grid arranges connections; it does not carry them. Closing it must
	// leave an established peer connection working.
	_ = g.Close()

	if err := p.Send(ctx, []byte("still here")); err != nil {
		t.Fatalf("Send after closing the grid: %v", err)
	}
	got, err := p.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv after closing the grid: %v", err)
	}
	if string(got) != "still here" {
		t.Errorf("Recv = %q", got)
	}
}

func TestConcurrentConnects(t *testing.T) {
	fake := startGrid(t)
	var ids []sdg.PeerID
	for range 4 {
		id, err := fake.AddDevice(sdgtest.EchoDevice())
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, sdg.PeerID(id))
	}
	g := dial(t, fake)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, err := g.Connect(ctx, id, "framedump")
			if err != nil {
				t.Errorf("Connect %s: %v", id, err)
				return
			}
			defer p.Close()
			if err := p.Send(ctx, []byte(id.String())); err != nil {
				t.Errorf("Send: %v", err)
				return
			}
			got, err := p.Recv(ctx)
			if err != nil {
				t.Errorf("Recv: %v", err)
				return
			}
			if string(got) != id.String() {
				t.Errorf("wrong echo for %s", id)
			}
		}()
	}
	wg.Wait()
}

// TestRecvDeliversMessagesSentBeforeClose covers the race between a message
// arriving and the connection ending: both become ready at once, and the
// message must still be delivered rather than replaced by a closed error.
func TestRecvDeliversMessagesSentBeforeClose(t *testing.T) {
	fake := startGrid(t)
	peerID, err := fake.AddDevice(func(tun *sdgtest.Tunnel) {
		if _, err := tun.Recv(); err != nil {
			return
		}
		// Answer and hang up immediately.
		_ = tun.Send([]byte("last words"))
	})
	if err != nil {
		t.Fatal(err)
	}
	g := dial(t, fake)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p, err := g.Connect(ctx, sdg.PeerID(peerID), "framedump")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	if err := p.Send(ctx, []byte("anything")); err != nil {
		t.Fatal(err)
	}
	got, err := p.Recv(ctx)
	if err != nil {
		t.Fatalf("Recv: %v", err)
	}
	if string(got) != "last words" {
		t.Errorf("Recv = %q, want the message sent before the connection ended", got)
	}
}

// TestConnectReportsTheGridHangingUp covers a grid that goes while a call is
// waiting for its answer. The error must say the grid went, so a caller can
// tell that from the frame not answering, and still carry why it went.
func TestConnectReportsTheGridHangingUp(t *testing.T) {
	fake := startGrid(t)
	peerID, _ := fake.AddDevice(sdgtest.EchoDevice())
	g := dial(t, fake)

	fake.SetDropCalls(1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := g.Connect(ctx, sdg.PeerID(peerID), "framedump")
	if !errors.Is(err, sdg.ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
	if cause := g.Err(); cause == nil || !errors.Is(err, cause) {
		t.Errorf("err = %v does not carry the cause %v", err, cause)
	}
}

// TestConnectToASilentPeerIsNotAGridLoss covers the grid hanging up while the
// relay waits on a device that never answers. The relay is a socket of its
// own, so the failure is the device's, not the grid's.
func TestConnectToASilentPeerIsNotAGridLoss(t *testing.T) {
	fake := startGrid(t)
	peerID, _ := fake.AddDevice(sdgtest.EchoDevice())
	g := dial(t, fake)

	fake.SetUnanswered(1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := g.Connect(ctx, sdg.PeerID(peerID), "framedump")
	if !errors.Is(err, sdg.ErrPeerTimeout) || errors.Is(err, sdg.ErrClosed) {
		t.Errorf("err = %v, want ErrPeerTimeout and not ErrClosed", err)
	}
}

// TestDialLogsInToOneServer checks that racing the grid's servers logs this
// client in to one of them only.
func TestDialLogsInToOneServer(t *testing.T) {
	var fakes []*sdgtest.Grid
	var servers []sdg.Endpoint
	for range 5 {
		fake := startGrid(t)
		fakes = append(fakes, fake)
		servers = append(servers, endpoints(fake)...)
	}
	id, err := sdg.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	g, err := sdg.Dial(ctx, servers, id, testOptions())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer g.Close()

	// A losing login still under way would land within a moment.
	time.Sleep(100 * time.Millisecond)
	logins := 0
	for _, fake := range fakes {
		logins += fake.Dials()
	}
	if logins != 1 {
		t.Errorf("Dial logged in to %d servers, want 1", logins)
	}
}

// stubServer identifies itself with key and then lets the login fail, by saying
// nothing more or by hanging up. began is closed once a login has started.
func stubServer(t *testing.T, key sdgtest.Key, stall bool) (ep sdg.Endpoint, began chan struct{}) {
	began = make(chan struct{})
	var once sync.Once
	ep = listen(t, func(nc net.Conn) {
		if _, err := readRawFrame(nc); err != nil { // TELL
			return
		}
		body := append([]byte("\xf0\x9f\x90\x9fWELC"), key[:]...)
		_, _ = nc.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(body))), body...))
		if _, err := readRawFrame(nc); err != nil { // HELO
			return
		}
		once.Do(func() { close(began) })
		if stall {
			_, _ = io.Copy(io.Discard, nc) // until the client gives up
		}
	})
	return ep, began
}

// TestDialFallsBackWhenLoginFails covers a server that identifies itself and
// then fails the login. The good server is held back until that login has
// begun, so the bad one is always the first candidate.
func TestDialFallsBackWhenLoginFails(t *testing.T) {
	for name, stall := range map[string]bool{"hangs up": false, "stalls": true} {
		t.Run(name, func(t *testing.T) {
			fake := startGrid(t)
			bad, began := stubServer(t, fake.Long.Public, stall)
			good := listen(t, func(nc net.Conn) {
				select {
				case <-began:
					relay(nc, fake.Addr(), 0)
				case <-t.Context().Done():
				}
			})
			opt := testOptions()
			opt.LoginStepTimeout = 200 * time.Millisecond
			dialAll(t, opt, bad, good)
		})
	}
}

// TestDialRedialsAServerKeptWaiting covers a fallback server that gave up on
// its half-open connection while another server's login was stalling.
func TestDialRedialsAServerKeptWaiting(t *testing.T) {
	fake := startGrid(t)
	bad, began := stubServer(t, fake.Long.Public, true)
	var conns atomic.Int32
	good := listen(t, func(nc net.Conn) {
		select {
		case <-began:
		case <-t.Context().Done():
			return
		}
		if conns.Add(1) == 1 {
			time.AfterFunc(100*time.Millisecond, func() { _ = nc.Close() })
		}
		relay(nc, fake.Addr(), 0)
	})
	opt := testOptions()
	opt.LoginStepTimeout = 300 * time.Millisecond
	dialAll(t, opt, bad, good)
	if n := conns.Load(); n != 2 {
		t.Errorf("the waiting server was dialled %d times, want 2", n)
	}
}

// TestDialGivesUpOnAQuietRedial covers a waiting server that says nothing when
// it is dialled again: it may not hold up the next one either.
func TestDialGivesUpOnAQuietRedial(t *testing.T) {
	fake := startGrid(t)
	bad, began := stubServer(t, fake.Long.Public, true)
	redialled := make(chan struct{})
	var conns atomic.Int32
	quiet := listen(t, func(nc net.Conn) {
		select {
		case <-began:
		case <-t.Context().Done():
			return
		}
		switch conns.Add(1) {
		case 1:
			relay(nc, fake.Addr(), 0)
		case 2:
			close(redialled)
			_, _ = io.Copy(io.Discard, nc)
		}
	})
	good := listen(t, func(nc net.Conn) {
		select {
		case <-redialled:
			relay(nc, fake.Addr(), 0)
		case <-t.Context().Done():
		}
	})
	opt := testOptions()
	opt.LoginStepTimeout = 300 * time.Millisecond
	dialAll(t, opt, bad, quiet, good)
}

// TestDialOverASlowLink checks that the shorter login timeout applies to each
// step: a login that takes longer than it in all, but keeps moving, gets
// through even when no other server ever answers.
func TestDialOverASlowLink(t *testing.T) {
	fake := startGrid(t)
	slow := listen(t, func(nc net.Conn) { relay(nc, fake.Addr(), 100*time.Millisecond) })
	mute := listen(t, func(nc net.Conn) { _, _ = io.Copy(io.Discard, nc) })
	opt := testOptions()
	opt.LoginStepTimeout = 350 * time.Millisecond // a login is four round trips of 200ms
	dialAll(t, opt, slow, mute)
}

// dialAll dials the given servers with a new identity and expects to get in.
func dialAll(t *testing.T, opt *sdg.Options, servers ...sdg.Endpoint) {
	t.Helper()
	id, err := sdg.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	g, err := sdg.Dial(ctx, servers, id, opt)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	_ = g.Close()
}

// relay joins nc to the server at addr, holding everything back by delay in
// each direction.
func relay(nc net.Conn, addr string, delay time.Duration) {
	up, err := net.Dial("tcp", addr)
	if err != nil {
		return
	}
	defer up.Close()
	pump := func(dst, src net.Conn) {
		buf := make([]byte, 4096)
		for {
			n, err := src.Read(buf)
			time.Sleep(delay)
			if n > 0 {
				if _, err := dst.Write(buf[:n]); err != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}
	go func() { pump(up, nc); _ = up.Close() }()
	pump(nc, up)
}

// listen serves every connection to a loopback port with handle.
func listen(t *testing.T, handle func(net.Conn)) sdg.Endpoint {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer nc.Close()
				handle(nc)
			}()
		}
	}()
	addr := ln.Addr().(*net.TCPAddr)
	return sdg.Endpoint{Host: addr.IP.String(), Port: addr.Port}
}

func readRawFrame(r io.Reader) ([]byte, error) {
	var n [2]byte
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return nil, err
	}
	body := make([]byte, binary.BigEndian.Uint16(n[:]))
	_, err := io.ReadFull(r, body)
	return body, err
}

// TestCallOnALostGridSaysWhy checks that asking a grid connection that has
// already gone reports both that it is closed and what closed it.
func TestCallOnALostGridSaysWhy(t *testing.T) {
	fake := startGrid(t)
	peerID, _ := fake.AddDevice(sdgtest.EchoDevice())
	g := dial(t, fake)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	fake.SetDropCalls(1)
	_, _ = g.Connect(ctx, sdg.PeerID(peerID), "framedump")
	select {
	case <-g.Done():
	case <-ctx.Done():
		t.Fatal("the grid connection never ended")
	}
	_, err := g.Connect(ctx, sdg.PeerID(peerID), "framedump")
	if cause := g.Err(); cause == nil || !errors.Is(err, sdg.ErrClosed) || !errors.Is(err, cause) {
		t.Errorf("err = %v, want ErrClosed carrying the cause %v", err, cause)
	}
}
