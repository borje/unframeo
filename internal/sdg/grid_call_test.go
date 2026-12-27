// SPDX-License-Identifier: GPL-3.0-or-later

package sdg

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/borje/unframeo/internal/sdg/control"
)

// hookConn is a connection whose writes only run a hook.
type hookConn struct {
	net.Conn
	onWrite func()
}

func (c *hookConn) Write(b []byte) (int, error) {
	c.onWrite()
	return len(b), nil
}

func (c *hookConn) Close() error { return nil }

// callWith makes one call on a grid where onWrite has run in full by the time
// the request is sent, so that whatever it did is waiting when call looks.
func callWith(onWrite func(*Grid)) (*control.PeerReply, error) {
	o := (*Options)(nil).withDefaults()
	g := &Grid{
		opt:     o,
		pending: make(map[uint32]chan *control.PeerReply),
		done:    make(chan struct{}),
	}
	nc := &hookConn{onWrite: func() { onWrite(g) }}
	g.c = newConn(nc, "grid", o.Logger, o.readLimit())
	return g.call(context.Background(), msgCallRemote, func(id uint32) proto.Message {
		return &control.ConnectToPeer{Id: proto.Uint32(id), PeerId: proto.String("peer"), Protocol: proto.String("test")}
	})
}

// A grid that answers and hangs up at once has still answered. With both
// waiting, a plain select would pick either, so this asks often enough that
// losing the reply cannot go unnoticed.
func TestCallKeepsAReplyThatBeatTheHangUp(t *testing.T) {
	for i := range 200 {
		reply, err := callWith(func(g *Grid) {
			g.deliver(&control.PeerReply{Id: proto.Uint32(0), Result: proto.Uint32(7)})
			g.shutdown(io.EOF)
		})
		if err != nil {
			t.Fatalf("call %d lost a reply that had arrived: %v", i, err)
		}
		if reply.GetResult() != 7 {
			t.Fatalf("call %d: result %d, want 7", i, reply.GetResult())
		}
	}
}

// Without a reply, the hang-up is the answer, and carries its cause.
func TestCallReportsAHangUpWithoutAReply(t *testing.T) {
	for range 200 {
		_, err := callWith(func(g *Grid) { g.shutdown(io.EOF) })
		if !errors.Is(err, ErrClosed) || !errors.Is(err, io.EOF) {
			t.Fatalf("err = %v, want ErrClosed with its cause", err)
		}
	}
}
