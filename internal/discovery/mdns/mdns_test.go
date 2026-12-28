package mdns

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rrambul/shardwave/internal/peer"
	"github.com/rrambul/shardwave/internal/transport"
)

type packet struct {
	data []byte
	from netip.AddrPort
	err  error
}

// fakeConn is a packetConn in memory.
type fakeConn struct {
	in     chan packet
	out    func(b []byte, to netip.AddrPort)
	closed chan struct{}
	once   sync.Once
}

func newFakeConn(out func([]byte, netip.AddrPort)) *fakeConn {
	return &fakeConn{in: make(chan packet, 256), out: out, closed: make(chan struct{})}
}

func (c *fakeConn) ReadFromUDPAddrPort(b []byte) (int, netip.AddrPort, error) {
	select {
	case p := <-c.in:
		return copy(b, p.data), p.from, p.err
	case <-c.closed:
		return 0, netip.AddrPort{}, net.ErrClosed
	}
}

func (c *fakeConn) WriteToUDPAddrPort(b []byte, to netip.AddrPort) (int, error) {
	c.out(slices.Clone(b), to)
	return len(b), nil
}

func (c *fakeConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

var (
	asker     = netip.MustParseAddrPort("127.0.0.1:50000")
	responder = netip.MustParseAddrPort("127.0.0.1:5353")
	stranger  = netip.MustParseAddrPort("192.0.2.1:5353") // reserved for documentation, so on no local network
)

// asking returns a Discovery for alice whose query gets packets as answers.
func asking(packets ...packet) (*Discovery, *fakeConn) {
	conn := newFakeConn(nil)
	d := New(alice)
	d.ask = func(context.Context, []byte) (packetConn, error) {
		for _, p := range packets {
			conn.in <- p
		}
		return conn, nil
	}
	return d, conn
}

func TestNodesFindEachOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		answers := newFakeConn(nil)
		nodes := []struct {
			id   peer.ID
			addr string
		}{
			{alice, "0.0.0.0:7001"},
			{bob, "[::]:7002"},
			{peer.ID{0xca}, "127.0.0.1:7003"},
		}
		queries := make([]*fakeConn, 0, len(nodes))
		for _, self := range nodes {
			conn := newFakeConn(func(b []byte, to netip.AddrPort) {
				if to != asker {
					t.Errorf("answer went to %v, want %v", to, asker)
				}
				answers.in <- packet{data: b, from: responder}
			})
			r := respond(conn, self.id, netip.MustParseAddrPort(self.addr))
			defer func() {
				if err := errors.Join(r.Close(), r.Close()); err != nil {
					t.Errorf("Close() = %v", err)
				}
			}()
			queries = append(queries, conn)
		}
		// What comes before the query must not stop anybody from answering it.
		for _, conn := range queries {
			conn.in <- packet{err: errors.New("the last asker is gone")}
			conn.in <- packet{data: []byte("noise"), from: asker}
		}

		d := New(alice)
		d.ask = func(_ context.Context, query []byte) (packetConn, error) {
			for _, conn := range queries {
				conn.in <- packet{data: query, from: asker}
			}
			return answers, nil
		}
		var port transport.Discovery = d
		began := time.Now()
		got, err := port.Peers(t.Context())
		slices.Sort(got)
		if want := []string{"127.0.0.1:7002", "127.0.0.1:7003"}; err != nil || !slices.Equal(got, want) {
			t.Errorf("Peers() = %q, %v, want %q without alice herself", got, err, want)
		}
		if took := time.Since(began); took != window {
			t.Errorf("Peers() took %v, want %v", took, window)
		}
	})
}

func TestStrangersGetNoAnswer(t *testing.T) {
	conn := newFakeConn(func(_ []byte, to netip.AddrPort) { t.Errorf("answered %v", to) })
	r := &Responder{conn: conn, self: bob, addr: netip.MustParseAddrPort("0.0.0.0:7001")}
	if err := r.answer(validQuery(t), stranger); err == nil {
		t.Error("answer() to another network: no error")
	}
}

func TestAnnounceNeedsIPv4(t *testing.T) {
	if _, err := Announce(t.Context(), bob, netip.MustParseAddrPort("[2001:db8::1]:7001")); err == nil {
		t.Error("Announce() of an IPv6 address: no error")
	}
}

func TestPeersIgnores(t *testing.T) {
	good := packet{data: answerFrom(t, bob, "127.0.0.1:7002", nil), from: responder}
	tests := map[string]packet{
		"a failed read":                  {err: errors.New("message too long")},
		"noise":                          {data: []byte("noise"), from: responder},
		"a repeated answer":              good,
		"ourselves":                      {data: answerFrom(t, alice, "127.0.0.1:7001", nil), from: responder},
		"the address of a third machine": {data: answerFrom(t, bob, "192.0.2.9:22", nil), from: responder},
		"a machine that is not on a local network": {data: answerFrom(t, bob, "192.0.2.1:7001", nil), from: stranger},
		"a long message": {data: append(answerFrom(t, bob, "127.0.0.1:9", nil), make([]byte, maxMessage)...), from: responder},
	}
	for name, bad := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, _ := asking(bad, good)
				got, err := d.Peers(t.Context())
				if want := []string{"127.0.0.1:7002"}; err != nil || !slices.Equal(got, want) {
					t.Errorf("Peers() = %q, %v, want %q", got, err, want)
				}
			})
		})
	}
}

func TestPeersIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		flood := make([]packet, 0, 2*maxFound)
		for i := range cap(flood) {
			flood = append(flood, packet{data: answerFrom(t, bob, fmt.Sprintf("127.0.0.1:%d", 1+i), nil), from: responder})
		}
		d, conn := asking(flood...)
		got, err := d.Peers(t.Context())
		if err != nil || len(got) != maxFound {
			t.Errorf("Peers() found %d, %v, want %d", len(got), err, maxFound)
		}
		<-conn.closed
	})
}

func TestPeersStopsWithContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		d, _ := asking()
		began := time.Now()
		time.AfterFunc(window/2, cancel)
		if _, err := d.Peers(ctx); !errors.Is(err, context.Canceled) || time.Since(began) != window/2 {
			t.Errorf("Peers() = %v after %v, want context.Canceled at once", err, time.Since(began))
		}
	})
}

func TestPeersWithoutNetwork(t *testing.T) {
	down := errors.New("network is down")
	d := New(alice)
	d.ask = func(context.Context, []byte) (packetConn, error) { return nil, down }
	if _, err := d.Peers(t.Context()); !errors.Is(err, down) {
		t.Errorf("Peers() = %v, want %v", err, down)
	}
}

func TestOpen(t *testing.T) {
	refused := errors.New("refused")
	var socket *net.UDPConn
	_, err := open(t.Context(), "127.0.0.1:0", func(c *net.UDPConn, _ *net.Interface) error {
		socket = c
		return refused
	})
	if err == nil {
		t.Error("open() without a usable interface: no error")
	}
	if socket == nil {
		t.Skip("this machine has no local network")
	}
	if !errors.Is(err, refused) {
		t.Errorf("open() = %v, want the reason", err)
	}
	if _, err := socket.Write(nil); !errors.Is(err, net.ErrClosed) {
		t.Errorf("the socket still works after a failure: %v", err)
	}

	first := true
	conn, err := open(t.Context(), "127.0.0.1:0", func(_ *net.UDPConn, ifi *net.Interface) error {
		if !isLocal(ifi.Flags) {
			t.Errorf("open() uses %s, which is %v", ifi.Name, ifi.Flags)
		}
		if first {
			first = false
			return nil
		}
		return refused
	})
	if err != nil {
		t.Fatalf("open() = %v although one interface works", err)
	}
	if err := conn.Close(); err != nil {
		t.Error(err)
	}
	if _, err := open(t.Context(), "192.0.2.1:0", nil); err == nil {
		t.Error("open() on the address of another machine: no error")
	}
}

func TestIsLocal(t *testing.T) {
	const lan = net.FlagUp | net.FlagBroadcast | net.FlagMulticast
	tests := map[string]struct {
		flags net.Flags
		want  bool
	}{
		"LAN":          {lan, true},
		"down":         {lan &^ net.FlagUp, false},
		"no multicast": {lan &^ net.FlagMulticast, false},
		"loopback":     {net.FlagUp | net.FlagMulticast | net.FlagLoopback, false},
		"VPN":          {net.FlagUp | net.FlagMulticast | net.FlagPointToPoint, false},
	}
	for name, tt := range tests {
		if got := isLocal(tt.flags); got != tt.want {
			t.Errorf("isLocal(%s) = %t, want %t", name, got, tt.want)
		}
	}
}
