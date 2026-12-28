// Package mdns is the discovery adapter that finds nodes on the local network
// with multicast DNS (RFC 6762) and the records of DNS-SD (RFC 6763).
//
// A query leaves from a port of its own, and each node answers the asker alone.
// Nobody signs these messages: an answer is only a reason to connect.
package mdns

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"golang.org/x/net/ipv4"

	"github.com/rrambul/shardwave/internal/peer"
)

const (
	group       = "224.0.0.251:5353"
	window      = time.Second // for the answers to a query
	maxFound    = 64          // addresses per query, so that a flood of answers has an end
	readBackoff = 50 * time.Millisecond
)

// packetConn is the part of *net.UDPConn that tests replace.
type packetConn interface {
	ReadFromUDPAddrPort(b []byte) (int, netip.AddrPort, error)
	WriteToUDPAddrPort(b []byte, to netip.AddrPort) (int, error)
	Close() error
}

// Discovery implements transport.Discovery.
type Discovery struct {
	self peer.ID
	ask  func(ctx context.Context, query []byte) (packetConn, error) // the answers arrive on the result
}

// New returns a Discovery that finds every node but self.
func New(self peer.ID) *Discovery {
	return &Discovery{self: self, ask: multicast}
}

// Peers asks the local network and returns the addresses of the nodes that
// answer within a second.
func (d *Discovery) Peers(ctx context.Context) ([]string, error) {
	query, err := packQuery()
	if err != nil {
		return nil, fmt.Errorf("discovery/mdns: %w", err)
	}
	conn, err := d.ask(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("discovery/mdns: %w", err)
	}
	open, cancel := context.WithTimeout(ctx, window)
	defer cancel()
	context.AfterFunc(open, func() { _ = conn.Close() }) // ends the read; nothing is left to lose

	var found []string
	buf := make([]byte, maxMessage+1) // a longer message shows as longer than maxMessage
	for len(found) < maxFound {
		n, from, err := conn.ReadFromUDPAddrPort(buf)
		if errors.Is(err, net.ErrClosed) {
			break
		}
		if err != nil {
			time.Sleep(readBackoff) // Windows reports datagrams that are too long, for one
			continue
		}
		id, addr, err := parseAnswer(buf[:n])
		// A node may only announce the machine it runs on. Otherwise one answer
		// could make every node dial an address of the sender's choice.
		if err != nil || id == d.self || addr.Addr() != from.Addr() || !onLink(from.Addr()) {
			continue
		}
		if !slices.Contains(found, addr.String()) {
			found = append(found, addr.String())
		}
	}
	return found, ctx.Err()
}

// Responder answers the queries of other nodes.
type Responder struct {
	conn packetConn
	self peer.ID
	addr netip.AddrPort
	done chan struct{}
	stop sync.Once
	wg   sync.WaitGroup
}

// Announce makes the node self, which listens on addr, known to those who ask,
// until Close. If addr has no particular IP, each asker is told the one that
// faces it.
func Announce(ctx context.Context, self peer.ID, addr netip.AddrPort) (*Responder, error) {
	if ip := addr.Addr().Unmap(); !ip.Is4() && !ip.IsUnspecified() {
		return nil, fmt.Errorf("discovery/mdns: %v is not an IPv4 address", ip)
	}
	conn, err := open(ctx, group, func(c *net.UDPConn, ifi *net.Interface) error {
		return ipv4.NewPacketConn(c).JoinGroup(ifi, net.UDPAddrFromAddrPort(netip.MustParseAddrPort(group)))
	})
	if err != nil {
		return nil, fmt.Errorf("discovery/mdns: %w", err)
	}
	return respond(conn, self, addr), nil
}

func respond(conn packetConn, self peer.ID, addr netip.AddrPort) *Responder {
	r := &Responder{conn: conn, self: self, addr: addr, done: make(chan struct{})}
	r.wg.Go(r.serve)
	return r
}

// Close stops answering.
func (r *Responder) Close() error {
	var err error
	r.stop.Do(func() {
		close(r.done)
		err = r.conn.Close()
	})
	r.wg.Wait()
	return err
}

func (r *Responder) serve() {
	buf := make([]byte, maxMessage+1)
	for {
		n, from, err := r.conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			// Windows also reports that an earlier asker has gone.
			select {
			case <-time.After(readBackoff):
				continue
			case <-r.done:
				return
			}
		}
		// Most queries are for other services, and whoever gets no answer asks again.
		_ = r.answer(buf[:n], from)
	}
}

func (r *Responder) answer(msg []byte, from netip.AddrPort) error {
	queryID, question, err := parseQuery(msg)
	if err != nil {
		return err
	}
	if !onLink(from.Addr()) {
		return errors.New("asker is not on a local network")
	}
	addr := r.addr
	if addr.Addr().IsUnspecified() {
		ip, err := facing(from)
		if err != nil {
			return err
		}
		addr = netip.AddrPortFrom(ip, addr.Port())
	}
	m, err := packAnswer(queryID, question, r.self, addr)
	if err != nil {
		return err
	}
	_, err = r.conn.WriteToUDPAddrPort(m, from)
	return err
}

// facing returns the address of this machine that packets to addr come from.
func facing(addr netip.AddrPort) (netip.Addr, error) {
	c, err := net.DialUDP("udp4", nil, net.UDPAddrFromAddrPort(addr)) // sends nothing
	if err != nil {
		return netip.Addr{}, err
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).AddrPort().Addr().Unmap(), nil
}

// onLink reports whether ip is in a network that this machine is in.
func onLink(ip netip.Addr) bool {
	addrs, err := net.InterfaceAddrs()
	return err == nil && slices.ContainsFunc(addrs, func(a net.Addr) bool {
		n, ok := a.(*net.IPNet)
		return ok && n.Contains(ip.AsSlice())
	})
}

func multicast(ctx context.Context, msg []byte) (packetConn, error) {
	return open(ctx, "0.0.0.0:0", func(c *net.UDPConn, ifi *net.Interface) error {
		if err := ipv4.NewPacketConn(c).SetMulticastInterface(ifi); err != nil {
			return err
		}
		_, err := c.WriteToUDPAddrPort(msg, netip.MustParseAddrPort(group))
		return err
	})
}

// open returns a socket on addr after calling use for each interface to a local
// network. It fails if use never succeeds: a machine has many interfaces that
// lead nowhere.
func open(ctx context.Context, addr string, use func(*net.UDPConn, *net.Interface) error) (*net.UDPConn, error) {
	interfaces, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	pc, err := lc.ListenPacket(ctx, "udp4", addr) // shares the port if addr is a multicast group
	if err != nil {
		return nil, err
	}
	conn := pc.(*net.UDPConn)
	errs := []error{errors.New("no interface can use multicast")}
	used := false
	for _, ifi := range interfaces {
		if !isLocal(ifi.Flags) {
			continue
		}
		if err := use(conn, &ifi); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", ifi.Name, err))
			continue
		}
		used = true
	}
	if !used {
		_ = conn.Close() // never used
		return nil, errors.Join(errs...)
	}
	return conn, nil
}

// isLocal rules out VPNs, which are point to point, and the loopback, whose
// address means another machine to everybody else.
func isLocal(f net.Flags) bool {
	const want = net.FlagUp | net.FlagMulticast
	return f&(want|net.FlagLoopback|net.FlagPointToPoint) == want
}
