// Package tcp is the hand-rolled TCP adapter for the transport port: an
// authenticated handshake, one connection per peer, and ping/pong liveness.
//
// Between two nodes, the one with the lower ID decides which connection
// lives: it keeps the first to finish the handshake and closes the rest. The
// other side treats a connection as live only once a frame arrives on it
// after the handshake, so the two never disagree.
//
// Nothing overtakes the events before it: once Recv returns a message, or
// Connect returns, the Connected event of that connection is ready in Events,
// or was taken already. Both wait if 256 events are unread. The exception is a
// connection that ends while Connect waits.
//
// A slow Recv consumer stops the reading of every connection once 16 messages
// wait. It is not mistaken for a dead peer, because pings leave from
// another goroutine, with two consequences: a peer whose write to us then
// makes no progress for its WriteTimeout disconnects, and the death of a
// silent peer goes unnoticed until the consumer catches up.
package tcp

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/rrambul/shardwave/internal/peer"
	"github.com/rrambul/shardwave/internal/transport"
)

const (
	inboxSize     = 16  // messages, each up to 16 MiB
	eventsSize    = 256 // events that outlive Close
	maxHandshakes = 64  // inbound, at once
	acceptBackoff = 50 * time.Millisecond
	hangUpGrace   = 50 * time.Millisecond // for a FIN that was sent before we looked
	lingerTimeout = time.Second           // for a peer to finish after our Close
)

var (
	errDuplicate  = errors.New("already connected to this peer")
	errRefused    = errors.New("peer closed the connection after the handshake")
	errSuperseded = errors.New("peer opened a new connection")
)

// Options tunes a Transport. Zero fields take the defaults.
type Options struct {
	PingInterval     time.Duration // default 2s
	MissedPings      int           // silent intervals before a peer is dead, default 3
	HandshakeTimeout time.Duration // bounds dialling and the handshake, default 5s
	WriteTimeout     time.Duration // longest write without progress, default 30s
}

func (o Options) withDefaults() Options {
	return Options{
		PingInterval:     cmp.Or(max(o.PingInterval, 0), 2*time.Second),
		MissedPings:      cmp.Or(max(o.MissedPings, 0), 3),
		HandshakeTimeout: cmp.Or(max(o.HandshakeTimeout, 0), 5*time.Second),
		WriteTimeout:     cmp.Or(max(o.WriteTimeout, 0), 30*time.Second),
	}
}

type queuedEvent struct {
	transport.PeerEvent
	ready chan struct{} // unless nil, closed once Events has the event
}

// Transport implements transport.Transport over TCP.
type Transport struct {
	id         *peer.Identity
	opts       Options
	inbox      chan transport.Message
	events     chan transport.PeerEvent
	wake       chan struct{} // cap 1: queue is not empty
	handshakes chan struct{} // semaphore
	done       chan struct{}
	closeOnce  sync.Once
	wg         sync.WaitGroup // Add only under mu while !closed

	mu         sync.Mutex
	closed     bool
	ln         net.Listener
	conns      map[peer.ID]*conn
	lastConn   uint64        // number of the newest entry of conns
	registered chan struct{} // closed and replaced when conns gains an entry
	queue      []queuedEvent
}

// New returns a Transport that authenticates as id. Close releases it.
func New(id *peer.Identity, opts Options) *Transport {
	t := &Transport{
		id:         id,
		opts:       opts.withDefaults(),
		inbox:      make(chan transport.Message, inboxSize),
		events:     make(chan transport.PeerEvent, eventsSize),
		wake:       make(chan struct{}, 1),
		handshakes: make(chan struct{}, maxHandshakes),
		done:       make(chan struct{}),
		conns:      make(map[peer.ID]*conn),
		registered: make(chan struct{}),
	}
	t.wg.Go(t.deliverEvents)
	return t
}

// Listen accepts peers on addr until Close. ctx bounds only the call.
func (t *Transport) Listen(ctx context.Context, addr string) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("transport/tcp: %w", err)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		abandon(ln)
		return transport.ErrClosed
	}
	if t.ln != nil {
		abandon(ln)
		return errors.New("transport/tcp: already listening")
	}
	t.ln = ln
	t.wg.Go(func() { t.accept(ln) })
	return nil
}

// Addr returns the listening address, or nil before Listen.
func (t *Transport) Addr() net.Addr {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ln == nil {
		return nil
	}
	return t.ln.Addr()
}

// abandon closes c. Whatever led here matters more than a failure to close.
func abandon(c io.Closer) { _ = c.Close() }

func (t *Transport) accept(ln net.Listener) {
	for {
		// The slot comes before Accept, so excess peers wait in the kernel's backlog.
		select {
		case t.handshakes <- struct{}{}:
		case <-t.done:
			return
		}
		nc, err := ln.Accept()
		if err != nil {
			<-t.handshakes
			select {
			case <-time.After(acceptBackoff): // out of file descriptors, most likely
				continue
			case <-t.done:
				return
			}
		}
		if !t.spawn(func() {
			defer func() { <-t.handshakes }()
			// A stranger's failed handshake is not our error, and there is no caller to tell.
			_ = t.welcome(nc)
		}) {
			abandon(nc)
			return
		}
	}
}

func (t *Transport) welcome(nc net.Conn) error {
	ctx, cancel, err := t.attempt(context.Background())
	if err != nil {
		abandon(nc)
		return err
	}
	defer cancel()
	_, err = t.establish(ctx, nc)
	return err
}

// Connect dials addr and returns the ID of the peer there. Reaching a peer
// that is already connected is a success and keeps the existing connection.
// While the peer holds on to a connection that we lost, Connect dials again,
// for as long as a peer with our Options takes to give that one up.
func (t *Transport) Connect(ctx context.Context, addr string) (peer.ID, error) {
	id, err := t.dial(ctx, addr)
	for range t.opts.MissedPings + 1 {
		if !errors.Is(err, errRefused) {
			break
		}
		// The connection that the peer kept may be one we are about to register.
		var connected bool
		if connected, err = t.awaitPeer(ctx, id, t.opts.PingInterval); connected || err != nil {
			break
		}
		id, err = t.dial(ctx, addr)
	}
	if err == nil {
		err = t.awaitAnnounced(ctx, id)
	}
	switch {
	case err == nil:
		return id, nil
	case errors.Is(err, transport.ErrClosed):
		return peer.ID{}, transport.ErrClosed
	default:
		return peer.ID{}, fmt.Errorf("transport/tcp: connect %s: %w", addr, err)
	}
}

func (t *Transport) dial(ctx context.Context, addr string) (peer.ID, error) {
	ctx, cancel, err := t.attempt(ctx)
	if err != nil {
		return peer.ID{}, err
	}
	defer cancel()

	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		}
		return peer.ID{}, err
	}
	id, err := t.establish(ctx, nc)
	if errors.Is(err, errDuplicate) {
		return id, nil
	}
	return id, err
}

// attempt derives the context of one handshake: it ends after
// HandshakeTimeout or, with cause ErrClosed, on Close.
func (t *Transport) attempt(parent context.Context) (context.Context, context.CancelFunc, error) {
	timed, cancelTimer := context.WithTimeout(parent, t.opts.HandshakeTimeout)
	ctx, cancelCause := context.WithCancelCause(timed)
	cancel := func() {
		cancelCause(nil)
		cancelTimer()
	}
	if !t.spawn(func() {
		select {
		case <-t.done:
			cancelCause(transport.ErrClosed)
		case <-ctx.Done():
		}
	}) {
		cancel()
		return nil, nil, transport.ErrClosed
	}
	return ctx, cancel, nil
}

// spawn runs f in a goroutine that Close waits for, unless t is closed.
func (t *Transport) spawn(f func()) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return false
	}
	t.wg.Go(f)
	return true
}

// establish takes ownership of nc: it ends up registered or closed.
func (t *Transport) establish(ctx context.Context, nc net.Conn) (peer.ID, error) {
	c := newConn(nc, t.opts.WriteTimeout)
	stop := onDone(ctx, func() { abandon(nc) })
	err := c.handshake(t.id)
	if err == nil && !t.decides(c.id) {
		err = c.awaitFirstFrame()
	}
	if stop() {
		err = context.Cause(ctx)
	}
	var rival *conn
	for err == nil {
		if rival, err = t.register(c, rival); err != nil || rival == nil {
			break
		}
		// Handshakes that finish together register in any order, so c can be
		// older than its rival. The peer has closed it then.
		err = c.checkOpen()
	}
	if err != nil {
		abandon(nc)
	}
	return c.id, err
}

// decides reports whether this node picks the connection to keep with id.
func (t *Transport) decides(id peer.ID) bool {
	self := t.id.ID()
	return bytes.Compare(self[:], id[:]) < 0
}

// register makes c the connection to its peer. If the peer decides, it returns
// the connection that c would replace instead, unless that is outlived.
func (t *Transport) register(c, outlived *conn) (rival *conn, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, transport.ErrClosed
	}
	if old := t.conns[c.id]; old != nil {
		if t.decides(c.id) {
			return nil, errDuplicate
		}
		if old != outlived {
			return old, nil
		}
		// The peer decides, and accepts a second connection only after
		// losing the first: old is dead even if we have not noticed.
		t.dropLocked(old, errSuperseded)
	}
	t.lastConn++
	c.number = t.lastConn
	t.conns[c.id] = c
	t.emitLocked(queuedEvent{transport.PeerEvent{Type: transport.Connected, Peer: c.id, Conn: c.number}, c.announced})
	close(t.registered)
	t.registered = make(chan struct{})

	c.in.timeout = t.opts.PingInterval * time.Duration(t.opts.MissedPings)
	t.wg.Go(func() {
		t.drop(c, c.readLoop(t.inbox))
		c.linger()
	})
	t.wg.Go(func() { t.drop(c, c.writeLoop(t.opts.PingInterval)) })
	return nil, nil
}

// awaitPeer reports whether id is connected within d.
func (t *Transport) awaitPeer(ctx context.Context, id peer.ID, d time.Duration) (bool, error) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	for {
		t.mu.Lock()
		c, registered := t.conns[id], t.registered
		t.mu.Unlock()
		if c != nil {
			return true, nil
		}
		select {
		case <-registered:
		case <-timer.C:
			return false, nil
		case <-ctx.Done():
			return false, context.Cause(ctx)
		case <-t.done:
			return false, transport.ErrClosed
		}
	}
}

// awaitAnnounced waits for the Connected event of the current connection to id
// to be ready in Events. It does not wait if that is lost again already.
func (t *Transport) awaitAnnounced(ctx context.Context, id peer.ID) error {
	for {
		t.mu.Lock()
		c, closed := t.conns[id], t.closed
		t.mu.Unlock()
		if closed {
			return transport.ErrClosed
		}
		if c == nil {
			return nil
		}
		select {
		case <-c.announced:
			return nil
		case <-c.done: // lost, or replaced by one with its own event
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

// drop ends c. Only the first call for a connection has an effect.
func (t *Transport) drop(c *conn, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conns[c.id] == c {
		t.dropLocked(c, err)
	}
}

func (t *Transport) dropLocked(c *conn, err error) {
	t.removeLocked(c, err)
	abandon(c.nc)
}

func (t *Transport) removeLocked(c *conn, err error) {
	delete(t.conns, c.id)
	c.err = err
	close(c.done)
	t.emitLocked(queuedEvent{PeerEvent: transport.PeerEvent{Type: transport.Disconnected, Peer: c.id, Conn: c.number, Err: err}})
}

// Send writes payload to a connected peer. It returns once the operating
// system has the whole message, which does not mean the peer does. If ctx ends
// first the message may still be delivered, and the connection stays usable.
func (t *Transport) Send(ctx context.Context, to peer.ID, payload []byte) error {
	t.mu.Lock()
	c, closed := t.conns[to], t.closed
	t.mu.Unlock()
	if closed {
		return transport.ErrClosed
	}
	if c == nil {
		return fmt.Errorf("%w: %s", transport.ErrNotConnected, to.Short())
	}
	err := c.send(ctx, payload)
	if errors.Is(err, transport.ErrNotConnected) {
		select {
		case <-t.done:
			return transport.ErrClosed
		default:
		}
	}
	return err
}

// Recv returns the next message from any peer. Messages that arrived before
// their sender disconnected are still delivered.
func (t *Transport) Recv(ctx context.Context) (transport.Message, error) {
	select {
	case <-t.done: // wins over messages still in the inbox
		return transport.Message{}, transport.ErrClosed
	default:
	}
	select {
	case m := <-t.inbox:
		return m, nil
	case <-ctx.Done():
		return transport.Message{}, ctx.Err()
	case <-t.done:
		return transport.Message{}, transport.ErrClosed
	}
}

// Events returns the channel of peer changes. Unread events queue without
// limit until Close, which keeps the oldest 256 readable and closes the channel.
func (t *Transport) Events() <-chan transport.PeerEvent { return t.events }

func (t *Transport) emitLocked(e queuedEvent) {
	t.queue = append(t.queue, e)
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

func (t *Transport) takeQueue() []queuedEvent {
	t.mu.Lock()
	defer t.mu.Unlock()
	q := t.queue
	t.queue = nil
	return q
}

func (t *Transport) deliverEvents() {
	defer close(t.events)
	var pending []queuedEvent
	for {
		var out chan<- transport.PeerEvent // nil, so never ready, when nothing is pending
		var next queuedEvent
		if len(pending) > 0 {
			out, next = t.events, pending[0]
		}
		select {
		case out <- next.PeerEvent:
			if next.ready != nil {
				close(next.ready)
			}
			pending = pending[1:]
		case <-t.wake:
			pending = append(pending, t.takeQueue()...)
		case <-t.done:
			for _, e := range append(pending, t.takeQueue()...) {
				select {
				case t.events <- e.PeerEvent:
				default: // nobody is reading, and Close must return
					return
				}
			}
			return
		}
	}
}

// Close disconnects every peer and returns once all goroutines have exited. It
// waits up to a second for the peers to close their side.
func (t *Transport) Close() error {
	t.closeOnce.Do(func() {
		t.mu.Lock()
		t.closed = true
		for _, c := range t.conns {
			t.removeLocked(c, nil)
			c.hangUp()
		}
		close(t.done)
		if t.ln != nil {
			abandon(t.ln)
		}
		t.mu.Unlock()
		t.wg.Wait()
	})
	return nil
}
