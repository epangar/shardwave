package node

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/peer"
	"github.com/rrambul/shardwave/internal/protocol"
	"github.com/rrambul/shardwave/internal/transport"
)

// network connects fakeTransports by address, in memory.
type network struct {
	mu       sync.Mutex
	hosts    map[string]*fakeTransport
	lastConn uint64
}

func newNetwork() *network { return &network{hosts: make(map[string]*fakeTransport)} }

// link is one end of a connection.
type link struct {
	to   *fakeTransport
	conn uint64
}

type fakeTransport struct {
	net    *network
	id     peer.ID
	inbox  chan transport.Message
	events chan transport.PeerEvent
	closed chan struct{}

	links map[peer.ID]link // guarded by net.mu

	// Hooks to make a call fail or block; nil means normal behavior.
	connect  func(ctx context.Context, addr string) error
	send     func(ctx context.Context) error
	closeErr error
}

func id(b byte) peer.ID { return peer.ID{b} }

// host adds a transport. With no event buffer, the transport blocks until its
// owner takes the event, as an adapter may.
func (nw *network) host(b byte, eventBuffer int) *fakeTransport {
	return &fakeTransport{
		net:    nw,
		id:     id(b),
		inbox:  make(chan transport.Message, 4096),
		events: make(chan transport.PeerEvent, eventBuffer),
		closed: make(chan struct{}),
		links:  make(map[peer.ID]link),
	}
}

// listen adds a transport without event buffer that accepts peers on addr.
func (nw *network) listen(t *testing.T, b byte, addr string) *fakeTransport {
	t.Helper()
	f := nw.host(b, 0)
	if err := f.Listen(t.Context(), addr); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *fakeTransport) Listen(_ context.Context, addr string) error {
	f.net.mu.Lock()
	defer f.net.mu.Unlock()
	if _, ok := f.net.hosts[addr]; ok {
		return errors.New("address in use")
	}
	f.net.hosts[addr] = f
	return nil
}

func (f *fakeTransport) Connect(ctx context.Context, addr string) (peer.ID, error) {
	if f.connect != nil {
		if err := f.connect(ctx, addr); err != nil {
			return peer.ID{}, err
		}
	}
	select {
	case <-f.closed:
		return peer.ID{}, transport.ErrClosed
	default:
	}
	f.net.mu.Lock()
	to, ok := f.net.hosts[addr]
	f.net.lastConn++
	conn := f.net.lastConn
	if ok {
		f.links[to.id] = link{to, conn}
		to.links[f.id] = link{f, conn}
	}
	f.net.mu.Unlock()
	if !ok {
		return peer.ID{}, errors.New("connection refused")
	}
	f.emit(transport.PeerEvent{Type: transport.Connected, Peer: to.id, Conn: conn})
	to.emit(transport.PeerEvent{Type: transport.Connected, Peer: f.id, Conn: conn})
	return to.id, nil
}

func (f *fakeTransport) emit(ev transport.PeerEvent) {
	select {
	case f.events <- ev:
	case <-f.closed:
	}
}

func (f *fakeTransport) disconnect(to *fakeTransport) {
	f.net.mu.Lock()
	l, ok := f.links[to.id]
	delete(f.links, to.id)
	delete(to.links, f.id)
	f.net.mu.Unlock()
	if ok {
		f.emit(transport.PeerEvent{Type: transport.Disconnected, Peer: to.id, Conn: l.conn})
		to.emit(transport.PeerEvent{Type: transport.Disconnected, Peer: f.id, Conn: l.conn})
	}
}

func (f *fakeTransport) Send(ctx context.Context, to peer.ID, payload []byte) error {
	if f.send != nil {
		if err := f.send(ctx); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	f.net.mu.Lock()
	l, ok := f.links[to]
	f.net.mu.Unlock()
	if !ok {
		return transport.ErrNotConnected
	}
	select {
	case l.to.inbox <- transport.Message{From: f.id, Conn: l.conn, Payload: payload}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *fakeTransport) Recv(ctx context.Context) (transport.Message, error) {
	select {
	case m := <-f.inbox:
		return m, nil
	case <-f.closed:
		return transport.Message{}, transport.ErrClosed
	case <-ctx.Done():
		return transport.Message{}, ctx.Err()
	}
}

func (f *fakeTransport) Events() <-chan transport.PeerEvent { return f.events }

func (f *fakeTransport) Close() error {
	f.net.mu.Lock()
	maps.DeleteFunc(f.net.hosts, func(_ string, host *fakeTransport) bool { return host == f })
	links := make([]*fakeTransport, 0, len(f.links))
	for _, l := range f.links {
		links = append(links, l.to)
	}
	f.net.mu.Unlock()
	for _, l := range links {
		f.disconnect(l)
	}
	close(f.closed)
	return f.closeErr
}

// post sends a message to a node as a peer that has no Node of its own.
func (f *fakeTransport) post(t *testing.T, to peer.ID, typ protocol.MsgType, m interface{ MarshalBinary() ([]byte, error) }) {
	t.Helper()
	if err := New(Config{Transport: f}).send(t.Context(), to, typ, m); err != nil {
		t.Fatalf("send %s: %v", typ, err)
	}
}

// request returns the ID of the next Execute sent to f.
func (f *fakeTransport) request(t *testing.T) uint64 {
	t.Helper()
	m, err := f.Recv(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	frame, err := protocol.ReadFrame(bytes.NewReader(m.Payload))
	if err != nil {
		t.Fatal(err)
	}
	var req protocol.Execute
	if err := req.UnmarshalBinary(frame.Payload); err != nil {
		t.Fatal(err)
	}
	return req.ID
}

// answer waits until the network is idle and returns the next message, which
// must be a Result or an Error.
func (f *fakeTransport) answer(t *testing.T) (uint64, error) {
	t.Helper()
	synctest.Wait()
	select {
	case m := <-f.inbox:
		return decodeAnswer(t, m.Payload)
	default:
		t.Fatal("no answer")
		return 0, nil
	}
}

func (f *fakeTransport) wantSilence(t *testing.T) {
	t.Helper()
	synctest.Wait()
	if n := len(f.inbox); n > 0 {
		t.Errorf("got %d messages, want none", n)
	}
}

// fakeExecutor records its calls. Without an execute hook it echoes the input.
type fakeExecutor struct {
	execute func(ctx context.Context, req executor.Request) (executor.Response, error)
	release func(ctx context.Context) error

	mu  sync.Mutex
	log []string
}

func (f *fakeExecutor) record(s string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log = append(f.log, s)
}

func (f *fakeExecutor) calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.log...)
}

func (f *fakeExecutor) Execute(ctx context.Context, req executor.Request) (executor.Response, error) {
	f.record("start " + string(req.Stage))
	defer f.record("end " + string(req.Stage))
	if f.execute != nil {
		return f.execute(ctx, req)
	}
	return executor.Response{Output: req.Input, Compute: 7}, nil
}

func (f *fakeExecutor) Release(ctx context.Context, s executor.Session) error {
	f.record("release " + string(s[:1]))
	if f.release != nil {
		return f.release(ctx)
	}
	return nil
}
