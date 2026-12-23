package node

import (
	"bytes"
	"context"
	"errors"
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
	mu    sync.Mutex
	hosts map[string]*fakeTransport
}

func newNetwork() *network { return &network{hosts: make(map[string]*fakeTransport)} }

type message struct {
	from    peer.ID
	payload []byte
}

type fakeTransport struct {
	net    *network
	id     peer.ID
	inbox  chan message
	events chan transport.PeerEvent
	closed chan struct{}

	links map[peer.ID]*fakeTransport // guarded by net.mu

	// Hooks to make a call fail or block; nil means normal behavior.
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
		inbox:  make(chan message, 4096),
		events: make(chan transport.PeerEvent, eventBuffer),
		closed: make(chan struct{}),
		links:  make(map[peer.ID]*fakeTransport),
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

func (f *fakeTransport) Connect(_ context.Context, addr string) (peer.ID, error) {
	f.net.mu.Lock()
	to, ok := f.net.hosts[addr]
	if ok {
		f.links[to.id] = to
		to.links[f.id] = f
	}
	f.net.mu.Unlock()
	if !ok {
		return peer.ID{}, errors.New("connection refused")
	}
	f.emit(transport.PeerEvent{Type: transport.Connected, Peer: to.id})
	to.emit(transport.PeerEvent{Type: transport.Connected, Peer: f.id})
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
	_, ok := f.links[to.id]
	delete(f.links, to.id)
	delete(to.links, f.id)
	f.net.mu.Unlock()
	if ok {
		f.emit(transport.PeerEvent{Type: transport.Disconnected, Peer: to.id})
		to.emit(transport.PeerEvent{Type: transport.Disconnected, Peer: f.id})
	}
}

func (f *fakeTransport) Send(ctx context.Context, to peer.ID, payload []byte) error {
	if f.send != nil {
		if err := f.send(ctx); err != nil {
			return err
		}
	}
	f.net.mu.Lock()
	peer, ok := f.links[to]
	f.net.mu.Unlock()
	if !ok {
		return transport.ErrNotConnected
	}
	select {
	case peer.inbox <- message{from: f.id, payload: payload}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *fakeTransport) Recv(ctx context.Context) (peer.ID, []byte, error) {
	select {
	case m := <-f.inbox:
		return m.from, m.payload, nil
	case <-f.closed:
		return peer.ID{}, nil, transport.ErrClosed
	case <-ctx.Done():
		return peer.ID{}, nil, ctx.Err()
	}
}

func (f *fakeTransport) Events() <-chan transport.PeerEvent { return f.events }

func (f *fakeTransport) Close() error {
	f.net.mu.Lock()
	links := make([]*fakeTransport, 0, len(f.links))
	for _, l := range f.links {
		links = append(links, l)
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
	_, payload, err := f.Recv(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	frame, err := protocol.ReadFrame(bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	var m protocol.Execute
	if err := m.UnmarshalBinary(frame.Payload); err != nil {
		t.Fatal(err)
	}
	return m.ID
}

// answer waits until the network is idle and returns the next message, which
// must be a Result or an Error.
func (f *fakeTransport) answer(t *testing.T) (uint64, error) {
	t.Helper()
	synctest.Wait()
	select {
	case m := <-f.inbox:
		return decodeAnswer(t, m.payload)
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
