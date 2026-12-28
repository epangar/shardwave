// Package transport defines the ports that move messages between peers and
// find peers to talk to. Adapters live in subpackages.
package transport

import (
	"context"
	"errors"

	"github.com/rrambul/shardwave/internal/peer"
)

// Errors every Transport adapter returns.
var (
	ErrClosed       = errors.New("transport: closed")
	ErrNotConnected = errors.New("transport: peer is not connected")
)

// Transport exchanges whole messages with authenticated peers, addressed by
// ID. Each Connected event for a peer is followed by one Disconnected. When
// Recv returns a message or Connect returns, the Connected event of that
// connection is already available from Events.
type Transport interface {
	Listen(ctx context.Context, addr string) error
	Connect(ctx context.Context, addr string) (peer.ID, error)
	Send(ctx context.Context, to peer.ID, payload []byte) error
	Recv(ctx context.Context) (Message, error)
	Events() <-chan PeerEvent
	Close() error
}

// Message is what a peer sent. It can be received after the end of the
// connection it came on, and even after the peer has a new one.
type Message struct {
	From    peer.ID
	Conn    uint64 // as in the events of that connection
	Payload []byte
}

// Discovery finds addresses to hand to Transport.Connect. Peers returns those
// that it can find now, so later calls may return others.
type Discovery interface {
	Peers(ctx context.Context) ([]string, error)
}

// EventType is what happened to a peer.
type EventType uint8

// Event types.
const (
	Connected EventType = iota + 1
	Disconnected
)

// PeerEvent is a change in a peer's connection.
type PeerEvent struct {
	Type EventType
	Peer peer.ID
	Conn uint64 // tells the connections of a Transport apart; never 0
	Err  error  // why, for Disconnected; nil after a clean close
}
