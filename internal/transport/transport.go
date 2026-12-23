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
	Recv(ctx context.Context) (from peer.ID, payload []byte, err error)
	Events() <-chan PeerEvent
	Close() error
}

// Discovery finds addresses to hand to Transport.Connect.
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
	Err  error // why, for Disconnected; nil after a clean close
}
