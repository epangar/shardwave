package node

import (
	"context"
	"errors"
	"fmt"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/peer"
	"github.com/rrambul/shardwave/internal/protocol"
	"github.com/rrambul/shardwave/internal/transport"
)

// call is a request waiting for its answer from peer.
type call struct {
	peer   peer.ID
	answer chan outcome // buffered, so settling never blocks
}

type outcome struct {
	resp executor.Response
	err  error
}

type remote struct {
	node *Node
	id   peer.ID
}

// Remote returns an executor that runs stages on the peer id. Its calls are
// answered only while Run is running.
func (n *Node) Remote(id peer.ID) executor.Executor {
	return &remote{node: n, id: id}
}

// Execute implements executor.Executor.
func (r *remote) Execute(ctx context.Context, req executor.Request) (executor.Response, error) {
	resp, err := r.node.call(ctx, r.id, req)
	if err != nil {
		return executor.Response{}, fmt.Errorf("node: peer %s: %w", r.id.Short(), err)
	}
	return resp, nil
}

// Release implements executor.Executor.
func (r *remote) Release(ctx context.Context, s executor.Session) error {
	err := r.node.send(ctx, r.id, protocol.MsgRelease, &protocol.Release{Session: s})
	if errors.Is(err, transport.ErrNotConnected) {
		return nil // the peer released it when the connection ended
	}
	if err != nil {
		return fmt.Errorf("node: release on peer %s: %w", r.id.Short(), err)
	}
	return nil
}

func (n *Node) call(ctx context.Context, to peer.ID, req executor.Request) (executor.Response, error) {
	c := call{peer: to, answer: make(chan outcome, 1)}
	// Registered before the send, so a disconnect in between is not missed.
	n.mu.Lock()
	n.nextID++
	id := n.nextID
	n.pending[id] = c
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		delete(n.pending, id)
		n.mu.Unlock()
	}()

	m, err := req.Message(id)
	if err != nil {
		return executor.Response{}, err
	}
	if err := n.send(ctx, to, protocol.MsgExecute, m); err != nil {
		return executor.Response{}, err
	}
	select {
	case o := <-c.answer:
		return o.resp, o.err
	case <-ctx.Done():
		return executor.Response{}, ctx.Err()
	case <-n.done:
		return executor.Response{}, transport.ErrClosed
	}
}

// settle hands an answer to its caller, if from is the peer that was asked.
func (n *Node) settle(from peer.ID, id uint64, o outcome) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	c, ok := n.pending[id]
	if !ok || c.peer != from {
		return fmt.Errorf("answer to unknown request %d", id)
	}
	delete(n.pending, id)
	c.answer <- o
	return nil
}

func (n *Node) failPendingLocked(id peer.ID) {
	for reqID, c := range n.pending {
		if c.peer == id {
			delete(n.pending, reqID)
			c.answer <- outcome{err: transport.ErrNotConnected}
		}
	}
}
