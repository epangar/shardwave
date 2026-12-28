package node

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/peer"
	"github.com/rrambul/shardwave/internal/transport"
)

const (
	minRedialDelay = time.Second
	maxRedialDelay = 30 * time.Second

	discoveryInterval = 10 * time.Second
)

// dial is a connection attempt that every caller who needs it waits for.
type dial struct {
	done      chan struct{} // closed once the rest is set
	id        peer.ID
	err       error
	abandoned bool // whoever dialled gave up, which says nothing about the peer
}

type remoteAt struct {
	node *Node
	addr string
}

// At returns an executor that runs stages on whichever node is at addr. Execute
// dials first if that node is not connected; Release never does. Like Connect,
// it needs Run to be running.
func (n *Node) At(addr string) executor.Executor {
	return &remoteAt{node: n, addr: addr}
}

// Execute implements executor.Executor.
func (r *remoteAt) Execute(ctx context.Context, req executor.Request) (executor.Response, error) {
	id, err := r.node.reach(ctx, r.addr)
	switch {
	case err == nil:
		resp, err := r.node.Remote(id).Execute(ctx, req)
		if err != nil {
			return executor.Response{}, fmt.Errorf("%s: %w", r.addr, err)
		}
		return resp, nil
	case ctx.Err() != nil || errors.Is(err, transport.ErrClosed):
		return executor.Response{}, err
	default:
		return executor.Response{}, fmt.Errorf("%w: %w", err, transport.ErrNotConnected)
	}
}

// Release implements executor.Executor.
func (r *remoteAt) Release(ctx context.Context, s executor.Session) error {
	r.node.mu.Lock()
	id, ok := r.node.seen[r.addr]
	r.node.mu.Unlock()
	if !ok {
		return nil // nothing ever ran there
	}
	return r.node.Remote(id).Release(ctx, s)
}

// reach returns the peer at addr, dialling unless the one last seen there is
// connected.
func (n *Node) reach(ctx context.Context, addr string) (peer.ID, error) {
	for {
		n.mu.Lock()
		if id, ok := n.seen[addr]; ok && n.peers[id].Connected {
			n.mu.Unlock()
			return id, nil
		}
		d, shared := n.dials[addr]
		if !shared {
			d = &dial{done: make(chan struct{})}
			n.dials[addr] = d
		}
		n.mu.Unlock()

		if !shared {
			d.id, d.err = n.Connect(ctx, addr)
			d.abandoned = d.err != nil && ctx.Err() != nil
			n.mu.Lock()
			delete(n.dials, addr)
			n.mu.Unlock()
			close(d.done)
			return d.id, d.err
		}
		select {
		case <-d.done:
			if !d.abandoned {
				return d.id, d.err
			}
		case <-ctx.Done():
			return peer.ID{}, fmt.Errorf("node: connect to %s: %w", addr, ctx.Err())
		}
	}
}

// sawPeer records who answered at addr.
func (n *Node) sawPeer(addr string, id peer.ID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if old, ok := n.seen[addr]; ok && old != id {
		n.log.Warn("another peer answers at this address", "addr", addr, "peer", id.Short(), "previous", old.Short())
	}
	n.seen[addr] = id
}

// discover keeps the node connected to the peers that cfg.Discovery finds.
func (n *Node) discover(ctx context.Context) {
	failing := make([]bool, len(n.cfg.Discovery))
	for {
		var found []string
		for i, d := range n.cfg.Discovery {
			addrs, err := d.Peers(ctx)
			if ctx.Err() != nil {
				return
			}
			if err != nil && !failing[i] {
				n.log.Error("discovery failed, asking until it works", "err", err)
			}
			failing[i] = err != nil
			n.keep(ctx, addrs) // now, because the next one may take a while
			found = append(found, addrs...)
		}
		if !slices.Contains(failing, true) {
			n.keepOnly(found)
		}
		select {
		case <-time.After(discoveryInterval):
		case <-ctx.Done():
			return
		}
	}
}

// keep starts keepConnected for each address that has none.
func (n *Node) keep(ctx context.Context, addrs []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, addr := range addrs {
		if n.keeping[addr] != nil {
			continue
		}
		loop, stop := context.WithCancel(ctx)
		n.keeping[addr] = stop
		n.wg.Go(func() {
			defer stop()
			n.keepConnected(loop, addr)
		})
	}
}

// keepOnly gives up the addresses that are not in found and lead to nobody.
func (n *Node) keepOnly(found []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for addr, stop := range n.keeping {
		if !slices.Contains(found, addr) && !n.peers[n.seen[addr]].Connected {
			stop()
			delete(n.keeping, addr)
		}
	}
}

// yield gives up addr if another address that the node keeps leads to the same
// peer. While addr is found, keep tries it again, so it can replace the other
// one once that no longer works.
func (n *Node) yield(addr string, id peer.ID) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	for other := range n.keeping {
		if other != addr && n.seen[other] == id {
			delete(n.keeping, addr)
			return true
		}
	}
	return false
}

// keepConnected dials addr whenever the peer there is not connected, until ctx
// ends or another address leads to that peer.
func (n *Node) keepConnected(ctx context.Context, addr string) {
	delay, failing := minRedialDelay, false
	for ctx.Err() == nil {
		id, err := n.reach(ctx, addr)
		if ctx.Err() != nil {
			return
		}
		if err == nil && n.yield(addr, id) {
			return
		}
		switch {
		case err == nil:
			if failing {
				n.log.Info("peer is reachable again", "addr", addr, "peer", id.Short())
			}
			delay, failing = minRedialDelay, false
			n.await(ctx, addr, false)
		case !failing:
			n.log.Warn("peer is unreachable, dialling until it answers", "addr", addr, "err", err)
			failing = true
		}

		// The peer may dial us in the meantime.
		pause, cancel := context.WithTimeout(ctx, jitter(delay))
		n.await(pause, addr, true)
		cancel()
		delay = min(2*delay, maxRedialDelay)
	}
}

// await returns once the peer last seen at addr is connected, or is not, as
// asked, or ctx ends.
func (n *Node) await(ctx context.Context, addr string, connected bool) {
	for {
		n.mu.Lock()
		now, changed := n.peers[n.seen[addr]].Connected, n.changed
		n.mu.Unlock()
		if now == connected {
			return
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return
		}
	}
}

// jitter returns a random part of d, at least half, so that nodes that lost
// each other do not dial in step.
func jitter(d time.Duration) time.Duration {
	return d/2 + rand.N(d/2) //nolint:gosec // G404: a delay is no secret
}
