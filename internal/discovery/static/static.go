// Package static is the discovery adapter for a fixed list of addresses.
package static

import (
	"context"
	"slices"
)

// Discovery implements transport.Discovery.
type Discovery struct {
	addrs []string
}

// New returns a Discovery that always finds addrs.
func New(addrs ...string) *Discovery {
	return &Discovery{addrs: slices.Clone(addrs)}
}

// Peers returns the addresses given to New.
func (d *Discovery) Peers(_ context.Context) ([]string, error) {
	return slices.Clone(d.addrs), nil
}
