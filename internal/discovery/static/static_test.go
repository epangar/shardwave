package static

import (
	"slices"
	"testing"

	"github.com/rrambul/shardwave/internal/transport"
)

func TestPeers(t *testing.T) {
	tests := []struct {
		name  string
		addrs []string
	}{
		{"none", nil},
		{"several, in order", []string{"10.0.0.2:7000", "10.0.0.1:7000"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var d transport.Discovery = New(tt.addrs...)
			got, err := d.Peers(t.Context())
			if err != nil {
				t.Fatalf("Peers: %v", err)
			}
			if !slices.Equal(got, tt.addrs) {
				t.Errorf("Peers() = %q, want %q", got, tt.addrs)
			}
		})
	}
}

func TestPeersDoesNotAlias(t *testing.T) {
	addrs := []string{"a:1", "b:2"}
	d := New(addrs...)
	addrs[0] = "changed"
	first, err := d.Peers(t.Context())
	if err != nil {
		t.Fatalf("Peers: %v", err)
	}
	first[1] = "changed"
	second, err := d.Peers(t.Context())
	if err != nil {
		t.Fatalf("Peers: %v", err)
	}
	if want := []string{"a:1", "b:2"}; !slices.Equal(second, want) {
		t.Errorf("Peers() = %q, want %q", second, want)
	}
}
