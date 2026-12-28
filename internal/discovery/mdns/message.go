package mdns

import (
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"golang.org/x/net/dns/dnsmessage"

	"github.com/rrambul/shardwave/internal/peer"
)

const (
	service    = "_shardwave._tcp.local."
	idKey      = "id="
	ttl        = 10   // seconds, the most that RFC 6762 section 6.7 advises here
	maxMessage = 1500 // bytes; ours have fewer than 300
)

var errNotOurs = errors.New("not about shardwave nodes")

func packQuery() ([]byte, error) {
	m := dnsmessage.Message{Questions: []dnsmessage.Question{
		{Name: dnsmessage.MustNewName(service), Type: dnsmessage.TypePTR, Class: dnsmessage.ClassINET},
	}}
	return m.Pack()
}

// parseQuery returns the header ID and the question about our service, which an
// answer to a single asker repeats.
func parseQuery(msg []byte) (uint16, dnsmessage.Question, error) {
	m, err := unpack(msg)
	if err != nil {
		return 0, dnsmessage.Question{}, err
	}
	i := slices.IndexFunc(m.Questions, func(q dnsmessage.Question) bool {
		return strings.EqualFold(q.Name.String(), service) &&
			(q.Type == dnsmessage.TypePTR || q.Type == dnsmessage.TypeALL)
	})
	if m.Response || m.OpCode != 0 || i < 0 {
		return 0, dnsmessage.Question{}, errNotOurs
	}
	return m.ID, m.Questions[i], nil
}

func packAnswer(queryID uint16, question dnsmessage.Question, id peer.ID, addr netip.AddrPort) ([]byte, error) {
	name := dnsmessage.MustNewName(service)
	instance := dnsmessage.MustNewName(id.Short() + "." + service)
	host := dnsmessage.MustNewName("shardwave-" + id.Short() + ".local.")
	record := func(name dnsmessage.Name, body dnsmessage.ResourceBody) dnsmessage.Resource {
		return dnsmessage.Resource{
			Header: dnsmessage.ResourceHeader{Name: name, Class: dnsmessage.ClassINET, TTL: ttl},
			Body:   body,
		}
	}
	m := dnsmessage.Message{
		Header:    dnsmessage.Header{ID: queryID, Response: true, Authoritative: true},
		Questions: []dnsmessage.Question{question},
		Answers:   []dnsmessage.Resource{record(name, &dnsmessage.PTRResource{PTR: instance})},
		Additionals: []dnsmessage.Resource{
			record(instance, &dnsmessage.SRVResource{Port: addr.Port(), Target: host}),
			record(instance, &dnsmessage.TXTResource{TXT: []string{idKey + id.String()}}),
			record(host, &dnsmessage.AResource{A: addr.Addr().As4()}),
		},
	}
	return m.Pack()
}

// parseAnswer returns the node that an answer announces.
func parseAnswer(msg []byte) (peer.ID, netip.AddrPort, error) {
	fail := func(err error) (peer.ID, netip.AddrPort, error) { return peer.ID{}, netip.AddrPort{}, err }
	m, err := unpack(msg)
	if err != nil {
		return fail(err)
	}
	if !m.Response || m.Truncated || m.RCode != dnsmessage.RCodeSuccess {
		return fail(errors.New("not a complete, successful answer"))
	}
	records := slices.Concat(m.Answers, m.Additionals)
	ptr, ok := find[*dnsmessage.PTRResource](records, service)
	if !ok {
		return fail(errNotOurs)
	}
	srv, ok := find[*dnsmessage.SRVResource](records, ptr.PTR.String())
	if !ok || srv.Port == 0 {
		return fail(errors.New("no port"))
	}
	a, ok := find[*dnsmessage.AResource](records, srv.Target.String())
	if !ok {
		return fail(errors.New("no IPv4 address"))
	}
	txt, ok := find[*dnsmessage.TXTResource](records, ptr.PTR.String())
	if !ok {
		return fail(errors.New("no peer ID"))
	}
	for _, s := range txt.TXT {
		if hexID, ok := strings.CutPrefix(s, idKey); ok {
			id, err := peer.ParseID(hexID)
			if err != nil {
				return fail(err)
			}
			return id, netip.AddrPortFrom(netip.AddrFrom4(a.A), srv.Port), nil
		}
	}
	return fail(errors.New("no peer ID"))
}

func unpack(msg []byte) (dnsmessage.Message, error) {
	var m dnsmessage.Message
	if len(msg) > maxMessage {
		return m, fmt.Errorf("message is longer than %d bytes", maxMessage)
	}
	err := m.Unpack(msg)
	return m, err
}

// find returns the first record of type T with this name.
func find[T dnsmessage.ResourceBody](records []dnsmessage.Resource, name string) (T, bool) {
	for _, r := range records {
		if body, ok := r.Body.(T); ok && strings.EqualFold(r.Header.Name.String(), name) {
			return body, true
		}
	}
	var none T
	return none, false
}
