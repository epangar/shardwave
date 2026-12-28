package mdns

import (
	"bytes"
	"net/netip"
	"strings"
	"testing"

	"golang.org/x/net/dns/dnsmessage"

	"github.com/rrambul/shardwave/internal/peer"
)

var (
	alice = peer.ID{0xa1}
	bob   = peer.ID{0xb0}
)

// answerFrom returns a valid answer after change, if any.
func answerFrom(tb testing.TB, id peer.ID, addr string, change func(*dnsmessage.Message)) []byte {
	tb.Helper()
	question := dnsmessage.Question{Name: dnsmessage.MustNewName(service), Type: dnsmessage.TypePTR, Class: dnsmessage.ClassINET}
	msg, err := packAnswer(7, question, id, netip.MustParseAddrPort(addr))
	if err != nil {
		tb.Fatal(err)
	}
	if change == nil {
		return msg
	}
	var m dnsmessage.Message
	if err := m.Unpack(msg); err != nil {
		tb.Fatal(err)
	}
	change(&m)
	return pack(tb, m)
}

func pack(tb testing.TB, m dnsmessage.Message) []byte {
	tb.Helper()
	msg, err := m.Pack()
	if err != nil {
		tb.Fatal(err)
	}
	return msg
}

func validQuery(tb testing.TB) []byte {
	tb.Helper()
	msg, err := packQuery()
	if err != nil {
		tb.Fatal(err)
	}
	return msg
}

// looping is a message whose only name is a compression pointer to itself.
func looping(flags byte) []byte {
	return []byte{0, 0, flags, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0xc0, 12, 0, 12, 0, 1}
}

func TestAnswerRoundTrip(t *testing.T) {
	msg := answerFrom(t, alice, "192.0.2.7:7001", nil)
	id, addr, err := parseAnswer(msg)
	if want := netip.MustParseAddrPort("192.0.2.7:7001"); err != nil || id != alice || addr != want {
		t.Errorf("parseAnswer() = %v, %v, %v, want %v, %v", id, addr, err, alice, want)
	}
	if len(msg) > 300 {
		t.Errorf("an answer has %d bytes, want at most 300", len(msg))
	}
	var m dnsmessage.Message
	if err := m.Unpack(msg); err != nil {
		t.Fatal(err)
	}
	if m.ID != 7 || len(m.Questions) != 1 {
		t.Errorf("answer has ID %d and %d questions, want those of the query", m.ID, len(m.Questions))
	}
}

func TestParseAnswerRejects(t *testing.T) {
	valid := answerFrom(t, alice, "192.0.2.7:7001", nil)
	changed := func(change func(*dnsmessage.Message)) []byte {
		return answerFrom(t, alice, "192.0.2.7:7001", change)
	}
	without := func(i int) []byte {
		return changed(func(m *dnsmessage.Message) { m.Additionals = append(m.Additionals[:i:i], m.Additionals[i+1:]...) })
	}
	text := func(s string) []byte {
		return changed(func(m *dnsmessage.Message) { m.Additionals[1].Body = &dnsmessage.TXTResource{TXT: []string{s}} })
	}
	tooMany := bytes.Clone(valid)
	tooMany[6], tooMany[7] = 0xff, 0xff // the number of answers
	tests := map[string][]byte{
		"empty":            nil,
		"noise":            []byte(strings.Repeat("noise", 20)),
		"too long":         append(bytes.Clone(valid), make([]byte, maxMessage)...),
		"looping name":     looping(0x84),
		"count too high":   tooMany,
		"a query":          validQuery(t),
		"marked truncated": changed(func(m *dnsmessage.Message) { m.Truncated = true }),
		"an error":         changed(func(m *dnsmessage.Message) { m.RCode = dnsmessage.RCodeNameError }),
		"other service": changed(func(m *dnsmessage.Message) {
			m.Answers[0].Header.Name = dnsmessage.MustNewName("_ipp._tcp.local.")
		}),
		"port of another node": changed(func(m *dnsmessage.Message) {
			m.Additionals[0].Header.Name = dnsmessage.MustNewName("other." + service)
		}),
		"address of another host": changed(func(m *dnsmessage.Message) {
			m.Additionals[2].Header.Name = dnsmessage.MustNewName("other.local.")
		}),
		"port 0":     answerFrom(t, alice, "192.0.2.7:0", nil),
		"no port":    without(0),
		"no text":    without(1),
		"no address": without(2),
		"no ID":      text("version=1"),
		"short ID":   text("id=a1"),
	}
	for name, msg := range tests {
		t.Run(name, func(t *testing.T) {
			if id, addr, err := parseAnswer(msg); err == nil {
				t.Errorf("parseAnswer() = %v, %v, want an error", id, addr)
			}
		})
	}
	for n := range valid {
		if _, _, err := parseAnswer(valid[:n]); err == nil {
			t.Errorf("parseAnswer() accepted the first %d of %d bytes", n, len(valid))
		}
	}
}

func TestParseQuery(t *testing.T) {
	query := func(name string, typ dnsmessage.Type, change func(*dnsmessage.Message)) []byte {
		m := dnsmessage.Message{
			Header: dnsmessage.Header{ID: 9},
			Questions: []dnsmessage.Question{
				{Name: dnsmessage.MustNewName("_ipp._tcp.local."), Type: dnsmessage.TypePTR, Class: dnsmessage.ClassINET},
				{Name: dnsmessage.MustNewName(name), Type: typ, Class: dnsmessage.ClassINET},
			},
		}
		if change != nil {
			change(&m)
		}
		return pack(t, m)
	}
	valid := query(service, dnsmessage.TypePTR, nil)
	tests := map[string]struct {
		msg []byte
		ok  bool
	}{
		"ours":          {validQuery(t), true},
		"second of two": {valid, true},
		"other case":    {query("_ShardWave._TCP.local.", dnsmessage.TypePTR, nil), true},
		"any type":      {query(service, dnsmessage.TypeALL, nil), true},
		"other type":    {query(service, dnsmessage.TypeA, nil), false},
		"other service": {query("_http._tcp.local.", dnsmessage.TypePTR, nil), false},
		"an answer":     {query(service, dnsmessage.TypePTR, func(m *dnsmessage.Message) { m.Response = true }), false},
		"an update":     {query(service, dnsmessage.TypePTR, func(m *dnsmessage.Message) { m.OpCode = 5 }), false},
		"cut short":     {valid[:len(valid)-1], false},
		"too long":      {append(bytes.Clone(valid), make([]byte, maxMessage)...), false},
		"looping name":  {looping(0), false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, question, err := parseQuery(tt.msg)
			if (err == nil) != tt.ok {
				t.Fatalf("parseQuery() = %v, want success = %t", err, tt.ok)
			}
			if tt.ok && !strings.EqualFold(question.Name.String(), service) {
				t.Errorf("parseQuery() returned the question %v", question)
			}
		})
	}
	if id, _, err := parseQuery(valid); id != 9 {
		t.Errorf("parseQuery() = ID %d, %v, want 9", id, err)
	}
}

func FuzzParse(f *testing.F) {
	f.Add(validQuery(f))
	f.Add(answerFrom(f, alice, "192.0.2.7:7001", nil))
	f.Add(looping(0))
	f.Add(looping(0x84))
	f.Fuzz(func(t *testing.T, msg []byte) {
		if id, addr, err := parseAnswer(msg); err == nil {
			again := answerFrom(t, id, addr.String(), nil)
			if id2, addr2, err := parseAnswer(again); err != nil || id2 != id || addr2 != addr {
				t.Errorf("round trip of %v, %v = %v, %v, %v", id, addr, id2, addr2, err)
			}
		}
		if queryID, question, err := parseQuery(msg); err == nil {
			if _, err := packAnswer(queryID, question, bob, netip.MustParseAddrPort("192.0.2.7:7001")); err != nil {
				t.Errorf("no answer to a valid query: %v", err)
			}
		}
	})
}
