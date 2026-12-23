package pipeline

import (
	"bytes"
	"errors"
	"strings"
)

// textStream turns the growing decoded text into pieces of valid UTF-8.
type textStream struct {
	onText func(string)
	raw    []byte // everything decoded so far
	sent   int    // length of the prefix of raw already in text
	text   strings.Builder
}

func (s *textStream) update(raw []byte) error {
	if !bytes.HasPrefix(raw, s.raw[:s.sent]) {
		return errors.New("pipeline: decoding a token changed text that was already streamed")
	}
	s.raw = raw
	// Trimming U+FFFD holds back a tail that is not valid UTF-8 yet, both as
	// raw bytes and as the replacement characters some decoders put there.
	s.emit(len(bytes.TrimRight(raw, "\uFFFD")))
	return nil
}

// flush emits what was held back, now that nothing can complete it.
func (s *textStream) flush() { s.emit(len(s.raw)) }

func (s *textStream) emit(end int) {
	if end <= s.sent {
		return
	}
	piece := strings.ToValidUTF8(string(s.raw[s.sent:end]), "\uFFFD")
	s.sent = end
	s.text.WriteString(piece)
	if s.onText != nil {
		s.onText(piece)
	}
}
