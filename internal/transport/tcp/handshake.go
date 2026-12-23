package tcp

import (
	"crypto/rand"
	"encoding"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/rrambul/shardwave/internal/peer"
	"github.com/rrambul/shardwave/internal/protocol"
)

const (
	frameHeaderSize = 5
	// maxHandshakePayload fits Hello and HelloAck, so that a stranger cannot
	// make ReadFrame allocate MaxPayloadSize.
	maxHandshakePayload = 128
)

var (
	errVersion      = errors.New("peer speaks another protocol version")
	errSelf         = errors.New("peer has our own identity")
	errBadSignature = errors.New("peer does not own the key it presented")
)

// handshake proves self to the peer, verifies the peer, and sets c.id. Both
// sides run the same steps. The caller bounds it by closing c.nc.
func (c *conn) handshake(self *peer.Identity) error {
	ours := protocol.Hello{Version: protocol.Version}
	copy(ours.PublicKey[:], self.PublicKey())
	_, _ = rand.Read(ours.Nonce[:]) // never fails: crypto/rand aborts the program instead
	if err := c.writeMessage(protocol.MsgHello, &ours); err != nil {
		return fmt.Errorf("handshake: %w", err)
	}

	var theirs protocol.Hello
	if err := c.readHandshake(protocol.MsgHello, &theirs); err != nil {
		return err
	}
	if theirs.Version != protocol.Version {
		return fmt.Errorf("%w: %d, want %d", errVersion, theirs.Version, protocol.Version)
	}
	id := peer.IDFromPublicKey(theirs.PublicKey[:])
	if id == self.ID() { // before signing, or our own signature could be reflected at us
		return errSelf
	}

	var ack protocol.HelloAck
	copy(ack.Signature[:], self.Sign(protocol.HandshakeDigest(&ours, &theirs)))
	if err := c.writeMessage(protocol.MsgHelloAck, &ack); err != nil {
		return fmt.Errorf("handshake: %w", err)
	}
	if err := c.readHandshake(protocol.MsgHelloAck, &ack); err != nil {
		return err
	}
	if !peer.Verify(theirs.PublicKey[:], protocol.HandshakeDigest(&theirs, &ours), ack.Signature[:]) {
		return errBadSignature
	}
	c.id = id
	return nil
}

func (c *conn) readHandshake(want protocol.MsgType, m encoding.BinaryUnmarshaler) error {
	header, err := c.r.Peek(frameHeaderSize)
	if err != nil {
		return fmt.Errorf("handshake: waiting for %v: %w", want, err)
	}
	if n := binary.BigEndian.Uint32(header); n > maxHandshakePayload {
		return fmt.Errorf("handshake: %w: header announces %d bytes", protocol.ErrPayloadTooLarge, n)
	}
	f, err := protocol.ReadFrame(c.r)
	if err != nil {
		return fmt.Errorf("handshake: %w", err)
	}
	if f.Type != want {
		return fmt.Errorf("handshake: got %v, want %v", f.Type, want)
	}
	if err := m.UnmarshalBinary(f.Payload); err != nil {
		return fmt.Errorf("handshake: %w", err)
	}
	return nil
}

// awaitFirstFrame waits for the peer to accept the connection. The frame
// stays buffered for readLoop.
func (c *conn) awaitFirstFrame() error {
	if _, err := c.r.Peek(frameHeaderSize); err != nil {
		return fmt.Errorf("%w: %w", errRefused, err)
	}
	return nil
}

// checkOpen fails if the peer has closed the connection.
func (c *conn) checkOpen() error {
	if err := c.nc.SetReadDeadline(time.Now().Add(hangUpGrace)); err != nil {
		return err
	}
	_, err := c.r.Peek(min(c.r.Buffered()+1, c.r.Size()))
	if err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
		return fmt.Errorf("%w: %w", errRefused, err)
	}
	return nil
}
