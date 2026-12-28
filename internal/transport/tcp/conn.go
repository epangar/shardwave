package tcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"github.com/rrambul/shardwave/internal/peer"
	"github.com/rrambul/shardwave/internal/protocol"
	"github.com/rrambul/shardwave/internal/transport"
)

// writeChunk is how much must be written within one WriteTimeout.
const writeChunk = 256 << 10

// conn is one TCP connection. After the handshake, readLoop is its only
// reader and writeLoop its only writer.
type conn struct {
	id           peer.ID
	number       uint64 // set once registered
	nc           net.Conn
	in           *idleReader
	r            *bufio.Reader // over in
	writeTimeout time.Duration
	out          chan outgoing
	pongs        chan uint64   // cap 1
	announced    chan struct{} // closed once Events has the Connected event
	done         chan struct{}
	err          error // why, readable once done is closed
}

type outgoing struct {
	frame []byte
	sent  chan struct{}
}

func newConn(nc net.Conn, writeTimeout time.Duration) *conn {
	done := make(chan struct{})
	in := &idleReader{nc: nc, done: done}
	return &conn{
		nc:           nc,
		in:           in,
		r:            bufio.NewReader(in),
		writeTimeout: writeTimeout,
		out:          make(chan outgoing),
		pongs:        make(chan uint64, 1),
		announced:    make(chan struct{}),
		done:         done,
	}
}

// idleReader gives every Read its own deadline. Progress inside a large frame
// counts as life, and time spent not reading does not count as silence.
type idleReader struct {
	nc      net.Conn
	done    <-chan struct{}
	timeout time.Duration // 0 is none
}

func (r *idleReader) Read(p []byte) (int, error) {
	if r.timeout > 0 {
		if err := r.nc.SetReadDeadline(time.Now().Add(r.timeout)); err != nil {
			return 0, err
		}
	}
	select {
	case <-r.done: // after the deadline is set, or it could undo the one of hangUp
		return 0, net.ErrClosed
	default:
		return r.nc.Read(p)
	}
}

// readLoop returns nil when the peer closed the connection between frames.
func (c *conn) readLoop(inbox chan<- transport.Message) error {
	for {
		f, err := protocol.ReadFrame(c.r)
		switch {
		case errors.Is(err, io.EOF):
			return nil
		case errors.Is(err, os.ErrDeadlineExceeded):
			return fmt.Errorf("transport/tcp: peer silent for %v: %w", c.in.timeout, err)
		case err != nil:
			return fmt.Errorf("transport/tcp: read: %w", err)
		}

		switch f.Type {
		case protocol.MsgData:
			select {
			case <-c.announced:
			case <-c.done:
				return nil
			}
			select {
			case inbox <- transport.Message{From: c.id, Conn: c.number, Payload: f.Payload}:
			case <-c.done:
				return nil
			}
		case protocol.MsgPing:
			var ping protocol.Ping
			if err := ping.UnmarshalBinary(f.Payload); err != nil {
				return fmt.Errorf("transport/tcp: %w", err)
			}
			// Writing from here could deadlock two peers that both have full buffers.
			select {
			case c.pongs <- ping.Seq:
			default: // the pong already waiting proves the same
			}
		case protocol.MsgPong: // reading it was the point
		default:
			return fmt.Errorf("transport/tcp: unexpected %v frame", f.Type)
		}
	}
}

func (c *conn) writeLoop(pingInterval time.Duration) error {
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()

	var ping protocol.Ping
	// At once, because the side with the higher ID is waiting for a first frame.
	err := c.writeMessage(protocol.MsgPing, &ping)
	for err == nil {
		select {
		case <-ticker.C:
			ping.Seq++
			err = c.writeMessage(protocol.MsgPing, &ping)
		case seq := <-c.pongs:
			err = c.writeMessage(protocol.MsgPong, &protocol.Pong{Seq: seq})
		case o := <-c.out:
			if err = c.write(o.frame); err == nil {
				close(o.sent)
			}
		case <-c.done:
			return nil
		}
	}
	return fmt.Errorf("transport/tcp: write: %w", err)
}

// send hands payload to writeLoop. ctx never interrupts a write that has
// begun, because half a frame would corrupt the stream for every later one.
func (c *conn) send(ctx context.Context, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Encoded here, since the caller may reuse payload once send returns.
	frame, err := encode(protocol.Frame{Type: protocol.MsgData, Payload: payload})
	if err != nil {
		return err
	}
	o := outgoing{frame: frame, sent: make(chan struct{})}
	select {
	case c.out <- o:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return c.notConnected()
	}
	select {
	case <-o.sent:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return c.notConnected()
	}
}

func (c *conn) notConnected() error {
	if c.err == nil {
		return transport.ErrNotConnected
	}
	return fmt.Errorf("%w: %w", transport.ErrNotConnected, c.err)
}

func encode(f protocol.Frame) ([]byte, error) {
	var buf bytes.Buffer
	if err := protocol.WriteFrame(&buf, f); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (c *conn) writeMessage(typ protocol.MsgType, m encoding.BinaryMarshaler) error {
	payload, err := m.MarshalBinary()
	if err != nil {
		return err
	}
	frame, err := encode(protocol.Frame{Type: typ, Payload: payload})
	if err != nil {
		return err
	}
	return c.write(frame)
}

// write leaves the stream corrupt on error: the caller must drop c.
func (c *conn) write(b []byte) error {
	for len(b) > 0 {
		if err := c.nc.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
			return err
		}
		select {
		case <-c.done: // after the deadline is set, or it could undo the one of hangUp
			return net.ErrClosed
		default:
		}
		n, err := c.nc.Write(b[:min(len(b), writeChunk)])
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

// hangUp ends our half of the stream and stops both loops. Closing the socket
// at once would reset a connection on which the peer is still sending, which
// the peer could not tell from a crash. done must be closed.
func (c *conn) hangUp() {
	_ = c.nc.SetDeadline(time.Now()) // fails only if the connection is gone already
	if half, ok := c.nc.(interface{ CloseWrite() error }); ok {
		_ = half.CloseWrite() // as above
	}
}

// linger discards what the peer still sends until it closes its side too, then
// closes the connection. It returns at once if the connection was abandoned.
func (c *conn) linger() {
	defer abandon(c.nc)
	if err := c.nc.SetReadDeadline(time.Now().Add(lingerTimeout)); err == nil {
		_, _ = io.Copy(io.Discard, c.nc) // however it ends, we are done
	}
}

// onDone runs f if ctx ends before stop is called. stop reports whether f ran,
// after waiting for it to return.
func onDone(ctx context.Context, f func()) (stop func() bool) {
	ran := make(chan struct{})
	cancel := context.AfterFunc(ctx, func() {
		defer close(ran)
		f()
	})
	return func() bool {
		if cancel() {
			return false
		}
		<-ran
		return true
	}
}
