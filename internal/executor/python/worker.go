package python

import (
	"context"
	"encoding"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/protocol"
)

// Worker is a running Python process that executes stages. Call Close even
// after ErrWorkerExited.
type Worker struct {
	conn    net.Conn
	proc    *process
	grace   time.Duration
	timeout time.Duration
	wg      sync.WaitGroup

	out  chan protocol.Frame // to writeLoop, the only writer on conn
	dead chan struct{}       // closed by fail, after err is set
	err  error

	failOnce  sync.Once
	closeOnce sync.Once
	closeErr  error

	mu        sync.Mutex
	lastID    uint64
	pending   map[uint64]chan answer // what the worker owes, cancelled calls included
	owesSince time.Time              // its last answer, or when pending stopped being empty
}

type answer struct {
	resp executor.Response
	err  error
}

func newWorker(conn net.Conn, proc *process, cfg Config) *Worker {
	w := &Worker{
		conn:    conn,
		proc:    proc,
		grace:   cfg.closeGrace,
		timeout: cfg.RequestTimeout,
		out:     make(chan protocol.Frame),
		dead:    make(chan struct{}),
		pending: make(map[uint64]chan answer),
	}
	w.wg.Go(w.readLoop)
	w.wg.Go(w.writeLoop)
	w.wg.Go(w.watchdog)
	w.wg.Go(func() {
		<-proc.exited
		w.fail(errors.New(proc.status()))
	})
	return w
}

// Execute runs one forward pass in the worker. Concurrent calls are allowed;
// the worker handles them one at a time. A cancelled call returns at once, but
// the worker may still run it.
func (w *Worker) Execute(ctx context.Context, req executor.Request) (executor.Response, error) {
	id, answers := w.register()
	msg, err := req.Message(id)
	if err == nil {
		err = w.send(ctx, protocol.MsgExecute, msg)
	}
	if err != nil {
		w.forget(id) // the worker never got it
		return executor.Response{}, err
	}
	select {
	case a := <-answers:
		return a.resp, a.err
	case <-ctx.Done():
		return executor.Response{}, ctx.Err()
	case <-w.dead:
	}
	select {
	case a := <-answers: // arrived just before the worker died
		return a.resp, a.err
	default:
		return executor.Response{}, w.err
	}
}

// Release frees the session's KV cache. It returns once the message is on its
// way; the worker does not acknowledge it.
func (w *Worker) Release(ctx context.Context, s executor.Session) error {
	return w.send(ctx, protocol.MsgRelease, &protocol.Release{Session: s})
}

// Close disconnects the worker, which makes it exit, and kills it after a
// grace period. It returns an error if it had to kill. Nothing is left running.
func (w *Worker) Close() error {
	w.closeOnce.Do(func() {
		w.fail(errors.New("closed"))
		if !w.proc.stop(w.grace) {
			w.closeErr = fmt.Errorf("python: worker did not exit within %v and was killed", w.grace)
		}
		w.wg.Wait()
	})
	return w.closeErr
}

// send hands a frame to writeLoop. Cancelling ctx can therefore abandon a
// frame before it is written or after, but never halfway.
func (w *Worker) send(ctx context.Context, typ protocol.MsgType, msg encoding.BinaryMarshaler) error {
	payload, err := msg.MarshalBinary()
	if err != nil {
		return err
	}
	if len(payload) > protocol.MaxPayloadSize {
		return fmt.Errorf("%w: %d bytes", protocol.ErrPayloadTooLarge, len(payload))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case w.out <- protocol.Frame{Type: typ, Payload: payload}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-w.dead:
		return w.err
	}
}

// fail declares the worker dead. The first cause wins.
func (w *Worker) fail(cause error) {
	w.failOnce.Do(func() {
		w.err = fmt.Errorf("%w: %w", ErrWorkerExited, cause)
		close(w.dead)
		_ = w.conn.Close() // tells the worker to exit and unblocks both loops
	})
}

func (w *Worker) writeLoop() {
	for {
		select {
		case f := <-w.out:
			if err := protocol.WriteFrame(w.conn, f); err != nil {
				w.fail(err)
				return
			}
		case <-w.dead:
			return
		}
	}
}

func (w *Worker) readLoop() {
	for {
		f, err := protocol.ReadFrame(w.conn)
		if err == nil {
			err = w.dispatch(f)
		}
		if err != nil {
			w.fail(err)
			return
		}
	}
}

func (w *Worker) dispatch(f protocol.Frame) error {
	switch f.Type {
	case protocol.MsgResult:
		var m protocol.Result
		if err := m.UnmarshalBinary(f.Payload); err != nil {
			return err
		}
		return w.deliver(m.ID, answer{resp: executor.ResponseFrom(&m)})
	case protocol.MsgError:
		var m protocol.Error
		if err := m.UnmarshalBinary(f.Payload); err != nil {
			return err
		}
		return w.deliver(m.ID, answer{err: executor.ErrorFrom(&m)})
	default:
		return fmt.Errorf("unexpected %v frame", f.Type)
	}
}

func (w *Worker) register() (uint64, <-chan answer) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lastID++
	if len(w.pending) == 0 {
		w.owesSince = time.Now()
	}
	ch := make(chan answer, 1) // buffered so deliver never blocks
	w.pending[w.lastID] = ch
	return w.lastID, ch
}

func (w *Worker) forget(id uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.pending, id)
}

// deliver hands a to its call, which may have been cancelled. An answer that
// is not owed means that some other call would wait forever, so it is an error.
func (w *Worker) deliver(id uint64, a answer) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	ch, ok := w.pending[id]
	if !ok {
		return fmt.Errorf("answer to unknown request %d", id)
	}
	delete(w.pending, id)
	w.owesSince = time.Now()
	ch <- a
	return nil
}

// watchdog kills a worker that hangs. It looks once per timeout while there is
// nothing to wait for, and exactly when the time is up otherwise.
func (w *Worker) watchdog() {
	timer := time.NewTimer(w.timeout)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
		case <-w.dead:
			return
		}
		left := w.timeLeft()
		if left <= 0 {
			w.fail(fmt.Errorf("no answer within %v", w.timeout))
			w.proc.kill() // it would not notice the closed connection
			return
		}
		timer.Reset(left)
	}
}

func (w *Worker) timeLeft() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.pending) == 0 {
		return w.timeout
	}
	return w.timeout - time.Since(w.owesSince)
}
