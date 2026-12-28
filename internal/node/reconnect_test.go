package node

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/protocol"
	"github.com/rrambul/shardwave/internal/transport"
)

// dialler is a running node with ID 9 that records when it dials. Read its
// fields only after synctest.Wait.
type dialler struct {
	*Node
	tr    *fakeTransport
	dials []time.Time
	logs  bytes.Buffer
	stop  func() error
}

func newDialler(t *testing.T, nw *network, peers ...string) *dialler {
	t.Helper()
	d := &dialler{tr: nw.host(9, 0)}
	d.tr.connect = func(context.Context, string) error {
		d.dials = append(d.dials, time.Now())
		return nil
	}
	cfg := Config{ID: id(9), Transport: d.tr, Logger: slog.New(slog.NewTextHandler(&d.logs, nil))}
	if peers != nil {
		cfg.Discovery = staticPeers(peers)
	}
	d.Node = New(cfg)
	d.stop = start(t, d.Node)
	return d
}

func (d *dialler) connected(b byte) bool {
	return slices.ContainsFunc(d.Peers(), func(p Peer) bool { return p.ID == id(b) && p.Connected })
}

func (d *dialler) wantLogs(t *testing.T, text string, want int) {
	t.Helper()
	if got := strings.Count(d.logs.String(), text); got != want {
		t.Errorf("%q was logged %d times, want %d:\n%s", text, got, want, &d.logs)
	}
}

// blockDials makes dials wait until answer is closed, and then fail with err.
func (d *dialler) blockDials(answer <-chan struct{}, err error) {
	record := d.tr.connect
	d.tr.connect = func(ctx context.Context, addr string) error {
		_ = record(ctx, addr) // always nil
		select {
		case <-answer:
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-d.tr.closed:
			return transport.ErrClosed
		}
	}
}

// serveNode starts a node that serves local at address "node".
func serveNode(t *testing.T, nw *network, b byte, local executor.Executor) (*fakeTransport, func() error) {
	t.Helper()
	tr := nw.listen(t, b, "node")
	return tr, start(t, New(Config{ID: id(b), Transport: tr, Local: local}))
}

func advance(d time.Duration) {
	time.Sleep(d) // fake clock
	synctest.Wait()
}

const (
	unreachable = "peer is unreachable"
	reachable   = "peer is reachable again"
	newIdentity = "another peer answers"
)

var ping = executor.Request{Input: protocol.NewU8([]byte("ping"))}

func TestPeerNeverComesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDialler(t, newNetwork(), "gone")
		advance(5 * time.Minute)
		if len(d.dials) < 10 {
			t.Fatalf("%d dials in 5 minutes, want at least 10", len(d.dials))
		}
		delay := time.Second
		gaps := make([]time.Duration, 0, len(d.dials)-1)
		for i, at := range d.dials[1:] {
			gap := at.Sub(d.dials[i])
			if gap < delay/2 || gap > delay {
				t.Errorf("dial %d came after %v, want %v to %v", i+1, gap, delay/2, delay)
			}
			delay = min(2*delay, 30*time.Second)
			gaps = append(gaps, gap)
		}
		if last := gaps[len(gaps)-3:]; last[0] == last[1] && last[1] == last[2] {
			t.Errorf("the last gaps are all %v, want jitter", last[0])
		}
		d.wantLogs(t, unreachable, 1)
		d.wantLogs(t, reachable, 0)
	})
}

func TestPeerComesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetwork()
		d := newDialler(t, nw, "node")
		advance(time.Minute)

		tr, stop := serveNode(t, nw, 1, nil)
		advance(maxRedialDelay)
		if !d.connected(1) {
			t.Fatal("not connected to a peer that started late")
		}
		dials := len(d.dials)
		advance(time.Hour)
		if len(d.dials) != dials {
			t.Errorf("dialled %d times while connected", len(d.dials)-dials)
		}

		// Only the connection is lost. The delay starts from the bottom again.
		tr.disconnect(d.tr)
		synctest.Wait()
		if d.connected(1) {
			t.Error("connected right after the loss")
		}
		advance(minRedialDelay)
		if !d.connected(1) || len(d.dials) != dials+1 {
			t.Errorf("connected = %t after %d dials, want true after 1", d.connected(1), len(d.dials)-dials)
		}
		d.wantLogs(t, unreachable, 1)
		d.wantLogs(t, reachable, 1)

		// The node is gone for a while.
		if err := stop(); err != nil {
			t.Errorf("Run() = %v", err)
		}
		advance(time.Minute)
		serveNode(t, nw, 1, nil)
		advance(maxRedialDelay)
		if !d.connected(1) {
			t.Error("not connected to a peer that came back")
		}
		d.wantLogs(t, unreachable, 2)
		d.wantLogs(t, reachable, 2)
		d.wantLogs(t, newIdentity, 0)
	})
}

func TestPeerComesBackWithAnotherIdentity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetwork()
		_, stop := serveNode(t, nw, 1, nil)
		d := newDialler(t, nw, "node")
		if err := stop(); err != nil {
			t.Errorf("Run() = %v", err)
		}
		tr, _ := serveNode(t, nw, 2, nil)
		advance(minRedialDelay)
		if !d.connected(2) || d.connected(1) {
			t.Errorf("Peers() = %v, want only the new one connected", d.Peers())
		}
		d.wantLogs(t, newIdentity, 1)

		// The new one is the one to watch now.
		tr.disconnect(d.tr)
		advance(minRedialDelay)
		if !d.connected(2) {
			t.Error("not connected again to the new peer")
		}
		d.wantLogs(t, newIdentity, 1)
	})
}

func TestPeerDialsUsWhileWeWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetwork()
		d := newDialler(t, nw, "node")
		if err := d.tr.Listen(t.Context(), "dialler"); err != nil {
			t.Fatal(err)
		}
		_, stop := serveNode(t, nw, 1, nil)
		advance(minRedialDelay)
		if err := stop(); err != nil {
			t.Errorf("Run() = %v", err)
		}
		advance(time.Minute) // so that the delay is at its longest

		dials := len(d.dials)
		tr := nw.host(1, 16)
		connect(t, tr, "dialler")
		d.wantLogs(t, reachable, 2)
		advance(time.Hour)
		if len(d.dials) != dials {
			t.Errorf("dialled %d times although the peer had connected", len(d.dials)-dials)
		}
		tr.disconnect(d.tr)
		advance(minRedialDelay)
		if len(d.dials) != dials+1 {
			t.Errorf("%d dials in the first second after the loss, want 1", len(d.dials)-dials)
		}
	})
}

func TestShutdownWhileReconnecting(t *testing.T) {
	tests := map[string]struct {
		duringDial bool
		warnings   int
	}{
		"during a delay": {warnings: 1},
		"during a dial":  {duringDial: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				nw := newNetwork()
				guest, _ := serveNode(t, nw, 1, nil)
				d := newDialler(t, nw, "node")
				if tt.duringDial {
					d.blockDials(nil, nil)
				} else {
					nw.mu.Lock()
					delete(nw.hosts, "node")
					nw.mu.Unlock()
				}
				guest.disconnect(d.tr)
				advance(minRedialDelay)
				if len(d.dials) != 2 {
					t.Fatalf("%d dials before the shutdown, want 2", len(d.dials))
				}

				began := time.Now()
				if err := d.stop(); err != nil {
					t.Errorf("Run() = %v", err)
				}
				if took := time.Since(began); took != 0 {
					t.Errorf("shutdown took %v, want no wait", took)
				}
				d.wantLogs(t, unreachable, tt.warnings)
			})
		})
	}
}

func TestAt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetwork()
		local := &fakeExecutor{}
		_, stop := serveNode(t, nw, 1, local)
		d := newDialler(t, nw)
		stage := d.At("node")
		run := func() error {
			_, err := stage.Execute(t.Context(), ping)
			synctest.Wait()
			return err
		}
		release := func(when string) {
			t.Helper()
			dials := len(d.dials)
			if err := stage.Release(t.Context(), executor.Session{'s'}); err != nil {
				t.Errorf("Release() %s = %v", when, err)
			}
			synctest.Wait()
			if len(d.dials) != dials {
				t.Errorf("Release() %s dialled", when)
			}
		}

		release("before the first call")
		req := executor.Request{Session: executor.Session{'s'}, Input: protocol.NewU8([]byte("hi"))}
		for range 2 {
			resp, err := stage.Execute(t.Context(), req)
			if err != nil || string(resp.Output.Data) != "hi" {
				t.Fatalf("Execute() = %q, %v", resp.Output.Data, err)
			}
		}
		if len(d.dials) != 1 {
			t.Errorf("two calls dialled %d times, want 1", len(d.dials))
		}
		release("while connected")
		if calls := local.calls(); calls[len(calls)-1] != "release s" {
			t.Errorf("calls = %q, want a release at the end", calls)
		}

		local.execute = func(context.Context, executor.Request) (executor.Response, error) {
			return executor.Response{}, executor.ErrStageDown
		}
		if err := run(); !errors.Is(err, executor.ErrStageDown) || errors.Is(err, transport.ErrNotConnected) {
			t.Errorf("Execute() on a stage that is down = %v, want only ErrStageDown", err)
		}

		// The connection ends during a call.
		local.execute = block
		lost := make(chan error, 1)
		go func() { lost <- run() }()
		synctest.Wait()
		if err := stop(); err != nil {
			t.Errorf("Run() = %v", err)
		}
		if err := <-lost; !errors.Is(err, transport.ErrNotConnected) {
			t.Errorf("Execute() on a connection that is lost = %v, want ErrNotConnected", err)
		}
		release("after the loss")
		if err := run(); !errors.Is(err, transport.ErrNotConnected) {
			t.Errorf("Execute() with nobody there = %v, want ErrNotConnected", err)
		}

		_, stop = serveNode(t, nw, 1, nil)
		if err := run(); !errors.Is(err, executor.ErrUnknownStage) {
			t.Errorf("Execute() on the node that came back = %v, want its ErrUnknownStage", err)
		}
		d.wantLogs(t, newIdentity, 0)
		if err := stop(); err != nil {
			t.Errorf("Run() = %v", err)
		}
		serveNode(t, nw, 2, &fakeExecutor{})
		for range 2 {
			if err := run(); err != nil {
				t.Errorf("Execute() on another node = %v", err)
			}
		}
		d.wantLogs(t, newIdentity, 1)

		if err := d.stop(); err != nil {
			t.Errorf("Run() = %v", err)
		}
		if err := run(); !errors.Is(err, transport.ErrClosed) || errors.Is(err, transport.ErrNotConnected) {
			t.Errorf("Execute() after Run = %v, want only ErrClosed", err)
		}
	})
}

func TestAtAfterConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetwork()
		serveNode(t, nw, 1, &fakeExecutor{})
		d := newDialler(t, nw)
		connect(t, d, "node")
		if _, err := d.At("node").Execute(t.Context(), ping); err != nil {
			t.Error(err)
		}
		synctest.Wait()
		if len(d.dials) != 1 {
			t.Errorf("%d dials, want 1", len(d.dials))
		}
	})
}

func TestConcurrentCallsShareADial(t *testing.T) {
	refused := errors.New("refused")
	for name, dialErr := range map[string]error{"that succeeds": nil, "that fails": refused} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const callers = 50
				nw := newNetwork()
				guest, _ := serveNode(t, nw, 1, &fakeExecutor{})
				d := newDialler(t, nw)
				connect(t, d, "node")
				guest.disconnect(d.tr)
				synctest.Wait()

				answer := make(chan struct{})
				d.blockDials(answer, dialErr)
				results := make(chan error, callers)
				for range callers {
					go func() {
						_, err := d.At("node").Execute(t.Context(), ping)
						results <- err
					}()
				}
				synctest.Wait()
				close(answer)
				for range callers {
					err := <-results
					if dialErr == nil && err != nil {
						t.Errorf("Execute() = %v", err)
					}
					if dialErr != nil && (!errors.Is(err, dialErr) || !errors.Is(err, transport.ErrNotConnected)) {
						t.Errorf("Execute() = %v, want ErrNotConnected and the reason", err)
					}
				}
				synctest.Wait()
				if got := len(d.dials) - 1; got != 1 {
					t.Errorf("%d calls dialled %d times, want 1", callers, got)
				}
			})
		})
	}
}

func TestCallerGivesUpDuringADial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nw := newNetwork()
		serveNode(t, nw, 1, &fakeExecutor{})
		d := newDialler(t, nw)
		answer := make(chan struct{})
		d.blockDials(answer, nil)
		call := func(ctx context.Context) chan error {
			result := make(chan error, 1)
			go func() {
				_, err := d.At("node").Execute(ctx, ping)
				result <- err
			}()
			synctest.Wait()
			return result
		}

		first, cancelFirst := context.WithCancel(t.Context())
		second, cancelSecond := context.WithCancel(t.Context())
		defer cancelFirst()
		defer cancelSecond()
		dialling, waiting, patient := call(first), call(second), call(t.Context())

		cancelSecond()
		if err := <-waiting; !errors.Is(err, context.Canceled) || errors.Is(err, transport.ErrNotConnected) {
			t.Errorf("caller that stopped waiting: %v, want only context.Canceled", err)
		}
		cancelFirst()
		if err := <-dialling; !errors.Is(err, context.Canceled) || errors.Is(err, transport.ErrNotConnected) {
			t.Errorf("caller that stopped dialling: %v, want only context.Canceled", err)
		}
		synctest.Wait()
		if len(d.dials) != 2 {
			t.Errorf("%d dials, want one more by the caller that remains", len(d.dials))
		}
		close(answer)
		if err := <-patient; err != nil {
			t.Errorf("caller that remains: %v", err)
		}
	})
}

func TestShutdownDuringDialOfACall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDialler(t, newNetwork())
		d.blockDials(nil, nil)
		results := make(chan error, 2)
		for range 2 {
			go func() {
				_, err := d.At("node").Execute(t.Context(), ping)
				results <- err
			}()
		}
		synctest.Wait()
		if err := d.stop(); err != nil {
			t.Errorf("Run() = %v", err)
		}
		for range 2 {
			if err := <-results; !errors.Is(err, transport.ErrClosed) {
				t.Errorf("Execute() = %v, want ErrClosed", err)
			}
		}
	})
}
