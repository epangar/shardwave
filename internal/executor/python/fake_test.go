package python

import (
	"bufio"
	"context"
	"encoding"
	"encoding/hex"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"slices"
	"testing"
	"time"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/executor/mock"
	"github.com/rrambul/shardwave/internal/protocol"
)

// The test binary re-executes itself as a fake worker when modeEnv is set.
const (
	modeEnv    = "SHARDWAVE_FAKE_WORKER"
	witnessEnv = "SHARDWAVE_FAKE_WITNESS"
)

// Fake worker modes.
const (
	modeServe      = "serve"
	modeHang       = "hang"         // serves, but survives the end of the connection
	modeParent     = "parent"       // like uv: spawns modeServe and waits
	modeParentHang = "parent-hang"  // spawns modeHang and waits
	modeStrangers  = "strangers"    // a silent, a short and a wrong-token connection come first
	modeNeverReady = "never-ready"  // never connects
	modeCrash      = "crash"        // exits before connecting
	modeOrphan     = "orphan-crash" // the parent crashes and leaves modeNeverReady behind
)

// Stages that make the fake worker misbehave. Every other stage goes to a mock.
const (
	stageHold      = "test/hold"  // answered, with its input, only after stageFlush
	stageFlush     = "test/flush" // answers itself, then held requests in reverse order
	stageStall     = "test/stall" // stops reading until the test resumes it
	stageCacheMiss = "test/cache-miss"
	stageBroken    = "test/broken"
	stageCrash     = "test/crash"
	stageGarbage   = "test/garbage"
	stageUnknownID = "test/unknown-id"
	stageMalformed = "test/malformed"
	stageBadError  = "test/malformed-error"
	stageWrongType = "test/wrong-type"
)

func TestMain(m *testing.M) {
	if mode := os.Getenv(modeEnv); mode != "" {
		os.Exit(runFake(mode))
	}
	os.Exit(m.Run())
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func dial(addr string) net.Conn {
	var d net.Dialer
	return must(d.DialContext(context.Background(), "tcp", addr))
}

func runFake(mode string) int {
	fs := flag.NewFlagSet("fake", flag.ExitOnError)
	addr := fs.String("connect", "", "")
	layers := fs.String("layers", "", "")
	model := fs.String("model", "", "")
	device := fs.String("device", "", "")
	dtype := fs.String("dtype", "", "")
	_ = fs.Parse(os.Args[1:]) // ExitOnError

	spawn := func(mode string) *exec.Cmd {
		cmd := exec.CommandContext(context.Background(), os.Args[0], os.Args[1:]...) //nolint:gosec // re-executes itself
		cmd.Env = append(os.Environ(), modeEnv+"="+mode)
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			panic(err)
		}
		return cmd
	}
	switch mode {
	case modeCrash:
		fmt.Fprintf(os.Stderr, "cannot load %s %s on %s in %s\n", *model, *layers, *device, *dtype)
		return 3
	case modeParent:
		_ = spawn(modeServe).Wait() // the status of the child does not matter here
		return 0
	case modeParentHang:
		_ = spawn(modeHang).Wait()
		return 0
	}

	// The witness connection tells the test what happened, and that this
	// process is gone when it closes.
	witness := dial(os.Getenv(witnessEnv))
	fmt.Fprintln(witness, "up")
	if mode == modeOrphan {
		spawn(modeNeverReady)
		_, _ = witness.Read(make([]byte, 1)) // the test says when the child is up
		return 4
	}
	if mode == modeNeverReady {
		hang()
	}

	token := protocol.Ready{Token: [32]byte(must(hex.DecodeString(os.Getenv(tokenEnv))))}
	if mode == modeStrangers {
		_ = dial(*addr) // silent, and open until the process ends
		short := dial(*addr)
		_, _ = short.Write([]byte{0, 0})
		_ = short.Close()
		wrong := dial(*addr)
		write(wrong, protocol.MsgReady, &protocol.Ready{})
		if _, err := wrong.Read(make([]byte, 1)); err == nil {
			panic("connection with the wrong token got an answer")
		}
	}
	conn := dial(*addr)
	write(conn, protocol.MsgReady, &token)
	serve(conn, witness, executor.StageID(*model+"/"+*layers))
	if mode == modeHang {
		fmt.Fprintln(witness, "disconnected")
		hang()
	}
	return 0
}

// hang never returns. An empty select would trip the runtime's deadlock check.
func hang() {
	for {
		time.Sleep(time.Hour)
	}
}

func write(conn net.Conn, typ protocol.MsgType, msg encoding.BinaryMarshaler) {
	if err := protocol.WriteFrame(conn, protocol.Frame{Type: typ, Payload: must(msg.MarshalBinary())}); err != nil {
		panic(err)
	}
}

func serve(conn, witness net.Conn, stage executor.StageID) {
	model := mock.New(stage)
	in := bufio.NewReader(conn)
	var held []protocol.Execute
	echo := func(m protocol.Execute) {
		write(conn, protocol.MsgResult, &protocol.Result{ID: m.ID, ComputeNanos: 42, Output: m.Input})
	}
	for {
		f, err := protocol.ReadFrame(in)
		if err != nil {
			return
		}
		if f.Type == protocol.MsgRelease {
			var m protocol.Release
			if err := m.UnmarshalBinary(f.Payload); err != nil {
				panic(err)
			}
			_ = model.Release(context.Background(), m.Session) // never fails
			continue
		}
		var m protocol.Execute
		if err := m.UnmarshalBinary(f.Payload); err != nil {
			panic(err)
		}
		switch m.Stage {
		case stageHold:
			held = append(held, m)
			fmt.Fprintln(witness, "held")
		case stageFlush:
			echo(m)
			for _, h := range slices.Backward(held) {
				echo(h)
			}
			held = nil
		case stageStall:
			_, _ = in.Peek(1) // returns once the next frame has begun to arrive
			fmt.Fprintln(witness, "stalled")
			_, _ = witness.Read(make([]byte, 1))
			echo(m)
		case stageCacheMiss:
			write(conn, protocol.MsgError, executor.ErrorMessage(m.ID, executor.ErrCacheMiss))
		case stageBroken:
			write(conn, protocol.MsgError, &protocol.Error{ID: m.ID, Code: protocol.CodeInternal, Message: "out of memory"})
		case stageCrash:
			os.Exit(3)
		case stageGarbage:
			_, _ = conn.Write([]byte("Traceback (most recent call last)"))
		case stageUnknownID:
			m.ID += 1000
			echo(m)
		case stageMalformed:
			_ = protocol.WriteFrame(conn, protocol.Frame{Type: protocol.MsgResult, Payload: []byte{1}})
		case stageBadError:
			_ = protocol.WriteFrame(conn, protocol.Frame{Type: protocol.MsgError, Payload: []byte{1}})
		case stageWrongType:
			write(conn, protocol.MsgPong, &protocol.Pong{})
		default:
			resp, err := model.Execute(context.Background(), executor.RequestFrom(&m))
			if err != nil {
				write(conn, protocol.MsgError, executor.ErrorMessage(m.ID, err))
				continue
			}
			write(conn, protocol.MsgResult, resp.Message(m.ID))
		}
	}
}
