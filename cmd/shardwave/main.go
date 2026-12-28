// Command shardwave runs a node of the mesh, generates text with a model that
// is split across nodes, and measures what the split costs.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

const usage = `usage: shardwave <command> [flags]

commands:
  node      join the mesh and optionally serve stages to other nodes
  generate  generate text with a model split into stages
  bench     measure a split model and write JSON to stdout
  split     work out which layers each machine gets from its memory

Run "shardwave <command> -h" for the flags of a command.
`

// errUsage means the problem was already explained to the user.
var errUsage = errors.New("usage")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // a second Ctrl-C kills
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// run returns the exit status. stderr must be safe for concurrent use.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	log := slog.New(slog.NewTextHandler(stderr, nil))
	commands := map[string]func(context.Context, []string, io.Writer, io.Writer, *slog.Logger) error{
		"node":     runNode,
		"generate": runGenerate,
		"bench":    runBench,
		"split":    runSplit,
	}
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	switch args[0] {
	case "-h", "--h", "-help", "--help": // what package flag takes for help
		fmt.Fprint(stderr, usage)
		return 0
	}
	command, ok := commands[args[0]]
	if !ok {
		fmt.Fprintf(stderr, "unknown command %q\n%s", args[0], usage)
		return 2
	}
	err := command(ctx, args[1:], stdout, stderr, log)
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, errUsage):
		return 2
	case ctx.Err() != nil:
		log.Info("stopped", "err", err) // being stopped is not a failure
		return 0
	default:
		log.Error("command failed", "err", err)
		return 1
	}
}

func newFlags(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet("shardwave "+name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

func parseFlags(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return errUsage // the flag set printed the reason
	}
	if fs.NArg() > 0 {
		return usageError(fs, fmt.Errorf("unexpected argument %q", fs.Arg(0)))
	}
	return nil
}

func usageError(fs *flag.FlagSet, err error) error {
	fmt.Fprintln(fs.Output(), err)
	fs.Usage()
	return errUsage
}
