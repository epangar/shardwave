package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/rrambul/shardwave/internal/discovery/static"
	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/executor/python"
	"github.com/rrambul/shardwave/internal/node"
	"github.com/rrambul/shardwave/internal/peer"
	"github.com/rrambul/shardwave/internal/transport"
	"github.com/rrambul/shardwave/internal/transport/tcp"
)

const (
	keyUsage    = "file holding this node's private key, created if missing (default: a new key each run)"
	deviceUsage = "where local stages run: auto, cpu, mps or cuda"

	defaultStageTimeout = time.Minute
)

func runNode(ctx context.Context, args []string, _, stderr io.Writer, log *slog.Logger) (err error) {
	fs := newFlags("node", stderr)
	listen := fs.String("listen", "127.0.0.1:7000", "address to accept peers on")
	peers := fs.String("peers", "", "comma-separated addresses to connect to")
	key := fs.String("key", "", keyUsage)
	serve := fs.String("serve", "", "comma-separated stages to serve, such as gpt2/0:6")
	device := fs.String("device", "auto", deviceUsage)
	stageTimeout := fs.Duration("stage-timeout", defaultStageTimeout, "how long a worker may take for a request before it is restarted")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if err := checkStageTimeout(*stageTimeout); err != nil {
		return usageError(fs, err)
	}
	id, err := loadIdentity(*key)
	if err != nil {
		return err
	}

	cfg := node.Config{
		ID:        id.ID(),
		Discovery: []transport.Discovery{static.New(splitList(*peers)...)},
		Logger:    log,
	}
	if ids := splitList(*serve); len(ids) > 0 {
		stages := make([]executor.StageID, len(ids))
		for i, s := range ids {
			stages[i] = executor.StageID(s)
		}
		log.Info("loading stages", "stages", *serve)
		var w *workers // not :=, which would hide the err that the defer sets
		w, err = startWorkers(ctx, stages, python.Config{Device: *device, Stderr: stderr, RequestTimeout: *stageTimeout}, log)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, w.Close()) }()
		cfg.Local = w
	}
	tr := tcp.New(id, tcp.Options{})
	if err := tr.Listen(ctx, *listen); err != nil {
		return errors.Join(err, tr.Close())
	}
	log.Info("listening", "node", id.ID().Short(), "addr", tr.Addr().String())
	cfg.Transport = tr
	return node.New(cfg).Run(ctx)
}

func checkStageTimeout(d time.Duration) error {
	if d <= 0 {
		return fmt.Errorf("--stage-timeout is %v, want more than 0", d)
	}
	return nil
}

func splitList(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' })
}

func loadIdentity(path string) (*peer.Identity, error) {
	if path == "" {
		return peer.Generate()
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("create key directory: %w", err)
	}
	return peer.LoadOrGenerate(path)
}
