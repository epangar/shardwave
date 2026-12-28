package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/rrambul/shardwave/internal/executor"
	"github.com/rrambul/shardwave/internal/executor/python"
	"github.com/rrambul/shardwave/internal/node"
	"github.com/rrambul/shardwave/internal/pipeline"
	"github.com/rrambul/shardwave/internal/transport/tcp"
)

const (
	local       = "local"
	stagesUsage = "comma-separated stages in order, each model/first:end@local or @host:port"
)

// placement is a stage and where it runs: local or the address of a node.
type placement struct {
	stage executor.StageID
	where string
}

func parsePlacements(s string) ([]placement, error) {
	var ps []placement
	for _, item := range splitList(s) {
		stage, where, ok := strings.Cut(item, "@")
		if !ok || stage == "" || where == "" {
			return nil, fmt.Errorf("stage %q does not look like gpt2/0:6@local or gpt2/6:12@host:port", item)
		}
		ps = append(ps, placement{stage: executor.StageID(stage), where: where})
	}
	if len(ps) == 0 {
		return nil, errors.New("--stages is required")
	}
	ids := make([]executor.StageID, len(ps))
	for i, p := range ps {
		ids[i] = p.stage
	}
	return ps, pipeline.Check(ids)
}

// cluster is a node that serves nobody and runs pipelines on its own workers
// and on other nodes.
type cluster struct {
	node  *node.Node
	log   *slog.Logger
	stop  context.CancelFunc
	done  chan error
	local *workers
}

func openCluster(ctx context.Context, key string, log *slog.Logger) (*cluster, error) {
	id, err := loadIdentity(key)
	if err != nil {
		return nil, err
	}
	// Detached from ctx, so that sessions on other nodes can still be released
	// after Ctrl-C.
	ctx, stop := context.WithCancel(context.WithoutCancel(ctx))
	c := &cluster{
		node: node.New(node.Config{ID: id.ID(), Transport: tcp.New(id, tcp.Options{}), Logger: log}),
		log:  log,
		stop: stop,
		done: make(chan error, 1),
	}
	go func() { c.done <- c.node.Run(ctx) }()
	return c, nil
}

// pipelines connects to the nodes and starts the workers that plans need, and
// returns one pipeline per plan. It fails if any of them cannot be had now; a
// node that is lost later is dialled again when it is needed. Call it once.
func (c *cluster) pipelines(ctx context.Context, cfg python.Config, plans ...[]placement) ([]*pipeline.Pipeline, error) {
	where := map[string]executor.Executor{}
	var here []executor.StageID
	for _, plan := range plans {
		for _, p := range plan {
			if p.where == local {
				here = append(here, p.stage)
				continue
			}
			if where[p.where] != nil {
				continue
			}
			if _, err := c.node.Connect(ctx, p.where); err != nil {
				return nil, err
			}
			where[p.where] = c.node.At(p.where)
		}
	}
	w, err := startWorkers(ctx, here, cfg, c.log)
	if err != nil {
		return nil, err
	}
	c.local = w
	where[local] = w

	ps := make([]*pipeline.Pipeline, len(plans))
	for i, plan := range plans {
		stages := make([]pipeline.Stage, len(plan))
		for j, p := range plan {
			stages[j] = pipeline.Stage{ID: p.stage, Executor: where[p.where]}
		}
		if ps[i], err = pipeline.New(stages); err != nil {
			return nil, err
		}
	}
	return ps, nil
}

// close stops the workers and leaves the mesh.
func (c *cluster) close() error {
	var err error
	if c.local != nil {
		err = c.local.Close()
	}
	c.stop()
	return errors.Join(err, <-c.done)
}
