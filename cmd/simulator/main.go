package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/sim"
)

type options struct {
	nodeA, nodeB   string
	chainA, chainB uint64
	seed           uint64
	ticks          uint64
	tick           time.Duration
	failureRate    float64
	abandonRate    float64
	reorgRate      float64
	curseRate      float64
}

func main() {
	var options options
	flag.StringVar(&options.nodeA, "node-a", "http://127.0.0.1:8545", "local-a JSON-RPC URL")
	flag.StringVar(&options.nodeB, "node-b", "http://127.0.0.1:8546", "local-b JSON-RPC URL")
	flag.Uint64Var(&options.chainA, "chain-id-a", 31337, "allowed development chain id for local-a")
	flag.Uint64Var(&options.chainB, "chain-id-b", 31338, "allowed development chain id for local-b")
	flag.Uint64Var(&options.seed, "seed", 1, "deterministic traffic seed")
	flag.Uint64Var(&options.ticks, "ticks", 0, "number of ticks to run; zero runs continuously")
	flag.DurationVar(&options.tick, "tick", time.Second, "traffic tick interval")
	flag.Float64Var(&options.failureRate, "failure-rate", 0.05, "failed execution and retry probability per tick")
	flag.Float64Var(&options.abandonRate, "unexecuted-rate", 0.02, "unexecuted message probability per tick")
	flag.Float64Var(&options.reorgRate, "reorg-rate", 0.01, "source reorganization probability per tick")
	flag.Float64Var(&options.curseRate, "curse-rate", 0.01, "curse and lift probability per tick")
	flag.Parse()
	if flag.NArg() != 0 {
		slog.Error("positional arguments are not accepted")
		os.Exit(2)
	}
	if err := run(context.Background(), options, core.SystemClock{}); err != nil {
		slog.Error("simulator stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, options options, clock core.Clock) error {
	configured := rates{Failure: options.failureRate, Abandon: options.abandonRate, Reorg: options.reorgRate, Curse: options.curseRate}
	for name, value := range map[string]float64{"failure-rate": configured.Failure, "unexecuted-rate": configured.Abandon, "reorg-rate": configured.Reorg, "curse-rate": configured.Curse} {
		if value < 0 || value > 1 {
			return fmt.Errorf("%s must be between zero and one", name)
		}
	}
	if options.tick <= 0 {
		return errors.New("tick must be positive")
	}
	// #nosec G404 -- the simulator requires reproducible, seeded traffic rather than cryptographic randomness.
	a, err := sim.NewClient(options.nodeA, []uint64{options.chainA}, clock, rand.New(rand.NewPCG(options.seed, 1)))
	if err != nil {
		return err
	}
	// #nosec G404 -- the simulator requires reproducible, seeded traffic rather than cryptographic randomness.
	b, err := sim.NewClient(options.nodeB, []uint64{options.chainB}, clock, rand.New(rand.NewPCG(options.seed, 2)))
	if err != nil {
		return err
	}
	deploymentA, err := a.Deploy(ctx, sim.LocalASelector, sim.LocalBSelector)
	if err != nil {
		return fmt.Errorf("deploy local-a: %w", err)
	}
	deploymentB, err := b.Deploy(ctx, sim.LocalBSelector, sim.LocalASelector)
	if err != nil {
		return fmt.Errorf("deploy local-b: %w", err)
	}
	for tick := uint64(0); ; tick++ {
		for _, action := range plan(options.seed, tick, configured) {
			if err := apply(ctx, action.Kind, a, b, deploymentA, deploymentB); err != nil {
				return fmt.Errorf("tick %d %s: %w", tick, action.Kind, err)
			}
		}
		if options.ticks != 0 && tick+1 == options.ticks {
			return nil
		}
		if err := clock.Sleep(ctx, options.tick); err != nil {
			return err
		}
	}
}

func apply(ctx context.Context, kind actionKind, a, b *sim.Client, deploymentA, deploymentB sim.Deployment) error {
	switch kind {
	case actionSend20A:
		return send20(ctx, a, b, deploymentA, deploymentB, false)
	case actionSend20B:
		return send20(ctx, b, a, deploymentB, deploymentA, false)
	case actionSend16A:
		return send16(ctx, a, b, deploymentA, deploymentB, false)
	case actionSend16B:
		return send16(ctx, b, a, deploymentB, deploymentA, false)
	case actionFailure:
		return send20(ctx, a, b, deploymentA, deploymentB, true)
	case actionAbandon:
		_, err := a.LeaveUnexecuted20(ctx, deploymentA, sim.SendOptions{})
		return err
	case actionReorg:
		send, err := a.Send20(ctx, deploymentA, sim.SendOptions{})
		if err != nil {
			return err
		}
		return a.Reorganize(ctx, 1, []sim.Replay{{TransactionHash: send.TransactionHash, BlockIndex: 0}})
	case actionCurse:
		if _, err := a.SetCurse(ctx, deploymentA, sim.CurseRampRMN, sim.LocalBSelector, false, true); err != nil {
			return err
		}
		_, err := a.SetCurse(ctx, deploymentA, sim.CurseRampRMN, sim.LocalBSelector, false, false)
		return err
	default:
		return fmt.Errorf("unknown action %q", kind)
	}
}

func send20(ctx context.Context, source, destination *sim.Client, sourceDeployment, destinationDeployment sim.Deployment, fail bool) error {
	send, err := source.Send20(ctx, sourceDeployment, sim.SendOptions{})
	if err != nil {
		return err
	}
	if _, err := source.AdvanceFinalizedTo(ctx, send.BlockNumber); err != nil {
		return err
	}
	if _, err := destination.Execute20(ctx, destinationDeployment, send, fail); err != nil {
		return err
	}
	if fail {
		_, err = destination.Retry20(ctx, destinationDeployment, send)
	}
	return err
}

func send16(ctx context.Context, source, destination *sim.Client, sourceDeployment, destinationDeployment sim.Deployment, fail bool) error {
	send, err := source.Send16(ctx, sourceDeployment, sim.SendOptions{})
	if err != nil {
		return err
	}
	if _, err := source.AdvanceFinalizedTo(ctx, send.BlockNumber); err != nil {
		return err
	}
	if _, err := destination.CommitRange(ctx, destinationDeployment, send, send.SequenceNumber); err != nil {
		return err
	}
	if _, err := destination.Execute16(ctx, destinationDeployment, send, fail); err != nil {
		return err
	}
	if fail {
		_, err = destination.Retry16(ctx, destinationDeployment, send)
	}
	return err
}
