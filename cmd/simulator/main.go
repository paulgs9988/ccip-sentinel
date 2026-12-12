package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/sim"
)

type options struct {
	nodeA, nodeB     string
	chainA, chainB   uint64
	seed             uint64
	ticks            uint64
	tick             time.Duration
	failureRate      float64
	abandonRate      float64
	reorgRate        float64
	curseRate        float64
	curseMinDuration time.Duration
}

func main() {
	var options options
	flag.StringVar(&options.nodeA, "node-a", "http://127.0.0.1:8545", "local-a JSON-RPC URL")
	flag.StringVar(&options.nodeB, "node-b", "http://127.0.0.1:8546", "local-b JSON-RPC URL")
	flag.Uint64Var(&options.chainA, "chain-id-a", 31337, "allowed development chain id for local-a (default 31337)")
	flag.Uint64Var(&options.chainB, "chain-id-b", 31338, "allowed development chain id for local-b (default 31338)")
	flag.Uint64Var(&options.seed, "seed", 1, "deterministic traffic seed")
	flag.Uint64Var(&options.ticks, "ticks", 0, "number of ticks to run; zero runs continuously")
	flag.DurationVar(&options.tick, "tick", time.Second, "traffic tick interval")
	flag.Float64Var(&options.failureRate, "failure-rate", 0.05, "failed execution and retry probability per tick")
	flag.Float64Var(&options.abandonRate, "unexecuted-rate", 0.02, "unexecuted message probability per tick")
	flag.Float64Var(&options.reorgRate, "reorg-rate", 0.01, "source reorganization probability per tick")
	flag.Float64Var(&options.curseRate, "curse-rate", 0.01, "curse start probability per tick")
	flag.DurationVar(&options.curseMinDuration, "curse-min-duration", 75*time.Second, "least curse duration; default exceeds the 60s lane-status interval")
	flag.Parse()
	if flag.NArg() != 0 {
		slog.Error("positional arguments are not accepted")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, options, core.SystemClock{})
	stop()
	if err != nil && !errors.Is(err, context.Canceled) {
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
	if options.curseMinDuration <= 0 {
		return errors.New("curse-min-duration must be positive")
	}
	minimumTicks := options.curseMinDuration / options.tick
	if options.curseMinDuration%options.tick != 0 {
		minimumTicks++
	}
	// #nosec G115 -- both durations are positive, so their quotient is non-negative.
	configured.CurseMinTicks = uint64(minimumTicks)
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
	deploymentA, err := a.DeployOrAttach(ctx, sim.LocalASelector, sim.LocalBSelector)
	if err != nil {
		return fmt.Errorf("deploy local-a: %w", err)
	}
	deploymentB, err := b.DeployOrAttach(ctx, sim.LocalBSelector, sim.LocalASelector)
	if err != nil {
		return fmt.Errorf("deploy local-b: %w", err)
	}
	var pending []pendingAction
	activeCurses := make(map[uint64]bool)
	for tick := uint64(0); ; tick++ {
		var err error
		pending, err = applyPending(ctx, tick, pending, activeCurses)
		if err != nil {
			return fmt.Errorf("tick %d delayed action: %w", tick, err)
		}
		if options.ticks == 0 || tick < options.ticks {
			for _, action := range plan(options.seed, tick, configured) {
				slog.Info("simulator action", "tick", tick, "kind", action.Kind, "variant", action.Variant, "delayTicks", action.DelayTicks)
				var scheduled *pendingAction
				if scheduled, err = apply(ctx, tick, action, a, b, deploymentA, deploymentB, activeCurses); err != nil {
					return fmt.Errorf("tick %d %s: %w", tick, action.Kind, err)
				}
				if scheduled != nil {
					pending = append(pending, *scheduled)
				}
			}
		}
		if options.ticks != 0 && tick >= options.ticks && len(pending) == 0 {
			return nil
		}
		if err := clock.Sleep(ctx, options.tick); err != nil {
			return err
		}
	}
}

type pendingAction struct {
	due         uint64
	kind        actionKind
	variant     uint64
	destination *sim.Client
	deployment  sim.Deployment
	send        sim.ActionResult
}

func applyPending(ctx context.Context, tick uint64, pending []pendingAction, activeCurses map[uint64]bool) ([]pendingAction, error) {
	remaining := pending[:0]
	for _, action := range pending {
		if action.due != tick {
			remaining = append(remaining, action)
			continue
		}
		switch action.kind {
		case actionFailure:
			if len(activeCurses) != 0 {
				action.due++
				remaining = append(remaining, action)
				continue
			}
			var err error
			if action.variant < 2 {
				_, err = action.destination.Retry20(ctx, action.deployment, action.send)
			} else {
				_, err = action.destination.Retry16(ctx, action.deployment, action.send)
			}
			if err != nil {
				return nil, err
			}
			slog.Info("simulator delayed action", "tick", tick, "kind", "retry", "variant", action.variant)
		case actionCurse:
			if _, err := action.destination.SetCurse(ctx, action.deployment, sim.CurseRampRMN, action.deployment.RemoteSelector, false, false); err != nil {
				return nil, err
			}
			delete(activeCurses, action.variant)
			slog.Info("simulator delayed action", "tick", tick, "kind", "lift", "variant", action.variant)
		case actionSend20A, actionSend20B, actionSend16A, actionSend16B, actionAbandon, actionReorg:
			return nil, fmt.Errorf("unknown delayed action %q", action.kind)
		}
	}
	return remaining, nil
}

func apply(ctx context.Context, tick uint64, action plannedAction, a, b *sim.Client, deploymentA, deploymentB sim.Deployment, activeCurses map[uint64]bool) (*pendingAction, error) {
	if action.Kind != actionCurse && len(activeCurses) != 0 {
		slog.Info("simulator action deferred by active curse", "tick", tick, "kind", action.Kind)
		return nil, nil
	}
	switch action.Kind {
	case actionSend20A:
		return nil, send20(ctx, a, b, deploymentA, deploymentB, false)
	case actionSend20B:
		return nil, send20(ctx, b, a, deploymentB, deploymentA, false)
	case actionSend16A:
		return nil, send16(ctx, a, b, deploymentA, deploymentB, false)
	case actionSend16B:
		return nil, send16(ctx, b, a, deploymentB, deploymentA, false)
	case actionFailure:
		source, destination, sourceDeployment, destinationDeployment, family16 := route(action.Variant, a, b, deploymentA, deploymentB)
		send, err := sendFailure(ctx, source, destination, sourceDeployment, destinationDeployment, family16)
		if err != nil {
			return nil, err
		}
		return &pendingAction{due: tick + action.DelayTicks, kind: actionFailure, variant: action.Variant, destination: destination, deployment: destinationDeployment, send: send}, nil
	case actionAbandon:
		source, _, sourceDeployment, _, _ := route(action.Variant%2, a, b, deploymentA, deploymentB)
		_, err := source.LeaveUnexecuted20(ctx, sourceDeployment, sim.SendOptions{})
		return nil, err
	case actionReorg:
		source, _, sourceDeployment, _, _ := route(action.Variant%2, a, b, deploymentA, deploymentB)
		send, err := source.Send20(ctx, sourceDeployment, sim.SendOptions{})
		if err != nil {
			return nil, err
		}
		return nil, source.Reorganize(ctx, 1, []sim.Replay{{TransactionHash: send.TransactionHash, BlockIndex: 0}})
	case actionCurse:
		if activeCurses[action.Variant] {
			return nil, nil
		}
		source, _, sourceDeployment, _, _ := route(action.Variant, a, b, deploymentA, deploymentB)
		if _, err := source.SetCurse(ctx, sourceDeployment, sim.CurseRampRMN, sourceDeployment.RemoteSelector, false, true); err != nil {
			return nil, err
		}
		activeCurses[action.Variant] = true
		return &pendingAction{due: tick + action.DelayTicks, kind: actionCurse, variant: action.Variant, destination: source, deployment: sourceDeployment}, nil
	default:
		return nil, fmt.Errorf("unknown action %q", action.Kind)
	}
}

func route(variant uint64, a, b *sim.Client, deploymentA, deploymentB sim.Deployment) (*sim.Client, *sim.Client, sim.Deployment, sim.Deployment, bool) {
	if variant%2 == 0 {
		return a, b, deploymentA, deploymentB, variant >= 2
	}
	return b, a, deploymentB, deploymentA, variant >= 2
}

func sendFailure(ctx context.Context, source, destination *sim.Client, sourceDeployment, destinationDeployment sim.Deployment, family16 bool) (sim.ActionResult, error) {
	if !family16 {
		send, err := source.Send20(ctx, sourceDeployment, sim.SendOptions{})
		if err != nil {
			return send, err
		}
		_, err = destination.Execute20(ctx, destinationDeployment, send, true)
		return send, err
	}
	send, err := source.Send16(ctx, sourceDeployment, sim.SendOptions{})
	if err != nil {
		return send, err
	}
	if _, err = destination.CommitRange(ctx, destinationDeployment, send, send.SequenceNumber); err != nil {
		return send, err
	}
	_, err = destination.Execute16(ctx, destinationDeployment, send, true)
	return send, err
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
