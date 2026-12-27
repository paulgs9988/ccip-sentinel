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

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/config"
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
	ctx, stop := signalContext(context.Background())
	err := run(ctx, options, core.SystemClock{})
	stop()
	if err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("simulator stopped", "error", err)
		os.Exit(1)
	}
}

func signalContext(parent context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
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
	presetChainIDs := config.PresetChainIDs()
	aRandom := rand.New(rand.NewPCG(options.seed, 1)) // #nosec G404 -- reproducible simulator traffic.
	a, err := sim.NewClient(options.nodeA, []uint64{options.chainA}, clock, aRandom, presetChainIDs)
	if err != nil {
		return err
	}
	bRandom := rand.New(rand.NewPCG(options.seed, 2)) // #nosec G404 -- reproducible simulator traffic.
	b, err := sim.NewClient(options.nodeB, []uint64{options.chainB}, clock, bRandom, presetChainIDs)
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
	held := make(map[uint64][]deferredWork)
	for tick := uint64(0); ; tick++ {
		var err error
		pending, err = applyPending(ctx, tick, pending, activeCurses, held)
		if err != nil {
			return fmt.Errorf("tick %d delayed action: %w", tick, err)
		}
		for lane := uint64(0); lane < 2; lane++ {
			if activeCurses[lane] || len(held[lane]) == 0 {
				continue
			}
			var scheduled []pendingAction
			scheduled, err = drainHeld(ctx, tick, lane, held, a, b, deploymentA, deploymentB, activeCurses)
			if err != nil {
				return fmt.Errorf("tick %d resume lane %d: %w", tick, lane, err)
			}
			pending = append(pending, scheduled...)
		}
		if options.ticks == 0 || tick < options.ticks {
			for _, action := range plan(options.seed, tick, configured) {
				slog.Info("simulator action", "tick", tick, "kind", action.Kind, "variant", action.Variant, "delayTicks", action.DelayTicks)
				if action.Kind != actionCurse {
					if lane, blocked := plannedActionBlockedBy(action, activeCurses); blocked {
						held[lane] = append(held[lane], deferredWork{plannedTick: tick, planned: &action})
						slog.Info("simulator action held by lane curse", "tick", tick, "kind", action.Kind, "lane", lane, "actionLane", plannedLane(action))
						continue
					}
				}
				var scheduled *pendingAction
				if scheduled, err = apply(ctx, tick, action, a, b, deploymentA, deploymentB, activeCurses); err != nil {
					return fmt.Errorf("tick %d %s: %w", tick, action.Kind, err)
				}
				if scheduled != nil {
					pending = append(pending, *scheduled)
				}
			}
		}
		if options.ticks != 0 && tick >= options.ticks && len(pending) == 0 && heldCount(held) == 0 {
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
	lane        uint64
	version     core.MessageVersion
	finalized   core.BlockRef
	source      sim.Deployment
}

type deferredWork struct {
	plannedTick uint64
	planned     *plannedAction
	retry       *pendingAction
}

func applyPending(ctx context.Context, tick uint64, pending []pendingAction, activeCurses map[uint64]bool, held map[uint64][]deferredWork) ([]pendingAction, error) {
	remaining := pending[:0]
	for _, action := range pending {
		if action.due != tick {
			remaining = append(remaining, action)
			continue
		}
		switch action.kind {
		case actionFailure:
			blockedLane := destinationLane(action.lane)
			if activeCurses[blockedLane] {
				copyOfAction := action
				held[blockedLane] = append(held[blockedLane], deferredWork{retry: &copyOfAction})
				slog.Info("simulator retry held by lane curse", "tick", tick, "lane", blockedLane, "actionLane", action.lane, "messageID", action.send.MessageID)
				continue
			}
			if err := executeRetry(ctx, tick, action); err != nil {
				return nil, err
			}
		case actionCurse:
			lift, err := action.destination.SetCurse(ctx, action.deployment, sim.CurseRampRMN, action.deployment.RemoteSelector, false, false)
			if err != nil {
				return nil, err
			}
			delete(activeCurses, action.variant)
			slog.Info("simulator delayed action", "tick", tick, "kind", "lift", "variant", action.variant, "lane", action.variant, "source", action.deployment.ChainSelector, "transactionHash", lift.TransactionHash, "blockNumber", lift.BlockNumber)
		case actionSend20A, actionSend20B, actionSend16A, actionSend16B, actionAbandon, actionReorg:
			return nil, fmt.Errorf("unknown delayed action %q", action.kind)
		}
	}
	return remaining, nil
}

func drainHeld(ctx context.Context, tick, lane uint64, held map[uint64][]deferredWork, a, b *sim.Client, deploymentA, deploymentB sim.Deployment, activeCurses map[uint64]bool) ([]pendingAction, error) {
	work := held[lane]
	delete(held, lane)
	var scheduled []pendingAction
	for _, item := range work {
		if item.retry != nil {
			if blockedLane := destinationLane(item.retry.lane); activeCurses[blockedLane] {
				held[blockedLane] = append(held[blockedLane], item)
				continue
			}
			if err := executeRetry(ctx, tick, *item.retry); err != nil {
				return nil, err
			}
			slog.Info("simulator held action resumed", "tick", tick, "kind", "retry", "lane", lane, "actionLane", item.retry.lane, "originalTick", item.retry.due, "messageID", item.retry.send.MessageID)
			continue
		}
		if blockedLane, blocked := plannedActionBlockedBy(*item.planned, activeCurses); blocked {
			held[blockedLane] = append(held[blockedLane], item)
			continue
		}
		result, err := apply(ctx, tick, *item.planned, a, b, deploymentA, deploymentB, activeCurses)
		if err != nil {
			return nil, err
		}
		if result != nil {
			scheduled = append(scheduled, *result)
		}
		slog.Info("simulator held action resumed", "tick", tick, "kind", item.planned.Kind, "lane", lane, "actionLane", plannedLane(*item.planned), "originalTick", item.plannedTick)
	}
	return scheduled, nil
}

func executeRetry(ctx context.Context, tick uint64, action pendingAction) error {
	var result sim.ActionResult
	var err error
	if action.version == core.Version20 {
		result, err = action.destination.Retry20(ctx, action.deployment, action.send)
	} else {
		result, err = action.destination.Retry16(ctx, action.deployment, action.send)
	}
	if err != nil {
		return err
	}
	logExecution(tick, action.source, action.deployment, action.send, action.finalized, result, action.version)
	slog.Info("simulator delayed action", "tick", tick, "kind", "retry", "variant", action.variant)
	return nil
}

func apply(ctx context.Context, tick uint64, action plannedAction, a, b *sim.Client, deploymentA, deploymentB sim.Deployment, activeCurses map[uint64]bool) (*pendingAction, error) {
	switch action.Kind {
	case actionSend20A:
		return nil, send20(ctx, tick, a, b, deploymentA, deploymentB, false)
	case actionSend20B:
		return nil, send20(ctx, tick, b, a, deploymentB, deploymentA, false)
	case actionSend16A:
		return nil, send16(ctx, tick, a, b, deploymentA, deploymentB, false)
	case actionSend16B:
		return nil, send16(ctx, tick, b, a, deploymentB, deploymentA, false)
	case actionFailure:
		source, destination, sourceDeployment, destinationDeployment, family16 := route(action.Variant, a, b, deploymentA, deploymentB)
		send, finalized, version, err := sendFailure(ctx, tick, source, destination, sourceDeployment, destinationDeployment, family16)
		if err != nil {
			return nil, err
		}
		return &pendingAction{due: tick + action.DelayTicks, kind: actionFailure, variant: action.Variant, destination: destination, deployment: destinationDeployment, send: send, lane: action.Variant % 2, version: version, finalized: finalized, source: sourceDeployment}, nil
	case actionAbandon:
		source, _, sourceDeployment, _, _ := route(action.Variant%2, a, b, deploymentA, deploymentB)
		payload := []byte(fmt.Sprintf("sim-abandon-%d-%d", tick, action.Variant%2))
		send, err := source.LeaveUnexecuted20(ctx, sourceDeployment, sim.SendOptions{Payload: payload})
		if err == nil {
			slog.Info("simulator abandon", "tick", tick, "lane", action.Variant%2, "source", sourceDeployment.ChainSelector, "destination", sourceDeployment.RemoteSelector, "messageID", send.MessageID, "transactionHash", send.TransactionHash, "sendBlock", send.BlockNumber, "payload", string(payload))
		}
		return nil, err
	case actionReorg:
		source, _, sourceDeployment, _, _ := route(action.Variant%2, a, b, deploymentA, deploymentB)
		return nil, reorganizeTraffic(ctx, tick, action.Variant%2, source, sourceDeployment)
	case actionCurse:
		if activeCurses[action.Variant] {
			return nil, nil
		}
		source, _, sourceDeployment, _, _ := route(action.Variant, a, b, deploymentA, deploymentB)
		curse, err := source.SetCurse(ctx, sourceDeployment, sim.CurseRampRMN, sourceDeployment.RemoteSelector, false, true)
		if err != nil {
			return nil, err
		}
		activeCurses[action.Variant] = true
		slog.Info("simulator curse", "tick", tick, "lane", action.Variant, "source", sourceDeployment.ChainSelector, "transactionHash", curse.TransactionHash, "blockNumber", curse.BlockNumber)
		return &pendingAction{due: tick + action.DelayTicks, kind: actionCurse, variant: action.Variant, destination: source, deployment: sourceDeployment}, nil
	default:
		return nil, fmt.Errorf("unknown action %q", action.Kind)
	}
}

func plannedLane(action plannedAction) uint64 {
	switch action.Kind {
	case actionSend20A, actionSend16A:
		return 0
	case actionSend20B, actionSend16B:
		return 1
	case actionFailure, actionAbandon, actionReorg, actionCurse:
		return action.Variant % 2
	default:
		return 0
	}
}

func plannedActionBlockedBy(action plannedAction, activeCurses map[uint64]bool) (uint64, bool) {
	sourceLane := plannedLane(action)
	if activeCurses[sourceLane] {
		return sourceLane, true
	}
	switch action.Kind {
	case actionSend20A, actionSend20B, actionSend16A, actionSend16B, actionFailure:
		destination := destinationLane(sourceLane)
		return destination, activeCurses[destination]
	case actionAbandon, actionReorg:
		return sourceLane, false
	case actionCurse:
		return sourceLane, false
	}
	return sourceLane, false
}

func destinationLane(sourceLane uint64) uint64 {
	return (sourceLane + 1) % 2
}

func heldCount(held map[uint64][]deferredWork) int {
	count := 0
	for _, actions := range held {
		count += len(actions)
	}
	return count
}

func route(variant uint64, a, b *sim.Client, deploymentA, deploymentB sim.Deployment) (*sim.Client, *sim.Client, sim.Deployment, sim.Deployment, bool) {
	if variant%2 == 0 {
		return a, b, deploymentA, deploymentB, variant >= 2
	}
	return b, a, deploymentB, deploymentA, variant >= 2
}

func sendFailure(ctx context.Context, tick uint64, source, destination *sim.Client, sourceDeployment, destinationDeployment sim.Deployment, family16 bool) (sim.ActionResult, core.BlockRef, core.MessageVersion, error) {
	if !family16 {
		send, err := source.Send20(ctx, sourceDeployment, sim.SendOptions{})
		if err != nil {
			return send, core.BlockRef{}, core.Version20, err
		}
		finalized, err := finalizeSourceSend(ctx, source, send)
		if err != nil {
			return send, finalized, core.Version20, err
		}
		execution, err := destination.Execute20(ctx, destinationDeployment, send, true)
		if err == nil {
			logExecution(tick, sourceDeployment, destinationDeployment, send, finalized, execution, core.Version20)
		}
		return send, finalized, core.Version20, err
	}
	send, err := source.Send16(ctx, sourceDeployment, sim.SendOptions{})
	if err != nil {
		return send, core.BlockRef{}, core.Version16, err
	}
	finalized, err := finalizeSourceSend(ctx, source, send)
	if err != nil {
		return send, finalized, core.Version16, err
	}
	if _, err = destination.CommitRange(ctx, destinationDeployment, send, send.SequenceNumber); err != nil {
		return send, finalized, core.Version16, err
	}
	execution, err := destination.Execute16(ctx, destinationDeployment, send, true)
	if err == nil {
		logExecution(tick, sourceDeployment, destinationDeployment, send, finalized, execution, core.Version16)
	}
	return send, finalized, core.Version16, err
}

func send20(ctx context.Context, tick uint64, source, destination *sim.Client, sourceDeployment, destinationDeployment sim.Deployment, fail bool) error {
	send, err := source.Send20(ctx, sourceDeployment, sim.SendOptions{})
	if err != nil {
		return err
	}
	finalized, err := finalizeSourceSend(ctx, source, send)
	if err != nil {
		return err
	}
	execution, err := destination.Execute20(ctx, destinationDeployment, send, fail)
	if err != nil {
		return err
	}
	logExecution(tick, sourceDeployment, destinationDeployment, send, finalized, execution, core.Version20)
	if fail {
		_, err = destination.Retry20(ctx, destinationDeployment, send)
	}
	return err
}

func send16(ctx context.Context, tick uint64, source, destination *sim.Client, sourceDeployment, destinationDeployment sim.Deployment, fail bool) error {
	send, err := source.Send16(ctx, sourceDeployment, sim.SendOptions{})
	if err != nil {
		return err
	}
	finalized, err := finalizeSourceSend(ctx, source, send)
	if err != nil {
		return err
	}
	if _, err := destination.CommitRange(ctx, destinationDeployment, send, send.SequenceNumber); err != nil {
		return err
	}
	execution, err := destination.Execute16(ctx, destinationDeployment, send, fail)
	if err != nil {
		return err
	}
	logExecution(tick, sourceDeployment, destinationDeployment, send, finalized, execution, core.Version16)
	if fail {
		_, err = destination.Retry16(ctx, destinationDeployment, send)
	}
	return err
}

func finalizeSourceSend(ctx context.Context, source *sim.Client, send sim.ActionResult) (core.BlockRef, error) {
	finalized, err := source.AdvanceFinalizedTo(ctx, send.BlockNumber)
	if err != nil {
		return core.BlockRef{}, err
	}
	if finalized.Number < send.BlockNumber {
		return core.BlockRef{}, fmt.Errorf("source finalized block %d is below send block %d", finalized.Number, send.BlockNumber)
	}
	return finalized, nil
}

func logExecution(tick uint64, source, destination sim.Deployment, send sim.ActionResult, finalized core.BlockRef, execution sim.ActionResult, version core.MessageVersion) {
	slog.Info("simulator execution", "tick", tick, "version", version, "source", source.ChainSelector, "destination", destination.ChainSelector, "messageID", send.MessageID, "sendBlock", send.BlockNumber, "finalBlock", finalized.Number, "finalHash", finalized.Hash, "transactionHash", execution.TransactionHash, "executionBlock", execution.BlockNumber, "state", execution.State)
}

func reorganizeTraffic(ctx context.Context, tick, lane uint64, source *sim.Client, deployment sim.Deployment) error {
	payload := []byte(fmt.Sprintf("sim-reorg-%d-%d", tick, lane))
	send, err := source.Send20(ctx, deployment, sim.SendOptions{Payload: payload})
	if err != nil {
		return err
	}
	// Add a newer block and replay into it. Besides exercising BlockIndex, this
	// ensures the replayed transaction cannot recreate an identical block hash
	// when several actions are mined within one wall-clock second.
	if err := source.MoveTime(ctx, time.Second); err != nil {
		return err
	}
	newest, err := source.Block(ctx, "latest")
	if err != nil {
		return err
	}
	if err := source.Reorganize(ctx, 2, []sim.Replay{{TransactionHash: send.TransactionHash, BlockIndex: 1}}); err != nil {
		return err
	}
	for _, removed := range []core.Hash{send.BlockHash, newest.Hash} {
		oldExists, err := source.HasBlockHash(ctx, removed)
		if err != nil {
			return err
		}
		if oldExists {
			return fmt.Errorf("reorganization retained removed block %s", removed)
		}
	}
	oldestReplacement, err := source.Block(ctx, fmt.Sprintf("0x%x", send.BlockNumber))
	if err != nil {
		return err
	}
	replacement, err := source.Block(ctx, fmt.Sprintf("0x%x", send.BlockNumber+1))
	if err != nil {
		return err
	}
	logs, err := source.Logs(ctx, send.BlockNumber+1, send.BlockNumber+1, []core.Address{deployment.OnRamp20})
	if err != nil {
		return err
	}
	found := false
	for _, log := range logs {
		event, decodeErr := ccip.Decode(log)
		message, ok := event.(ccip.Send)
		if decodeErr == nil && ok && message.MessageID == send.MessageID && log.TxHash == send.TransactionHash && log.BlockHash == replacement.Hash {
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("replayed transaction %s was not found in replacement block %s", send.TransactionHash, replacement.Hash)
	}
	slog.Info("simulator reorganization", "tick", tick, "lane", lane, "source", deployment.ChainSelector, "messageID", send.MessageID, "transactionHash", send.TransactionHash, "blockNumber", send.BlockNumber+1, "removedBlockHashes", send.BlockHash.Hex()+","+newest.Hash.Hex(), "replacementBlockHashes", oldestReplacement.Hash.Hex()+","+replacement.Hash.Hex(), "payload", string(payload))
	return nil
}
