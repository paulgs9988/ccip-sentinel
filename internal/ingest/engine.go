package ingest

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

const (
	liveSourceLabel       = "live"
	secondOpinionAttempts = 3
)

var errSecondOpinionUnavailable = errors.New("second opinion remained unavailable")

// Dependencies are the package boundaries used by an Engine.
type Dependencies struct {
	Pinner    core.Pinner
	View      core.ChainView
	Window    core.BlockWindowWriter
	Leases    core.LeaseManager
	Incidents core.IncidentStore
	Sink      core.LogSink
	Clock     core.Clock
}

// Engine follows one chain under one fencing lease.
type Engine struct {
	chain        core.ChainID
	config       Config
	deps         Dependencies
	pool         *pgxpool.Pool
	metrics      engineMetrics
	rand         *rand.Rand
	randMu       sync.Mutex
	runMu        sync.Mutex
	backfillMu   sync.Mutex
	backfillWake chan struct{}
}

// NewEngine constructs an engine for one chain and registers its metrics.
func NewEngine(
	chain core.ChainID,
	config Config,
	deps Dependencies,
	pool *pgxpool.Pool,
	reg prometheus.Registerer,
) (*Engine, error) {
	if chain == 0 {
		return nil, core.Errorf(core.KindInvalidRequest, "ingest.new", "chain id must be positive")
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if deps.Pinner == nil || deps.View == nil || deps.Window == nil || deps.Leases == nil ||
		deps.Incidents == nil || deps.Sink == nil || deps.Clock == nil {
		return nil, core.Errorf(core.KindInvalidRequest, "ingest.new", "all dependencies are required")
	}
	if pool == nil {
		return nil, core.Errorf(core.KindInvalidRequest, "ingest.new", "nil database pool")
	}
	if reg == nil {
		return nil, core.Errorf(core.KindInvalidRequest, "ingest.new", "nil metrics registerer")
	}
	config = config.withDefaults()
	metrics, err := newEngineMetrics(reg)
	if err != nil {
		return nil, err
	}
	random := config.Rand
	if random == nil {
		var seed [16]byte
		if _, err := cryptorand.Read(seed[:]); err != nil {
			return nil, core.E(core.KindUnknown, "ingest.new.random", err)
		}
		// Full-jitter scheduling needs independent, not cryptographic, output;
		// the generator is seeded from crypto/rand to avoid synchronized runs.
		random = rand.New(rand.NewPCG( //nolint:gosec // Jitter is non-security scheduling randomness.
			binary.LittleEndian.Uint64(seed[:8]),
			binary.LittleEndian.Uint64(seed[8:]),
		))
	}
	engine := &Engine{
		chain:   chain,
		config:  config,
		deps:    deps,
		pool:    pool,
		metrics: metrics,
		rand:    random,
	}
	engine.metrics.batches.WithLabelValues(config.ChainName, liveSourceLabel, "ok").Add(0)
	engine.metrics.batches.WithLabelValues(config.ChainName, string(core.SourceBackfill), "ok").Add(0)
	engine.metrics.logs.WithLabelValues(config.ChainName, liveSourceLabel).Add(0)
	engine.metrics.logs.WithLabelValues(config.ChainName, string(core.SourceBackfill)).Add(0)
	engine.metrics.duration.WithLabelValues(config.ChainName, liveSourceLabel, "fetch")
	engine.metrics.duration.WithLabelValues(config.ChainName, liveSourceLabel, "write")
	engine.metrics.duration.WithLabelValues(config.ChainName, string(core.SourceBackfill), "fetch")
	engine.metrics.duration.WithLabelValues(config.ChainName, string(core.SourceBackfill), "write")
	engine.metrics.logsOrphaned.WithLabelValues(config.ChainName).Add(0)
	engine.metrics.batches.WithLabelValues(config.ChainName, string(core.SourceReconcile), "ok").Add(0)
	engine.metrics.logs.WithLabelValues(config.ChainName, string(core.SourceReconcile)).Add(0)
	for _, outcome := range []string{"match", "repaired", "inconclusive"} {
		engine.metrics.reconcileRuns.WithLabelValues(config.ChainName, outcome).Add(0)
	}
	engine.metrics.reconcileMissing.WithLabelValues(config.ChainName).Add(0)
	engine.metrics.reconcileExtra.WithLabelValues(config.ChainName).Add(0)
	return engine, nil
}

// Run follows the chain until ctx ends, the lease is lost or fenced, or a
// stale filter is detected.
func (e *Engine) Run(ctx context.Context, lease core.Lease, filter core.LogFilter) error {
	if !e.runMu.TryLock() {
		return core.Errorf(core.KindInvalidRequest, "ingest.run", "engine is already running")
	}
	defer e.runMu.Unlock()

	filter = filter.Normalize()
	if err := filter.Validate(); err != nil {
		return core.E(core.KindInvalidRequest, "ingest.run", err)
	}
	wantLease := "ingest/" + e.chain.String()
	if lease.Name != wantLease {
		return core.Errorf(core.KindInvalidRequest, "ingest.run", "lease %q does not protect %q", lease.Name, wantLease)
	}
	e.startRunGauges()
	defer e.removeRunGauges()
	if err := e.prepareCursor(ctx, lease, filter); err != nil {
		return err
	}
	if retrier, ok := e.deps.Sink.(core.LogRetrier); ok {
		if err := e.retryQuarantined(ctx, lease, filter, retrier); err != nil {
			return err
		}
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	e.backfillMu.Lock()
	e.backfillWake = make(chan struct{}, e.config.BackfillWorkers)
	e.backfillMu.Unlock()
	defer func() {
		e.backfillMu.Lock()
		e.backfillWake = nil
		e.backfillMu.Unlock()
	}()
	workerErrors := make(chan error, e.config.BackfillWorkers)
	var workers sync.WaitGroup
	claims := newBackfillClaims()
	for range e.config.BackfillWorkers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			err := e.runBackfillWorker(runCtx, lease, claims)
			if errors.Is(err, context.Canceled) {
				return
			}
			select {
			case workerErrors <- err:
			default:
			}
			cancel()
		}()
	}
	liveErr := e.runLive(runCtx, lease, filter)
	cancel()
	workers.Wait()
	select {
	case workerErr := <-workerErrors:
		return workerErr
	default:
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return liveErr
}

func (e *Engine) notifyBackfills() {
	e.backfillMu.Lock()
	wake := e.backfillWake
	e.backfillMu.Unlock()
	if wake == nil {
		return
	}
	for range e.config.BackfillWorkers {
		select {
		case wake <- struct{}{}:
		default:
			return
		}
	}
}

func (e *Engine) waitForBackfill(ctx context.Context, retryAfter time.Duration) error {
	e.backfillMu.Lock()
	wake := e.backfillWake
	e.backfillMu.Unlock()
	if wake == nil {
		return ctx.Err()
	}
	if retryAfter > 0 {
		timer := e.deps.Clock.NewTimer(retryAfter)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
			return nil
		case <-timer.C():
			return nil
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-wake:
		return nil
	}
}

func (e *Engine) startRunGauges() {
	chain := e.config.ChainName
	e.metrics.nextBlock.WithLabelValues(chain).Set(0)
	e.metrics.lagBlocks.WithLabelValues(chain).Set(0)
	e.metrics.lagSeconds.WithLabelValues(chain).Set(0)
	e.metrics.span.WithLabelValues(chain).Set(float64(e.config.InitialSpan))
	e.metrics.backfillRemaining.WithLabelValues(chain).Set(0)
}

func (e *Engine) removeRunGauges() {
	chain := e.config.ChainName
	e.metrics.nextBlock.DeleteLabelValues(chain)
	e.metrics.lagBlocks.DeleteLabelValues(chain)
	e.metrics.lagSeconds.DeleteLabelValues(chain)
	e.metrics.span.DeleteLabelValues(chain)
	e.metrics.backfillRemaining.DeleteLabelValues(chain)
}

func terminalRunError(_ context.Context, err error) bool {
	return errors.Is(err, core.ErrFenced) || errors.Is(err, core.ErrLeaseLost) ||
		errors.Is(err, ErrStaleFilter)
}

func (e *Engine) prepareCursor(ctx context.Context, lease core.Lease, filter core.LogFilter) error {
	attempt := 0
	var providersDownSince time.Time
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := e.readCursor(ctx)
		switch {
		case err == nil:
			if err := e.synchronizeFilter(ctx, lease, filter); err == nil {
				return nil
			} else if terminalRunError(ctx, err) {
				return err
			}
			if err := e.sleepRetry(ctx, attempt); err != nil {
				return err
			}
			attempt++
			continue
		case !errors.Is(err, errNoCursor):
			if err := e.sleepRetry(ctx, attempt); err != nil {
				return err
			}
			attempt++
			continue
		}

		client, release, err := e.deps.Pinner.Pin(ctx)
		if err != nil {
			now := e.deps.Clock.Now()
			if providersDownSince.IsZero() {
				providersDownSince = now
			}
			if now.Sub(providersDownSince) >= e.config.DegradedAfter {
				if statusErr := e.markProvidersDown(ctx, lease, err); statusErr != nil &&
					terminalRunError(ctx, statusErr) {
					return statusErr
				}
			}
			if sleepErr := e.sleepRetry(ctx, attempt); sleepErr != nil {
				return sleepErr
			}
			attempt++
			continue
		}
		// The incident may have been opened by an earlier process, so every run
		// resolves it after its first successful pin rather than relying on an
		// in-memory outage marker.
		if err := e.resolveProvidersDown(ctx, lease); err != nil {
			release()
			if terminalRunError(ctx, err) {
				return err
			}
			if sleepErr := e.sleepRetry(ctx, attempt); sleepErr != nil {
				return sleepErr
			}
			attempt++
			continue
		}
		providersDownSince = time.Time{}
		observation, err := e.deps.View.Observe(ctx, client)
		if err != nil {
			release()
			if sleepErr := e.sleepRetry(ctx, attempt); sleepErr != nil {
				return sleepErr
			}
			attempt++
			continue
		}
		start, err := e.startHeader(ctx, client, observation)
		release()
		if err != nil {
			if sleepErr := e.sleepRetry(ctx, attempt); sleepErr != nil {
				return sleepErr
			}
			attempt++
			continue
		}
		if err := e.createCursor(ctx, lease, filter, start); err != nil {
			if terminalRunError(ctx, err) {
				return err
			}
			if sleepErr := e.sleepRetry(ctx, attempt); sleepErr != nil {
				return sleepErr
			}
			attempt++
			continue
		}
		if err := e.synchronizeFilter(ctx, lease, filter); err != nil {
			if terminalRunError(ctx, err) {
				return err
			}
			if sleepErr := e.sleepRetry(ctx, attempt); sleepErr != nil {
				return sleepErr
			}
			attempt++
			continue
		}
		return nil
	}
}

func (e *Engine) startHeader(
	ctx context.Context,
	client core.ChainClient,
	observation core.Observation,
) (core.Header, error) {
	switch e.config.Start.Mode {
	case StartAtFinalized:
		return observation.Finalized, nil
	case StartAtBlock:
		if observation.Head.Number == e.config.Start.Block {
			return observation.Head, nil
		}
		if observation.Finalized.Number == e.config.Start.Block {
			return observation.Finalized, nil
		}
		return client.HeaderByNumber(ctx, e.config.Start.Block)
	case StartAtHeadMinus:
		number := uint64(0)
		if observation.Head.Number > e.config.Start.HeadMinus {
			number = observation.Head.Number - e.config.Start.HeadMinus
		}
		if number == observation.Head.Number {
			return observation.Head, nil
		}
		if number == observation.Finalized.Number {
			return observation.Finalized, nil
		}
		return client.HeaderByNumber(ctx, number)
	default:
		return core.Header{}, core.Errorf(core.KindInvalidRequest, "ingest.start", "unknown start mode %q", e.config.Start.Mode)
	}
}

func (e *Engine) retryQuarantined(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	retrier core.LogRetrier,
) error {
	attempt := 0
	countedFailures := 0
	var failureSince time.Time
	for {
		more := false
		err := store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
			if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
				return err
			}
			cursor, err := e.lockCursor(ctx, tx)
			if err != nil {
				return err
			}
			if cursor.filterHash != filter.Fingerprint() {
				return ErrStaleFilter
			}
			position, err := e.readPositionInTx(ctx, tx)
			if err != nil {
				return err
			}
			retry := core.LogRetry{
				ChainID:         e.chain,
				At:              e.deps.Clock.Now(),
				FinalizedKnown:  position.finalizedKnown,
				FinalizedNumber: position.finalized.Number,
				HeadTime:        position.headTime,
				Limit:           e.config.LogRetryLimit,
			}
			more, err = retrier.RetryLogs(ctx, tx, retry)
			return err
		})
		if err != nil {
			if terminalRunError(ctx, err) {
				return err
			}
			if e.countsAgainstRange(failureRangeWrite, err) {
				countedFailures++
				if countedFailures >= e.config.PoisonAttempts {
					slog.Error("quarantined log retry failed repeatedly; ingestion will continue",
						"chain", e.config.ChainName, "chain_id", e.chain,
						"attempts", countedFailures, "error", err)
					return nil
				}
			} else {
				now := e.deps.Clock.Now()
				if failureSince.IsZero() {
					failureSince = now
				}
				if now.Sub(failureSince) >= e.config.DegradedAfter {
					if statusErr := e.markObservationDegraded(
						ctx, lease, "quarantined log retry is failing", err,
					); statusErr != nil && terminalRunError(ctx, statusErr) {
						return statusErr
					}
				}
			}
			if sleepErr := e.sleepRetry(ctx, attempt); sleepErr != nil {
				return sleepErr
			}
			attempt++
			continue
		}
		attempt = 0
		countedFailures = 0
		failureSince = time.Time{}
		if !more {
			return nil
		}
	}
}

type cycleFailureSource uint8

const (
	failureAuxiliary cycleFailureSource = iota
	failureRangeRead
	failureRangeWrite
)

type spanState struct {
	span         uint64
	good         uint64
	ceiling      uint64
	ceilingUntil time.Time
}

func (s *spanState) current(now time.Time) uint64 {
	if s.ceiling > 0 && !now.Before(s.ceilingUntil) {
		s.ceiling = 0
		s.ceilingUntil = time.Time{}
	}
	if s.ceiling > 0 {
		return min(s.span, s.ceiling)
	}
	return s.span
}

func (s *spanState) failed(attempted uint64, now time.Time, memory time.Duration) {
	half := max(uint64(1), attempted/2)
	if s.good > 0 && s.good < attempted {
		s.ceiling = s.good
		s.span = s.good
	} else {
		s.ceiling = half
		s.span = half
	}
	s.ceilingUntil = now.Add(memory)
}

func (s *spanState) succeeded(attempted, maximum uint64, fullRead bool, now time.Time) {
	if fullRead && attempted > 0 {
		s.good = attempted
	}
	growth := max(uint64(1), s.span/8)
	if growth > maximum-s.span {
		s.span = maximum
	} else {
		s.span += growth
	}
	if s.ceiling > 0 && now.Before(s.ceilingUntil) {
		s.span = min(s.span, s.ceiling)
	}
}

type poisonState struct {
	from     uint64
	set      bool
	attempts int
}

func (p *poisonState) fail(from uint64) int {
	if !p.set || p.from != from {
		p.from = from
		p.set = true
		p.attempts = 0
	}
	p.attempts++
	return p.attempts
}

func (p *poisonState) clear() { *p = poisonState{} }

func (e *Engine) handleCycleFailure(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	from uint64,
	cause error,
	source cycleFailureSource,
	poison *poisonState,
	retryAttempt *int,
) error {
	if terminalRunError(ctx, cause) {
		return cause
	}
	if e.countsAgainstRange(source, cause) && poison.fail(from) >= e.config.PoisonAttempts {
		haltErr := e.haltRange(ctx, lease, filter, from, cause)
		if haltErr == nil {
			*retryAttempt = 0
			return nil
		}
		if terminalRunError(ctx, haltErr) {
			return haltErr
		}
	}
	if err := e.sleepRetry(ctx, *retryAttempt); err != nil {
		return err
	}
	(*retryAttempt)++
	return nil
}

func (e *Engine) runLive(ctx context.Context, lease core.Lease, filter core.LogFilter) error {
	span := spanState{span: e.config.InitialSpan}
	reconcileSpan := spanState{span: e.config.InitialSpan}
	poison := poisonState{}
	var lastObservationSuccess time.Time
	var lastBackfillMetric time.Time
	var providersDownSince time.Time
	var providerReadFailureSince time.Time
	providersIncidentResolved := false
	observationHealthyAt := e.deps.Clock.Now()
	var lastHead core.BlockRef
	var headKnown bool
	var headChangedAt time.Time
	staleCount := 0
	retryAttempt := 0
	reconcileRetryAttempt := 0
	reconcileInconclusiveAttempt := 0
	var reconcileInconclusiveRange core.BlockRange
	// Provider choice is in memory; after a process restart the first choice is asked first again.
	reconcileProviderChoices := reconciliationProviderChoices{}
	var reconcileAfter time.Time
	forceObservation := false
	var client core.ChainClient
	var releasePin func()
	dropPin := func() {
		if releasePin != nil {
			releasePin()
		}
		client = nil
		releasePin = nil
	}
	defer dropPin()
	runReconciliation := func() error {
		now := e.deps.Clock.Now()
		if !reconcileAfter.IsZero() && now.Before(reconcileAfter) {
			return nil
		}
		plannedReconcileSpan := reconcileSpan.current(now)
		result, err := e.reconcilePassAttempt(
			ctx, lease, filter, client, plannedReconcileSpan, &reconcileProviderChoices,
		)
		if err != nil {
			outcome := core.KindOf(err).String()
			if errors.Is(err, errTooManyLogs) {
				outcome = "too_many_logs"
			}
			e.metrics.batches.WithLabelValues(
				e.config.ChainName, string(core.SourceReconcile), outcome,
			).Inc()
			if terminalRunError(ctx, err) {
				return err
			}
			if errors.Is(err, errCycleRestart) {
				reconcileAfter = time.Time{}
				return nil
			}
			var rangeErr *reconciliationRangeError
			if errors.As(err, &rangeErr) && rangeErr.blockRange.Len() > 1 &&
				(core.ShouldShrinkRange(err) || errors.Is(err, errTooManyLogs) || store.IsStatementTimeout(err)) {
				reconcileSpan.failed(rangeErr.blockRange.Len(), now, e.config.SpanMemory)
			}
			reconcileAfter = now.Add(e.retryDelay(reconcileRetryAttempt))
			reconcileRetryAttempt++
			return nil
		}
		reconcileRetryAttempt = 0
		if result.state != reconciliationNoWork {
			reconcileSpan.succeeded(
				result.blockRange.Len(), e.config.MaxSpan,
				result.blockRange.Len() == plannedReconcileSpan, now,
			)
		}
		switch result.state {
		case reconciliationComplete:
			reconcileAfter = time.Time{}
			reconcileInconclusiveAttempt = 0
			reconcileInconclusiveRange = core.BlockRange{}
		case reconciliationNeedsRetry:
			if reconcileInconclusiveRange != result.blockRange {
				reconcileInconclusiveRange = result.blockRange
				reconcileInconclusiveAttempt = 0
			}
			delay := reconciliationRetryDelay(e.config.ReconcileInterval, reconcileInconclusiveAttempt)
			reconcileAfter = now.Add(delay)
			reconcileInconclusiveAttempt++
		case reconciliationNoWork:
			reconcileAfter = now.Add(e.config.ReconcileInterval)
			reconcileInconclusiveAttempt = 0
			reconcileInconclusiveRange = core.BlockRange{}
			reconcileProviderChoices.clear()
		}
		return nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		cursor, err := e.readCursor(ctx)
		if err != nil {
			if terminalRunError(ctx, err) {
				return err
			}
			if sleepErr := e.sleepRetry(ctx, retryAttempt); sleepErr != nil {
				return sleepErr
			}
			retryAttempt++
			continue
		}
		e.metrics.nextBlock.WithLabelValues(e.config.ChainName).Set(float64(cursor.nextBlock))
		e.updateBackfillMetric(ctx, &lastBackfillMetric)
		if cursor.filterHash != filter.Fingerprint() {
			return ErrStaleFilter
		}
		if cursor.status == "halted" && cursor.haltKind == "finality_violation" {
			<-ctx.Done()
			return ctx.Err()
		}
		allowHalted := cursor.status == "halted" && cursor.haltKind == "range_failed"
		if allowHalted {
			if err := e.deps.Clock.Sleep(ctx, e.config.HaltedRetryInterval); err != nil {
				return err
			}
			cursor, err = e.readCursor(ctx)
			if err != nil {
				continue
			}
			if cursor.status == "halted" && cursor.haltKind == "finality_violation" {
				continue
			}
			allowHalted = cursor.status == "halted" && cursor.haltKind == "range_failed"
		}

		position, err := e.readPosition(ctx)
		if err != nil {
			if err := e.handleCycleFailure(
				ctx, lease, filter, cursor.nextBlock, err, failureAuxiliary, &poison, &retryAttempt,
			); err != nil {
				return err
			}
			continue
		}
		if split, splitErr := e.splitBacklog(ctx, lease, filter, cursor, position, nil); splitErr != nil {
			if failureErr := e.handleCycleFailure(
				ctx, lease, filter, cursor.nextBlock, splitErr,
				failureAuxiliary, &poison, &retryAttempt,
			); failureErr != nil {
				return failureErr
			}
			continue
		} else if split {
			e.notifyBackfills()
			poison.clear()
			retryAttempt = 0
			continue
		}
		history := position.finalizedKnown && cursor.nextBlock <= position.finalized.Number
		refreshHistory := history && (lastObservationSuccess.IsZero() ||
			e.deps.Clock.Now().Sub(lastObservationSuccess) >= e.config.PollInterval)

		if client == nil {
			client, releasePin, err = e.deps.Pinner.Pin(ctx)
			if err != nil {
				providersIncidentResolved = false
				now := e.deps.Clock.Now()
				if providersDownSince.IsZero() {
					providersDownSince = now
				}
				if now.Sub(providersDownSince) >= e.config.DegradedAfter {
					if statusErr := e.markProvidersDown(ctx, lease, err); statusErr != nil {
						if failureErr := e.handleCycleFailure(
							ctx, lease, filter, cursor.nextBlock, statusErr,
							failureAuxiliary, &poison, &retryAttempt,
						); failureErr != nil {
							return failureErr
						}
						continue
					}
				}
				if sleepErr := e.sleepRetry(ctx, retryAttempt); sleepErr != nil {
					return sleepErr
				}
				retryAttempt++
				continue
			}
		}
		if !providersIncidentResolved {
			if err := e.resolveProvidersDown(ctx, lease); err != nil {
				if err := e.handleCycleFailure(
					ctx, lease, filter, cursor.nextBlock, err, failureAuxiliary, &poison, &retryAttempt,
				); err != nil {
					return err
				}
				continue
			}
			providersIncidentResolved = true
			providersDownSince = time.Time{}
		}

		var observation *core.Observation
		if !history || refreshHistory || forceObservation {
			forceObservation = false
			observed, observeErr := e.deps.View.Observe(ctx, client)
			if observeErr != nil {
				dropPin()
				forceObservation = true
				now := e.deps.Clock.Now()
				if now.Sub(observationHealthyAt) >= e.config.DegradedAfter {
					if statusErr := e.markObservationDegraded(
						ctx, lease, "chain observation is failing", observeErr,
					); statusErr != nil &&
						terminalRunError(ctx, statusErr) {
						return statusErr
					}
				}
				if err := e.handleCycleFailure(
					ctx, lease, filter, cursor.nextBlock, observeErr,
					failureAuxiliary, &poison, &retryAttempt,
				); err != nil {
					return err
				}
				continue
			}
			if observed.Reorg != nil && observed.Reorg.BeyondFinality {
				firstClient := client
				firstRelease := releasePin
				client = nil
				releasePin = nil
				client, releasePin, observed, err = e.secondOpinion(
					ctx, lease, filter, position, firstClient, firstRelease, observed,
				)
				if err != nil {
					if errors.Is(err, errCycleRestart) {
						continue
					}
					if errors.Is(err, errSecondOpinionUnavailable) {
						now := e.deps.Clock.Now()
						if now.Sub(observationHealthyAt) >= e.config.DegradedAfter {
							if statusErr := e.markObservationDegraded(
								ctx, lease, "second-opinion observation is failing", err,
							); statusErr != nil {
								if failureErr := e.handleCycleFailure(
									ctx, lease, filter, cursor.nextBlock, statusErr,
									failureAuxiliary, &poison, &retryAttempt,
								); failureErr != nil {
									return failureErr
								}
							}
						}
						continue
					}
					if failureErr := e.handleCycleFailure(
						ctx, lease, filter, cursor.nextBlock, err,
						failureAuxiliary, &poison, &retryAttempt,
					); failureErr != nil {
						return failureErr
					}
					continue
				}
				if client == nil {
					continue
				}
			}
			observation = &observed
			if observationIsStale(observed, position) {
				staleCount++
				now := e.deps.Clock.Now()
				if now.Sub(observationHealthyAt) >= e.config.DegradedAfter {
					statusErr := e.markObservationDegraded(
						ctx,
						lease,
						"chain observation is stale",
						core.Errorf(core.KindNotFound, "ingest.observe", "provider head is stale"),
					)
					if statusErr != nil && terminalRunError(ctx, statusErr) {
						return statusErr
					}
				}
				if staleCount >= e.config.StaleObservations {
					staleCount = 0
					dropPin()
				}
				if err := e.sleepPoll(ctx); err != nil {
					return err
				}
				continue
			}
			staleCount = 0
			lastObservationSuccess = observed.ObservedAt
			observationHealthyAt = e.deps.Clock.Now()
			if !headKnown || lastHead != observed.Head.Ref() {
				headKnown = true
				lastHead = observed.Head.Ref()
				headChangedAt = observed.ObservedAt
			}
			if observation.Reorg != nil {
				err := e.rollback(ctx, lease, filter, *observation.Reorg)
				if err != nil {
					if errors.Is(err, errCycleRestart) {
						continue
					}
					if failureErr := e.handleCycleFailure(
						ctx, lease, filter, cursor.nextBlock, err,
						failureAuxiliary, &poison, &retryAttempt,
					); failureErr != nil {
						return failureErr
					}
					continue
				}
				poison.clear()
				continue
			}
			if split, splitErr := e.splitBacklog(
				ctx, lease, filter, cursor, position, observation,
			); splitErr != nil {
				if failureErr := e.handleCycleFailure(
					ctx, lease, filter, cursor.nextBlock, splitErr,
					failureAuxiliary, &poison, &retryAttempt,
				); failureErr != nil {
					return failureErr
				}
				continue
			} else if split {
				e.notifyBackfills()
				poison.clear()
				retryAttempt = 0
				continue
			}
		}

		plannedSpan := span.current(e.deps.Clock.Now())
		e.metrics.span.WithLabelValues(e.config.ChainName).Set(float64(plannedSpan))
		var head uint64
		if history {
			head = position.finalized.Number
		} else {
			head = observation.Head.Number
		}
		if cursor.nextBlock > head {
			if history {
				continue
			}
			headStalled := e.config.HeadStallAfter > 0 &&
				!headChangedAt.IsZero() && observation.ObservedAt.Sub(headChangedAt) >= e.config.HeadStallAfter
			err := e.recordPosition(ctx, lease, filter, cursor, *observation, headStalled, allowHalted)
			if err != nil {
				if errors.Is(err, errCycleRestart) {
					continue
				}
				if failureErr := e.handleCycleFailure(
					ctx, lease, filter, cursor.nextBlock, err,
					failureAuxiliary, &poison, &retryAttempt,
				); failureErr != nil {
					return failureErr
				}
				continue
			}
			retryAttempt = 0
			poison.clear()
			e.notifyBackfills()
			if reconcileErr := runReconciliation(); reconcileErr != nil {
				return reconcileErr
			}
			if err := e.sleepPoll(ctx); err != nil {
				return err
			}
			continue
		}

		to := rangeEnd(cursor.nextBlock, plannedSpan, head)
		blockRange := core.BlockRange{From: cursor.nextBlock, To: to}
		fetchStarted := e.deps.Clock.Now()
		fetchObservation := observation
		if history {
			// A periodic history observation refreshes the recorded position,
			// but a final-history range is not checked against or appended to
			// the unfinalized block window.
			fetchObservation = nil
		}
		work, fetchErr := e.fetchRange(ctx, client, filter, blockRange, fetchObservation, position)
		e.metrics.duration.WithLabelValues(e.config.ChainName, liveSourceLabel, "fetch").Observe(
			e.deps.Clock.Now().Sub(fetchStarted).Seconds(),
		)
		if fetchErr != nil {
			outcome := core.KindOf(fetchErr).String()
			if errors.Is(fetchErr, errTooManyLogs) {
				outcome = "too_many_logs"
			}
			e.metrics.batches.WithLabelValues(e.config.ChainName, liveSourceLabel, outcome).Inc()
			shrink := core.ShouldShrinkRange(fetchErr) || errors.Is(fetchErr, errTooManyLogs)
			if shrink && blockRange.Len() > 1 {
				span.failed(blockRange.Len(), e.deps.Clock.Now(), e.config.SpanMemory)
				if err := e.sleepRetry(ctx, retryAttempt); err != nil {
					return err
				}
				retryAttempt++
				continue
			}
			if core.KindOf(fetchErr) == core.KindUnsupported ||
				(core.KindOf(fetchErr) == core.KindRangeTooLarge && blockRange.Len() == 1) {
				dropPin()
			}
			if core.KindOf(fetchErr) == core.KindNotFound || core.KindOf(fetchErr) == core.KindInconsistent {
				forceObservation = true
				now := e.deps.Clock.Now()
				if providerReadFailureSince.IsZero() {
					providerReadFailureSince = now
				}
				if now.Sub(providerReadFailureSince) >= e.config.DegradedAfter {
					if statusErr := e.markObservationDegraded(
						ctx, lease, "provider range read is failing", fetchErr,
					); statusErr != nil &&
						terminalRunError(ctx, statusErr) {
						return statusErr
					}
				}
			}
			if err := e.handleCycleFailure(
				ctx, lease, filter, blockRange.From, fetchErr,
				failureRangeRead, &poison, &retryAttempt,
			); err != nil {
				return err
			}
			continue
		}
		if history && observation != nil {
			work.observation = observation
		}

		headStalled := observation != nil && e.config.HeadStallAfter > 0 &&
			!headChangedAt.IsZero() && observation.ObservedAt.Sub(headChangedAt) >= e.config.HeadStallAfter
		writeStarted := e.deps.Clock.Now()
		err = e.writeRange(ctx, lease, filter, work, headStalled, allowHalted)
		e.metrics.duration.WithLabelValues(e.config.ChainName, liveSourceLabel, "write").Observe(
			e.deps.Clock.Now().Sub(writeStarted).Seconds(),
		)
		if err != nil {
			outcome := core.KindOf(err).String()
			e.metrics.batches.WithLabelValues(e.config.ChainName, liveSourceLabel, outcome).Inc()
			if errors.Is(err, errCycleRestart) {
				continue
			}
			if store.IsStatementTimeout(err) && blockRange.Len() > 1 {
				span.failed(blockRange.Len(), e.deps.Clock.Now(), e.config.SpanMemory)
				if sleepErr := e.sleepRetry(ctx, retryAttempt); sleepErr != nil {
					return sleepErr
				}
				retryAttempt++
				continue
			}
			if failureErr := e.handleCycleFailure(
				ctx, lease, filter, blockRange.From, err,
				failureRangeWrite, &poison, &retryAttempt,
			); failureErr != nil {
				return failureErr
			}
			continue
		}

		e.metrics.batches.WithLabelValues(e.config.ChainName, liveSourceLabel, "ok").Inc()
		e.metrics.logs.WithLabelValues(e.config.ChainName, liveSourceLabel).Add(float64(len(work.logs)))
		providerReadFailureSince = time.Time{}
		e.notifyBackfills()
		e.metrics.nextBlock.WithLabelValues(e.config.ChainName).Set(float64(blockRange.To + 1))
		span.succeeded(
			blockRange.Len(), e.config.MaxSpan, blockRange.Len() == plannedSpan, e.deps.Clock.Now(),
		)
		poison.clear()
		retryAttempt = 0
		if reconcileErr := runReconciliation(); reconcileErr != nil {
			return reconcileErr
		}
		if !history {
			lag := uint64(0)
			if observation.Head.Number >= blockRange.To {
				lag = observation.Head.Number - blockRange.To
			}
			e.metrics.lagBlocks.WithLabelValues(e.config.ChainName).Set(float64(lag))
			e.metrics.lagSeconds.WithLabelValues(e.config.ChainName).Set(
				max(0, observation.Head.Time.Sub(work.anchor.Time).Seconds()),
			)
			if blockRange.To >= observation.Head.Number {
				if err := e.sleepPoll(ctx); err != nil {
					return err
				}
			}
		}
	}
}

func (e *Engine) updateBackfillMetric(ctx context.Context, lastUpdated *time.Time) {
	now := e.deps.Clock.Now()
	if !lastUpdated.IsZero() && now.Sub(*lastUpdated) < e.config.PollInterval {
		return
	}
	*lastUpdated = now
	var remaining float64
	err := e.pool.QueryRow(ctx, `SELECT COALESCE(sum(to_block - next_block + 1), 0)::float8
FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill' AND status <> 'complete'`, e.chain).Scan(&remaining)
	if err == nil {
		e.metrics.backfillRemaining.WithLabelValues(e.config.ChainName).Set(remaining)
	}
}

func rangeEnd(from, span, head uint64) uint64 {
	if span <= 1 {
		return min(from, head)
	}
	if from > ^uint64(0)-(span-1) {
		return head
	}
	return min(head, from+span-1)
}

func (e *Engine) countsAgainstRange(source cycleFailureSource, err error) bool {
	if source == failureAuxiliary {
		return false
	}
	if store.IsStatementTimeout(err) {
		return source == failureRangeWrite
	}
	kind := core.KindOf(err)
	if kind == core.KindTransient || kind == core.KindRateLimited || kind == core.KindCanceled {
		return false
	}
	if source == failureRangeRead {
		return kind != core.KindNotFound && kind != core.KindInconsistent &&
			kind != core.KindUnsupported && kind != core.KindRangeTooLarge
	}
	return true
}

func reconciliationRetryDelay(interval time.Duration, attempt int) time.Duration {
	delay := interval
	for range min(attempt, 5) {
		if delay > time.Duration(1<<63-1)/2 {
			return time.Duration(1<<63 - 1)
		}
		delay *= 2
	}
	return delay
}

func (e *Engine) sleepRetry(ctx context.Context, attempt int) error {
	return e.deps.Clock.Sleep(ctx, e.retryDelay(attempt))
}

func (e *Engine) retryDelay(attempt int) time.Duration {
	capDelay := retryBaseBackoff
	for range min(attempt, 30) {
		if capDelay >= retryMaxBackoff/2 {
			capDelay = retryMaxBackoff
			break
		}
		capDelay *= 2
	}
	capDelay = min(capDelay, retryMaxBackoff)
	if capDelay <= 0 {
		return 0
	}
	e.randMu.Lock()
	delay := time.Duration(e.rand.Int64N(int64(capDelay) + 1))
	e.randMu.Unlock()
	return delay
}

func (e *Engine) sleepPoll(ctx context.Context) error {
	e.randMu.Lock()
	factor := 0.9 + e.rand.Float64()*0.2
	e.randMu.Unlock()
	return e.deps.Clock.Sleep(ctx, time.Duration(float64(e.config.PollInterval)*factor))
}

func (e *Engine) statusFor(head, next uint64, headStalled bool) (core.ChainStatus, string) {
	if headStalled {
		return core.ChainDegraded, "chain head has not advanced"
	}
	lag := uint64(0)
	if next <= head {
		lag = head - next + 1
	}
	if lag > e.config.LiveLagBlocks {
		return core.ChainSyncing, "live cursor is behind the observed head"
	}
	return core.ChainLive, ""
}

func (e *Engine) secondOpinion(
	ctx context.Context,
	lease core.Lease,
	filter core.LogFilter,
	position recordedPosition,
	first core.ChainClient,
	firstRelease func(),
	firstObservation core.Observation,
) (core.ChainClient, func(), core.Observation, error) {
	avoid := []core.ChainClient{first}
	releases := make([]func(), 0)
	releaseAll := func() {
		for _, release := range releases {
			release()
		}
	}
	for {
		other, release, err := e.deps.Pinner.PinOther(ctx, avoid...)
		if err != nil {
			firstRelease()
			releaseAll()
			if errors.Is(err, core.ErrNoProvider) {
				if haltErr := e.haltFinality(ctx, lease, filter, *firstObservation.Reorg); haltErr != nil {
					return nil, nil, core.Observation{}, haltErr
				}
				return nil, nil, core.Observation{}, nil
			}
			return nil, nil, core.Observation{}, err
		}
		observeAttempt := 0
		var observed core.Observation
		for {
			observed, err = e.deps.View.Observe(ctx, other)
			if err == nil {
				break
			}
			kind := core.KindOf(err)
			passingFailure := kind == core.KindTransient || kind == core.KindRateLimited
			if passingFailure && observeAttempt+1 >= secondOpinionAttempts {
				firstRelease()
				release()
				releaseAll()
				if sleepErr := e.sleepRetry(ctx, observeAttempt); sleepErr != nil {
					return nil, nil, core.Observation{}, sleepErr
				}
				return nil, nil, core.Observation{}, errors.Join(errSecondOpinionUnavailable, err)
			}
			if sleepErr := e.sleepRetry(ctx, observeAttempt); sleepErr != nil {
				firstRelease()
				release()
				releaseAll()
				return nil, nil, core.Observation{}, sleepErr
			}
			observeAttempt++
			if passingFailure {
				continue
			}
			break
		}
		if err != nil || e.secondOpinionBehind(firstObservation, observed, position.finalized.Number) {
			avoid = append(avoid, other)
			releases = append(releases, release)
			continue
		}
		if observed.Reorg == nil || !observed.Reorg.BeyondFinality {
			e.deps.Pinner.Distrust(first, core.ErrReorgBeyondFinality)
			firstRelease()
			releaseAll()
			return other, release, observed, nil
		}
		firstRelease()
		release()
		releaseAll()
		if err := e.haltFinality(ctx, lease, filter, *firstObservation.Reorg); err != nil {
			return nil, nil, core.Observation{}, err
		}
		return nil, nil, core.Observation{}, nil
	}
}

func (e *Engine) secondOpinionBehind(first, second core.Observation, recordedFinalized uint64) bool {
	if second.Head.Number < recordedFinalized {
		return true
	}
	return first.Head.Time.Sub(second.Head.Time) > e.config.MaxHeadLag
}

func observationIsStale(observation core.Observation, position recordedPosition) bool {
	if observation.Reorg != nil {
		return false
	}
	if observation.Tip != nil && observation.Head.Number < observation.Tip.Number {
		return true
	}
	return position.finalizedKnown && observation.Head.Number < position.finalized.Number
}

func (e *Engine) String() string {
	return fmt.Sprintf("ingest engine %s (%s)", e.config.ChainName, e.chain)
}
