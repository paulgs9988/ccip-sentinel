package ingest

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

const liveSourceLabel = "live"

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
	chain   core.ChainID
	config  Config
	deps    Dependencies
	pool    *pgxpool.Pool
	metrics engineMetrics
	rand    *rand.Rand
	runMu   sync.Mutex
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
	engine.metrics.nextBlock.WithLabelValues(config.ChainName).Set(0)
	engine.metrics.lagBlocks.WithLabelValues(config.ChainName).Set(0)
	engine.metrics.lagSeconds.WithLabelValues(config.ChainName).Set(0)
	engine.metrics.span.WithLabelValues(config.ChainName).Set(float64(config.InitialSpan))
	engine.metrics.batches.WithLabelValues(config.ChainName, liveSourceLabel, "ok").Add(0)
	engine.metrics.logs.WithLabelValues(config.ChainName, liveSourceLabel).Add(0)
	engine.metrics.duration.WithLabelValues(config.ChainName, liveSourceLabel, "fetch")
	engine.metrics.duration.WithLabelValues(config.ChainName, liveSourceLabel, "write")
	engine.metrics.logsOrphaned.WithLabelValues(config.ChainName).Add(0)
	engine.metrics.backfillRemaining.WithLabelValues(config.ChainName).Set(0)
	return engine, nil
}

// Run follows the chain until ctx ends, the lease is fenced, or a stale
// filter is detected. ErrFenced is a clean end.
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
	if err := e.prepareCursor(ctx, lease, filter); err != nil {
		return e.cleanEnd(err)
	}
	if retrier, ok := e.deps.Sink.(core.LogRetrier); ok {
		if err := e.retryQuarantined(ctx, lease, retrier); err != nil {
			return e.cleanEnd(err)
		}
	}
	return e.cleanEnd(e.runLive(ctx, lease, filter))
}

func (e *Engine) cleanEnd(err error) error {
	if errors.Is(err, core.ErrFenced) {
		return nil
	}
	return err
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
			return e.synchronizeFilter(ctx, lease, filter)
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
					(errors.Is(statusErr, core.ErrFenced) || errors.Is(statusErr, ErrStaleFilter)) {
					return statusErr
				}
			}
			if sleepErr := e.sleepRetry(ctx, attempt); sleepErr != nil {
				return sleepErr
			}
			attempt++
			continue
		}
		if !providersDownSince.IsZero() {
			if err := e.resolveProvidersDown(ctx, lease); err != nil {
				release()
				return err
			}
			providersDownSince = time.Time{}
		}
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
			if errors.Is(err, core.ErrFenced) {
				return err
			}
			if sleepErr := e.sleepRetry(ctx, attempt); sleepErr != nil {
				return sleepErr
			}
			attempt++
			continue
		}
		if err := e.synchronizeFilter(ctx, lease, filter); err != nil {
			return err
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

func (e *Engine) retryQuarantined(ctx context.Context, lease core.Lease, retrier core.LogRetrier) error {
	for {
		more := false
		err := store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
			if err := e.deps.Leases.CheckFence(ctx, tx, lease); err != nil {
				return err
			}
			if _, err := e.lockCursor(ctx, tx); err != nil {
				return err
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
			return err
		}
		if !more {
			return nil
		}
	}
}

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

func (s *spanState) succeeded(attempted, maximum uint64, now time.Time) {
	if attempted > 0 {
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

func (e *Engine) runLive(ctx context.Context, lease core.Lease, filter core.LogFilter) error {
	span := spanState{span: e.config.InitialSpan}
	poison := poisonState{}
	lastObservationSuccess := e.deps.Clock.Now()
	var providersDownSince time.Time
	var lastHead core.BlockRef
	var headKnown bool
	var headChangedAt time.Time
	staleCount := 0
	retryAttempt := 0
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

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		cursor, err := e.readCursor(ctx)
		if err != nil {
			if sleepErr := e.sleepRetry(ctx, retryAttempt); sleepErr != nil {
				return sleepErr
			}
			retryAttempt++
			continue
		}
		e.metrics.nextBlock.WithLabelValues(e.config.ChainName).Set(float64(cursor.nextBlock))
		e.updateBackfillMetric(ctx)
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
			if sleepErr := e.sleepRetry(ctx, retryAttempt); sleepErr != nil {
				return sleepErr
			}
			retryAttempt++
			continue
		}
		history := position.finalizedKnown && cursor.nextBlock <= position.finalized.Number
		refreshHistory := history && e.deps.Clock.Now().Sub(lastObservationSuccess) >= e.config.PollInterval

		if client == nil {
			client, releasePin, err = e.deps.Pinner.Pin(ctx)
			if err != nil {
				now := e.deps.Clock.Now()
				if providersDownSince.IsZero() {
					providersDownSince = now
				}
				if now.Sub(providersDownSince) >= e.config.DegradedAfter {
					if statusErr := e.markProvidersDown(ctx, lease, err); statusErr != nil && errors.Is(statusErr, core.ErrFenced) {
						return statusErr
					}
				}
				if sleepErr := e.sleepRetry(ctx, retryAttempt); sleepErr != nil {
					return sleepErr
				}
				retryAttempt++
				continue
			}
		}
		if !providersDownSince.IsZero() {
			if err := e.resolveProvidersDown(ctx, lease); err != nil {
				if errors.Is(err, core.ErrFenced) {
					return err
				}
				if sleepErr := e.sleepRetry(ctx, retryAttempt); sleepErr != nil {
					return sleepErr
				}
				retryAttempt++
				continue
			}
			providersDownSince = time.Time{}
		}

		var observation *core.Observation
		if !history || refreshHistory {
			observed, observeErr := e.deps.View.Observe(ctx, client)
			if observeErr != nil {
				dropPin()
				now := e.deps.Clock.Now()
				if now.Sub(lastObservationSuccess) >= e.config.DegradedAfter {
					if statusErr := e.markObservationDegraded(ctx, lease, observeErr); statusErr != nil &&
						(errors.Is(statusErr, core.ErrFenced) || errors.Is(statusErr, ErrStaleFilter)) {
						return statusErr
					}
				}
				if sleepErr := e.sleepRetry(ctx, retryAttempt); sleepErr != nil {
					return sleepErr
				}
				retryAttempt++
				continue
			}
			observation = &observed
			if observed.Reorg == nil && observed.Tip != nil && observed.Head.Number < observed.Tip.Number {
				staleCount++
				now := e.deps.Clock.Now()
				if now.Sub(lastObservationSuccess) >= e.config.DegradedAfter {
					statusErr := e.markObservationDegraded(
						ctx,
						lease,
						core.Errorf(core.KindNotFound, "ingest.observe", "provider head is stale"),
					)
					if statusErr != nil && (errors.Is(statusErr, core.ErrFenced) || errors.Is(statusErr, ErrStaleFilter)) {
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
			if !headKnown || lastHead != observed.Head.Ref() {
				headKnown = true
				lastHead = observed.Head.Ref()
				headChangedAt = observed.ObservedAt
			}
			if observed.Reorg != nil && observed.Reorg.BeyondFinality {
				firstClient := client
				firstRelease := releasePin
				client = nil
				releasePin = nil
				client, releasePin, observed, err = e.secondOpinion(
					ctx, lease, filter, firstClient, firstRelease, observed,
				)
				if err != nil {
					return err
				}
				if client == nil {
					continue
				}
				observation = &observed
			}
			if observation.Reorg != nil {
				err := e.rollback(ctx, lease, filter, *observation.Reorg)
				if err != nil {
					if errors.Is(err, errCycleRestart) {
						continue
					}
					return err
				}
				poison.clear()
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
				return err
			}
			retryAttempt = 0
			poison.clear()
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
				continue
			}
			if core.KindOf(fetchErr) == core.KindUnsupported ||
				(core.KindOf(fetchErr) == core.KindRangeTooLarge && blockRange.Len() == 1) {
				dropPin()
				continue
			}
			if core.KindOf(fetchErr) == core.KindInconsistent {
				continue
			}
			if e.countsAgainstRange(fetchErr) && poison.fail(blockRange.From) >= e.config.PoisonAttempts {
				if err := e.haltRange(ctx, lease, filter, blockRange.From, fetchErr); err != nil {
					if errors.Is(err, errCycleRestart) {
						continue
					}
					return err
				}
				continue
			}
			if sleepErr := e.sleepRetry(ctx, retryAttempt); sleepErr != nil {
				return sleepErr
			}
			retryAttempt++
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
			if errors.Is(err, ErrStaleFilter) || errors.Is(err, core.ErrFenced) {
				return err
			}
			if store.IsStatementTimeout(err) {
				span.failed(blockRange.Len(), e.deps.Clock.Now(), e.config.SpanMemory)
			}
			if e.countsAgainstRange(err) && poison.fail(blockRange.From) >= e.config.PoisonAttempts {
				if haltErr := e.haltRange(ctx, lease, filter, blockRange.From, err); haltErr != nil {
					if errors.Is(haltErr, errCycleRestart) {
						continue
					}
					return haltErr
				}
				continue
			}
			if sleepErr := e.sleepRetry(ctx, retryAttempt); sleepErr != nil {
				return sleepErr
			}
			retryAttempt++
			continue
		}

		e.metrics.batches.WithLabelValues(e.config.ChainName, liveSourceLabel, "ok").Inc()
		e.metrics.logs.WithLabelValues(e.config.ChainName, liveSourceLabel).Add(float64(len(work.logs)))
		e.metrics.nextBlock.WithLabelValues(e.config.ChainName).Set(float64(blockRange.To + 1))
		span.succeeded(blockRange.Len(), e.config.MaxSpan, e.deps.Clock.Now())
		poison.clear()
		retryAttempt = 0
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

func (e *Engine) updateBackfillMetric(ctx context.Context) {
	var remaining float64
	err := e.pool.QueryRow(ctx, `SELECT COALESCE(sum(to_block - next_block + 1), 0)::float8
FROM ingest_cursors
WHERE chain_id = $1 AND kind = 'backfill' AND status = 'active'`, e.chain).Scan(&remaining)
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

func (e *Engine) countsAgainstRange(err error) bool {
	kind := core.KindOf(err)
	return kind != core.KindTransient && kind != core.KindRateLimited && kind != core.KindCanceled
}

func (e *Engine) sleepRetry(ctx context.Context, attempt int) error {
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
		return e.deps.Clock.Sleep(ctx, 0)
	}
	delay := time.Duration(e.rand.Int64N(int64(capDelay) + 1))
	return e.deps.Clock.Sleep(ctx, delay)
}

func (e *Engine) sleepPoll(ctx context.Context) error {
	factor := 0.9 + e.rand.Float64()*0.2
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
		observed, observeErr := e.deps.View.Observe(ctx, other)
		if observeErr != nil || e.secondOpinionBehind(firstObservation, observed) {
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

func (e *Engine) secondOpinionBehind(first, second core.Observation) bool {
	if second.Head.Number < first.Finalized.Number {
		return true
	}
	return first.Head.Time.Sub(second.Head.Time) > e.config.MaxHeadLag
}

func (e *Engine) String() string {
	return fmt.Sprintf("ingest engine %s (%s)", e.config.ChainName, e.chain)
}
