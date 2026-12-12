package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

// Chain is the configured identity used to match event selectors. Name is
// the bounded metrics label; when empty, the decimal chain id is used.
type Chain struct {
	ID         core.ChainID
	Selector   core.ChainSelector
	Name       string
	DataSource core.DataSource
}

// Projector turns decoded logs into lifecycle event and summary rows.
type Projector struct {
	cfg       Config
	chains    map[core.ChainID]Chain
	pool      *pgxpool.Pool
	incidents core.IncidentStore
	clock     core.Clock
	decode    func(core.Log) (ccip.Event, error)
	metrics   projectorMetrics
}

var (
	_ core.LogSink    = (*Projector)(nil)
	_ core.LogRetrier = (*Projector)(nil)
	_ core.PruneFunc  = (*Projector)(nil).PruneOrphaned
)

// New constructs a message projector.
func New(
	cfg Config,
	chains []Chain,
	pool *pgxpool.Pool,
	incidents core.IncidentStore,
	clock core.Clock,
	reg prometheus.Registerer,
) (*Projector, error) {
	configured, err := configWithDefaults(cfg)
	if err != nil {
		return nil, err
	}
	if incidents == nil {
		return nil, fmt.Errorf("lifecycle: incident store is required")
	}
	if pool == nil {
		return nil, fmt.Errorf("lifecycle: database pool is required")
	}
	if clock == nil {
		return nil, fmt.Errorf("lifecycle: clock is required")
	}
	byID := make(map[core.ChainID]Chain, len(chains))
	selectors := make(map[core.ChainSelector]core.ChainID, len(chains))
	for _, chain := range chains {
		if chain.ID == 0 || chain.Selector == 0 {
			return nil, fmt.Errorf("lifecycle: chain id and selector must be positive")
		}
		if _, exists := byID[chain.ID]; exists {
			return nil, fmt.Errorf("lifecycle: duplicate chain id %s", chain.ID)
		}
		if previous, exists := selectors[chain.Selector]; exists {
			return nil, fmt.Errorf("lifecycle: selector %s belongs to chains %s and %s", chain.Selector, previous, chain.ID)
		}
		if chain.Name == "" {
			chain.Name = chain.ID.String()
		}
		if chain.DataSource == "" {
			chain.DataSource = core.DataLive
		}
		if chain.DataSource != core.DataLive && chain.DataSource != core.DataSimulated {
			return nil, fmt.Errorf("lifecycle: chain %s has invalid data source %q", chain.ID, chain.DataSource)
		}
		byID[chain.ID] = chain
		selectors[chain.Selector] = chain.ID
	}
	if len(byID) == 0 {
		return nil, fmt.Errorf("lifecycle: at least one chain is required")
	}
	metrics, err := newProjectorMetrics(reg, pool, byID)
	if err != nil {
		return nil, fmt.Errorf("lifecycle metrics: %w", err)
	}
	return &Projector{cfg: configured, chains: byID, pool: pool, incidents: incidents, clock: clock, decode: ccip.Decode, metrics: metrics}, nil
}

// Project applies one ingestion transaction's change in the order defined by
// docs/spec/ARCHITECTURE.md section 22.4.
func (p *Projector) Project(ctx context.Context, tx pgx.Tx, change core.Change) error {
	chain, err := p.validateChange(change)
	if err != nil {
		return err
	}
	work := newProjectionWork(change.At)
	source := "none"
	if change.Batch != nil {
		source = string(change.Batch.Source)
		work.live = change.Batch.Source == core.SourceLive
	}
	started := p.clock.Now()
	defer func() {
		p.metrics.duration.WithLabelValues(chain.Name, source).Observe(p.clock.Now().Sub(started).Seconds())
	}()

	if err := p.revert(ctx, tx, change, work); err != nil {
		return err
	}
	if change.Batch != nil {
		sources := make(map[core.LogID]core.BatchSource, len(change.Batch.Logs))
		for _, log := range change.Batch.Logs {
			sources[log.ID()] = change.Batch.Source
		}
		if err := p.applyLogs(ctx, tx, chain, change.Batch.Logs, sources, change.At, false, work); err != nil {
			return err
		}
		if change.Advance == nil && change.Batch.FinalizedKnown {
			if err := p.applyBatchFinality(ctx, tx, *change.Batch, change.At, work); err != nil {
				return err
			}
		}
	}
	if change.Advance != nil {
		if err := p.advance(ctx, tx, *change.Advance, change.At, work); err != nil {
			return err
		}
	}
	if err := p.finish(ctx, tx, chain, work); err != nil {
		return err
	}
	if work.quarantineChanged {
		if err := p.refreshDecodeIncident(ctx, tx, chain, change.At); err != nil {
			return err
		}
	}
	return nil
}

func (p *Projector) validateChange(change core.Change) (Chain, error) {
	chain, ok := p.chains[change.ChainID]
	if !ok {
		return Chain{}, fmt.Errorf("lifecycle: chain %s is not configured", change.ChainID)
	}
	if change.At.IsZero() {
		return Chain{}, fmt.Errorf("lifecycle: change time is required")
	}
	if change.Batch != nil && change.Batch.ChainID != change.ChainID {
		return Chain{}, fmt.Errorf("lifecycle: batch chain %s differs from change chain %s", change.Batch.ChainID, change.ChainID)
	}
	if change.Advance != nil && change.Advance.ChainID != change.ChainID {
		return Chain{}, fmt.Errorf("lifecycle: advance chain %s differs from change chain %s", change.Advance.ChainID, change.ChainID)
	}
	for _, log := range logsOf(change.Batch) {
		if log.ChainID != change.ChainID {
			return Chain{}, fmt.Errorf("lifecycle: log chain %s differs from change chain %s", log.ChainID, change.ChainID)
		}
	}
	return chain, nil
}

func logsOf(batch *core.LogBatch) []core.Log {
	if batch == nil {
		return nil
	}
	return batch.Logs
}

type lane struct {
	source core.ChainSelector
	dest   core.ChainSelector
}

type rootTouch struct {
	dest    core.ChainSelector
	source  core.ChainSelector
	onRamp  []byte
	offRamp core.Address
	min     uint64
	max     uint64
}

type projectionWork struct {
	at                time.Time
	live              bool
	messageIDs        map[core.Hash]struct{}
	lanes             map[lane]struct{}
	lockLanes         map[lane]struct{}
	roots             []rootTouch
	quarantineChanged bool
}

func newProjectionWork(at time.Time) *projectionWork {
	return &projectionWork{
		at: at, messageIDs: make(map[core.Hash]struct{}),
		lanes: make(map[lane]struct{}), lockLanes: make(map[lane]struct{}),
	}
}

func (w *projectionWork) addMessage(id core.Hash) { w.messageIDs[id] = struct{}{} }

func (w *projectionWork) addLane(source, dest core.ChainSelector, lock bool) {
	pair := lane{source: source, dest: dest}
	w.lanes[pair] = struct{}{}
	if lock {
		w.lockLanes[pair] = struct{}{}
	}
}

func (w *projectionWork) addRoot(root rootTouch) {
	w.addLane(root.source, root.dest, true)
	w.roots = append(w.roots, root)
}

func hashFromDB(value []byte) (core.Hash, error) { return core.HashFromBytes(value) }

func addressFromDB(value []byte) (core.Address, error) { return core.AddressFromBytes(value) }

func selectorFromDB(value string) (core.ChainSelector, error) { return core.ParseChainSelector(value) }

func int64ToUint64(value int64, field string) (uint64, error) {
	if value < 0 {
		return 0, fmt.Errorf("lifecycle: database returned negative %s", field)
	}
	return uint64(value), nil
}

func int32ToUint32(value int32, field string) (uint32, error) {
	if value < 0 {
		return 0, fmt.Errorf("lifecycle: database returned negative %s", field)
	}
	// #nosec G115 -- the negative case is rejected above.
	return uint32(value), nil
}

func uint64ToInt64(value uint64, field string) (int64, error) {
	if value > math.MaxInt64 {
		return 0, fmt.Errorf("lifecycle: %s exceeds int64", field)
	}
	return int64(value), nil
}

func bytea(value []byte) string { return `\x` + fmt.Sprintf("%x", value) }

func nullableBytea(value []byte) any {
	if value == nil {
		return nil
	}
	return bytea(value)
}

func marshalRows(rows []map[string]any) ([]byte, error) {
	if rows == nil {
		rows = []map[string]any{}
	}
	return json.Marshal(rows)
}

func decimal(value core.ChainSelector) string { return strconv.FormatUint(uint64(value), 10) }

func classify(err error) error {
	if err == nil {
		return nil
	}
	return store.Classify(err)
}
