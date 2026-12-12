// Package ingest follows the head of one chain and atomically records raw
// logs, cursor progress, chain position and derived state. Filter changes
// create backfill cursors here; the backfill streams are run by a separate
// worker package.
package ingest

import (
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

const (
	defaultInitialSpan       = uint64(2_000)
	defaultMaxSpan           = uint64(10_000)
	defaultMaxLogsPerBatch   = 5_000
	defaultSpanMemory        = 10 * time.Minute
	defaultBackfillWorkers   = 2
	defaultBackfillSegment   = uint64(100_000)
	defaultStaleObservations = 3
	defaultPoisonAttempts    = 5
	defaultHaltedRetry       = 5 * time.Minute
	defaultDegradedAfter     = time.Minute
	defaultMaxHeadLag        = 30 * time.Second
	defaultLogRetryLimit     = 5_000
	defaultReconcileInterval = 30 * time.Second
	retryBaseBackoff         = 200 * time.Millisecond
	retryMaxBackoff          = 10 * time.Second
)

// StartMode says how the first live cursor chooses its first block. It has no
// effect after that cursor exists.
type StartMode string

const (
	StartAtFinalized StartMode = "finalized"
	StartAtBlock     StartMode = "block"
	StartAtHeadMinus StartMode = "head_minus"
)

// StartPoint is the configured first block of a live stream. The zero value
// means the finalized block.
type StartPoint struct {
	Mode      StartMode
	Block     uint64
	HeadMinus uint64
}

// FinalizedStart starts a new stream at the observed finalized block.
func FinalizedStart() StartPoint { return StartPoint{Mode: StartAtFinalized} }

// BlockStart starts a new stream at an exact block.
func BlockStart(block uint64) StartPoint { return StartPoint{Mode: StartAtBlock, Block: block} }

// HeadMinusStart starts a new stream the given number of blocks behind the
// observed head, saturating at block zero.
func HeadMinusStart(blocks uint64) StartPoint {
	return StartPoint{Mode: StartAtHeadMinus, HeadMinus: blocks}
}

func (s StartPoint) withDefaults() StartPoint {
	if s.Mode == "" {
		s.Mode = StartAtFinalized
	}
	return s
}

func (s StartPoint) validate() error {
	s = s.withDefaults()
	switch s.Mode {
	case StartAtFinalized:
		if s.Block != 0 || s.HeadMinus != 0 {
			return fmt.Errorf("finalized start cannot carry a block or head-minus value")
		}
	case StartAtBlock:
		if s.HeadMinus != 0 {
			return fmt.Errorf("block start cannot carry a head-minus value")
		}
	case StartAtHeadMinus:
		if s.Block != 0 {
			return fmt.Errorf("head-minus start cannot carry a block value")
		}
	default:
		return fmt.Errorf("unknown start mode %q", s.Mode)
	}
	return nil
}

// Config controls one chain's ingestion engine. Zero values select the
// defaults in docs/spec/ARCHITECTURE.md section 17, except for PollInterval,
// which is chain-specific and must be supplied. LiveLagBlocks and
// HeadStallAfter are also chain-specific; zero is meaningful for both.
type Config struct {
	ChainName string
	// DataSource is attached to operational incidents. The zero value selects
	// core.DataLive.
	DataSource core.DataSource
	Start      StartPoint

	PollInterval        time.Duration
	InitialSpan         uint64
	MaxSpan             uint64
	MaxLogsPerBatch     int
	SpanMemory          time.Duration
	BackfillWorkers     int
	BackfillSegment     uint64
	StaleObservations   int
	PoisonAttempts      int
	HaltedRetryInterval time.Duration
	LiveLagBlocks       uint64
	DegradedAfter       time.Duration
	HeadStallAfter      time.Duration
	ReconcileInterval   time.Duration

	// MaxHeadLag is the provider-pool threshold used to decide whether a
	// second opinion is current enough to settle a finality contradiction.
	MaxHeadLag time.Duration
	// LogRetryLimit is passed to core.LogRetrier. Wiring supplies
	// maintenance.RetentionBatch.
	LogRetryLimit int

	// Rand is the caller-seeded source used for retry and poll jitter. The
	// engine takes ownership of it. A source must not be shared by engines.
	// When nil, NewEngine creates an independent source for this engine.
	Rand *rand.Rand
}

// DefaultConfig returns the documented ingestion defaults. Chain-specific
// values remain zero and ChainName remains empty.
func DefaultConfig() Config { return Config{}.withDefaults() }

func (c Config) withDefaults() Config {
	c.Start = c.Start.withDefaults()
	if c.DataSource == "" {
		c.DataSource = core.DataLive
	}
	if c.InitialSpan == 0 {
		c.InitialSpan = defaultInitialSpan
	}
	if c.MaxSpan == 0 {
		c.MaxSpan = defaultMaxSpan
	}
	if c.MaxLogsPerBatch == 0 {
		c.MaxLogsPerBatch = defaultMaxLogsPerBatch
	}
	if c.SpanMemory == 0 {
		c.SpanMemory = defaultSpanMemory
	}
	if c.BackfillWorkers == 0 {
		c.BackfillWorkers = defaultBackfillWorkers
	}
	if c.BackfillSegment == 0 {
		c.BackfillSegment = defaultBackfillSegment
	}
	if c.StaleObservations == 0 {
		c.StaleObservations = defaultStaleObservations
	}
	if c.PoisonAttempts == 0 {
		c.PoisonAttempts = defaultPoisonAttempts
	}
	if c.HaltedRetryInterval == 0 {
		c.HaltedRetryInterval = defaultHaltedRetry
	}
	if c.DegradedAfter == 0 {
		c.DegradedAfter = defaultDegradedAfter
	}
	if c.MaxHeadLag == 0 {
		c.MaxHeadLag = defaultMaxHeadLag
	}
	if c.LogRetryLimit == 0 {
		c.LogRetryLimit = defaultLogRetryLimit
	}
	if c.ReconcileInterval == 0 {
		c.ReconcileInterval = defaultReconcileInterval
	}
	return c
}

// Validate reports invalid ingestion settings after applying defaults.
func (c Config) Validate() error {
	c = c.withDefaults()
	if c.ChainName == "" {
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "chain name is required")
	}
	if err := c.Start.validate(); err != nil {
		return core.E(core.KindInvalidRequest, "ingest.config", err)
	}
	switch c.DataSource {
	case core.DataLive, core.DataSimulated:
	default:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "invalid data source %q", c.DataSource)
	}
	switch {
	case c.PollInterval <= 0:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "poll interval must be positive")
	case c.InitialSpan < 1:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "initial span must be positive")
	case c.MaxSpan < c.InitialSpan:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "max span must not be below initial span")
	case c.MaxLogsPerBatch < 1:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "max logs per batch must be positive")
	case c.SpanMemory <= 0:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "span memory must be positive")
	case c.BackfillWorkers < 1:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "backfill workers must be positive")
	case c.BackfillSegment < 1:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "backfill segment must be positive")
	case c.StaleObservations < 1:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "stale observations must be positive")
	case c.PoisonAttempts < 1:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "poison attempts must be positive")
	case c.HaltedRetryInterval <= 0:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "halted retry interval must be positive")
	case c.DegradedAfter <= 0:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "degraded-after must be positive")
	case c.HeadStallAfter < 0:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "head-stall-after must not be negative")
	case c.ReconcileInterval <= 0:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "reconcile interval must be positive")
	case c.MaxHeadLag < 0:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "max head lag must not be negative")
	case c.LogRetryLimit < 1:
		return core.Errorf(core.KindInvalidRequest, "ingest.config", "log retry limit must be positive")
	}
	return nil
}
