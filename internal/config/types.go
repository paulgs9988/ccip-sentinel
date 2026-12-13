// Package config loads and validates the service configuration file.
//
// Every role uses the same non-empty chain list. The indexer follows those
// chains, while the API uses their names, finality-policy sources, and
// expected-finality settings in its responses.
package config

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// Env looks up one environment variable. Tests can supply a closed lookup
// without changing the process environment.
type Env func(string) (string, bool)

// Secret is a value obtained through an environment-variable reference. Its
// contents are available only through Reveal; every standard representation
// reports whether the value is present without exposing it.
type Secret struct {
	value string
	set   bool
}

func secret(value string, set bool) Secret { return Secret{value: value, set: set} }

// Reveal returns the secret and whether its environment variable was set.
func (s Secret) Reveal() (string, bool) { return s.value, s.set }

func (s Secret) redacted() string {
	if s.set {
		return "<set>"
	}
	return "<unset>"
}

// Format prevents all fmt verbs from exposing the value.
func (s Secret) Format(state fmt.State, _ rune) { _, _ = io.WriteString(state, s.redacted()) }

// MarshalJSON prevents JSON encoders from exposing the value.
func (s Secret) MarshalJSON() ([]byte, error) { return json.Marshal(s.redacted()) }

// MarshalYAML prevents YAML encoders from exposing the value.
func (s Secret) MarshalYAML() (any, error) { return s.redacted(), nil }

// LogValue prevents structured logging from exposing the value.
func (s Secret) LogValue() slog.Value { return slog.StringValue(s.redacted()) }

type DatabaseConfig struct {
	URL      Secret
	URLEnv   string
	Literal  bool
	MaxConns int
}

type HTTPConfig struct {
	Listen      string
	StaticDir   string
	CORSOrigins []string
}

type LogConfig struct {
	Level  string
	Format string
}

// RPCConfig contains every rpc parameter from section 17.
type RPCConfig struct {
	Timeout                time.Duration
	MaxAttempts            int
	BaseBackoff            time.Duration
	MaxBackoff             time.Duration
	MaxRetryAfter          time.Duration
	RatePerSecond          float64
	Burst                  int
	MaxConcurrency         int
	FailureThreshold       int
	OpenFor                time.Duration
	MaxOpenFor             time.Duration
	MaxHeadLag             time.Duration
	ProbeInterval          time.Duration
	MaxBatch               int
	MaxRange               uint64
	MaxRangeSet            bool
	MethodFailureThreshold int
	MethodCooldown         time.Duration
	MaxMethodCooldown      time.Duration
	HistoryFloorSlack      uint64
	MaxResponseBytes       int64
	StatusWindow           time.Duration
}

type ChainParams struct{ WalkBatchSize int }

type IngestConfig struct {
	InitialSpan         uint64
	MaxSpan             uint64
	MaxLogsPerBatch     int
	SpanMemory          time.Duration
	BackfillWorkers     int
	BackfillSegment     uint64
	StaleObservations   int
	PoisonAttempts      int
	HaltedRetryInterval time.Duration
	DegradedAfter       time.Duration
	ReconcileInterval   time.Duration
}

type CoordConfig struct {
	LeaseTTL           time.Duration
	StandbyInterval    time.Duration
	TxStatementTimeout time.Duration
	OutboxVisibility   time.Duration
	DeliveryTimeout    time.Duration
	OutboxMaxAttempts  int
}

type MaintenanceConfig struct {
	OutboxRetention       time.Duration
	ReconcileRunRetention time.Duration
	OrphanedLogRetention  time.Duration
	RetentionBatch        int
	RetentionInterval     time.Duration
}

type RegistryConfig struct {
	RefreshInterval time.Duration
	StatusInterval  time.Duration
}

type LifecycleConfig struct {
	MaxObservationGap time.Duration
	AdvanceBatch      int
	MaxRootSpan       uint64
	EnrichAttempts    int
	EnrichRetryBase   time.Duration
}

type AlertConfig struct {
	EvaluateInterval      time.Duration
	DelayedAfter          time.Duration
	StalledAfter          time.Duration
	DelayedLookback       time.Duration
	FailedAfter           time.Duration
	FailedLookback        time.Duration
	CommitExecutionBudget time.Duration
	CommitLookback        time.Duration
	EvidenceLimit         int
	ScanLimit             int
	Lanes                 []LaneConfig
	Rules                 map[core.IncidentKind]RuleConfig
	Channels              []ChannelConfig
}

type APIConfig struct {
	QueryTimeout     time.Duration
	FlagScanLimit    int
	CommitRootLimit  int
	StreamCoalesce   time.Duration
	StreamMaxClients int
}

type NetworkType string

const (
	NetworkMainnet NetworkType = "mainnet"
	NetworkTestnet NetworkType = "testnet"
	NetworkLocal   NetworkType = "local"
)

type StartKind string

const (
	StartFinalized StartKind = "finalized"
	StartBlock     StartKind = "block"
	StartHeadMinus StartKind = "headMinus"
)

type StartConfig struct {
	Kind  StartKind
	Value uint64
}

type ExtraContract struct {
	Address        core.Address
	Role           string
	Family         core.MessageVersion
	RemoteSelector core.ChainSelector
}

type ProviderConfig struct {
	Name             string
	URL              Secret
	URLEnv           string
	LiteralURL       string
	Optional         bool
	HideHost         bool
	Timeout          time.Duration
	RatePerSecond    float64
	Burst            int
	MaxConcurrency   int
	MaxBatch         int
	MaxRange         uint64
	MaxRangeSet      bool
	MaxResponseBytes int64
	Excluded         bool
}

type ChainConfig struct {
	Preset             string
	Name               string
	ChainID            core.ChainID
	Selector           core.ChainSelector
	DisplayName        string
	NetworkType        NetworkType
	DataSource         core.DataSource
	Finality           core.FinalityPolicy
	Router             core.Address
	PollInterval       time.Duration
	LiveLagBlocks      uint64
	HeadStallAfter     time.Duration
	ExpectedFinality   time.Duration
	FinalityStallAfter time.Duration
	Start              StartConfig
	RemoteSelectors    []core.ChainSelector
	ExtraContracts     []ExtraContract
	Providers          []ProviderConfig
}

type LaneConfig struct {
	Source         core.ChainSelector
	Dest           core.ChainSelector
	SourceRef      string
	DestRef        string
	DelayedAfter   time.Duration
	StalledAfter   time.Duration
	sourceResolved bool
	destResolved   bool
}

type RuleConfig struct{ Enabled bool }

type ChannelConfig struct {
	Name        string
	Type        string
	MinSeverity core.Severity
	Kinds       []core.IncidentKind
	DataSources []core.DataSource
	URL         Secret
	URLEnv      string
	Secret      Secret
	SecretEnv   string
}

// Config is the fully defaulted, validated configuration.
type Config struct {
	Database     DatabaseConfig
	HTTP         HTTPConfig
	Log          LogConfig
	Chains       []ChainConfig
	RPC          RPCConfig
	Chain        ChainParams
	Ingest       IngestConfig
	Coordination CoordConfig
	Maintenance  MaintenanceConfig
	Registry     RegistryConfig
	Lifecycle    LifecycleConfig
	Alert        AlertConfig
	API          APIConfig
}
