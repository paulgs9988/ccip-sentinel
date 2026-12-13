package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"reflect"
	"strings"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"go.yaml.in/yaml/v3"
)

// Problem is one configuration error at a YAML key path.
type Problem struct {
	Path    string
	Message string
	line    int
	order   int
}

func (p Problem) Error() string {
	if p.Path == "" {
		return p.Message
	}
	return p.Path + ": " + p.Message
}

// ValidationError contains all independently detectable configuration
// problems. errors.Unwrap can inspect every Problem through Unwrap.
type ValidationError struct{ Problems []Problem }

func (e *ValidationError) Error() string {
	var b strings.Builder
	b.WriteString("configuration errors:")
	for _, problem := range e.Problems {
		b.WriteString("\n- ")
		b.WriteString(problem.Error())
	}
	return b.String()
}

func (e *ValidationError) Unwrap() []error {
	result := make([]error, len(e.Problems))
	for i := range e.Problems {
		result[i] = e.Problems[i]
	}
	return result
}

type errorList struct {
	problems []Problem
	next     int
	loc      sourceLocations
	seen     map[[2]string]bool
	invalid  map[string]bool
}

func (e *errorList) add(path string, line int, message string) {
	key := [2]string{path, message}
	if e.seen[key] {
		return
	}
	e.seen[key] = true
	e.problems = append(e.problems, Problem{Path: path, Message: message, line: line, order: e.next})
	e.next++
}

func (e *errorList) invalidAt(path string, line int, message string) {
	e.add(path, line, message)
	e.invalid[path] = true
}

func (e *errorList) at(path, message string) {
	if e.invalid[path] {
		return
	}
	line := e.loc[path]
	if line == 0 {
		parent := path
		for line == 0 {
			cut := strings.LastIndexAny(parent, ".[")
			if cut < 0 {
				break
			}
			parent = parent[:cut]
			line = e.loc[parent]
		}
	}
	e.add(path, line, message)
}

func (e *errorList) err() error {
	if len(e.problems) == 0 {
		return nil
	}
	orderProblems(e.problems)
	return &ValidationError{Problems: e.problems}
}

// OSEnv is the production environment lookup. It is the only process
// environment access in this package.
func OSEnv() Env { return os.LookupEnv }

// Load reads and parses exactly path.
func Load(path string, env Env) (*Config, error) {
	data, err := os.ReadFile(path) //nolint:gosec // The caller explicitly chooses the configuration path.
	if err != nil {
		return nil, fmt.Errorf("load configuration %q: %w", path, err)
	}
	return Parse(data, env)
}

// Parse strictly decodes, defaults, resolves environment references and
// validates one configuration document.
func Parse(data []byte, env Env) (*Config, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var document yaml.Node
	if err := decoder.Decode(&document); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, &ValidationError{Problems: []Problem{{Path: "", Message: "empty document"}}}
		}
		return nil, fmt.Errorf("parse configuration YAML: %w", err)
	}
	if len(document.Content) == 0 {
		return nil, &ValidationError{Problems: []Problem{{Path: "", Message: "empty document"}}}
	}
	var extra yaml.Node
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, fmt.Errorf("parse second YAML document: %w", err)
		}
		return nil, &ValidationError{Problems: []Problem{{Path: "", Message: "file must contain exactly one YAML document"}}}
	}
	locations := sourceLocations{"": document.Content[0].Line}
	errs := errorList{
		loc: locations, seen: make(map[[2]string]bool), invalid: make(map[string]bool),
	}
	rootIsMapping := document.Content[0].Kind == yaml.MappingNode
	rejectYAMLFeatures(document.Content[0], "", &errs)
	checkShape(document.Content[0], reflect.TypeFor[rawConfig](), "", locations, &errs)
	if !rootIsMapping {
		return nil, errs.err()
	}

	var raw rawConfig
	if err := document.Content[0].Decode(&raw); err != nil {
		errs.add("", document.Content[0].Line, "could not decode sanitized configuration: "+err.Error())
	}
	if env == nil {
		env = func(string) (string, bool) { return "", false }
	}
	result := defaults()
	convertTop(&raw, result, env, &errs)
	validate(result, &errs)
	if err := errs.err(); err != nil {
		return nil, err
	}
	return result, nil
}

func defaults() *Config {
	rules := make(map[core.IncidentKind]RuleConfig)
	for _, kind := range evaluatorKinds() {
		rules[kind] = RuleConfig{Enabled: true}
	}
	return &Config{
		Database: DatabaseConfig{MaxConns: 20},
		HTTP:     HTTPConfig{Listen: "127.0.0.1:8080"},
		Log:      LogConfig{Level: "info", Format: "json"},
		RPC: RPCConfig{
			Timeout: 10 * time.Second, MaxAttempts: 4, BaseBackoff: 200 * time.Millisecond,
			MaxBackoff: 10 * time.Second, MaxRetryAfter: 30 * time.Second,
			RatePerSecond: 10, Burst: 20, MaxConcurrency: 4, FailureThreshold: 5,
			OpenFor: 30 * time.Second, MaxOpenFor: 5 * time.Minute, MaxHeadLag: 30 * time.Second,
			ProbeInterval: 30 * time.Second, MaxBatch: 10, MethodFailureThreshold: 5,
			MethodCooldown: 10 * time.Minute, MaxMethodCooldown: 6 * time.Hour,
			HistoryFloorSlack: 1000, MaxResponseBytes: 64 << 20, StatusWindow: 5 * time.Minute,
		},
		Chain: ChainParams{WalkBatchSize: 64},
		Ingest: IngestConfig{
			InitialSpan: 2000, MaxSpan: 10000, MaxLogsPerBatch: 5000, SpanMemory: 10 * time.Minute,
			BackfillWorkers: 2, BackfillSegment: 100000, StaleObservations: 3, PoisonAttempts: 5,
			HaltedRetryInterval: 5 * time.Minute, DegradedAfter: time.Minute,
			ReconcileInterval: 30 * time.Second,
		},
		Coordination: CoordConfig{
			LeaseTTL: 30 * time.Second, StandbyInterval: 5 * time.Second,
			TxStatementTimeout: 10 * time.Second, OutboxVisibility: time.Minute,
			DeliveryTimeout: 20 * time.Second, OutboxMaxAttempts: 10,
		},
		Maintenance: MaintenanceConfig{
			OutboxRetention: 7 * 24 * time.Hour, ReconcileRunRetention: 7 * 24 * time.Hour,
			OrphanedLogRetention: 30 * 24 * time.Hour, RetentionBatch: 5000,
			RetentionInterval: 10 * time.Minute,
		},
		Registry: RegistryConfig{RefreshInterval: 5 * time.Minute, StatusInterval: time.Minute},
		Lifecycle: LifecycleConfig{
			MaxObservationGap: 30 * time.Second, AdvanceBatch: 5000, MaxRootSpan: 4096,
			EnrichAttempts: 5, EnrichRetryBase: 15 * time.Second,
		},
		Alert: AlertConfig{
			EvaluateInterval: 30 * time.Second, DelayedAfter: 15 * time.Minute,
			StalledAfter: 2 * time.Hour, DelayedLookback: 7 * 24 * time.Hour,
			FailedAfter: 10 * time.Minute, FailedLookback: 24 * time.Hour,
			CommitExecutionBudget: time.Hour, CommitLookback: 7 * 24 * time.Hour,
			EvidenceLimit: 20, ScanLimit: 10000, Rules: rules,
		},
		API: APIConfig{
			QueryTimeout: 5 * time.Second, FlagScanLimit: 10000, CommitRootLimit: 20,
			StreamCoalesce: 500 * time.Millisecond, StreamMaxClients: 200,
		},
	}
}

func convertTop(raw *rawConfig, out *Config, env Env, errs *errorList) {
	convertDatabase(&raw.Database, &out.Database, env, errs)
	setString(raw.HTTP.Listen, &out.HTTP.Listen)
	setString(raw.HTTP.StaticDir, &out.HTTP.StaticDir)
	out.HTTP.CORSOrigins = append([]string{}, raw.HTTP.CORSOrigins...)
	setString(raw.Log.Level, &out.Log.Level)
	setString(raw.Log.Format, &out.Log.Format)
	convertRPC(&raw.RPC, &out.RPC)
	setInt(raw.Chain.WalkBatchSize, &out.Chain.WalkBatchSize)
	convertIngest(&raw.Ingest, &out.Ingest)
	convertCoord(&raw.Coord, &out.Coordination)
	convertMaintenance(&raw.Maintenance, &out.Maintenance)
	convertRegistry(&raw.Registry, &out.Registry)
	convertLifecycle(&raw.Lifecycle, &out.Lifecycle)
	convertAPI(&raw.API, &out.API)
	positiveDuration(errs, "lifecycle.enrichRetryBase", out.Lifecycle.EnrichRetryBase)
	positiveInt(errs, "api.commitRootLimit", out.API.CommitRootLimit)

	out.Chains = make([]ChainConfig, 0, len(raw.Chains))
	for i := range raw.Chains {
		out.Chains = append(out.Chains, convertChain(&raw.Chains[i], i, out.RPC, env, errs))
	}
	convertAlert(&raw.Alert, &out.Alert, out.Chains, env, errs)
}

func convertDatabase(raw *rawDatabase, out *DatabaseConfig, env Env, errs *errorList) {
	setInt(raw.MaxConns, &out.MaxConns)
	if (raw.URL == nil) == (raw.URLEnv == nil) {
		errs.at("database", "exactly one of url and urlEnv is required")
		return
	}
	if raw.URLEnv != nil {
		out.URLEnv = *raw.URLEnv
		value, ok := env(*raw.URLEnv)
		out.URL = secret(value, ok)
		if !ok {
			errs.at("database.urlEnv", "environment variable is not set")
		}
		return
	}
	out.Literal = true
	out.URL = secret(*raw.URL, true)
	if err := validateLiteralURL(*raw.URL, false); err != nil {
		errs.at("database.url", err.Error())
	}
}

func convertRPC(raw *rawRPC, out *RPCConfig) {
	out.Timeout = durationOr(raw.Timeout, out.Timeout)
	setInt(raw.MaxAttempts, &out.MaxAttempts)
	out.BaseBackoff = durationOr(raw.BaseBackoff, out.BaseBackoff)
	out.MaxBackoff = durationOr(raw.MaxBackoff, out.MaxBackoff)
	out.MaxRetryAfter = durationOr(raw.MaxRetryAfter, out.MaxRetryAfter)
	setFloat(raw.RatePerSecond, &out.RatePerSecond)
	setInt(raw.Burst, &out.Burst)
	setInt(raw.MaxConcurrency, &out.MaxConcurrency)
	setInt(raw.FailureThreshold, &out.FailureThreshold)
	out.OpenFor = durationOr(raw.OpenFor, out.OpenFor)
	out.MaxOpenFor = durationOr(raw.MaxOpenFor, out.MaxOpenFor)
	out.MaxHeadLag = durationOr(raw.MaxHeadLag, out.MaxHeadLag)
	out.ProbeInterval = durationOr(raw.ProbeInterval, out.ProbeInterval)
	setInt(raw.MaxBatch, &out.MaxBatch)
	if raw.MaxRange != nil {
		out.MaxRange = *raw.MaxRange
		out.MaxRangeSet = true
	}
	setInt(raw.MethodFailureThreshold, &out.MethodFailureThreshold)
	out.MethodCooldown = durationOr(raw.MethodCooldown, out.MethodCooldown)
	out.MaxMethodCooldown = durationOr(raw.MaxMethodCooldown, out.MaxMethodCooldown)
	setUint(raw.HistoryFloorSlack, &out.HistoryFloorSlack)
	setInt64(raw.MaxResponseBytes, &out.MaxResponseBytes)
	out.StatusWindow = durationOr(raw.StatusWindow, out.StatusWindow)
}

func convertIngest(raw *rawIngest, out *IngestConfig) {
	setUint(raw.InitialSpan, &out.InitialSpan)
	setUint(raw.MaxSpan, &out.MaxSpan)
	setInt(raw.MaxLogsPerBatch, &out.MaxLogsPerBatch)
	out.SpanMemory = durationOr(raw.SpanMemory, out.SpanMemory)
	setInt(raw.BackfillWorkers, &out.BackfillWorkers)
	setUint(raw.BackfillSegment, &out.BackfillSegment)
	setInt(raw.StaleObservations, &out.StaleObservations)
	setInt(raw.PoisonAttempts, &out.PoisonAttempts)
	out.HaltedRetryInterval = durationOr(raw.HaltedRetryInterval, out.HaltedRetryInterval)
	out.DegradedAfter = durationOr(raw.DegradedAfter, out.DegradedAfter)
	out.ReconcileInterval = durationOr(raw.ReconcileInterval, out.ReconcileInterval)
}

func convertCoord(raw *rawCoord, out *CoordConfig) {
	out.LeaseTTL = durationOr(raw.LeaseTTL, out.LeaseTTL)
	out.StandbyInterval = durationOr(raw.StandbyInterval, out.StandbyInterval)
	out.TxStatementTimeout = durationOr(raw.TxStatementTimeout, out.TxStatementTimeout)
	out.OutboxVisibility = durationOr(raw.OutboxVisibility, out.OutboxVisibility)
	out.DeliveryTimeout = durationOr(raw.DeliveryTimeout, out.DeliveryTimeout)
	setInt(raw.OutboxMaxAttempts, &out.OutboxMaxAttempts)
}

func convertMaintenance(raw *rawMaintenance, out *MaintenanceConfig) {
	out.OutboxRetention = durationOr(raw.OutboxRetention, out.OutboxRetention)
	out.ReconcileRunRetention = durationOr(raw.ReconcileRunRetention, out.ReconcileRunRetention)
	out.OrphanedLogRetention = durationOr(raw.OrphanedLogRetention, out.OrphanedLogRetention)
	setInt(raw.RetentionBatch, &out.RetentionBatch)
	out.RetentionInterval = durationOr(raw.RetentionInterval, out.RetentionInterval)
}

func convertRegistry(raw *rawRegistry, out *RegistryConfig) {
	out.RefreshInterval = durationOr(raw.RefreshInterval, out.RefreshInterval)
	out.StatusInterval = durationOr(raw.StatusInterval, out.StatusInterval)
}

func convertLifecycle(raw *rawLifecycle, out *LifecycleConfig) {
	out.MaxObservationGap = durationOr(raw.MaxObservationGap, out.MaxObservationGap)
	setInt(raw.AdvanceBatch, &out.AdvanceBatch)
	setUint(raw.MaxRootSpan, &out.MaxRootSpan)
	setInt(raw.EnrichAttempts, &out.EnrichAttempts)
	out.EnrichRetryBase = durationOr(raw.EnrichRetryBase, out.EnrichRetryBase)
}

func convertAPI(raw *rawAPI, out *APIConfig) {
	out.QueryTimeout = durationOr(raw.QueryTimeout, out.QueryTimeout)
	setInt(raw.FlagScanLimit, &out.FlagScanLimit)
	setInt(raw.CommitRootLimit, &out.CommitRootLimit)
	out.StreamCoalesce = durationOr(raw.StreamCoalesce, out.StreamCoalesce)
	setInt(raw.StreamMaxClients, &out.StreamMaxClients)
}

func setString(source *string, target *string) {
	if source != nil {
		*target = *source
	}
}
func setInt(source *int, target *int) {
	if source != nil {
		*target = *source
	}
}
func setInt64(source *int64, target *int64) {
	if source != nil {
		*target = *source
	}
}
func setUint(source *uint64, target *uint64) {
	if source != nil {
		*target = *source
	}
}
func setFloat(source *float64, target *float64) {
	if source != nil {
		*target = *source
	}
}

func validateLiteralURL(value string, httpOnly bool) error {
	parsed, err := url.Parse(value)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return errors.New("must be an absolute URL")
	}
	if httpOnly && parsed.Scheme != "http" && parsed.Scheme != "https" {
		return errors.New("scheme must be http or https")
	}
	if parsed.User != nil {
		return errors.New("literal URL must not contain user information")
	}
	if parsed.RawQuery != "" || parsed.ForceQuery {
		return errors.New("literal URL must not contain a query string")
	}
	if parsed.Fragment != "" || parsed.RawFragment != "" {
		return errors.New("literal URL must not contain a fragment")
	}
	return nil
}
