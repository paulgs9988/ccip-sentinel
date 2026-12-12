package alert

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

const evaluatorLease = "alerts/evaluator"

// ResultState says what one rule established for one key.
type ResultState string

const (
	ResultFinding ResultState = "finding"
	ResultClear   ResultState = "clear"
	ResultUnknown ResultState = "unknown"
)

// Result is one rule's conclusion for one incident key. Incident is set for
// a finding. Expired distinguishes evidence aging out from a condition which
// ended normally.
type Result struct {
	Key      string
	State    ResultState
	Incident core.Incident
	Expired  bool
}

// Rule evaluates one evaluator-owned incident kind. Evaluate is called in a
// transaction after its fence has been checked.
type Rule interface {
	Kind() core.IncidentKind
	Evaluate(ctx context.Context, tx pgx.Tx, at time.Time) ([]Result, error)
}

// Evaluator periodically runs detection rules while holding the singleton
// evaluator lease.
type Evaluator struct {
	pool      *pgxpool.Pool
	runner    core.LeaseRunner
	leases    core.LeaseManager
	incidents core.IncidentStore
	clock     core.Clock
	cfg       Config
	rules     []Rule
	metrics   evaluatorMetrics
}

// NewEvaluator constructs the evaluator and the enabled database-backed
// rules.
func NewEvaluator(
	pool *pgxpool.Pool,
	runner core.LeaseRunner,
	leases core.LeaseManager,
	incidents core.IncidentStore,
	clock core.Clock,
	cfg Config,
	reg prometheus.Registerer,
) (*Evaluator, error) {
	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return newEvaluator(pool, runner, leases, incidents, clock, cfg, configuredRules(cfg), reg)
}

// NewEvaluatorWithRules constructs an evaluator with explicit rules. It is
// useful to exercise scheduling and failure isolation without database rule
// setup. Config validation and fencing are unchanged.
func NewEvaluatorWithRules(
	pool *pgxpool.Pool,
	runner core.LeaseRunner,
	leases core.LeaseManager,
	incidents core.IncidentStore,
	clock core.Clock,
	cfg Config,
	rules []Rule,
	reg prometheus.Registerer,
) (*Evaluator, error) {
	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	seen := make(map[core.IncidentKind]struct{}, len(rules))
	for _, rule := range rules {
		if rule == nil || !rule.Kind().EvaluatorOwned() {
			return nil, fmt.Errorf("alert: every rule must be a non-nil evaluator-owned rule")
		}
		if _, exists := seen[rule.Kind()]; exists {
			return nil, fmt.Errorf("alert: duplicate rule %q", rule.Kind())
		}
		seen[rule.Kind()] = struct{}{}
	}
	return newEvaluator(pool, runner, leases, incidents, clock, cfg, rules, reg)
}

func newEvaluator(
	pool *pgxpool.Pool,
	runner core.LeaseRunner,
	leases core.LeaseManager,
	incidents core.IncidentStore,
	clock core.Clock,
	cfg Config,
	rules []Rule,
	reg prometheus.Registerer,
) (*Evaluator, error) {
	if pool == nil || runner == nil || leases == nil || incidents == nil || clock == nil {
		return nil, fmt.Errorf("alert: pool, lease runner, lease manager, incident store, and clock are required")
	}
	metrics, err := newEvaluatorMetrics(reg)
	if err != nil {
		return nil, err
	}
	return &Evaluator{
		pool: pool, runner: runner, leases: leases, incidents: incidents,
		clock: clock, cfg: cfg, rules: rules, metrics: metrics,
	}, nil
}

// Run joins the lease runner and returns only after it and the current
// evaluation loop have stopped.
func (e *Evaluator) Run(ctx context.Context) error {
	return e.runner.Run(ctx, evaluatorLease, e.runHeld)
}

func (e *Evaluator) runHeld(ctx context.Context, lease core.Lease) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := e.evaluateAll(ctx, lease); err != nil {
			return err
		}
		if err := e.clock.Sleep(ctx, e.cfg.EvaluateInterval); err != nil {
			return err
		}
	}
}

func (e *Evaluator) evaluateAll(ctx context.Context, lease core.Lease) error {
	for _, rule := range e.rules {
		started := e.clock.Now()
		results, err := e.evaluateRule(ctx, lease, rule)
		e.metrics.duration.WithLabelValues(string(rule.Kind())).Observe(e.clock.Now().Sub(started).Seconds())
		if err != nil {
			e.metrics.evaluations.WithLabelValues(string(rule.Kind()), "error").Inc()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, core.ErrFenced) || errors.Is(err, core.ErrLeaseLost) {
				return err
			}
			continue
		}
		e.metrics.evaluations.WithLabelValues(string(rule.Kind()), "ok").Inc()
		e.metrics.setKeys(rule.Kind(), results)
	}
	return nil
}

func (e *Evaluator) evaluateRule(ctx context.Context, lease core.Lease, rule Rule) ([]Result, error) {
	var results []Result
	err := store.InTx(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.leases.CheckFence(ctx, tx, lease); err != nil {
			return err
		}
		var err error
		results, err = rule.Evaluate(ctx, tx, e.clock.Now())
		if err != nil {
			return err
		}
		seen := make(map[string]struct{}, len(results))
		for _, result := range results {
			if result.Key == "" {
				return fmt.Errorf("alert: rule %s returned an empty key", rule.Kind())
			}
			if _, exists := seen[result.Key]; exists {
				return fmt.Errorf("alert: rule %s returned duplicate key %q", rule.Kind(), result.Key)
			}
			seen[result.Key] = struct{}{}
			switch result.State {
			case ResultFinding:
				if result.Incident.Kind != rule.Kind() || result.Incident.Key != result.Key {
					return fmt.Errorf("alert: rule %s returned a mismatched incident for %q", rule.Kind(), result.Key)
				}
				if _, _, err := e.incidents.Open(ctx, tx, result.Incident); err != nil {
					return err
				}
			case ResultClear:
				resolution := core.ResolutionCleared
				if result.Expired {
					resolution = core.ResolutionExpired
				}
				if _, err := e.incidents.Resolve(ctx, tx, rule.Kind(), result.Key, resolution, e.clock.Now()); err != nil {
					return err
				}
			case ResultUnknown:
			default:
				return fmt.Errorf("alert: rule %s returned invalid result %q", rule.Kind(), result.State)
			}
		}
		return nil
	})
	return results, err
}

type evaluatorMetrics struct {
	evaluations *prometheus.CounterVec
	duration    *prometheus.HistogramVec
	keys        *prometheus.GaugeVec
}

func newEvaluatorMetrics(reg prometheus.Registerer) (evaluatorMetrics, error) {
	m := evaluatorMetrics{
		evaluations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sentinel_alert_evaluations_total",
			Help: "Alert rule evaluations by outcome.",
		}, []string{"rule", "outcome"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "sentinel_alert_evaluation_duration_seconds",
			Help: "Duration of an alert rule evaluation.",
		}, []string{"rule"}),
		keys: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "sentinel_alert_keys",
			Help: "Keys by result of the last successful alert rule evaluation.",
		}, []string{"rule", "result"}),
	}
	if reg == nil {
		return m, nil
	}
	for _, collector := range []prometheus.Collector{m.evaluations, m.duration, m.keys} {
		if err := reg.Register(collector); err != nil {
			return evaluatorMetrics{}, fmt.Errorf("register alert evaluator metric: %w", err)
		}
	}
	return m, nil
}

func (m evaluatorMetrics) setKeys(kind core.IncidentKind, results []Result) {
	counts := map[ResultState]int{ResultFinding: 0, ResultClear: 0, ResultUnknown: 0}
	for _, result := range results {
		counts[result.State]++
	}
	for _, state := range []ResultState{ResultFinding, ResultClear, ResultUnknown} {
		m.keys.WithLabelValues(string(kind), string(state)).Set(float64(counts[state]))
	}
}
