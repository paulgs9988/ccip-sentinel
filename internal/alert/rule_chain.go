package alert

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

type finalityRule struct{ ruleBase }
type headRule struct{ ruleBase }

type chainRow struct {
	id         core.ChainID
	selector   core.ChainSelector
	name       string
	dataSource core.DataSource
	status     core.ChainStatus
	headTime   time.Time
	finalTime  time.Time
}

func (r *finalityRule) Evaluate(ctx context.Context, tx pgx.Tx, at time.Time) ([]Result, error) {
	open, err := openKeys(ctx, tx, r.kind)
	if err != nil {
		return nil, err
	}
	results := make([]Result, 0, len(r.cfg.Chains)+len(open))
	for _, configured := range r.cfg.Chains {
		key := configured.ChainID.String()
		chain, found, err := loadChain(ctx, tx, configured.ChainID)
		if err != nil {
			return nil, err
		}
		if !found {
			results = append(results, Result{Key: key, State: ResultUnknown})
			continue
		}
		if configured.FinalityMode == core.FinalityByDepth {
			results = append(results, Result{Key: key, State: ResultClear})
			continue
		}
		if chain.headTime.IsZero() || chain.finalTime.IsZero() {
			results = append(results, Result{Key: key, State: ResultUnknown})
			continue
		}
		lag := chain.headTime.Sub(chain.finalTime)
		if lag <= configured.FinalityStallAfter {
			results = append(results, Result{Key: key, State: ResultClear})
			continue
		}
		incident := chainIncident(r.kind, chain, core.SeverityCritical,
			"Chain finality has stalled",
			fmt.Sprintf("The recorded head is %s ahead of the recorded finalized block", lag),
			[]core.Evidence{
				{Label: "headTime", Value: chain.headTime.UTC().Format(time.RFC3339)},
				{Label: "finalizedTime", Value: chain.finalTime.UTC().Format(time.RFC3339)},
				{Label: "threshold", Value: configured.FinalityStallAfter.String()},
			}, at)
		results = append(results, Result{Key: key, State: ResultFinding, Incident: incident})
	}
	return appendMissingOpen(results, open), nil
}

func (r *headRule) Evaluate(ctx context.Context, tx pgx.Tx, at time.Time) ([]Result, error) {
	open, err := openKeys(ctx, tx, r.kind)
	if err != nil {
		return nil, err
	}
	results := make([]Result, 0, len(r.cfg.Chains)+len(open))
	for _, configured := range r.cfg.Chains {
		key := configured.ChainID.String()
		chain, found, err := loadChain(ctx, tx, configured.ChainID)
		if err != nil {
			return nil, err
		}
		if !found {
			results = append(results, Result{Key: key, State: ResultUnknown})
			continue
		}
		if configured.HeadStallAfter == 0 {
			results = append(results, Result{Key: key, State: ResultClear})
			continue
		}
		if chain.status == core.ChainDegraded || chain.status == core.ChainHalted || chain.headTime.IsZero() {
			results = append(results, Result{Key: key, State: ResultUnknown})
			continue
		}
		age := at.Sub(chain.headTime)
		if age <= configured.HeadStallAfter {
			results = append(results, Result{Key: key, State: ResultClear})
			continue
		}
		incident := chainIncident(r.kind, chain, core.SeverityWarning,
			"Chain head has stalled",
			fmt.Sprintf("No recorded head block is newer than %s", chain.headTime.UTC().Format(time.RFC3339)),
			[]core.Evidence{
				{Label: "headTime", Value: chain.headTime.UTC().Format(time.RFC3339)},
				{Label: "threshold", Value: configured.HeadStallAfter.String()},
			}, at)
		results = append(results, Result{Key: key, State: ResultFinding, Incident: incident})
	}
	return appendMissingOpen(results, open), nil
}

func loadChain(ctx context.Context, tx pgx.Tx, id core.ChainID) (chainRow, bool, error) {
	var (
		chain       chainRow
		selector    string
		head, final *time.Time
		status      string
	)
	err := tx.QueryRow(ctx, `
SELECT c.chain_id, c.selector::text, c.name, c.data_source,
       COALESCE(cs.status, 'unknown'), cs.head_time, cs.finalized_time
FROM chains c
LEFT JOIN chain_state cs ON cs.chain_id = c.chain_id
WHERE c.chain_id = $1 AND c.enabled`, id).Scan(
		&chain.id, &selector, &chain.name, &chain.dataSource, &status, &head, &final)
	if errors.Is(err, pgx.ErrNoRows) {
		return chainRow{}, false, nil
	}
	if err != nil {
		return chainRow{}, false, store.Classify(err)
	}
	chain.selector, err = core.ParseChainSelector(selector)
	if err != nil {
		return chainRow{}, false, err
	}
	chain.status = core.ChainStatus(status)
	chain.headTime, chain.finalTime = valueTime(head), valueTime(final)
	return chain, true, nil
}

func chainIncident(
	kind core.IncidentKind,
	chain chainRow,
	severity core.Severity,
	title, summary string,
	evidence []core.Evidence,
	at time.Time,
) core.Incident {
	return core.Incident{
		Kind: kind, Key: chain.id.String(), Severity: severity, Title: title, Summary: summary,
		Provenance: core.Inferred, DataSource: chain.dataSource, ChainID: chain.id,
		Evidence: evidence, At: at,
	}
}
