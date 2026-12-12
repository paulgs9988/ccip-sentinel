package chain

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

// DefaultWalkBatchSize is the number of sparse-window heights checked in one
// upstream batch while locating a surviving ancestor.
const DefaultWalkBatchSize = 64

// Config controls observation of one configured chain.
type Config struct {
	// ChainName is the configured, bounded chain name used for metric labels.
	ChainName string
	// WalkBatchSize bounds each downward HeadersByNumbers request. Zero uses
	// DefaultWalkBatchSize.
	WalkBatchSize int
}

// Validate reports invalid observation settings. A zero WalkBatchSize selects
// the documented default.
func (c Config) Validate() error {
	if c.ChainName == "" {
		return core.Errorf(core.KindInvalidRequest, "chain.view.config", "chain name is required")
	}
	if c.WalkBatchSize < 0 || c.WalkBatchSize > 1024 {
		return core.Errorf(core.KindInvalidRequest, "chain.view.config",
			"walk batch size must be zero for the default or between 1 and 1024")
	}
	return nil
}

func (c Config) withDefaults() Config {
	if c.WalkBatchSize == 0 {
		c.WalkBatchSize = DefaultWalkBatchSize
	}
	return c
}

// View compares one upstream view with a chain's stored sparse block window.
type View struct {
	chain   core.ChainID
	policy  core.FinalityPolicy
	window  core.BlockWindow
	clock   core.Clock
	config  Config
	metrics viewMetrics
}

var _ core.ChainView = (*View)(nil)

// NewView constructs an observer for one configured chain.
func NewView(
	chain core.ChainID,
	policy core.FinalityPolicy,
	window core.BlockWindow,
	clock core.Clock,
	cfg Config,
	reg prometheus.Registerer,
) (*View, error) {
	if chain == 0 {
		return nil, core.Errorf(core.KindInvalidRequest, "chain.view.new", "chain id must be positive")
	}
	if window == nil {
		return nil, core.Errorf(core.KindInvalidRequest, "chain.view.new", "nil block window")
	}
	if clock == nil {
		return nil, core.Errorf(core.KindInvalidRequest, "chain.view.new", "nil clock")
	}
	if reg == nil {
		return nil, core.Errorf(core.KindInvalidRequest, "chain.view.new", "nil metrics registerer")
	}
	if err := validateFinalityPolicy(policy); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	metrics, err := newViewMetrics(reg)
	if err != nil {
		return nil, err
	}
	return &View{chain: chain, policy: policy, window: window, clock: clock, config: cfg, metrics: metrics}, nil
}

// Observe reads, but never changes, the block window and upstream.
func (v *View) Observe(ctx context.Context, client core.ChainClient) (core.Observation, error) {
	observation, err := v.observe(ctx, client)
	v.recordObservation(observation, err)
	return observation, err
}

func (v *View) observe(ctx context.Context, client core.ChainClient) (core.Observation, error) {
	if client == nil {
		return core.Observation{}, core.Errorf(core.KindInvalidRequest, "chain.view.observe", "nil chain client")
	}
	if got := client.ChainID(); got != v.chain {
		return core.Observation{}, core.Errorf(core.KindInvalidRequest, "chain.view.observe",
			"client chain id %s does not match view chain id %s", got, v.chain)
	}
	observedAt := v.clock.Now()
	position, positionKnown, err := v.window.Position(ctx, v.chain)
	if err != nil {
		return core.Observation{}, err
	}
	tip, tipKnown, err := v.window.Tip(ctx, v.chain)
	if err != nil {
		return core.Observation{}, err
	}

	head, err := client.HeaderByTag(ctx, core.TagLatest)
	if err != nil {
		return core.Observation{}, err
	}
	if err := validateUpstreamHeader(head, nil); err != nil {
		return core.Observation{}, err
	}
	reportedFinalized, taggedFinalized, err := v.readFinalized(ctx, client, head)
	if err != nil {
		return core.Observation{}, err
	}
	var safeHeader *core.Header
	if v.policy.SafeTag {
		safe, safeErr := client.HeaderByTag(ctx, core.TagSafe)
		if safeErr != nil {
			if core.KindOf(safeErr) != core.KindUnsupported {
				return core.Observation{}, safeErr
			}
		} else {
			if err := validateUpstreamHeader(safe, nil); err != nil {
				return core.Observation{}, err
			}
			safeHeader = &safe
		}
	}

	head, safeHeader, err = reconcileReportedHeads(head, reportedFinalized, safeHeader)
	if err != nil {
		return core.Observation{}, err
	}
	finalized := reportedFinalized
	var recordedFinalized *core.Header
	if positionKnown && position.FinalizedKnown {
		recorded := core.Header{
			Number: position.Finalized.Number,
			Hash:   position.Finalized.Hash,
			Time:   position.FinalizedTime,
		}
		recordedFinalized = &recorded
		if reportedFinalized.Number < recorded.Number {
			finalized = recorded
		}
	}
	if safeHeader != nil && safeHeader.Number < finalized.Number {
		raised := finalized
		safeHeader = &raised
	}

	observation := core.Observation{
		ChainID:    v.chain,
		ObservedAt: observedAt,
		Head:       head,
		Finalized:  finalized,
	}
	if safeHeader != nil {
		safe := safeHeader.Ref()
		observation.Safe = &safe
	}
	if tipKnown {
		storedTip := tip.Ref()
		observation.Tip = &storedTip
	}

	comparison := tip
	comparisonKnown := tipKnown
	behind := tipKnown && head.Number < tip.Number
	if behind {
		stored, readErr := v.window.Descending(ctx, v.chain, successor(head.Number), 1)
		if readErr != nil {
			return core.Observation{}, readErr
		}
		if err := validateStoredDescending(stored, successor(head.Number)); err != nil {
			return core.Observation{}, err
		}
		comparisonKnown = len(stored) > 0
		if comparisonKnown {
			comparison = stored[0]
		}
	}

	if recordedFinalized != nil {
		if reportedFinalized.Number == recordedFinalized.Number && reportedFinalized.Hash != recordedFinalized.Hash {
			reorg, buildErr := v.finalityViolation(ctx, observedAt, *recordedFinalized, tip, tipKnown, head)
			if buildErr != nil {
				return core.Observation{}, buildErr
			}
			observation.Reorg = &reorg
			v.restrictBehindFinalized(&observation, behind, reportedFinalized, recordedFinalized, nil)
			return observation, nil
		}
		if !comparisonKnown && head.Number >= recordedFinalized.Number {
			atRecorded, readErr := client.HeaderByNumber(ctx, recordedFinalized.Number)
			if readErr != nil {
				return core.Observation{}, readErr
			}
			if err := validateUpstreamHeader(atRecorded, &recordedFinalized.Number); err != nil {
				return core.Observation{}, err
			}
			if atRecorded.Hash != recordedFinalized.Hash {
				reorg, buildErr := v.finalityViolation(ctx, observedAt, *recordedFinalized, tip, tipKnown, head)
				if buildErr != nil {
					return core.Observation{}, buildErr
				}
				observation.Reorg = &reorg
				v.restrictBehindFinalized(&observation, behind, reportedFinalized, recordedFinalized, nil)
				return observation, nil
			}
		}
	}

	if !tipKnown {
		return observation, nil
	}
	if !comparisonKnown {
		v.restrictBehindFinalized(&observation, behind, reportedFinalized, recordedFinalized, nil)
		return observation, nil
	}
	upstreamComparison, err := client.HeaderByNumber(ctx, comparison.Number)
	if err != nil {
		return core.Observation{}, err
	}
	if err := validateUpstreamHeader(upstreamComparison, &comparison.Number); err != nil {
		return core.Observation{}, err
	}
	if upstreamComparison.Hash == comparison.Hash {
		if err := v.checkMatchedFinalized(ctx, comparison.Ref(), reportedFinalized, taggedFinalized); err != nil {
			return core.Observation{}, err
		}
		matched := comparison.Ref()
		v.restrictBehindFinalized(&observation, behind, reportedFinalized, recordedFinalized, &matched)
		return observation, nil
	}

	mismatched := []core.Header{comparison}
	if behind && comparison.Number < tip.Number {
		mismatched, err = v.storedThrough(ctx, tip, comparison.Number)
		if err != nil {
			return core.Observation{}, err
		}
	}
	reorg, err := v.walkToAncestor(
		ctx,
		client,
		observedAt,
		head,
		tip,
		comparison.Number,
		mismatched,
		recordedFinalized,
		reportedFinalized,
	)
	if err != nil {
		return core.Observation{}, err
	}
	observation.Reorg = &reorg
	matched := &reorg.Ancestor
	if reorg.BeyondFinality {
		matched = nil
	} else if err := v.checkMatchedFinalized(ctx, reorg.Ancestor, reportedFinalized, taggedFinalized); err != nil {
		return core.Observation{}, err
	}
	v.restrictBehindFinalized(&observation, behind, reportedFinalized, recordedFinalized, matched)
	return observation, nil
}

// checkMatchedFinalized applies the consistency check after section 6.3
// steps 5 to 7. Once a stored block matched, every stored block beneath it is
// on the chain served by number. An answer used for finality with a different
// hash at one of those stored heights therefore contradicts that match.
func (v *View) checkMatchedFinalized(
	ctx context.Context,
	matched core.BlockRef,
	reportedFinalized core.Header,
	taggedFinalized *core.Header,
) error {
	if err := v.checkFinalityAnswer(ctx, matched, reportedFinalized); err != nil {
		return err
	}
	if taggedFinalized != nil && *taggedFinalized != reportedFinalized {
		return v.checkFinalityAnswer(ctx, matched, *taggedFinalized)
	}
	return nil
}

func (v *View) checkFinalityAnswer(ctx context.Context, matched core.BlockRef, answer core.Header) error {
	if answer.Number > matched.Number {
		return nil
	}
	if answer.Number == matched.Number {
		if answer.Hash != matched.Hash {
			return finalizedStoredMismatch(answer, matched)
		}
		return nil
	}

	below := successor(answer.Number)
	stored, err := v.window.Descending(ctx, v.chain, below, 1)
	if err != nil {
		return err
	}
	if err := validateStoredDescending(stored, below); err != nil {
		return err
	}
	if len(stored) == 1 && stored[0].Number == answer.Number && stored[0].Hash != answer.Hash {
		return finalizedStoredMismatch(answer, stored[0].Ref())
	}
	return nil
}

func finalizedStoredMismatch(reported core.Header, stored core.BlockRef) error {
	return core.Errorf(core.KindInconsistent, "chain.view.observe",
		"finalized tag and stored block disagree at height %d: finalized %s, stored %s",
		reported.Number, reported.Hash, stored.Hash)
}

// restrictBehindFinalized applies the last rule of docs/spec/ARCHITECTURE.md
// section 6.3 step 5: an observation from behind carries the upstream's
// finalized block only at or below the stored block that matched, and the
// recorded one in every other case, a reorganisation beyond finality included.
func (v *View) restrictBehindFinalized(
	observation *core.Observation,
	behind bool,
	reported core.Header,
	recorded *core.Header,
	matched *core.BlockRef,
) {
	if !behind || recorded == nil {
		return
	}
	if matched == nil || reported.Number > matched.Number {
		observation.Finalized = *recorded
	}
}

func (v *View) readFinalized(
	ctx context.Context,
	client core.ChainClient,
	head core.Header,
) (core.Header, *core.Header, error) {
	var tagged core.Header
	if v.policy.Mode == core.FinalityByTag {
		var err error
		tagged, err = client.HeaderByTag(ctx, core.TagFinalized)
		if err != nil {
			return core.Header{}, nil, err
		}
		if err := validateUpstreamHeader(tagged, nil); err != nil {
			return core.Header{}, nil, err
		}
	}
	target, err := finalizedHeight(v.policy, head.Number, tagged.Number)
	if err != nil {
		return core.Header{}, nil, err
	}
	if v.policy.Mode == core.FinalityByTag && v.policy.TagOffset == 0 {
		return tagged, &tagged, nil
	}
	finalized, err := client.HeaderByNumber(ctx, target)
	if err != nil {
		return core.Header{}, nil, err
	}
	if err := validateUpstreamHeader(finalized, &target); err != nil {
		return core.Header{}, nil, err
	}
	if v.policy.Mode == core.FinalityByTag {
		return finalized, &tagged, nil
	}
	return finalized, nil, nil
}

// finalizedHeight is the finality rule from docs/spec/ARCHITECTURE.md section
// 6.1, isolated from I/O so its floor-at-genesis behaviour is explicit.
func finalizedHeight(policy core.FinalityPolicy, head, tagged uint64) (uint64, error) {
	switch policy.Mode {
	case core.FinalityByDepth:
		return subtractFloor(head, policy.Depth), nil
	case core.FinalityByTag:
		return subtractFloor(tagged, policy.TagOffset), nil
	default:
		return 0, core.Errorf(core.KindInvalidRequest, "chain.view.finality", "unknown finality mode %q", policy.Mode)
	}
}

func validateFinalityPolicy(policy core.FinalityPolicy) error {
	switch policy.Mode {
	case core.FinalityByDepth:
		if policy.Depth == 0 {
			return core.Errorf(core.KindInvalidRequest, "chain.view.finality", "depth finality requires a positive depth")
		}
		if policy.TagOffset != 0 {
			return core.Errorf(core.KindInvalidRequest, "chain.view.finality", "tag offset is not used in depth mode")
		}
	case core.FinalityByTag:
		if policy.Depth != 0 {
			return core.Errorf(core.KindInvalidRequest, "chain.view.finality", "depth is not used in tag mode")
		}
	default:
		return core.Errorf(core.KindInvalidRequest, "chain.view.finality", "unknown finality mode %q", policy.Mode)
	}
	return nil
}

func reconcileReportedHeads(
	head core.Header,
	finalized core.Header,
	safe *core.Header,
) (core.Header, *core.Header, error) {
	var err error
	head, err = chooseHigherConsistent(head, finalized, "latest", "finalized")
	if err != nil {
		return core.Header{}, nil, err
	}
	if safe != nil {
		head, err = chooseHigherConsistent(head, *safe, "head", "safe")
		if err != nil {
			return core.Header{}, nil, err
		}
		if safe.Number == finalized.Number && safe.Hash != finalized.Hash {
			return core.Header{}, nil, core.Errorf(core.KindInconsistent, "chain.view.observe",
				"safe and finalized tags disagree at height %d", safe.Number)
		}
		if safe.Number < finalized.Number {
			raised := finalized
			safe = &raised
		}
	}
	return head, safe, nil
}

func chooseHigherConsistent(a, b core.Header, aName, bName string) (core.Header, error) {
	if a.Number == b.Number {
		if a.Hash != b.Hash {
			return core.Header{}, core.Errorf(core.KindInconsistent, "chain.view.observe",
				"%s and %s disagree at height %d", aName, bName, a.Number)
		}
		return a, nil
	}
	if b.Number > a.Number {
		return b, nil
	}
	return a, nil
}

func (v *View) walkToAncestor(
	ctx context.Context,
	client core.ChainClient,
	detectedAt coreTime,
	head core.Header,
	tip core.Header,
	below uint64,
	mismatched []core.Header,
	recordedFinalized *core.Header,
	reportedFinalized core.Header,
) (core.Reorg, error) {
	batchSizes := [...]int{1, 4, 16}
	batchIndex := 0
	for {
		limit := v.config.WalkBatchSize
		if batchIndex < len(batchSizes) {
			limit = min(batchSizes[batchIndex], v.config.WalkBatchSize)
		}
		batchIndex++
		stored, err := v.window.Descending(ctx, v.chain, below, limit)
		if err != nil {
			return core.Reorg{}, err
		}
		if err := validateStoredDescending(stored, below); err != nil {
			return core.Reorg{}, err
		}
		if len(stored) == 0 {
			break
		}
		numbers := make([]uint64, len(stored))
		for i := range stored {
			numbers[i] = stored[i].Number
		}
		upstream, err := client.HeadersByNumbers(ctx, numbers)
		if err != nil {
			return core.Reorg{}, err
		}
		if len(upstream) != len(stored) {
			return core.Reorg{}, core.Errorf(core.KindInconsistent, "chain.view.walk",
				"upstream returned %d headers for %d heights", len(upstream), len(stored))
		}
		for i := range stored {
			if err := validateUpstreamHeader(upstream[i], &stored[i].Number); err != nil {
				return core.Reorg{}, err
			}
			if upstream[i].Hash == stored[i].Hash {
				return ordinaryReorg(v.chain, detectedAt, stored[i].Ref(), mismatched, tip.Ref(), head.Ref()), nil
			}
			mismatched = append(mismatched, stored[i])
		}
		below = stored[len(stored)-1].Number
	}

	if recordedFinalized == nil {
		return core.Reorg{}, core.Errorf(core.KindInconsistent, "chain.view.walk",
			"non-empty block window has no matching block and no recorded finalized block")
	}
	if reportedFinalized.Number != recordedFinalized.Number {
		atRecorded, err := client.HeaderByNumber(ctx, recordedFinalized.Number)
		if err != nil {
			return core.Reorg{}, err
		}
		if err := validateUpstreamHeader(atRecorded, &recordedFinalized.Number); err != nil {
			return core.Reorg{}, err
		}
		if atRecorded.Hash != recordedFinalized.Hash {
			return beyondFinalityReorg(v.chain, detectedAt, *recordedFinalized, mismatched, tip.Ref(), head.Ref()), nil
		}
	}
	return ordinaryReorg(v.chain, detectedAt, recordedFinalized.Ref(), mismatched, tip.Ref(), head.Ref()), nil
}

// coreTime is an alias kept local so the ancestor-walk signature emphasizes
// that it receives the one timestamp captured for the observation.
type coreTime = time.Time

func (v *View) finalityViolation(
	ctx context.Context,
	detectedAt coreTime,
	recorded core.Header,
	tip core.Header,
	tipKnown bool,
	head core.Header,
) (core.Reorg, error) {
	stored := make([]core.Header, 0)
	oldTip := recorded.Ref()
	if tipKnown {
		var err error
		stored, err = v.allStoredDescending(ctx, tip)
		if err != nil {
			return core.Reorg{}, err
		}
		oldTip = tip.Ref()
	}
	return beyondFinalityReorg(v.chain, detectedAt, recorded, stored, oldTip, head.Ref()), nil
}

func (v *View) allStoredDescending(ctx context.Context, tip core.Header) ([]core.Header, error) {
	if err := validateStoredHeader(tip); err != nil {
		return nil, err
	}
	result := []core.Header{tip}
	below := tip.Number
	for {
		batch, err := v.window.Descending(ctx, v.chain, below, v.config.WalkBatchSize)
		if err != nil {
			return nil, err
		}
		if err := validateStoredDescending(batch, below); err != nil {
			return nil, err
		}
		if len(batch) == 0 {
			return result, nil
		}
		result = append(result, batch...)
		below = batch[len(batch)-1].Number
	}
}

func (v *View) storedThrough(ctx context.Context, tip core.Header, through uint64) ([]core.Header, error) {
	if err := validateStoredHeader(tip); err != nil {
		return nil, err
	}
	result := []core.Header{tip}
	if tip.Number == through {
		return result, nil
	}
	if tip.Number < through {
		return nil, core.Errorf(core.KindInconsistent, "chain.view.window",
			"comparison block %d is above stored tip %d", through, tip.Number)
	}
	span := tip.Number - through
	maxInt := uint64(^uint(0) >> 1)
	if span > maxInt {
		return nil, core.Errorf(core.KindInconsistent, "chain.view.window",
			"stored span from %d through %d is too large", tip.Number, through)
	}
	stored, err := v.window.Descending(ctx, v.chain, tip.Number, int(span))
	if err != nil {
		return nil, err
	}
	if err := validateStoredDescending(stored, tip.Number); err != nil {
		return nil, err
	}
	for _, header := range stored {
		if header.Number < through {
			break
		}
		result = append(result, header)
		if header.Number == through {
			return result, nil
		}
	}
	return nil, core.Errorf(core.KindInconsistent, "chain.view.window",
		"comparison block %d disappeared from window", through)
}

func ordinaryReorg(
	chain core.ChainID,
	detectedAt coreTime,
	ancestor core.BlockRef,
	mismatched []core.Header,
	oldTip core.BlockRef,
	newHead core.BlockRef,
) core.Reorg {
	return core.Reorg{
		ChainID:    chain,
		DetectedAt: detectedAt,
		Ancestor:   ancestor,
		Orphaned:   ascendingRefs(mismatched),
		OldTip:     oldTip,
		NewHead:    newHead,
	}
}

func beyondFinalityReorg(
	chain core.ChainID,
	detectedAt coreTime,
	recorded core.Header,
	storedDescending []core.Header,
	oldTip core.BlockRef,
	newHead core.BlockRef,
) core.Reorg {
	stored := ascendingRefs(storedDescending)
	orphaned := make([]core.BlockRef, 1, len(stored)+1)
	orphaned[0] = recorded.Ref()
	for _, ref := range stored {
		if ref != recorded.Ref() {
			orphaned = append(orphaned, ref)
		}
	}
	return core.Reorg{
		ChainID:        chain,
		DetectedAt:     detectedAt,
		Orphaned:       orphaned,
		OldTip:         oldTip,
		NewHead:        newHead,
		BeyondFinality: true,
	}
}

func ascendingRefs(descending []core.Header) []core.BlockRef {
	refs := make([]core.BlockRef, len(descending))
	for i, header := range descending {
		refs[len(descending)-1-i] = header.Ref()
	}
	slices.SortFunc(refs, func(a, b core.BlockRef) int {
		if a.Number < b.Number {
			return -1
		}
		if a.Number > b.Number {
			return 1
		}
		return 0
	})
	return slices.Compact(refs)
}

func validateUpstreamHeader(header core.Header, expected *uint64) error {
	if header.Hash == (core.Hash{}) {
		return core.Errorf(core.KindInconsistent, "chain.view.observe",
			"upstream returned a zero block hash at height %d", header.Number)
	}
	if expected != nil && header.Number != *expected {
		return core.Errorf(core.KindInconsistent, "chain.view.observe",
			"requested block %d but upstream returned block %d", *expected, header.Number)
	}
	return nil
}

func validateStoredDescending(headers []core.Header, below uint64) error {
	previous := below
	for _, header := range headers {
		if err := validateStoredHeader(header); err != nil {
			return err
		}
		if header.Number >= previous {
			return core.Errorf(core.KindInconsistent, "chain.view.window",
				"stored window did not descend strictly below %d", previous)
		}
		previous = header.Number
	}
	return nil
}

func validateStoredHeader(header core.Header) error {
	if header.Hash == (core.Hash{}) {
		return core.Errorf(core.KindInconsistent, "chain.view.window",
			"stored window contains a zero block hash at height %d", header.Number)
	}
	return nil
}

func subtractFloor(value, amount uint64) uint64 {
	if amount > value {
		return 0
	}
	return value - amount
}

func successor(value uint64) uint64 {
	if value == ^uint64(0) {
		return value
	}
	return value + 1
}

type viewMetrics struct {
	observations       *prometheus.CounterVec
	reorgs             *prometheus.CounterVec
	reorgDepth         *prometheus.HistogramVec
	finalityViolations *prometheus.CounterVec
}

func newViewMetrics(reg prometheus.Registerer) (viewMetrics, error) {
	observations, err := registerCounterVec(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sentinel_chain_observations_total",
		Help: "Chain observations by outcome.",
	}, []string{"chain", "outcome"}))
	if err != nil {
		return viewMetrics{}, err
	}
	reorgs, err := registerCounterVec(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sentinel_chain_reorgs_total",
		Help: "Chain reorganisation detections by observations.",
	}, []string{"chain"}))
	if err != nil {
		return viewMetrics{}, err
	}
	reorgDepth, err := registerHistogramVec(reg, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "sentinel_chain_reorg_depth_blocks",
		Help:    "Upper-bound depth of detected chain reorganisations in blocks.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 16),
	}, []string{"chain"}))
	if err != nil {
		return viewMetrics{}, err
	}
	finalityViolations, err := registerCounterVec(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sentinel_chain_finality_violations_total",
		Help: "Finality-violation detections by observations.",
	}, []string{"chain"}))
	if err != nil {
		return viewMetrics{}, err
	}
	return viewMetrics{
		observations:       observations,
		reorgs:             reorgs,
		reorgDepth:         reorgDepth,
		finalityViolations: finalityViolations,
	}, nil
}

func registerCounterVec(reg prometheus.Registerer, collector *prometheus.CounterVec) (*prometheus.CounterVec, error) {
	if err := reg.Register(collector); err != nil {
		var already prometheus.AlreadyRegisteredError
		if errors.As(err, &already) {
			existing, ok := already.ExistingCollector.(*prometheus.CounterVec)
			if ok {
				return existing, nil
			}
		}
		return nil, core.E(core.KindInvalidRequest, "chain.view.metrics", err)
	}
	return collector, nil
}

func registerHistogramVec(reg prometheus.Registerer, collector *prometheus.HistogramVec) (*prometheus.HistogramVec, error) {
	if err := reg.Register(collector); err != nil {
		var already prometheus.AlreadyRegisteredError
		if errors.As(err, &already) {
			existing, ok := already.ExistingCollector.(*prometheus.HistogramVec)
			if ok {
				return existing, nil
			}
		}
		return nil, core.E(core.KindInvalidRequest, "chain.view.metrics", err)
	}
	return collector, nil
}

func (v *View) recordObservation(observation core.Observation, err error) {
	if err != nil && core.KindOf(err) == core.KindCanceled {
		return
	}
	outcome := "ok"
	switch {
	case err != nil:
		if core.KindOf(err) == core.KindInconsistent {
			outcome = "inconsistent"
		} else {
			outcome = "error"
		}
	case observation.Reorg != nil:
		outcome = "reorg"
		v.metrics.reorgs.WithLabelValues(v.config.ChainName).Inc()
		if observation.Reorg.BeyondFinality {
			v.metrics.finalityViolations.WithLabelValues(v.config.ChainName).Inc()
		} else {
			v.metrics.reorgDepth.WithLabelValues(v.config.ChainName).Observe(float64(observation.Reorg.Depth()))
		}
	case observation.Tip != nil && observation.Head.Number < observation.Tip.Number:
		outcome = "stale"
	}
	v.metrics.observations.WithLabelValues(v.config.ChainName, outcome).Inc()
}
