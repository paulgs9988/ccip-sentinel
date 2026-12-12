// Package registry discovers the CCIP contracts of one EVM chain and stores
// the lane gates read from those contracts.
//
// A Registry is constructed for one configured chain. The caller holds that
// chain's lease and passes it to every mutating method. Discover reads the
// Router and all contracts it names at one latest block through one pinned
// provider. Confirm checks unconfirmed Router pairs against final state.
// CheckStatus reads the Router's OffRamp list and the gates of watched lanes.
// Each method returns whether its committed transaction changed the set of
// addresses in Filter; FilterChanges provides a coalescing wake-up signal for
// callers that do not invoke the methods directly. Run schedules all three
// operations with the injected core.Clock. Contract disagreements and
// operation failures are written to the logger supplied to New. The supplied
// core.BlockWindowWriter records the chain as unknown while Filter is empty;
// the engine owns chain status after the first address enters the filter.
//
// Filter contains the five supported CCIP event topics and every supported
// ramp that has at least one confirmed pair, including inactive pairs. A
// newly discovered Router pair remains absent until confirmation proves that
// the Router named it on the canonical chain.
package registry
