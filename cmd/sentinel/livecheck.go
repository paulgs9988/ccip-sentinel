package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/registry"
	"github.com/paulgs9988/ccip-sentinel/internal/rpc"
)

const (
	liveCheckDefaultBlocks = uint64(1000)
	liveCheckDeadline      = 5 * time.Minute
	liveCheckCallLimit     = int64(1024)
	liveCheckProviderLimit = 16
	liveCheckLogReadLimit  = 32
)

type liveCheckLimits struct {
	deadline  time.Duration
	callLimit int64
}

type liveCheckReport struct {
	Passed            bool              `json:"passed"`
	Blocks            uint64            `json:"blocks"`
	Deadline          string            `json:"deadline"`
	CallLimitPerChain int64             `json:"callLimitPerChain"`
	IdentityPolicy    string            `json:"identityPolicy"`
	Chains            []liveChainReport `json:"chains"`
}

type liveChainReport struct {
	Name              string               `json:"name"`
	ConfiguredChainID uint64               `json:"configuredChainId"`
	ActualChainID     *uint64              `json:"actualChainId"`
	IdentityPassed    bool                 `json:"identityPassed"`
	IdentityError     string               `json:"identityError,omitempty"`
	IdentityNote      string               `json:"identityNote,omitempty"`
	HeadPassed        bool                 `json:"headPassed"`
	HeadError         string               `json:"headError,omitempty"`
	Head              *liveBlockReport     `json:"head,omitempty"`
	Finalized         *liveBlockReport     `json:"finalized,omitempty"`
	FinalityDistance  uint64               `json:"finalityDistance"`
	DiscoveryPassed   bool                 `json:"discoveryPassed"`
	DiscoveryError    string               `json:"discoveryError,omitempty"`
	DiscoveryBlock    *liveBlockReport     `json:"discoveryBlock,omitempty"`
	RouterType        string               `json:"routerType,omitempty"`
	RouterLanes       int                  `json:"routerLanes"`
	Contracts         []liveContractReport `json:"contracts"`
	ReadPassed        bool                 `json:"readPassed"`
	Read              liveReadReport       `json:"read"`
	Providers         []liveProviderReport `json:"providers"`
}

type liveBlockReport struct {
	Number uint64 `json:"number"`
	Hash   string `json:"hash"`
	Time   string `json:"time"`
}

type liveContractReport struct {
	Role            string   `json:"role"`
	RemoteSelectors []string `json:"remoteSelectors"`
	Address         string   `json:"address"`
	TypeAndVersion  string   `json:"typeAndVersion,omitempty"`
	Family          string   `json:"family,omitempty"`
	Supported       bool     `json:"supported"`
	Reason          string   `json:"reason,omitempty"`
}

type liveEventCount struct {
	Kind    string `json:"kind"`
	Version string `json:"version"`
	Count   int    `json:"count"`
	Roots   int    `json:"roots,omitempty"`
}

type liveLaneMessages struct {
	Source      string   `json:"source"`
	Destination string   `json:"destination"`
	MessageIDs  []string `json:"messageIds"`
}

type liveReadReport struct {
	From             uint64             `json:"from"`
	To               uint64             `json:"to"`
	RangeReads       int                `json:"rangeReads"`
	UnexaminedRanges []liveBlockRange   `json:"unexaminedRanges"`
	Counts           []liveEventCount   `json:"counts"`
	Undecoded        int                `json:"undecoded"`
	NoEvents         bool               `json:"noEvents"`
	Lanes            []liveLaneMessages `json:"lanes"`
	Error            string             `json:"error,omitempty"`
}

type liveBlockRange struct {
	From uint64 `json:"from"`
	To   uint64 `json:"to"`
}

type liveProviderReport struct {
	Name          string  `json:"name"`
	Host          string  `json:"host"`
	ActualChainID *uint64 `json:"actualChainId"`
	Identity      string  `json:"identity"`
	Calls         int     `json:"calls"`
	Duration      string  `json:"duration"`
	KnownLimit    string  `json:"knownLimit"`
	Refusal       string  `json:"refusal"`
	LastError     string  `json:"lastError,omitempty"`
	State         string  `json:"state"`
}

type liveProviderEvidence struct {
	mu       sync.Mutex
	report   liveProviderReport
	duration time.Duration
}

func (e *liveProviderEvidence) observe(_ string, duration time.Duration, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.report.Calls++
	e.duration += duration
	if err == nil {
		return
	}
	e.report.LastError = oneLine(err)
	switch core.KindOf(err) {
	case core.KindRangeTooLarge, core.KindResponseTooLarge, core.KindRateLimited, core.KindUnsupported:
		e.report.Refusal = core.KindOf(err).String()
	case core.KindUnknown, core.KindTransient, core.KindNotFound, core.KindInconsistent,
		core.KindInvalidRequest, core.KindFatal, core.KindCanceled:
	}
}

func (e *liveProviderEvidence) identity(actual *uint64, outcome, err string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.report.ActualChainID = actual
	e.report.Identity = outcome
	if err != "" {
		e.report.LastError = err
	}
}

func (e *liveProviderEvidence) refused(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.report.LastError = oneLine(err)
	e.report.Refusal = core.KindOf(err).String()
}

func (e *liveProviderEvidence) snapshot() liveProviderReport {
	e.mu.Lock()
	defer e.mu.Unlock()
	result := e.report
	result.Duration = e.duration.String()
	return result
}

type identityRecorderTransport struct {
	base    *http.Transport
	mu      sync.Mutex
	byURL   map[string]string
	actuals map[string]core.ChainID
}

func newIdentityRecorderTransport(base *http.Transport) *identityRecorderTransport {
	return &identityRecorderTransport{base: base, byURL: make(map[string]string), actuals: make(map[string]core.ChainID)}
}

func (t *identityRecorderTransport) register(providerURL, name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.byURL[providerURL] = name
	delete(t.actuals, name)
}

func (t *identityRecorderTransport) actual(name string) (core.ChainID, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	value, ok := t.actuals[name]
	return value, ok
}

func (t *identityRecorderTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	identity := false
	if request.Body != nil {
		body, err := io.ReadAll(request.Body)
		if err != nil {
			return nil, err
		}
		request.Body = io.NopCloser(bytes.NewReader(body))
		var call struct {
			Method string `json:"method"`
		}
		identity = json.Unmarshal(body, &call) == nil && call.Method == "eth_chainId"
	}
	response, err := t.base.RoundTrip(request)
	if err != nil || !identity {
		return response, err
	}
	t.mu.Lock()
	name := t.byURL[request.URL.String()]
	t.mu.Unlock()
	response.Body = &identityRecordingBody{ReadCloser: response.Body, record: func(body []byte) {
		var answer struct {
			Result string `json:"result"`
		}
		if json.Unmarshal(body, &answer) != nil {
			return
		}
		value, parseErr := strconv.ParseUint(strings.TrimPrefix(strings.TrimPrefix(answer.Result, "0x"), "0X"), 16, 64)
		if parseErr != nil || value == 0 || name == "" {
			return
		}
		t.mu.Lock()
		t.actuals[name] = core.ChainID(value)
		t.mu.Unlock()
	}}
	return response, nil
}

func (t *identityRecorderTransport) CloseIdleConnections() { t.base.CloseIdleConnections() }

type identityRecordingBody struct {
	io.ReadCloser
	buf    bytes.Buffer
	record func([]byte)
}

func (b *identityRecordingBody) Read(target []byte) (int, error) {
	n, err := b.ReadCloser.Read(target)
	if b.buf.Len() < 4096 {
		remaining := 4096 - b.buf.Len()
		_, _ = b.buf.Write(target[:min(n, remaining)])
	}
	return n, err
}

func (b *identityRecordingBody) Close() error {
	b.record(b.buf.Bytes())
	return b.ReadCloser.Close()
}

func (a application) runLiveCheck(ctx context.Context, args []string) error {
	return a.runLiveCheckWithLimits(ctx, args, liveCheckLimits{
		deadline: liveCheckDeadline, callLimit: liveCheckCallLimit,
	})
}

func (a application) runLiveCheckWithLimits(ctx context.Context, args []string, limits liveCheckLimits) error {
	if len(args) == 1 && isHelpFlag(args[0]) {
		return &helpRequest{usage: liveCheckUsage}
	}
	flags := newFlagSet("live-check")
	path := flags.String("config", "", "configuration file")
	blocks := flags.Uint64("blocks", liveCheckDefaultBlocks, "final blocks to scan")
	jsonOutput := flags.Bool("json", false, "write one JSON document")
	if err := parseFlags(flags, args, liveCheckUsage); err != nil {
		return err
	}
	if *path == "" {
		return commandUsage(errors.New("--config is required"), liveCheckUsage)
	}
	if *blocks == 0 {
		return commandUsage(errors.New("--blocks must be positive"), liveCheckUsage)
	}

	deadlineCtx, cancel := context.WithTimeout(ctx, limits.deadline)
	defer cancel()
	configured, err := config.Load(*path, a.env)
	if err != nil {
		return err
	}
	report := liveCheckReport{
		Passed: true, Blocks: *blocks, Deadline: limits.deadline.String(),
		CallLimitPerChain: limits.callLimit,
		IdentityPolicy:    "a mismatching provider fails its chain; an unreachable provider does not when another provider matches",
	}
	baseTransport := newProviderTransport(len(configured.Chains))
	transport := newIdentityRecorderTransport(baseTransport)
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport}
	for _, configuredChain := range configured.Chains {
		chainReport := a.checkLiveChain(deadlineCtx, configured, configuredChain, *blocks, limits, httpClient, transport)
		if !chainReport.IdentityPassed || !chainReport.HeadPassed || !chainReport.DiscoveryPassed || !chainReport.ReadPassed {
			report.Passed = false
		}
		report.Chains = append(report.Chains, chainReport)
	}
	if *jsonOutput {
		encoder := json.NewEncoder(a.stdout)
		encoder.SetIndent("", "  ")
		err = encoder.Encode(report)
	} else {
		err = writeLiveCheckText(a.stdout, report)
	}
	if err != nil {
		return err
	}
	if !report.Passed {
		return errors.New("live check failed")
	}
	return nil
}

func (a application) checkLiveChain(
	ctx context.Context,
	configured *config.Config,
	chainConfig config.ChainConfig,
	blocks uint64,
	limits liveCheckLimits,
	httpClient *http.Client,
	recorder *identityRecorderTransport,
) liveChainReport {
	report := liveChainReport{
		Name: chainConfig.Name, ConfiguredChainID: uint64(chainConfig.ChainID),
		Contracts: []liveContractReport{}, Read: liveReadReport{Counts: []liveEventCount{}, Lanes: []liveLaneMessages{}},
	}
	providers, err := configured.Providers(chainConfig.Selector)
	if err != nil {
		report.IdentityError = oneLine(err)
		return report
	}
	if len(providers) > liveCheckProviderLimit {
		report.IdentityError = fmt.Sprintf("configured providers %d exceed limit %d", len(providers), liveCheckProviderLimit)
		return report
	}
	evidence := make(map[string]*liveProviderEvidence, len(providers))
	var calls atomic.Int64
	for i := range providers {
		provider := &providers[i]
		known := "none observed"
		if provider.MaxRange > 0 {
			known = fmt.Sprintf("maxRange=%d", provider.MaxRange)
		}
		item := &liveProviderEvidence{report: liveProviderReport{
			Name: provider.Name, Host: provider.Host(), KnownLimit: known, Refusal: "none", State: "unknown",
			Identity: "unreachable",
		}}
		evidence[provider.Name] = item
		provider.Observer = item.observe
		provider.Gate = func(_ context.Context, requestCalls int) error {
			used := calls.Add(int64(requestCalls))
			if used > limits.callLimit {
				return core.Errorf(core.KindInvalidRequest, "live-check.limit",
					"JSON-RPC call limit %d reached", limits.callLimit)
			}
			return nil
		}
		recorder.register(provider.URL, provider.Name)
	}
	poolConfig, err := configured.RPCPool(chainConfig.Selector)
	if err != nil {
		report.HeadError = oneLine(err)
		report.Providers = providerSnapshots(providers, evidence, nil)
		return report
	}
	random, err := newRandom()
	if err != nil {
		report.HeadError = oneLine(err)
		report.Providers = providerSnapshots(providers, evidence, nil)
		return report
	}
	pool, err := rpc.NewPool(chainConfig.ChainID, poolConfig, providers, httpClient, a.clock,
		random, prometheus.NewRegistry(), chainConfig.Name)
	if err != nil {
		report.HeadError = oneLine(err)
		report.Providers = providerSnapshots(providers, evidence, nil)
		return report
	}
	var pinned []core.ChainClient
	var releases []func()
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	var client core.ChainClient
	var mismatches, unreachable []string
	for range providers {
		var candidate core.ChainClient
		var release func()
		if len(pinned) == 0 {
			candidate, release, err = pool.Pin(ctx)
		} else {
			candidate, release, err = pool.PinOther(ctx, pinned...)
		}
		if err != nil {
			break
		}
		pinned = append(pinned, candidate)
		releases = append(releases, release)
		name := candidate.(core.ProviderNamer).ProviderName()
		_, probeErr := candidate.HeaderByTag(ctx, core.TagLatest)
		actual, ok := recorder.actual(name)
		if !ok {
			unreachable = append(unreachable, name)
			evidence[name].identity(nil, "unreachable", oneLine(probeErr))
			continue
		}
		actualValue := uint64(actual)
		if actual != chainConfig.ChainID {
			message := fmt.Sprintf("provider %s configured=%d actual=%d", name, chainConfig.ChainID, actual)
			mismatches = append(mismatches, message)
			evidence[name].identity(&actualValue, "mismatch", message)
			continue
		}
		evidence[name].identity(&actualValue, "matched", "")
		if report.ActualChainID == nil {
			report.ActualChainID = &actualValue
		}
		if client == nil {
			client = candidate
		}
	}
	if len(mismatches) != 0 {
		report.IdentityError = strings.Join(mismatches, "; ")
	}
	if len(unreachable) != 0 && client != nil {
		report.IdentityNote = "unreachable providers ignored because another provider matched: " + strings.Join(unreachable, ",")
	}
	if client == nil {
		if report.IdentityError == "" {
			report.IdentityError = fmt.Sprintf("configured=%d; no provider returned a matching chain id", chainConfig.ChainID)
		}
		report.Providers = providerSnapshots(providers, evidence, pool)
		return report
	}
	report.IdentityPassed = len(mismatches) == 0

	head, finalized, err := liveHeadAndFinality(ctx, client, chainConfig.Finality)
	if err != nil {
		report.HeadError = oneLine(err)
		report.Providers = providerSnapshots(providers, evidence, pool)
		return report
	}
	report.HeadPassed = true
	report.Head = blockReport(head)
	report.Finalized = blockReport(finalized)
	if head.Number >= finalized.Number {
		report.FinalityDistance = head.Number - finalized.Number
	}

	contracts, discoveryBlock, routerType, lanes, err := liveDiscover(ctx, client, configured.RegistryFor(chainConfig))
	if err != nil {
		report.DiscoveryError = oneLine(err)
		report.Providers = providerSnapshots(providers, evidence, pool)
		return report
	}
	report.DiscoveryPassed = true
	report.DiscoveryBlock = blockReport(discoveryBlock)
	report.RouterType = routerType
	report.RouterLanes = lanes
	report.Contracts = contracts
	report.Read = liveRead(ctx, client, finalized.Number, blocks, chainConfig.Selector, contracts, evidence)
	report.ReadPassed = report.Read.Error == ""
	report.Providers = providerSnapshots(providers, evidence, pool)
	return report
}

func liveHeadAndFinality(ctx context.Context, client core.ChainClient, policy core.FinalityPolicy) (core.Header, core.Header, error) {
	head, err := client.HeaderByTag(ctx, core.TagLatest)
	if err != nil {
		return core.Header{}, core.Header{}, fmt.Errorf("latest block: %w", err)
	}
	var finalized core.Header
	switch policy.Mode {
	case core.FinalityByTag:
		finalized, err = client.HeaderByTag(ctx, core.TagFinalized)
		if err == nil && policy.TagOffset > 0 {
			number := uint64(0)
			if finalized.Number > policy.TagOffset {
				number = finalized.Number - policy.TagOffset
			}
			finalized, err = client.HeaderByNumber(ctx, number)
		}
	case core.FinalityByDepth:
		number := uint64(0)
		if head.Number > policy.Depth {
			number = head.Number - policy.Depth
		}
		finalized, err = client.HeaderByNumber(ctx, number)
	default:
		err = fmt.Errorf("unknown finality mode %q", policy.Mode)
	}
	if err != nil {
		return core.Header{}, core.Header{}, fmt.Errorf("final block: %w", err)
	}
	if finalized.Number > head.Number {
		head = finalized
	}
	return head, finalized, nil
}

func liveDiscover(
	ctx context.Context,
	client core.ChainClient,
	cfg registry.ChainConfig,
) ([]liveContractReport, core.Header, string, int, error) {
	result := make([]liveContractReport, 0)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	discovery, err := registry.ReadDiscovery(ctx, client, logger, cfg)
	if err != nil {
		var progress *registry.DiscoveryError
		if errors.As(err, &progress) {
			err = fmt.Errorf("examined %d of %d lanes; inspected %d of %d contracts: %w",
				progress.LanesExamined, progress.LanesNamed,
				progress.ContractsInspected, progress.ContractsFound, err)
		}
		return nil, core.Header{}, "", 0, err
	}
	for _, contract := range discovery.Contracts {
		selectors := make([]string, 0, len(contract.Remotes))
		for _, remote := range contract.Remotes {
			selectors = append(selectors, remote.String())
		}
		result = append(result, liveContractReport{
			Role: string(contract.Role), RemoteSelectors: selectors, Address: contract.Address.Hex(),
			TypeAndVersion: contract.TypeAndVersion, Family: string(contract.Family),
			Supported: contract.Supported, Reason: contract.Reason,
		})
	}
	return result, discovery.Block, discovery.RouterType, discovery.RouterLanes, nil
}

func liveRead(
	ctx context.Context,
	client core.ChainClient,
	finalized, blocks uint64,
	localSelector core.ChainSelector,
	contracts []liveContractReport,
	evidence map[string]*liveProviderEvidence,
) liveReadReport {
	result := liveReadReport{
		To: finalized, UnexaminedRanges: []liveBlockRange{},
		Counts: []liveEventCount{}, Lanes: []liveLaneMessages{},
	}
	if blocks-1 > finalized {
		result.From = 0
	} else {
		result.From = finalized - blocks + 1
	}
	addresses := make([]core.Address, 0, len(contracts))
	families := make(map[core.Address]core.MessageVersion, len(contracts))
	for _, contract := range contracts {
		if !contract.Supported {
			continue
		}
		address, err := core.ParseAddress(contract.Address)
		if err == nil {
			addresses = append(addresses, address)
			families[address] = core.MessageVersion(contract.Family)
		}
	}
	if len(addresses) == 0 {
		result.NoEvents = true
		return result
	}
	filter := ccip.LogFilter(addresses)
	ranges := []liveBlockRange{{From: result.From, To: result.To}}
	var logs []core.Log
	for len(ranges) > 0 {
		if result.RangeReads >= liveCheckLogReadLimit {
			result.Error = fmt.Sprintf("log range read limit %d reached", liveCheckLogReadLimit)
			result.UnexaminedRanges = coalesceLiveRanges(ranges)
			break
		}
		current := ranges[0]
		ranges = ranges[1:]
		result.RangeReads++
		batch, _, err := client.Logs(ctx, filter, current.From, current.To)
		if err == nil {
			logs = append(logs, batch...)
			continue
		}
		kind := core.KindOf(err)
		if (kind == core.KindRangeTooLarge || kind == core.KindResponseTooLarge) && current.From < current.To {
			if named, ok := client.(core.ProviderNamer); ok {
				if item := evidence[named.ProviderName()]; item != nil {
					item.refused(err)
				}
			}
			middle := current.From + (current.To-current.From)/2
			ranges = append([]liveBlockRange{{From: current.From, To: middle}, {From: middle + 1, To: current.To}}, ranges...)
			continue
		}
		result.Error = oneLine(err)
		result.UnexaminedRanges = coalesceLiveRanges(append([]liveBlockRange{current}, ranges...))
		break
	}
	type countValue struct{ events, roots int }
	counts := make(map[[2]string]countValue)
	lanes := make(map[[2]string][]string)
	for _, log := range logs {
		event, err := ccip.Decode(log)
		if err != nil {
			result.Undecoded++
			continue
		}
		switch value := event.(type) {
		case ccip.Send:
			key := [2]string{"send", string(value.Version)}
			count := counts[key]
			count.events++
			counts[key] = count
			addLiveMessage(lanes, value.SourceSelector, value.DestinationSelector, value.MessageID)
		case ccip.Execution:
			key := [2]string{"execution", string(value.Version)}
			count := counts[key]
			count.events++
			counts[key] = count
			addLiveMessage(lanes, value.SourceSelector, localSelector, value.MessageID)
		case ccip.CommitReport:
			key := [2]string{"commit_report", string(families[log.Address])}
			count := counts[key]
			count.events++
			count.roots += len(value.Roots)
			counts[key] = count
		}
	}
	keys := make([][2]string, 0, len(counts))
	for key := range counts {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b [2]string) int {
		if compared := strings.Compare(a[0], b[0]); compared != 0 {
			return compared
		}
		return strings.Compare(a[1], b[1])
	})
	for _, key := range keys {
		count := counts[key]
		result.Counts = append(result.Counts, liveEventCount{
			Kind: key[0], Version: key[1], Count: count.events, Roots: count.roots,
		})
	}
	laneKeys := make([][2]string, 0, len(lanes))
	for key := range lanes {
		laneKeys = append(laneKeys, key)
	}
	slices.SortFunc(laneKeys, func(a, b [2]string) int {
		if compared := strings.Compare(a[0], b[0]); compared != 0 {
			return compared
		}
		return strings.Compare(a[1], b[1])
	})
	for _, key := range laneKeys {
		result.Lanes = append(result.Lanes, liveLaneMessages{
			Source: key[0], Destination: key[1], MessageIDs: lanes[key],
		})
	}
	result.NoEvents = result.Error == "" && len(result.Counts) == 0 && result.Undecoded == 0
	return result
}

func coalesceLiveRanges(ranges []liveBlockRange) []liveBlockRange {
	if len(ranges) == 0 {
		return []liveBlockRange{}
	}
	ordered := slices.Clone(ranges)
	slices.SortFunc(ordered, func(a, b liveBlockRange) int {
		if a.From < b.From {
			return -1
		}
		if a.From > b.From {
			return 1
		}
		if a.To < b.To {
			return -1
		}
		if a.To > b.To {
			return 1
		}
		return 0
	})
	result := []liveBlockRange{ordered[0]}
	for _, current := range ordered[1:] {
		last := &result[len(result)-1]
		if current.From <= last.To || current.From == last.To+1 {
			if current.To > last.To {
				last.To = current.To
			}
			continue
		}
		result = append(result, current)
	}
	return result
}

func addLiveMessage(lanes map[[2]string][]string, source, destination core.ChainSelector, id core.Hash) {
	key := [2]string{source.String(), destination.String()}
	for _, existing := range lanes[key] {
		if existing == id.Hex() {
			return
		}
	}
	if len(lanes[key]) < 3 {
		lanes[key] = append(lanes[key], id.Hex())
	}
}

func blockReport(header core.Header) *liveBlockReport {
	return &liveBlockReport{Number: header.Number, Hash: header.Hash.Hex(), Time: header.Time.UTC().Format(time.RFC3339)}
}

func providerSnapshots(
	providers []rpc.ProviderConfig,
	evidence map[string]*liveProviderEvidence,
	reporter core.ProviderReporter,
) []liveProviderReport {
	statuses := make(map[string]core.ProviderStatus)
	if reporter != nil {
		for _, status := range reporter.ProviderStatuses() {
			statuses[status.Name] = status
		}
	}
	result := make([]liveProviderReport, 0, len(providers))
	for _, provider := range providers {
		item := evidence[provider.Name].snapshot()
		if status, ok := statuses[provider.Name]; ok {
			item.State = string(status.State)
			if item.LastError == "" {
				item.LastError = status.LastErrorMessage
			}
		}
		result = append(result, item)
	}
	return result
}

func writeLiveCheckText(output io.Writer, report liveCheckReport) error {
	if _, err := fmt.Fprintf(output, "live-check passed=%t blocks=%d deadline=%s call_limit_per_chain=%d\n",
		report.Passed, report.Blocks, report.Deadline, report.CallLimitPerChain); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(output, "identity_policy=%s\n", report.IdentityPolicy); err != nil {
		return err
	}
	for _, chain := range report.Chains {
		actual := "unknown"
		if chain.ActualChainID != nil {
			actual = strconv.FormatUint(*chain.ActualChainID, 10)
		}
		if _, err := fmt.Fprintf(output, "chain=%s configured_chain_id=%d actual_chain_id=%s identity=%t head=%t discovery=%t read=%t\n",
			chain.Name, chain.ConfiguredChainID, actual, chain.IdentityPassed, chain.HeadPassed,
			chain.DiscoveryPassed, chain.ReadPassed); err != nil {
			return err
		}
		for _, phaseErr := range []struct{ phase, message string }{
			{"identity", chain.IdentityError}, {"head", chain.HeadError}, {"discovery", chain.DiscoveryError}, {"read", chain.Read.Error},
		} {
			if phaseErr.message != "" {
				if _, err := fmt.Fprintf(output, "  %s_error=%s\n", phaseErr.phase, phaseErr.message); err != nil {
					return err
				}
			}
		}
		if chain.IdentityNote != "" {
			if _, err := fmt.Fprintf(output, "  identity_note=%s\n", chain.IdentityNote); err != nil {
				return err
			}
		}
		if chain.Head != nil && chain.Finalized != nil {
			if _, err := fmt.Fprintf(output, "  latest number=%d hash=%s time=%s\n  finalized number=%d hash=%s time=%s distance=%d\n",
				chain.Head.Number, chain.Head.Hash, chain.Head.Time, chain.Finalized.Number, chain.Finalized.Hash,
				chain.Finalized.Time, chain.FinalityDistance); err != nil {
				return err
			}
		}
		if chain.RouterType != "" {
			discoveryAt := uint64(0)
			if chain.DiscoveryBlock != nil {
				discoveryAt = chain.DiscoveryBlock.Number
			}
			if _, err := fmt.Fprintf(output, "  router=%q discovery_block=%d router_lanes=%d\n",
				chain.RouterType, discoveryAt, chain.RouterLanes); err != nil {
				return err
			}
		}
		for _, contract := range chain.Contracts {
			if _, err := fmt.Fprintf(output, "  ramp role=%s remotes=%s address=%s type=%q family=%s supported=%t reason=%s\n",
				contract.Role, strings.Join(contract.RemoteSelectors, ","), contract.Address, contract.TypeAndVersion, contract.Family,
				contract.Supported, contract.Reason); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintf(output, "  read from=%d to=%d ends_at_final_block=true passed=%t range_reads=%d undecoded=%d no_events=%t\n",
			chain.Read.From, chain.Read.To, chain.ReadPassed, chain.Read.RangeReads,
			chain.Read.Undecoded, chain.Read.NoEvents); err != nil {
			return err
		}
		if len(chain.Read.UnexaminedRanges) != 0 {
			values := make([]string, 0, len(chain.Read.UnexaminedRanges))
			for _, unread := range chain.Read.UnexaminedRanges {
				values = append(values, fmt.Sprintf("%d-%d", unread.From, unread.To))
			}
			if _, err := fmt.Fprintf(output, "  unexamined_ranges=%s\n", strings.Join(values, ",")); err != nil {
				return err
			}
		}
		if chain.Read.NoEvents {
			if _, err := fmt.Fprintln(output, "  no CCIP events in the window"); err != nil {
				return err
			}
		}
		for _, count := range chain.Read.Counts {
			if _, err := fmt.Fprintf(output, "  event kind=%s version=%s count=%d roots=%d\n",
				count.Kind, count.Version, count.Count, count.Roots); err != nil {
				return err
			}
		}
		for _, lane := range chain.Read.Lanes {
			if _, err := fmt.Fprintf(output, "  lane source=%s destination=%s message_ids=%s\n",
				lane.Source, lane.Destination, strings.Join(lane.MessageIDs, ",")); err != nil {
				return err
			}
		}
		for _, provider := range chain.Providers {
			actualProvider := "unknown"
			if provider.ActualChainID != nil {
				actualProvider = strconv.FormatUint(*provider.ActualChainID, 10)
			}
			if _, err := fmt.Fprintf(output, "  provider=%s host=%s actual_chain_id=%s identity=%s state=%s calls=%d duration=%s known_limit=%s refusal=%s last_error=%s\n",
				provider.Name, provider.Host, actualProvider, provider.Identity, provider.State, provider.Calls, provider.Duration,
				provider.KnownLimit, provider.Refusal, provider.LastError); err != nil {
				return err
			}
		}
	}
	return nil
}
