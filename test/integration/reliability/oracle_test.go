//go:build integration

package reliability_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/paulgs9988/ccip-sentinel/test/integration/harness"
)

const reliabilityDeadline = 25 * time.Second

type processAPI interface {
	URL(string) string
	Logs() string
}

type scriptModel struct {
	h                          *harness.Harness
	events                     []scriptEvent
	finalized                  map[core.ChainID]uint64
	allowInconclusiveReconcile bool
}

type scriptEvent struct {
	log   core.Log
	event ccip.Event
}

func newScriptModel(h *harness.Harness) *scriptModel {
	return &scriptModel{h: h, finalized: map[core.ChainID]uint64{
		h.Source.ID: 0, h.Destination.ID: 0,
	}}
}

func (s *scriptModel) declareProviderFaults() { s.allowInconclusiveReconcile = true }

func (s *scriptModel) mineBlock(chain harness.ScriptedChain, transaction string, generated ...synth.Generated) core.Header {
	specs := make([]testkit.LogSpec, len(generated))
	for i := range generated {
		specs[i] = testkit.LogSpec{
			Address: generated[i].Log.Address,
			Topics:  slices.Clone(generated[i].Log.Topics),
			Data:    slices.Clone(generated[i].Log.Data),
			Tx:      transaction + "-" + strconv.Itoa(i),
		}
	}
	header, logs := chain.Chain.MineBlock(specs...)
	if len(logs) != len(generated) {
		panic(fmt.Sprintf("script mined %d logs, want %d", len(logs), len(generated)))
	}
	for i := range generated {
		s.events = append(s.events, scriptEvent{log: logs[i], event: generated[i].Event})
	}
	return header
}

func (s *scriptModel) mineEmpty(chain harness.ScriptedChain, count int) {
	chain.Chain.Mine(count)
}

func (s *scriptModel) finalize(chain harness.ScriptedChain, number uint64) {
	chain.Chain.SetFinalized(number)
	s.finalized[chain.ID] = number
}

func (s *scriptModel) finalizeHead(chain harness.ScriptedChain) {
	s.finalize(chain, chain.Chain.Head().Number)
}

func (s *scriptModel) replaceTip(
	chain harness.ScriptedChain,
	depth int,
	allowFinalized bool,
	replacements ...[]synth.Generated,
) {
	blocks := make([][]testkit.LogSpec, 0, len(replacements))
	for i, replacement := range replacements {
		specs := make([]testkit.LogSpec, 0, len(replacement))
		for j, generated := range replacement {
			specs = append(specs, testkit.LogSpec{
				Address: generated.Log.Address,
				Topics:  slices.Clone(generated.Log.Topics),
				Data:    slices.Clone(generated.Log.Data),
				Tx:      fmt.Sprintf("replacement-%d-%d", i, j),
			})
		}
		blocks = append(blocks, specs)
	}
	var headers []core.Header
	if allowFinalized {
		headers = chain.Chain.ReorgFinalized(depth, blocks...)
	} else {
		headers = chain.Chain.Reorg(depth, blocks...)
	}
	if len(headers) != len(replacements) {
		panic(fmt.Sprintf("reorganisation created %d blocks, want %d", len(headers), len(replacements)))
	}
	for i, header := range headers {
		replacement, ok := sliceAt(replacements, i)
		if !ok {
			panic(fmt.Sprintf("replacement %d is missing", i))
		}
		if len(replacement) == 0 {
			continue
		}
		filter := core.LogFilter{}
		for _, generated := range replacement {
			filter.Addresses = append(filter.Addresses, generated.Log.Address)
		}
		logs := chain.Chain.CanonicalLogs(filter, header.Number, header.Number)
		if len(logs) != len(replacement) {
			panic(fmt.Sprintf("replacement block %d has %d logs, want %d", header.Number, len(logs), len(replacement)))
		}
		for j, generated := range replacement {
			log, exists := sliceAt(logs, j)
			if !exists {
				panic(fmt.Sprintf("replacement log %d is missing", j))
			}
			s.events = append(s.events, scriptEvent{log: log, event: generated.Event})
		}
	}
}

func sliceAt[T any](values []T, index int) (T, bool) {
	var zero T
	if index < 0 || index >= len(values) {
		return zero, false
	}
	return values[index], true
}

type eventIdentity struct {
	chain core.ChainID
	hash  core.Hash
	index uint32
}

func identity(log core.Log) eventIdentity {
	return eventIdentity{chain: log.ChainID, hash: log.BlockHash, index: log.LogIndex}
}

type expectedEvent struct {
	kind      string
	name      string
	status    string
	log       core.Log
	rootIndex int
	canonical bool
	final     bool
}

type messageExpectation struct {
	id             core.Hash
	version        core.MessageVersion
	state          string
	source         core.ChainSelector
	destination    core.ChainSelector
	sequence       uint64
	attempts       int
	failedAttempts int
	events         []expectedEvent
	hasSend        bool
	sender         core.Address
	receiver       []byte
	tokenTransfers []ccip.TokenTransfer
	reorged        bool
	anomalies      []string
}

type messageEvidence struct {
	sends      []scriptEvent
	executions []scriptEvent
	roots      []expectedEvent
}

func (s *scriptModel) expectations() (map[string]messageExpectation, map[eventIdentity]bool, error) {
	canonical := s.canonicalIdentities()
	grouped := make(map[core.Hash]*messageEvidence)
	var roots []scriptEvent
	for _, item := range s.events {
		switch event := item.event.(type) {
		case ccip.Send:
			evidence := grouped[event.MessageID]
			if evidence == nil {
				evidence = &messageEvidence{}
				grouped[event.MessageID] = evidence
			}
			evidence.sends = append(evidence.sends, item)
		case ccip.Execution:
			evidence := grouped[event.MessageID]
			if evidence == nil {
				evidence = &messageEvidence{}
				grouped[event.MessageID] = evidence
			}
			evidence.executions = append(evidence.executions, item)
		case ccip.CommitReport:
			roots = append(roots, item)
		default:
			return nil, nil, fmt.Errorf("script event has unsupported type %T", item.event)
		}
	}
	for id, evidence := range grouped {
		for _, rootEvent := range roots {
			report := rootEvent.event.(ccip.CommitReport)
			for rootIndex, root := range report.Roots {
				if s.rootCovers(evidence, s.chainSelector(rootEvent.log.ChainID), root) {
					evidence.roots = append(evidence.roots, expectedEvent{
						kind: "commit", name: "CommitReportAccepted", status: "done", log: rootEvent.log,
						rootIndex: rootIndex, canonical: canonical[identity(rootEvent.log)],
						final: canonical[identity(rootEvent.log)] && rootEvent.log.BlockNumber <= s.finalized[rootEvent.log.ChainID],
					})
				}
			}
		}
		grouped[id] = evidence
	}

	result := make(map[string]messageExpectation, len(grouped))
	for id, evidence := range grouped {
		expected, err := s.foldMessage(id, evidence, canonical)
		if err != nil {
			return nil, nil, err
		}
		result[id.Hex()] = expected
	}
	return result, canonical, nil
}

func (s *scriptModel) chainSelector(chain core.ChainID) core.ChainSelector {
	if chain == s.h.Source.ID {
		return s.h.Source.Selector
	}
	if chain == s.h.Destination.ID {
		return s.h.Destination.Selector
	}
	return 0
}

func (s *scriptModel) rootCovers(evidence *messageEvidence, destination core.ChainSelector, root ccip.MerkleRoot) bool {
	for _, sendEvent := range evidence.sends {
		send := sendEvent.event.(ccip.Send)
		if send.Version == core.Version16 && send.SourceSelector == root.SourceSelector &&
			send.DestinationSelector == destination && send.SequenceNumber >= root.MinSequence &&
			send.SequenceNumber <= root.MaxSequence && bytes.Equal(root.OnRamp, leftPadded(sendEvent.log.Address)) {
			return true
		}
	}
	for _, executionEvent := range evidence.executions {
		execution := executionEvent.event.(ccip.Execution)
		if execution.Version == core.Version16 && execution.SourceSelector == root.SourceSelector &&
			s.chainSelector(executionEvent.log.ChainID) == destination && execution.SequenceNumber >= root.MinSequence &&
			execution.SequenceNumber <= root.MaxSequence && bytes.Equal(root.OnRamp, leftPadded(s.h.Source.Ramp)) {
			return true
		}
	}
	return false
}

func leftPadded(address core.Address) []byte {
	value := make([]byte, 32)
	copy(value[12:], address[:])
	return value
}

func (s *scriptModel) foldMessage(
	id core.Hash,
	evidence *messageEvidence,
	canonical map[eventIdentity]bool,
) (messageExpectation, error) {
	sortScriptEvents(evidence.sends)
	sortScriptEvents(evidence.executions)
	sort.Slice(evidence.roots, func(i, j int) bool { return eventLess(evidence.roots[i].log, evidence.roots[j].log) })

	canonicalSends := canonicalEvents(evidence.sends, canonical)
	canonicalExecutions := canonicalEvents(evidence.executions, canonical)
	expected := messageExpectation{id: id}
	for _, item := range evidence.sends {
		expected.reorged = expected.reorged || !canonical[identity(item.log)]
	}
	for _, item := range evidence.executions {
		expected.reorged = expected.reorged || !canonical[identity(item.log)]
	}
	switch {
	case len(canonicalSends) > 0:
		send := canonicalSends[0].event.(ccip.Send)
		expected.version = send.Version
		expected.source = send.SourceSelector
		expected.destination = send.DestinationSelector
		expected.sequence = send.SequenceNumber
		expected.hasSend = true
		expected.sender = send.Sender
		expected.receiver = slices.Clone(send.Receiver)
		expected.tokenTransfers = slices.Clone(send.TokenTransfers)
		if len(canonicalSends) > 1 {
			expected.anomalies = append(expected.anomalies, string(core.AnomalyDuplicateSend))
		}
	case len(canonicalExecutions) > 0:
		execution := canonicalExecutions[0].event.(ccip.Execution)
		expected.version = execution.Version
		expected.source = execution.SourceSelector
		expected.destination = s.chainSelector(canonicalExecutions[0].log.ChainID)
		expected.sequence = execution.SequenceNumber
	default:
		all := append(slices.Clone(evidence.sends), evidence.executions...)
		if len(all) == 0 {
			return expected, errors.New("message has neither send nor execution")
		}
		sortScriptEvents(all)
		switch event := all[0].event.(type) {
		case ccip.Send:
			expected.version, expected.source, expected.destination, expected.sequence =
				event.Version, event.SourceSelector, event.DestinationSelector, event.SequenceNumber
			expected.hasSend = true
			expected.sender = event.Sender
			expected.receiver = slices.Clone(event.Receiver)
			expected.tokenTransfers = slices.Clone(event.TokenTransfers)
		case ccip.Execution:
			expected.version, expected.source, expected.destination, expected.sequence =
				event.Version, event.SourceSelector, s.chainSelector(all[0].log.ChainID), event.SequenceNumber
		}
		expected.state = "orphaned"
	}

	hasSuccess := false
	hasFailure := false
	selectorMismatch := false
	versionMismatch := false
	successes := 0
	for _, item := range canonicalExecutions {
		execution := item.event.(ccip.Execution)
		if execution.SourceSelector != expected.source || s.chainSelector(item.log.ChainID) != expected.destination {
			selectorMismatch = true
			continue
		}
		if execution.Version != expected.version {
			versionMismatch = true
			continue
		}
		expected.attempts++
		switch execution.State {
		case 2:
			hasSuccess = true
			successes++
		case 3:
			hasFailure = true
			expected.failedAttempts++
		}
	}
	if selectorMismatch {
		expected.anomalies = append(expected.anomalies, string(core.AnomalySelectorMismatch))
	}
	if versionMismatch {
		expected.anomalies = append(expected.anomalies, string(core.AnomalyVersionMismatch))
	}
	if successes > 1 {
		expected.anomalies = append(expected.anomalies, string(core.AnomalyMultipleSuccess))
	}
	if expected.state == "" {
		hasCommit := false
		for _, root := range evidence.roots {
			hasCommit = hasCommit || root.canonical
		}
		sendReady := len(canonicalSends) > 0 &&
			canonicalSends[0].log.BlockNumber <= s.finalized[canonicalSends[0].log.ChainID]
		switch {
		case hasSuccess:
			expected.state = "executed"
		case hasFailure:
			expected.state = "failed"
		case hasCommit:
			expected.state = "committed"
		case sendReady:
			expected.state = "source_finalized"
		default:
			expected.state = "sent"
		}
	}

	for _, item := range evidence.sends {
		expected.events = append(expected.events, expectedEvent{
			kind: "send", name: "CCIPMessageSent", status: "done", log: item.log,
			canonical: canonical[identity(item.log)],
			final:     canonical[identity(item.log)] && item.log.BlockNumber <= s.finalized[item.log.ChainID],
		})
	}
	expected.events = append(expected.events, evidence.roots...)
	for _, item := range evidence.executions {
		status := "done"
		if item.event.(ccip.Execution).State == 3 {
			status = "failed"
		}
		expected.events = append(expected.events, expectedEvent{
			kind: "execution", name: "ExecutionStateChanged", status: status, log: item.log,
			canonical: canonical[identity(item.log)],
			final:     canonical[identity(item.log)] && item.log.BlockNumber <= s.finalized[item.log.ChainID],
		})
	}
	sort.Slice(expected.events, func(i, j int) bool { return eventLess(expected.events[i].log, expected.events[j].log) })
	return expected, nil
}

func canonicalEvents(events []scriptEvent, canonical map[eventIdentity]bool) []scriptEvent {
	var result []scriptEvent
	for _, event := range events {
		if canonical[identity(event.log)] {
			result = append(result, event)
		}
	}
	return result
}

func sortScriptEvents(events []scriptEvent) {
	sort.Slice(events, func(i, j int) bool { return eventLess(events[i].log, events[j].log) })
}

func eventLess(a, b core.Log) bool {
	if a.ChainID != b.ChainID {
		return a.ChainID < b.ChainID
	}
	if a.BlockNumber != b.BlockNumber {
		return a.BlockNumber < b.BlockNumber
	}
	if a.LogIndex != b.LogIndex {
		return a.LogIndex < b.LogIndex
	}
	return bytes.Compare(a.BlockHash[:], b.BlockHash[:]) < 0
}

func (s *scriptModel) canonicalIdentities() map[eventIdentity]bool {
	result := make(map[eventIdentity]bool)
	for _, chain := range []harness.ScriptedChain{s.h.Source, s.h.Destination} {
		filter := core.LogFilter{Addresses: []core.Address{chain.Ramp}}
		for _, log := range chain.Chain.CanonicalLogs(filter, 0, chain.Chain.Head().Number) {
			result[identity(log)] = true
		}
	}
	return result
}

func waitForClosingAssertion(ctx context.Context, process processAPI, model *scriptModel) error {
	if err := waitCaughtUp(ctx, model); err != nil {
		return fmt.Errorf("wait until caught up: %w", err)
	}
	return checkClosingAssertion(ctx, process, model)
}

func waitCaughtUp(ctx context.Context, model *scriptModel) error {
	clock := core.SystemClock{}
	for {
		caught, detail, err := caughtUp(ctx, model)
		if err == nil && caught {
			return nil
		}
		if sleepErr := clock.Sleep(ctx, 10*time.Millisecond); sleepErr != nil {
			return fmt.Errorf("last condition %s: %w", detail, errors.Join(err, sleepErr))
		}
	}
}

func caughtUp(ctx context.Context, model *scriptModel) (bool, string, error) {
	// These scripts request finalized finality only, so matching the recorded
	// finalized tag is the complete readiness condition they need.
	rows, err := model.h.DB.Query(ctx, `SELECT c.chain_id, c.next_block, c.status,
       s.head_number, s.head_hash, s.finalized_number
FROM ingest_cursors c
JOIN chain_state s USING (chain_id)
WHERE c.kind = 'live'
ORDER BY c.chain_id`)
	if err != nil {
		return false, "cursor query failed", err
	}
	defer rows.Close()
	type position struct {
		next      uint64
		status    string
		head      *uint64
		headHash  []byte
		finalized *uint64
	}
	positions := make(map[core.ChainID]position)
	for rows.Next() {
		var chain core.ChainID
		var item position
		if err := rows.Scan(&chain, &item.next, &item.status, &item.head, &item.headHash, &item.finalized); err != nil {
			return false, "scan cursor", err
		}
		positions[chain] = item
	}
	if err := rows.Err(); err != nil {
		return false, "iterate cursors", err
	}
	for _, chain := range []harness.ScriptedChain{model.h.Source, model.h.Destination} {
		item, ok := positions[chain.ID]
		head := chain.Chain.Head()
		wantFinal := model.finalized[chain.ID]
		if !ok || item.status != "active" || item.next <= head.Number || item.head == nil || *item.head != head.Number ||
			!bytes.Equal(item.headHash, head.Hash[:]) || item.finalized == nil || *item.finalized != wantFinal {
			return false, fmt.Sprintf("chain=%d cursor=%+v head=%d final=%d", chain.ID, item, head.Number, wantFinal), nil
		}
	}
	return true, "caught up", nil
}

type apiSummary struct {
	MessageID      string `json:"messageId"`
	Version        string `json:"version"`
	State          string `json:"state"`
	SequenceNumber uint64 `json:"sequenceNumber"`
	Source         struct {
		Selector string `json:"selector"`
	} `json:"source"`
	Dest struct {
		Selector string `json:"selector"`
	} `json:"dest"`
	Attempts       int      `json:"attempts"`
	FailedAttempts int      `json:"failedAttempts"`
	Sender         *string  `json:"sender"`
	Receiver       *string  `json:"receiver"`
	Flags          []string `json:"flags"`
}

type apiPage struct {
	Items      []apiSummary `json:"items"`
	NextCursor *string      `json:"nextCursor"`
}

type apiEvent struct {
	ChainSelector string `json:"chainSelector"`
	BlockNumber   uint64 `json:"blockNumber"`
	BlockHash     string `json:"blockHash"`
	LogIndex      uint32 `json:"logIndex"`
	RootIndex     *int   `json:"rootIndex"`
	TxHash        string `json:"txHash"`
	EventName     string `json:"eventName"`
	Canonical     bool   `json:"canonical"`
	Final         bool   `json:"final"`
}

type apiTimeline struct {
	Kind      string `json:"kind"`
	Status    string `json:"status"`
	Canonical *bool  `json:"canonical"`
	Final     *bool  `json:"final"`
	Ref       *struct {
		ChainSelector string `json:"chainSelector"`
		BlockNumber   uint64 `json:"blockNumber"`
		BlockHash     string `json:"blockHash"`
		LogIndex      uint32 `json:"logIndex"`
		TxHash        string `json:"txHash"`
	} `json:"ref"`
}

type apiTokenTransfer struct {
	SourcePool      *string `json:"sourcePool"`
	SourceToken     *string `json:"sourceToken"`
	DestToken       *string `json:"destToken"`
	Receiver        *string `json:"receiver"`
	Amount          *string `json:"amount"`
	RequestedAmount *string `json:"requestedAmount"`
}

type apiSendDetails struct {
	TokenTransfers []apiTokenTransfer `json:"tokenTransfers"`
}

type apiDetail struct {
	apiSummary
	Timeline    []apiTimeline   `json:"timeline"`
	Events      []apiEvent      `json:"events"`
	SendDetails *apiSendDetails `json:"sendDetails"`
	Anomalies   []string        `json:"anomalies"`
}

func checkClosingAssertion(ctx context.Context, process processAPI, model *scriptModel) error {
	expected, canonical, err := model.expectations()
	if err != nil {
		return err
	}
	actual, err := listEveryMessage(ctx, process.URL(""))
	if err != nil {
		return err
	}
	if err := compareSummaries(expected, actual); err != nil {
		return err
	}
	for id, want := range expected {
		var detail apiDetail
		if err := getJSON(ctx, process.URL("/api/v1/messages/"+id), &detail); err != nil {
			return fmt.Errorf("message %s detail: %w", id, err)
		}
		if err := compareDetail(want, detail); err != nil {
			return fmt.Errorf("message %s detail: %w", id, err)
		}
	}
	if err := compareRawLogs(ctx, model, canonical); err != nil {
		return err
	}
	if err := compareEventRows(ctx, model.h.DB, expected); err != nil {
		return err
	}
	if err := compareReconciliationEvidence(ctx, model); err != nil {
		return err
	}
	return nil
}

func compareReconciliationEvidence(ctx context.Context, model *scriptModel) error {
	var repaired, inconclusive int
	if err := model.h.DB.QueryRow(ctx, `SELECT
count(*) FILTER (WHERE outcome = 'repaired'),
count(*) FILTER (WHERE outcome = 'inconclusive')
FROM reconciliation_runs`).Scan(&repaired, &inconclusive); err != nil {
		return fmt.Errorf("query reconciliation outcomes: %w", err)
	}
	if repaired != 0 {
		return fmt.Errorf("reconciliation repaired %d lost or different range(s)", repaired)
	}
	if inconclusive != 0 && !model.allowInconclusiveReconcile {
		return fmt.Errorf("reconciliation was inconclusive %d time(s) without a declared provider fault", inconclusive)
	}
	var mismatches int
	if err := model.h.DB.QueryRow(ctx, `SELECT count(*) FROM incidents
WHERE kind = 'reconciliation_mismatch'`).Scan(&mismatches); err != nil {
		return fmt.Errorf("query reconciliation mismatch incidents: %w", err)
	}
	if mismatches != 0 {
		return fmt.Errorf("reconciliation mismatch incident count = %d, want 0", mismatches)
	}
	return nil
}

func listEveryMessage(ctx context.Context, baseURL string) (map[string]apiSummary, error) {
	result := make(map[string]apiSummary)
	cursor := ""
	for {
		query := url.Values{"limit": {"200"}}
		for _, state := range []string{"sent", "source_finalized", "committed", "failed", "executed", "orphaned"} {
			query.Add("state", state)
		}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		var page apiPage
		if err := getJSON(ctx, baseURL+"/api/v1/messages?"+query.Encode(), &page); err != nil {
			return nil, fmt.Errorf("list messages cursor %q: %w", cursor, err)
		}
		for _, item := range page.Items {
			if _, exists := result[item.MessageID]; exists {
				return nil, fmt.Errorf("message %s was returned twice across pages", item.MessageID)
			}
			result[item.MessageID] = item
		}
		if page.NextCursor == nil {
			return result, nil
		}
		if *page.NextCursor == cursor {
			return nil, fmt.Errorf("message pagination cursor did not advance from %q", cursor)
		}
		cursor = *page.NextCursor
	}
}

func compareSummaries(expected map[string]messageExpectation, actual map[string]apiSummary) error {
	if len(actual) != len(expected) {
		return fmt.Errorf("message count = %d, want %d (actual ids %v, expected ids %v)",
			len(actual), len(expected), sortedKeys(actual), sortedKeys(expected))
	}
	for id, want := range expected {
		got, ok := actual[id]
		if !ok {
			return fmt.Errorf("message %s is missing from the API list", id)
		}
		wantSender, wantReceiver := expectedParties(want)
		wantFlags := []string{}
		if want.reorged {
			wantFlags = append(wantFlags, "reorged")
		}
		if got.State != want.state || got.Version != string(want.version) ||
			got.Source.Selector != want.source.String() || got.Dest.Selector != want.destination.String() ||
			got.SequenceNumber != want.sequence || got.Attempts != want.attempts || got.FailedAttempts != want.failedAttempts ||
			!equalStringPointers(got.Sender, wantSender) || !equalStringPointers(got.Receiver, wantReceiver) ||
			!slices.Equal(got.Flags, wantFlags) {
			return fmt.Errorf("message %s summary = {state:%s version:%s lane:%s-%s sequence:%d attempts:%d failed:%d sender:%v receiver:%v flags:%v}, want {state:%s version:%s lane:%s-%s sequence:%d attempts:%d failed:%d sender:%v receiver:%v flags:%v}",
				id, got.State, got.Version, got.Source.Selector, got.Dest.Selector, got.SequenceNumber, got.Attempts, got.FailedAttempts, got.Sender, got.Receiver, got.Flags,
				want.state, want.version, want.source, want.destination, want.sequence, want.attempts, want.failedAttempts, wantSender, wantReceiver, wantFlags)
		}
	}
	return nil
}

func expectedParties(want messageExpectation) (*string, *string) {
	if !want.hasSend {
		return nil, nil
	}
	sender := want.sender.Hex()
	receiver := "0x" + hex.EncodeToString(want.receiver)
	return &sender, &receiver
}

func equalStringPointers(a, b *string) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

func compareDetail(want messageExpectation, got apiDetail) error {
	if got.State != want.state {
		return fmt.Errorf("state = %s, want %s", got.State, want.state)
	}
	if !slices.Equal(got.Anomalies, want.anomalies) {
		return fmt.Errorf("anomalies = %v, want %v", got.Anomalies, want.anomalies)
	}
	if err := compareTokenTransfers(want, got.SendDetails); err != nil {
		return err
	}
	wantEvents := make(map[string]expectedEvent, len(want.events))
	for _, event := range want.events {
		wantEvents[expectedEventKey(event)] = event
	}
	gotEvents := make(map[string]apiEvent, len(got.Events))
	for _, event := range got.Events {
		key := apiEventKey(event)
		if _, exists := gotEvents[key]; exists {
			return fmt.Errorf("duplicated event row %s", key)
		}
		gotEvents[key] = event
	}
	if len(gotEvents) != len(wantEvents) {
		return fmt.Errorf("event row count = %d, want %d", len(gotEvents), len(wantEvents))
	}
	for key, expected := range wantEvents {
		actual, ok := gotEvents[key]
		if !ok {
			return fmt.Errorf("event row %s is missing", key)
		}
		selector := chainSelectorForExpectation(want, expected.log.ChainID)
		if actual.Canonical != expected.canonical || actual.Final != expected.final || actual.TxHash != expected.log.TxHash.Hex() ||
			actual.ChainSelector != selector.String() || actual.BlockNumber != expected.log.BlockNumber {
			return fmt.Errorf("event row %s = {chain:%s block:%d canonical:%t final:%t tx:%s}, want {chain:%s block:%d canonical:%t final:%t tx:%s}",
				key, actual.ChainSelector, actual.BlockNumber, actual.Canonical, actual.Final, actual.TxHash,
				selector, expected.log.BlockNumber, expected.canonical, expected.final, expected.log.TxHash)
		}
	}
	return compareTimeline(want, got.Timeline)
}

func chainSelectorForExpectation(want messageExpectation, chain core.ChainID) core.ChainSelector {
	for _, event := range want.events {
		if event.log.ChainID == chain {
			if event.kind == "send" {
				return want.source
			}
			return want.destination
		}
	}
	return 0
}

func compareTokenTransfers(want messageExpectation, details *apiSendDetails) error {
	if !want.hasSend {
		if details != nil {
			return fmt.Errorf("send details are present without a canonical send")
		}
		return nil
	}
	if details == nil {
		return fmt.Errorf("send details are missing")
	}
	if len(details.TokenTransfers) != len(want.tokenTransfers) {
		return fmt.Errorf("token transfer count = %d, want %d", len(details.TokenTransfers), len(want.tokenTransfers))
	}
	for i, expected := range want.tokenTransfers {
		got := details.TokenTransfers[i]
		if !equalStringPointers(got.SourcePool, hexPointer(expected.SourcePool)) ||
			!equalStringPointers(got.SourceToken, hexPointer(expected.SourceToken)) ||
			!equalStringPointers(got.DestToken, hexPointer(expected.DestinationToken)) ||
			!equalStringPointers(got.Receiver, hexPointer(expected.Receiver)) ||
			!equalStringPointers(got.Amount, integerPointer(expected.Amount)) ||
			!equalStringPointers(got.RequestedAmount, integerPointer(expected.AmountBeforePoolFees)) {
			return fmt.Errorf("token transfer %d = %+v, want decoded scripted transfer", i, got)
		}
	}
	return nil
}

func hexPointer(value []byte) *string {
	if value == nil {
		return nil
	}
	result := "0x" + hex.EncodeToString(value)
	return &result
}

func integerPointer(value *big.Int) *string {
	if value == nil {
		return nil
	}
	result := value.String()
	return &result
}

func compareTimeline(want messageExpectation, actual []apiTimeline) error {
	expectedRefs := make(map[string][]expectedEvent)
	for _, event := range want.events {
		key := timelineKey(event.kind, event.log)
		expectedRefs[key] = append(expectedRefs[key], event)
	}
	wantSourceFinality := want.hasSend
	wantVerification := want.version == core.Version20
	for _, entry := range actual {
		switch entry.Kind {
		case "source_finality":
			if !wantSourceFinality || entry.Ref != nil || entry.Canonical != nil || entry.Final != nil {
				return fmt.Errorf("unexpected source-finality timeline entry %+v", entry)
			}
			status := "pending"
			for _, event := range want.events {
				if event.kind == "send" && event.canonical && event.final {
					status = "done"
					break
				}
			}
			if entry.Status != status {
				return fmt.Errorf("source-finality status = %s, want %s", entry.Status, status)
			}
			wantSourceFinality = false
		case "verification":
			if !wantVerification || entry.Status != "not_observable" || entry.Ref != nil || entry.Canonical != nil || entry.Final != nil {
				return fmt.Errorf("unexpected verification timeline entry %+v", entry)
			}
			wantVerification = false
		default:
			if entry.Ref == nil {
				return fmt.Errorf("timeline %s entry has no event reference", entry.Kind)
			}
			key := fmt.Sprintf("%s/%s/%d", entry.Kind, entry.Ref.BlockHash, entry.Ref.LogIndex)
			candidates := expectedRefs[key]
			if len(candidates) == 0 {
				return fmt.Errorf("unexpected timeline event entry %s", key)
			}
			expected := candidates[0]
			expectedRefs[key] = candidates[1:]
			selector := chainSelectorForExpectation(want, expected.log.ChainID)
			if entry.Status != expected.status || entry.Canonical == nil || *entry.Canonical != expected.canonical ||
				entry.Final == nil || *entry.Final != expected.final || entry.Ref.ChainSelector != selector.String() ||
				entry.Ref.BlockNumber != expected.log.BlockNumber || entry.Ref.TxHash != expected.log.TxHash.Hex() {
				return fmt.Errorf("timeline %s differs from scripted event: got %+v", key, entry)
			}
		}
	}
	if wantSourceFinality {
		return fmt.Errorf("source-finality timeline entry is missing")
	}
	if wantVerification {
		return fmt.Errorf("verification timeline entry is missing")
	}
	for key, remaining := range expectedRefs {
		if len(remaining) != 0 {
			return fmt.Errorf("timeline event entry %s is missing", key)
		}
	}
	return nil
}

func expectedEventKey(event expectedEvent) string {
	return fmt.Sprintf("%s/%s/%d/%d", event.name, event.log.BlockHash, event.log.LogIndex, event.rootIndex)
}

func apiEventKey(event apiEvent) string {
	root := 0
	if event.RootIndex != nil {
		root = *event.RootIndex
	}
	return fmt.Sprintf("%s/%s/%d/%d", event.EventName, event.BlockHash, event.LogIndex, root)
}

func timelineKey(kind string, log core.Log) string {
	return fmt.Sprintf("%s/%s/%d", kind, log.BlockHash, log.LogIndex)
}

type rawRow struct {
	log       core.Log
	canonical bool
}

func compareRawLogs(ctx context.Context, model *scriptModel, canonical map[eventIdentity]bool) error {
	actual, err := loadRawRows(ctx, model.h.DB)
	if err != nil {
		return err
	}
	return compareRawRowValues(model.events, canonical, actual)
}

func loadRawRows(ctx context.Context, db *pgxpool.Pool) ([]rawRow, error) {
	rows, err := db.Query(ctx, `SELECT chain_id, block_number, block_hash, tx_hash, tx_index,
       log_index, address, topics, data, canonical
FROM raw_logs
	ORDER BY chain_id, block_number, log_index, block_hash`)
	if err != nil {
		return nil, fmt.Errorf("query raw logs: %w", err)
	}
	defer rows.Close()
	var actual []rawRow
	for rows.Next() {
		var row rawRow
		var blockHash, txHash, address []byte
		var topics [][]byte
		if err := rows.Scan(&row.log.ChainID, &row.log.BlockNumber, &blockHash, &txHash, &row.log.TxIndex,
			&row.log.LogIndex, &address, &topics, &row.log.Data, &row.canonical); err != nil {
			return nil, fmt.Errorf("scan raw log: %w", err)
		}
		copy(row.log.BlockHash[:], blockHash)
		copy(row.log.TxHash[:], txHash)
		copy(row.log.Address[:], address)
		row.log.Topics = make([]core.Hash, len(topics))
		for i := range topics {
			copy(row.log.Topics[i][:], topics[i])
		}
		actual = append(actual, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate raw logs: %w", err)
	}
	return actual, nil
}

func compareRawRowValues(events []scriptEvent, canonical map[eventIdentity]bool, rows []rawRow) error {
	actual := make(map[eventIdentity]rawRow, len(rows))
	for _, row := range rows {
		key := identity(row.log)
		if _, exists := actual[key]; exists {
			return fmt.Errorf("raw log %v is stored more than once", key)
		}
		actual[key] = row
	}
	expectedKeys := make(map[eventIdentity]struct{}, len(events))
	for _, expected := range events {
		key := identity(expected.log)
		expectedKeys[key] = struct{}{}
		got, ok := actual[key]
		if !ok {
			return fmt.Errorf("raw log %v is missing", key)
		}
		if got.canonical != canonical[key] || got.log.BlockNumber != expected.log.BlockNumber ||
			got.log.TxHash != expected.log.TxHash || got.log.TxIndex != expected.log.TxIndex ||
			got.log.Address != expected.log.Address || !slices.Equal(got.log.Topics, expected.log.Topics) ||
			!bytes.Equal(got.log.Data, expected.log.Data) {
			return fmt.Errorf("raw log %v differs from the scripted chain or has canonical=%t, want %t", key, got.canonical, canonical[key])
		}
	}
	for key, got := range actual {
		if _, ok := expectedKeys[key]; !ok {
			return fmt.Errorf("extra raw log %v is stored with canonical=%t", key, got.canonical)
		}
	}
	return nil
}

type eventRow struct {
	kind      string
	chain     core.ChainID
	hash      core.Hash
	logIndex  uint32
	rootIndex int
	canonical bool
}

func compareEventRows(ctx context.Context, db *pgxpool.Pool, expected map[string]messageExpectation) error {
	actual, err := loadEventRows(ctx, db)
	if err != nil {
		return err
	}
	return compareEventRowValues(expected, actual)
}

func loadEventRows(ctx context.Context, db *pgxpool.Pool) ([]eventRow, error) {
	rows, err := db.Query(ctx, `SELECT 'send', chain_id, block_hash, log_index, 0, canonical FROM message_sends
UNION ALL
SELECT 'execution', chain_id, block_hash, log_index, 0, canonical FROM message_executions
UNION ALL
SELECT 'commit', chain_id, block_hash, log_index, root_index, canonical FROM commit_roots`)
	if err != nil {
		return nil, fmt.Errorf("query event rows: %w", err)
	}
	defer rows.Close()
	var actual []eventRow
	for rows.Next() {
		var item eventRow
		var hash []byte
		if err := rows.Scan(&item.kind, &item.chain, &hash, &item.logIndex, &item.rootIndex, &item.canonical); err != nil {
			return nil, fmt.Errorf("scan event row: %w", err)
		}
		copy(item.hash[:], hash)
		actual = append(actual, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate event rows: %w", err)
	}
	return actual, nil
}

func compareEventRowValues(expected map[string]messageExpectation, rows []eventRow) error {
	actual := make(map[string]eventRow, len(rows))
	for _, item := range rows {
		key := eventRowKey(item)
		if _, exists := actual[key]; exists {
			return fmt.Errorf("event row %s is stored more than once", key)
		}
		actual[key] = item
	}
	want := make(map[string]expectedEvent)
	for _, message := range expected {
		for _, event := range message.events {
			key := fmt.Sprintf("%s/%d/%s/%d/%d", event.kind, event.log.ChainID, event.log.BlockHash, event.log.LogIndex, event.rootIndex)
			want[key] = event
		}
	}
	for key, expectedEvent := range want {
		got, ok := actual[key]
		if !ok {
			return fmt.Errorf("event row %s is missing", key)
		}
		if got.canonical != expectedEvent.canonical {
			return fmt.Errorf("event row %s canonical = %t, want %t", key, got.canonical, expectedEvent.canonical)
		}
	}
	for key := range actual {
		if _, ok := want[key]; !ok {
			return fmt.Errorf("extra event row %s is stored", key)
		}
	}
	return nil
}

func eventRowKey(item eventRow) string {
	return fmt.Sprintf("%s/%d/%s/%d/%d", item.kind, item.chain, item.hash, item.logIndex, item.rootIndex)
}

func getJSON(ctx context.Context, endpoint string, target any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	transport := &http.Transport{Proxy: nil}
	defer transport.CloseIdleConnections()
	response, err := (&http.Client{Transport: transport}).Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 64<<10))
		return fmt.Errorf("GET %s: status %d: %s", endpoint, response.StatusCode, body)
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 2<<20)).Decode(target); err != nil {
		return fmt.Errorf("decode GET %s: %w", endpoint, err)
	}
	return nil
}

func sortedKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func requireClosingAssertion(t *testing.T, process processAPI, model *scriptModel) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	if err := waitForClosingAssertion(ctx, process, model); err != nil {
		t.Fatalf("closing assertion: %v\nlogs:\n%s", err, process.Logs())
	}
}

func startAndReady(t *testing.T, h *harness.Harness) {
	t.Helper()
	h.Start("indexer,api")
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	if err := h.WaitReady(ctx); err != nil {
		t.Fatalf("wait for readiness: %v\nlogs:\n%s", err, h.Logs())
	}
}

func stopProcess(t *testing.T, h *harness.Harness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	if err := h.Stop(ctx, harness.TermSignal); err != nil {
		t.Fatalf("stop sentinel: %v\nlogs:\n%s", err, h.Logs())
	}
}

func historyConfig(h *harness.Harness, version core.MessageVersion, commit, failure bool) synth.HistoryConfig {
	return synth.HistoryConfig{
		Config: synth.Config{
			SourceChain: h.Source.ID, DestinationChain: h.Destination.ID,
			SourceSelector: h.Source.Selector, DestinationSelector: h.Destination.Selector,
			OnRamp: h.Source.Ramp, OffRamp: h.Destination.Ramp,
		},
		Version: version, IncludeCommit: commit, IncludeFailure: failure, IncludeSuccess: true,
	}
}

func printSeedOnFailure(t *testing.T, seed uint64) {
	t.Helper()
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("seed=%d", seed)
		}
	})
}

func errorContains(err error, fragments ...string) bool {
	if err == nil {
		return false
	}
	text := err.Error()
	for _, fragment := range fragments {
		if !strings.Contains(text, fragment) {
			return false
		}
	}
	return true
}
