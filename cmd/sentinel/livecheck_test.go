package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit/rpcserver"
)

func TestLiveCheckT1IdentityMismatchContinuesWithOtherChains(t *testing.T) {
	first := newLiveFixture(t, 1, 11344663589394136015,
		rpcserver.WithChainID(2))
	second := newLiveFixture(t, 56, 5009297550715157269)
	path := writeLiveConfig(t, first.server.URL(), second.server.URL())

	report, err := executeLiveJSON(t, path, "--blocks", "4")
	if err == nil {
		t.Fatal("live-check succeeded with a mismatched chain id")
	}
	if len(report.Chains) != 2 || report.Chains[0].IdentityPassed || !report.Chains[1].DiscoveryPassed {
		t.Fatalf("chain results = %#v", report.Chains)
	}
	if !strings.Contains(report.Chains[0].IdentityError, "configured=1 actual=2") {
		t.Fatalf("identity error = %q", report.Chains[0].IdentityError)
	}
	if len(second.server.Requests()) == 0 {
		t.Fatal("second chain was not checked")
	}
}

func TestLiveCheckT2DiscoveryListsSupportedAndOlderRamps(t *testing.T) {
	onRamp, olderRamp := testLiveAddress(0x21), testLiveAddress(0x22)
	badTopic, err := core.ParseHash(ccip.TopicMessageSent16)
	if err != nil {
		t.Fatal(err)
	}
	fixture := newLiveFixtureWithAddresses(t, 1, 11344663589394136015, onRamp, olderRamp,
		"OnRamp 2.0.0", "EVM2EVMOffRamp 1.5.0",
		[]testkit.LogSpec{{Address: olderRamp, Topics: []core.Hash{badTopic}, Data: []byte{1}}})
	path := writeLiveConfig(t, fixture.server.URL(), "")
	report, err := executeLiveJSON(t, path, "--blocks", "4")
	if err != nil {
		t.Fatal(err)
	}
	contracts := report.Chains[0].Contracts
	if len(contracts) != 2 {
		t.Fatalf("contracts = %#v", contracts)
	}
	var supported, older bool
	for _, contract := range contracts {
		supported = supported || contract.Supported && contract.Family == "2.0"
		older = older || !contract.Supported && contract.Reason == "older_version"
	}
	if !supported || !older {
		t.Fatalf("contracts = %#v, want supported 2.0 and older version", contracts)
	}
	if report.Chains[0].Read.Undecoded != 0 {
		t.Fatalf("older ramp log was read: %#v", report.Chains[0].Read)
	}
	for _, request := range fixture.server.Requests() {
		if request.Method == "eth_getLogs" && strings.Contains(strings.ToLower(string(request.Params)),
			strings.ToLower(olderRamp.Hex())) {
			t.Fatalf("older ramp was present in log filter: %s", request.Params)
		}
	}
}

func TestLiveCheckT3ShortReadCountsBothVersionsAndSplitsRefusedRange(t *testing.T) {
	onRamp := testLiveAddress(0x31)
	offRamp := testLiveAddress(0x32)
	generated, err := synth.GenerateAll(33, synth.Config{
		SourceChain: 1, DestinationChain: 56,
		SourceSelector: 5009297550715157269, DestinationSelector: 11344663589394136015,
		OnRamp: onRamp, OffRamp: offRamp,
	})
	if err != nil {
		t.Fatal(err)
	}
	logs := make([]testkit.LogSpec, 0, len(generated)+1)
	for _, item := range generated {
		logs = append(logs, testkit.LogSpec{Address: item.Log.Address, Topics: item.Log.Topics, Data: item.Log.Data})
	}
	for seed := uint64(40); seed < 43; seed++ {
		item, generateErr := synth.Generate(seed, synth.Send20, synth.Config{
			SourceChain: 1, DestinationChain: 56,
			SourceSelector: 5009297550715157269, DestinationSelector: 11344663589394136015,
			OnRamp: onRamp, OffRamp: offRamp,
		})
		if generateErr != nil {
			t.Fatal(generateErr)
		}
		logs = append(logs, testkit.LogSpec{Address: item.Log.Address, Topics: item.Log.Topics, Data: item.Log.Data})
	}
	badTopic, err := core.ParseHash(ccip.TopicMessageSent20)
	if err != nil {
		t.Fatal(err)
	}
	logs = append(logs, testkit.LogSpec{Address: onRamp, Topics: []core.Hash{badTopic}, Data: []byte{1}})
	fixture := newLiveFixtureWithAddresses(t, 1, 11344663589394136015,
		onRamp, offRamp, "OnRamp 2.0.0", "OffRamp 2.0.0", logs)
	fixture.upstream.MaxRange(2)
	path := writeLiveConfig(t, fixture.server.URL(), "")
	report, runErr := executeLiveJSON(t, path, "--blocks", "6")
	if runErr != nil {
		t.Fatal(runErr)
	}
	read := report.Chains[0].Read
	want := map[[2]string]int{
		{"send", "1.6"}: 1, {"send", "2.0"}: 4,
		{"commit_report", "2.0"}: 1,
		{"execution", "1.6"}:     1, {"execution", "2.0"}: 1,
	}
	got := make(map[[2]string]int)
	for _, count := range read.Counts {
		got[[2]string{count.Kind, count.Version}] = count.Count
	}
	if fmt.Sprint(got) != fmt.Sprint(want) || read.Undecoded != 1 || read.RangeReads < 3 {
		t.Fatalf("read = %#v; counts=%v", read, got)
	}
	var attributed bool
	for _, lane := range read.Lanes {
		if lane.Source == "5009297550715157269" && lane.Destination == "11344663589394136015" {
			attributed = true
			if len(lane.MessageIDs) != 3 {
				t.Fatalf("lane message ids = %v, want the three-id limit", lane.MessageIDs)
			}
		}
	}
	if !attributed {
		t.Fatalf("send lane attribution missing: %#v", read.Lanes)
	}
	for _, count := range read.Counts {
		if count.Kind == "commit_report" && count.Roots != 1 {
			t.Fatalf("commit report = %#v, want one root", count)
		}
	}
	provider := report.Chains[0].Providers[0]
	if provider.Refusal != "range_too_large" {
		t.Fatalf("provider refusal = %q", provider.Refusal)
	}
}

func TestLiveCheckT4ProviderFailingEveryCallIsReported(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(server.Close)
	path := writeLiveConfig(t, server.URL, "")
	report, err := executeLiveJSON(t, path)
	if err == nil {
		t.Fatal("live-check succeeded with a provider that fails every call")
	}
	chain := report.Chains[0]
	if chain.IdentityPassed || len(chain.Providers) != 1 || chain.Providers[0].Calls == 0 ||
		!strings.Contains(chain.Providers[0].LastError, "503") {
		t.Fatalf("chain = %#v", chain)
	}
}

func TestLiveCheckT4IdentityPassesThenEveryLaterCallFails(t *testing.T) {
	fixture := newLiveFixture(t, 1, 11344663589394136015,
		rpcserver.WithFault("eth_getBlockByNumber", rpcserver.UntilCleared(rpcserver.HTTPStatus(http.StatusServiceUnavailable, "")), 1))
	path := writeLiveConfig(t, fixture.server.URL(), "")
	report, err := executeLiveJSON(t, path)
	if err == nil {
		t.Fatal("live-check succeeded after every post-identity header call failed")
	}
	chain := report.Chains[0]
	if !chain.IdentityPassed || chain.HeadPassed || chain.Providers[0].Identity != "matched" ||
		!strings.Contains(chain.HeadError, "503") {
		t.Fatalf("chain = %#v", chain)
	}
}

func TestLiveCheckT5JSONIsCompleteAndNoDatabaseIsOpenedOrFileWritten(t *testing.T) {
	fixture := newLiveFixture(t, 1, 11344663589394136015)
	dir := t.TempDir()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	path := filepath.Join(dir, "live.yaml")
	contents := strings.Replace(liveConfig(fixture.server.URL(), ""),
		"postgres://127.0.0.1/unused", "postgres://"+listener.Addr().String()+"/unused", 1)
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	var envKeys []string
	app := application{
		stdout: &output, stderr: &bytes.Buffer{}, clock: core.SystemClock{},
		env: func(key string) (string, bool) {
			envKeys = append(envKeys, key)
			return "", false
		},
	}
	if err := app.runLiveCheck(context.Background(), []string{"--config", path, "--blocks", "4", "--json"}); err != nil {
		t.Fatal(err)
	}
	var report liveCheckReport
	if err := json.Unmarshal(output.Bytes(), &report); err != nil {
		t.Fatalf("JSON output: %v\n%s", err, output.String())
	}
	after, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != len(after) || len(after) != 1 || after[0].Name() != "live.yaml" {
		t.Fatalf("directory changed: before=%v after=%v", before, after)
	}
	tcpListener, ok := listener.(*net.TCPListener)
	if !ok {
		t.Fatalf("listener type = %T, want TCP", listener)
	}
	if err := tcpListener.SetDeadline((core.SystemClock{}).Now()); err != nil {
		t.Fatal(err)
	}
	connection, acceptErr := tcpListener.Accept()
	if acceptErr == nil {
		_ = connection.Close()
		t.Fatal("live-check opened the configured database address")
	}
	var networkErr net.Error
	if !errors.As(acceptErr, &networkErr) || !networkErr.Timeout() {
		t.Fatalf("database listener Accept error = %v, want immediate timeout", acceptErr)
	}
	for _, key := range envKeys {
		if strings.Contains(key, "DATABASE") {
			t.Fatalf("database environment was read: %s", key)
		}
	}
	if !report.Passed || report.Deadline == "" || report.CallLimitPerChain == 0 || len(report.Chains) != 1 {
		t.Fatalf("report = %#v", report)
	}
	chain := report.Chains[0]
	if chain.Head == nil || chain.Finalized == nil || chain.DiscoveryBlock == nil || chain.RouterType == "" ||
		chain.RouterLanes == 0 || len(chain.Contracts) == 0 || !chain.ReadPassed ||
		len(chain.Providers) == 0 || chain.Providers[0].Duration == "" || chain.Read.Counts == nil ||
		chain.Read.Lanes == nil || chain.Read.UnexaminedRanges == nil {
		t.Fatalf("incomplete chain report = %#v", chain)
	}
	var text bytes.Buffer
	if err := writeLiveCheckText(&text, report); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{chain.Name, chain.Head.Hash, chain.Finalized.Hash, chain.RouterType,
		chain.Contracts[0].Address, chain.Providers[0].Name, chain.Providers[0].Duration,
		"discovery_block=", "ends_at_final_block=true"} {
		if !strings.Contains(text.String(), value) {
			t.Fatalf("text output lacks JSON value %q:\n%s", value, text.String())
		}
	}
}

func TestLiveCheckT6ExampleConfigurationChecksAndEveryChainIsLive(t *testing.T) {
	path := filepath.Join("..", "..", "config", "live.example.yaml")
	var output bytes.Buffer
	app := application{stdout: &output, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: closedEnv}
	if err := app.execute(context.Background(), []string{"config", "check", "--config", path}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "dataSource: live") {
		t.Fatalf("effective configuration = %s", output.String())
	}
	configured, err := config.Load(path, closedEnv)
	if err != nil {
		t.Fatal(err)
	}
	if len(configured.Chains) == 0 {
		t.Fatal("example has no chains")
	}
	for _, chain := range configured.Chains {
		if chain.DataSource != core.DataLive {
			t.Fatalf("chain %s data source = %s", chain.Name, chain.DataSource)
		}
	}
}

func TestLiveCheckDiscoveryListsAddressNamedInBothRolesOnce(t *testing.T) {
	ramp := testLiveAddress(0x71)
	fixture := newLiveFixtureWithAddresses(t, 1, 11344663589394136015, ramp, ramp,
		"OnRamp 2.0.0", "OffRamp 2.0.0", nil)
	report, err := executeLiveJSON(t, writeLiveConfig(t, fixture.server.URL(), ""))
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Chains[0].Contracts) != 1 || report.Chains[0].Contracts[0].Address != ramp.Hex() {
		t.Fatalf("dual-role contracts = %#v", report.Chains[0].Contracts)
	}
}

func TestLiveCheckIdentityTimeoutUsesPoolAndContinues(t *testing.T) {
	userAgent := make(chan string, 1)
	releaseHandler := make(chan struct{})
	defer close(releaseHandler)
	hanging := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		select {
		case userAgent <- request.Header.Get("User-Agent"):
		default:
		}
		<-releaseHandler
	}))
	t.Cleanup(hanging.Close)
	matching := newLiveFixture(t, 1, 11344663589394136015)
	other := newLiveFixture(t, 56, 5009297550715157269)
	contents := liveConfigWithProviders(fmt.Sprintf(`
      - {name: hanging, url: %q, timeout: 20ms, ratePerSecond: 1000, burst: 100, maxConcurrency: 1}
      - {name: matching, url: %q, timeout: 100ms, ratePerSecond: 1000, burst: 100, maxConcurrency: 4}`, hanging.URL, matching.server.URL()), other.server.URL())
	path := writeLiveConfigContents(t, contents)
	clock := core.SystemClock{}
	started := clock.Now()
	report, err := executeLiveJSON(t, path)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := clock.Now().Sub(started); elapsed >= time.Second {
		t.Fatalf("live-check took %s with a 20ms provider timeout", elapsed)
	}
	if !report.Chains[0].IdentityPassed || !report.Chains[1].DiscoveryPassed ||
		!strings.Contains(report.Chains[0].IdentityNote, "hanging") {
		t.Fatalf("chains = %#v", report.Chains)
	}
	select {
	case value := <-userAgent:
		if value == "ccip-sentinel-live-check" {
			t.Fatalf("live-check must not send a User-Agent of its own, got %q", value)
		}
	default:
		t.Fatal("hanging provider was not called")
	}
}

func TestLiveCheckIdentityMismatchFailsEvenWhenAnotherProviderMatches(t *testing.T) {
	mismatch := newLiveFixture(t, 1, 11344663589394136015, rpcserver.WithChainID(2))
	matching := newLiveFixture(t, 1, 11344663589394136015)
	contents := liveConfigWithProviders(fmt.Sprintf(`
      - {name: mismatch, url: %q, ratePerSecond: 1000, burst: 100, maxConcurrency: 4}
      - {name: matching, url: %q, ratePerSecond: 1000, burst: 100, maxConcurrency: 4}`, mismatch.server.URL(), matching.server.URL()), "")
	report, err := executeLiveJSON(t, writeLiveConfigContents(t, contents))
	if err == nil || report.Chains[0].IdentityPassed || report.Chains[0].ActualChainID == nil ||
		!strings.Contains(report.Chains[0].IdentityError, "configured=1 actual=2") {
		t.Fatalf("report = %#v err=%v", report, err)
	}
}

func TestLiveCheckCallBoundStopsOneChainAndLeavesOtherUnaffected(t *testing.T) {
	first := newLiveFixture(t, 1, 11344663589394136015)
	remotes := []core.ChainSelector{11344663589394136015, 2, 3, 4}
	first.chain.HandleCall(testLiveAddress(0x11), func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		if len(data) < 4 {
			return nil, core.ErrCallReverted
		}
		switch binary.BigEndian.Uint32(data[:4]) {
		case ccip.SelectorTypeAndVersion:
			return liveStringReturn("Router 1.2.0"), nil
		case ccip.SelectorGetOffRamps:
			ramps := make([]ccip.OffRampRef, 0, len(remotes))
			for _, remote := range remotes {
				ramps = append(ramps, ccip.OffRampRef{SourceSelector: remote, Address: testLiveAddress(0x22)})
			}
			return liveOffRampsReturn(ramps), nil
		case ccip.SelectorGetOnRamp:
			return liveAddressWord(core.Address{}), nil
		}
		return nil, core.ErrCallReverted
	})
	second := newLiveFixtureWithAddresses(t, 56, 5009297550715157269, testLiveAddress(0x51), testLiveAddress(0x52),
		"OnRamp 1.5.0", "OffRamp 1.5.0", nil)
	path := writeLiveConfig(t, first.server.URL(), second.server.URL())
	report, err := executeLiveJSONWithLimits(t, path, liveCheckLimits{deadline: time.Second, callLimit: 11})
	if err == nil || len(report.Chains) != 2 || report.Chains[0].DiscoveryPassed ||
		!strings.Contains(report.Chains[0].DiscoveryError, "examined 4 of 4 lanes; inspected 0 of 1 contracts") ||
		!strings.Contains(report.Chains[0].DiscoveryError, "JSON-RPC call limit 11 reached") ||
		!report.Chains[1].DiscoveryPassed {
		t.Fatalf("report = %#v err=%v", report, err)
	}
}

func TestLiveCheckCallBoundReachedDuringReadFailsChain(t *testing.T) {
	baseline := newLiveFixture(t, 1, 11344663589394136015)
	if _, err := executeLiveJSON(t, writeLiveConfig(t, baseline.server.URL(), ""), "--blocks", "4"); err != nil {
		t.Fatal(err)
	}
	callsBeforeLogs := int64(0)
	for _, request := range baseline.server.Requests() {
		if request.Method == "eth_getLogs" {
			break
		}
		callsBeforeLogs++
	}
	if callsBeforeLogs == int64(len(baseline.server.Requests())) {
		t.Fatal("baseline made no eth_getLogs request")
	}

	fixture := newLiveFixture(t, 1, 11344663589394136015)
	report, err := executeLiveJSONWithLimits(t, writeLiveConfig(t, fixture.server.URL(), ""), liveCheckLimits{
		deadline: time.Second, callLimit: callsBeforeLogs,
	})
	chain := report.Chains[0]
	if err == nil || report.Passed || !chain.IdentityPassed || !chain.HeadPassed || !chain.DiscoveryPassed ||
		chain.ReadPassed || !strings.Contains(chain.Read.Error, "JSON-RPC call limit") || chain.Read.NoEvents ||
		!slices.Equal(chain.Read.UnexaminedRanges, []liveBlockRange{{From: 0, To: 6}}) {
		t.Fatalf("report = %#v err=%v", report, err)
	}
	var text bytes.Buffer
	if err := writeLiveCheckText(&text, report); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"read=false", "read_error=", "unexamined_ranges=0-6"} {
		if !strings.Contains(text.String(), want) {
			t.Fatalf("text lacks %q:\n%s", want, text.String())
		}
	}
}

func TestLiveCheckProviderFailingEveryLogReadFailsChain(t *testing.T) {
	fixture := newLiveFixture(t, 1, 11344663589394136015,
		rpcserver.WithFault("eth_getLogs",
			rpcserver.UntilCleared(rpcserver.HTTPStatus(http.StatusServiceUnavailable, "")), 1))
	report, err := executeLiveJSON(t, writeLiveConfig(t, fixture.server.URL(), ""), "--blocks", "4")
	chain := report.Chains[0]
	if err == nil || report.Passed || !chain.DiscoveryPassed || chain.ReadPassed || chain.Read.Error == "" ||
		chain.Read.NoEvents || !slices.Equal(chain.Read.UnexaminedRanges, []liveBlockRange{{From: 3, To: 6}}) {
		t.Fatalf("report = %#v err=%v", report, err)
	}
}

func TestLiveCheckRangeReadLimitReportsExactUnexaminedRange(t *testing.T) {
	fixture := newLiveFixture(t, 1, 11344663589394136015)
	fixture.chain.Mine(94)
	fixture.chain.SetFinalized(100)
	fixture.upstream.MaxRange(1)
	report, err := executeLiveJSON(t, writeLiveConfig(t, fixture.server.URL(), ""), "--blocks", "100")
	chain := report.Chains[0]
	wantUnread := []liveBlockRange{{From: 14, To: 100}}
	if err == nil || report.Passed || chain.ReadPassed || chain.Read.RangeReads != liveCheckLogReadLimit ||
		chain.Read.NoEvents || !slices.Equal(chain.Read.UnexaminedRanges, wantUnread) ||
		!strings.Contains(chain.Read.Error, "log range read limit 32 reached") {
		t.Fatalf("read = %#v err=%v", chain.Read, err)
	}
	var text bytes.Buffer
	if err := writeLiveCheckText(&text, report); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(text.String(), "unexamined_ranges=14-100") ||
		strings.Contains(text.String(), "no CCIP events in the window") {
		t.Fatalf("text does not describe the incomplete read:\n%s", text.String())
	}
}

func TestLiveCheckUsesConfiguredAttemptsForIdentity(t *testing.T) {
	fixture := newLiveFixture(t, 1, 11344663589394136015,
		rpcserver.WithFault("eth_chainId", rpcserver.HTTPStatus(http.StatusServiceUnavailable, ""), 2))
	contents := strings.Replace(liveConfig(fixture.server.URL(), ""),
		"rpc: {maxAttempts: 1}",
		"rpc: {maxAttempts: 4, baseBackoff: 1ms, maxBackoff: 1ms}", 1)
	report, err := executeLiveJSON(t, writeLiveConfigContents(t, contents), "--blocks", "4")
	if err != nil || !report.Passed || !report.Chains[0].IdentityPassed {
		t.Fatalf("report = %#v err=%v", report, err)
	}
	chainIDCalls := 0
	for _, request := range fixture.server.Requests() {
		if request.Method == "eth_chainId" {
			chainIDCalls++
		}
	}
	if chainIDCalls != 3 {
		t.Fatalf("eth_chainId calls = %d, want third configured attempt to succeed", chainIDCalls)
	}
}

func TestLiveCheckCompleteReadWithNoEventsPasses(t *testing.T) {
	fixture := newLiveFixture(t, 1, 11344663589394136015)
	report, err := executeLiveJSON(t, writeLiveConfig(t, fixture.server.URL(), ""), "--blocks", "4")
	chain := report.Chains[0]
	if err != nil || !report.Passed || !chain.ReadPassed || !chain.Read.NoEvents ||
		len(chain.Read.UnexaminedRanges) != 0 {
		t.Fatalf("report = %#v err=%v", report, err)
	}
}

func TestLiveCheckUsageStatesBoundsRetriesAndIncompleteReadFailure(t *testing.T) {
	for _, want := range []string{
		"five minutes", "1024 JSON-RPC calls", "rpc.maxAttempts", "32 log-range", "incomplete short read fails",
	} {
		if !strings.Contains(liveCheckUsage, want) {
			t.Fatalf("usage lacks %q:\n%s", want, liveCheckUsage)
		}
	}
}

func TestLiveCheckPrivateEndpointSecretsAreRedactedFromTextAndJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(server.Close)
	secretURL := server.URL + "/private/secret-path?token=secret-query"
	path := writeLiveConfigContents(t, fmt.Sprintf(`database: {url: postgres://127.0.0.1/unused}
rpc: {maxAttempts: 1}
chains:
  - preset: ethereum-mainnet
    router: %q
    remoteSelectors: ["11344663589394136015"]
    providers: [{name: private, urlEnv: PRIVATE_RPC, hideHost: true, timeout: 20ms, ratePerSecond: 1000, burst: 100, maxConcurrency: 1}]
`, testLiveAddress(0x11).Hex()))
	env := func(key string) (string, bool) {
		if key == "PRIVATE_RPC" {
			return secretURL, true
		}
		return "", false
	}
	for _, jsonOutput := range []bool{false, true} {
		var output bytes.Buffer
		app := application{stdout: &output, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: env}
		args := []string{"--config", path}
		if jsonOutput {
			args = append(args, "--json")
		}
		if err := app.runLiveCheck(context.Background(), args); err == nil {
			t.Fatal("private failing provider unexpectedly passed")
		}
		if strings.Contains(output.String(), "secret-path") || strings.Contains(output.String(), "secret-query") {
			t.Fatalf("secret leaked in output: %s", output.String())
		}
		if jsonOutput {
			var report liveCheckReport
			if err := json.Unmarshal(output.Bytes(), &report); err != nil {
				t.Fatalf("JSON output: %v\n%s", err, output.String())
			}
		}
	}
}

type liveFixture struct {
	server   *rpcserver.Server
	upstream *testkit.Upstream
	chain    *testkit.Chain
}

func newLiveFixture(
	t *testing.T,
	chainID core.ChainID,
	remote core.ChainSelector,
	options ...rpcserver.Option,
) liveFixture {
	t.Helper()
	return newLiveFixtureWithAddresses(t, chainID, remote, testLiveAddress(0x21), testLiveAddress(0x22),
		"OnRamp 2.0.0", "OffRamp 2.0.0", nil, options...)
}

func newLiveFixtureWithAddresses(
	t *testing.T,
	chainID core.ChainID,
	remote core.ChainSelector,
	onRamp, offRamp core.Address,
	onVersion, offVersion string,
	logs []testkit.LogSpec,
	options ...rpcserver.Option,
) liveFixture {
	t.Helper()
	chain := testkit.NewChain(t, chainID)
	routerLast := byte(0x11)
	if chainID == 56 {
		routerLast = 0x48
	}
	router := testLiveAddress(routerLast)
	chain.HandleCall(router, liveRouterHandler(remote, onRamp, offRamp))
	local := core.ChainSelector(5009297550715157269)
	if chainID == 56 {
		local = 11344663589394136015
	}
	chain.HandleCall(onRamp, liveRampHandler(onVersion, local, true))
	chain.HandleCall(offRamp, liveRampHandler(offVersion, local, false))
	chain.Mine(5)
	if len(logs) != 0 {
		chain.MineBlock(logs...)
	} else {
		chain.Mine(1)
	}
	chain.SetFinalized(chain.Head().Number)
	upstream := chain.Client()
	server := rpcserver.New(t, upstream, options...)
	return liveFixture{server: server, upstream: upstream, chain: chain}
}

func liveRouterHandler(remote core.ChainSelector, onRamp, offRamp core.Address) testkit.CallHandler {
	return func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		if len(data) < 4 {
			return nil, core.ErrCallReverted
		}
		switch binary.BigEndian.Uint32(data[:4]) {
		case ccip.SelectorTypeAndVersion:
			return liveStringReturn("Router 1.2.0"), nil
		case ccip.SelectorGetOffRamps:
			return liveOffRampsReturn([]ccip.OffRampRef{{SourceSelector: remote, Address: offRamp}}), nil
		case ccip.SelectorGetOnRamp:
			if len(data) == 36 && binary.BigEndian.Uint64(data[28:]) == uint64(remote) {
				return liveAddressWord(onRamp), nil
			}
			return make([]byte, 32), nil
		default:
			return nil, core.ErrCallReverted
		}
	}
}

func liveRampHandler(value string, local core.ChainSelector, onRamp bool) testkit.CallHandler {
	return func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		if len(data) < 4 {
			return nil, core.ErrCallReverted
		}
		switch binary.BigEndian.Uint32(data[:4]) {
		case ccip.SelectorTypeAndVersion:
			return liveStringReturn(value), nil
		case ccip.SelectorGetStaticConfig:
			if strings.Contains(value, " 1.6") {
				if onRamp {
					return liveWords(liveWord(uint64(local)), liveAddressWord(core.Address{}),
						liveAddressWord(testLiveAddress(0x61)), liveAddressWord(testLiveAddress(0x62))), nil
				}
				return liveWords(liveWord(uint64(local)), liveWord(1), liveAddressWord(core.Address{}),
					liveAddressWord(testLiveAddress(0x62)), liveAddressWord(testLiveAddress(0x63))), nil
			}
			if onRamp {
				return liveWords(liveWord(uint64(local)), liveAddressWord(core.Address{}), liveWord(1),
					liveAddressWord(testLiveAddress(0x62))), nil
			}
			return liveWords(liveWord(uint64(local)), liveWord(1), liveAddressWord(core.Address{}),
				liveAddressWord(testLiveAddress(0x62)), liveWord(1)), nil
		case ccip.SelectorGetDynamicConfig:
			return nil, core.ErrCallReverted
		}
		return nil, core.ErrCallReverted
	}
}

func liveWords(words ...[]byte) []byte {
	var result []byte
	for _, word := range words {
		result = append(result, word...)
	}
	return result
}

func liveStringReturn(value string) []byte {
	result := append(liveWord(32), liveWord(uint64(len(value)))...)
	result = append(result, []byte(value)...)
	return append(result, make([]byte, (32-len(value)%32)%32)...)
}

func liveOffRampsReturn(ramps []ccip.OffRampRef) []byte {
	result := append(liveWord(32), liveWord(uint64(len(ramps)))...)
	for _, ramp := range ramps {
		result = append(result, liveWord(uint64(ramp.SourceSelector))...)
		result = append(result, liveAddressWord(ramp.Address)...)
	}
	return result
}

func liveWord(value uint64) []byte {
	word := make([]byte, 32)
	binary.BigEndian.PutUint64(word[24:], value)
	return word
}

func liveAddressWord(address core.Address) []byte {
	word := make([]byte, 32)
	copy(word[12:], address[:])
	return word
}

func testLiveAddress(last byte) core.Address {
	var result core.Address
	result[len(result)-1] = last
	return result
}

func writeLiveConfig(t *testing.T, ethereumURL, bscURL string) string {
	t.Helper()
	return writeLiveConfigContents(t, liveConfig(ethereumURL, bscURL))
}

func writeLiveConfigContents(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "live.yaml")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func liveConfigWithProviders(ethereumProviders, bscURL string) string {
	result := fmt.Sprintf(`database: {url: postgres://127.0.0.1/unused}
rpc: {maxAttempts: 1}
chains:
  - preset: ethereum-mainnet
    router: %q
    remoteSelectors: ["11344663589394136015"]
    providers:%s
`, testLiveAddress(0x11).Hex(), ethereumProviders)
	if bscURL != "" {
		result += fmt.Sprintf(`  - preset: bsc-mainnet
    router: %q
    finality: {mode: tag}
    remoteSelectors: ["5009297550715157269"]
    providers: [{name: scripted, url: %q, ratePerSecond: 1000, burst: 100, maxConcurrency: 4}]
`, testLiveAddress(0x48).Hex(), bscURL)
	}
	return result
}

func liveConfig(ethereumURL, bscURL string) string {
	var chains strings.Builder
	if ethereumURL != "" {
		fmt.Fprintf(&chains, `
  - preset: ethereum-mainnet
    router: "%s"
    remoteSelectors: ["11344663589394136015"]
    providers: [{name: scripted, url: %s, ratePerSecond: 1000, burst: 100, maxConcurrency: 4}]
`, testLiveAddress(0x11).Hex(), ethereumURL)
	}
	if bscURL != "" {
		fmt.Fprintf(&chains, `
  - preset: bsc-mainnet
    router: "%s"
    finality: {mode: tag}
    remoteSelectors: ["5009297550715157269"]
    providers: [{name: scripted, url: %s, ratePerSecond: 1000, burst: 100, maxConcurrency: 4}]
`, testLiveAddress(0x48).Hex(), bscURL)
	}
	return "database: {url: postgres://127.0.0.1/unused}\nrpc: {maxAttempts: 1}\nchains:" + chains.String()
}

func executeLiveJSON(t *testing.T, path string, extra ...string) (liveCheckReport, error) {
	t.Helper()
	var output bytes.Buffer
	app := application{stdout: &output, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: closedEnv}
	args := []string{"--config", path, "--json"}
	args = append(args, extra...)
	err := app.runLiveCheck(context.Background(), args)
	var report liveCheckReport
	if decodeErr := json.Unmarshal(output.Bytes(), &report); decodeErr != nil {
		t.Fatalf("decode report: %v\n%s", decodeErr, output.String())
	}
	return report, err
}

func executeLiveJSONWithLimits(t *testing.T, path string, limits liveCheckLimits) (liveCheckReport, error) {
	t.Helper()
	var output bytes.Buffer
	app := application{stdout: &output, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: closedEnv}
	err := app.runLiveCheckWithLimits(context.Background(), []string{"--config", path, "--json"}, limits)
	var report liveCheckReport
	if decodeErr := json.Unmarshal(output.Bytes(), &report); decodeErr != nil {
		t.Fatalf("decode report: %v\n%s", decodeErr, output.String())
	}
	return report, err
}

func TestLiveCheckHelpersKeepStableOrdering(t *testing.T) {
	values := [][2]string{{"send", "2.0"}, {"execution", "1.6"}, {"send", "1.6"}}
	slices.SortFunc(values, func(a, b [2]string) int {
		if result := strings.Compare(a[0], b[0]); result != 0 {
			return result
		}
		return strings.Compare(a[1], b[1])
	})
	want := [][2]string{{"execution", "1.6"}, {"send", "1.6"}, {"send", "2.0"}}
	if !slices.Equal(values, want) {
		t.Fatalf("order = %v", values)
	}
}
