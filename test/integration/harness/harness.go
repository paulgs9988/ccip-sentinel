//go:build integration

// Package harness starts the sentinel binary against isolated PostgreSQL and
// scripted JSON-RPC chains for black-box integration tests.
package harness

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip"
	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"           //nolint:depguard // The integration harness is a test-only binary driver.
	"github.com/paulgs9988/ccip-sentinel/internal/testkit/rpcserver" //nolint:depguard // The integration harness serves scripted test RPC.
)

const pollInterval = 10 * time.Millisecond

type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *safeBuffer) Write(body []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(body)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// ScriptedChain is one chain and its JSON-RPC adapter.
type ScriptedChain struct {
	Name     string
	ID       core.ChainID
	Selector core.ChainSelector
	Router   core.Address
	Ramp     core.Address
	Chain    *testkit.Chain
	Upstream *testkit.Upstream
	RPC      *rpcserver.Server
}

// Harness owns one isolated deployment and its two scripted chains.
type Harness struct {
	t testing.TB

	DB          *pgxpool.Pool
	DatabaseURL string
	Source      ScriptedChain
	Destination ScriptedChain
	ConfigPath  string
	HTTPAddress string

	clock core.Clock
	logs  safeBuffer
	mu    sync.Mutex
	cmd   *exec.Cmd
	done  chan error
}

// Peer is an additional process sharing a Harness database and scripted chains.
type Peer struct {
	t testing.TB

	ConfigPath  string
	HTTPAddress string

	clock core.Clock
	logs  safeBuffer
	cmd   *exec.Cmd
	done  chan error
}

// New constructs a two-chain deployment but does not start the binary.
func New(t testing.TB) *Harness {
	t.Helper()
	pool, databaseURL := testkit.NewDBURL(t)
	source := newScriptedChain(t, "source", 71001, 710001, address(1), address(2), true)
	destination := newScriptedChain(t, "destination", 71002, 710002, address(3), address(4), false)
	address := reserveAddress(t)
	directory := t.TempDir()
	configPath := filepath.Join(directory, "sentinel.yaml")
	h := &Harness{
		t: t, DB: pool, DatabaseURL: databaseURL, Source: source, Destination: destination,
		ConfigPath: configPath, HTTPAddress: address, clock: core.SystemClock{},
	}
	h.writeConfig(h.ConfigPath, h.HTTPAddress)
	t.Cleanup(func() {
		h.mu.Lock()
		command := h.cmd
		h.mu.Unlock()
		if command != nil && command.Process != nil {
			_ = command.Process.Kill()
		}
	})
	return h
}

// StartPeer starts another process against the same database and chains.
func (h *Harness) StartPeer(roles string, extraArgs ...string) *Peer {
	h.t.Helper()
	peer := &Peer{
		t: h.t, ConfigPath: filepath.Join(h.t.TempDir(), "sentinel.yaml"),
		HTTPAddress: reserveAddress(h.t), clock: core.SystemClock{},
	}
	h.writeConfig(peer.ConfigPath, peer.HTTPAddress)
	binaryPath := os.Getenv("SENTINEL_BIN")
	if binaryPath == "" {
		h.t.Fatal("SENTINEL_BIN is required")
	}
	arguments := []string{"run", "--config", peer.ConfigPath, "--roles", roles}
	arguments = append(arguments, extraArgs...)
	peer.cmd = exec.CommandContext(context.Background(), binaryPath, arguments...) // #nosec G204 G702 -- the test runner supplies SENTINEL_BIN.
	peer.cmd.Env = append(os.Environ(), "SENTINEL_DATABASE_URL="+h.DatabaseURL)
	peer.cmd.Stdout = &peer.logs
	peer.cmd.Stderr = &peer.logs
	if err := peer.cmd.Start(); err != nil {
		h.t.Fatalf("start peer sentinel: %v", err)
	}
	peer.done = make(chan error, 1)
	go func() { peer.done <- peer.cmd.Wait() }()
	h.t.Cleanup(func() {
		if peer.cmd != nil && peer.cmd.Process != nil {
			_ = peer.cmd.Process.Kill()
		}
	})
	return peer
}

func newScriptedChain(
	t testing.TB,
	name string,
	id core.ChainID,
	selector core.ChainSelector,
	router core.Address,
	ramp core.Address,
	onRamp bool,
) ScriptedChain {
	t.Helper()
	chain := testkit.NewChain(t, id, testkit.WithSeed(name), testkit.WithBlockTime(time.Second))
	installContracts(chain, selector, router, ramp, onRamp)
	upstream := chain.Client()
	server := rpcserver.New(t, upstream, rpcserver.WithBlockTimestamps())
	return ScriptedChain{
		Name: name, ID: id, Selector: selector, Router: router, Ramp: ramp,
		Chain: chain, Upstream: upstream, RPC: server,
	}
}

func installContracts(
	chain *testkit.Chain,
	selector core.ChainSelector,
	router core.Address,
	ramp core.Address,
	onRamp bool,
) {
	chain.HandleCall(router, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch callSelector(data) {
		case ccip.SelectorTypeAndVersion:
			return abiString("Router 1.0.0"), nil
		case ccip.SelectorGetOffRamps:
			return abiWords(abiUint(32), abiUint(0)), nil
		case ccip.SelectorGetOnRamp, ccip.SelectorGetArmProxy:
			return abiZeroAddress(), nil
		default:
			return nil, core.ErrCallReverted
		}
	})
	chain.HandleCall(ramp, func(_ context.Context, data []byte, _ core.BlockRef) ([]byte, error) {
		switch callSelector(data) {
		case ccip.SelectorTypeAndVersion:
			if onRamp {
				return abiString("OnRamp 2.0.0"), nil
			}
			return abiString("OffRamp 2.0.0"), nil
		case ccip.SelectorGetStaticConfig:
			return abiStatic(selector, onRamp), nil
		default:
			return nil, core.ErrCallReverted
		}
	})
}

// Start starts a fresh process. Roles is a comma-separated run role list.
func (h *Harness) Start(roles string, extraArgs ...string) {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cmd != nil {
		h.t.Fatal("sentinel process is already running")
	}
	binaryPath := os.Getenv("SENTINEL_BIN")
	if binaryPath == "" {
		h.t.Fatal("SENTINEL_BIN is required")
	}
	arguments := []string{"run", "--config", h.ConfigPath, "--roles", roles}
	arguments = append(arguments, extraArgs...)
	command := exec.CommandContext(context.Background(), binaryPath, arguments...) // #nosec G204 G702 -- the test runner supplies SENTINEL_BIN.
	command.Env = append(os.Environ(), "SENTINEL_DATABASE_URL="+h.DatabaseURL)
	command.Stdout = &h.logs
	command.Stderr = &h.logs
	if err := command.Start(); err != nil {
		h.t.Fatalf("start sentinel: %v", err)
	}
	done := make(chan error, 1)
	h.cmd, h.done = command, done
	go func() { done <- command.Wait() }()
}

// WaitReady polls /readyz until it returns 200 or ctx ends.
func (h *Harness) WaitReady(ctx context.Context) error {
	return h.Poll(ctx, "/readyz", func(status int, _ []byte) bool { return status == http.StatusOK })
}

// Poll repeatedly fetches path until accept returns true or ctx ends.
func (h *Harness) Poll(ctx context.Context, path string, accept func(int, []byte) bool) error {
	return poll(ctx, h.URL(path), h.clock, accept)
}

func poll(ctx context.Context, url string, clock core.Clock, accept func(int, []byte) bool) error {
	client := &http.Client{Transport: &http.Transport{Proxy: nil}}
	defer client.CloseIdleConnections()
	var lastStatus int
	var lastBody []byte
	for {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		response, err := client.Do(request)
		if err == nil {
			lastStatus = response.StatusCode
			lastBody, _ = io.ReadAll(io.LimitReader(response.Body, 1<<20))
			_ = response.Body.Close()
			if accept(lastStatus, lastBody) {
				return nil
			}
		}
		if err := clock.Sleep(ctx, pollInterval); err != nil {
			return fmt.Errorf("poll %s: last status %d body %q: %w", url, lastStatus, lastBody, err)
		}
	}
}

// GetJSON fetches one endpoint and decodes its JSON response.
func (h *Harness) GetJSON(ctx context.Context, path string, target any) (int, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, h.URL(path), nil)
	if err != nil {
		return 0, err
	}
	transport := &http.Transport{Proxy: nil}
	client := &http.Client{Transport: transport}
	defer transport.CloseIdleConnections()
	response, err := client.Do(request)
	if err != nil {
		return 0, err
	}
	defer func() { _ = response.Body.Close() }()
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(target); err != nil {
		return response.StatusCode, err
	}
	return response.StatusCode, nil
}

// Stop sends signal and waits for the process to exit.
func (h *Harness) Stop(ctx context.Context, signal os.Signal) error {
	h.mu.Lock()
	command, done := h.cmd, h.done
	h.mu.Unlock()
	if command == nil || command.Process == nil {
		return errors.New("sentinel process is not running")
	}
	if err := command.Process.Signal(signal); err != nil {
		return err
	}
	select {
	case err := <-done:
		h.clearProcess(command)
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Kill terminates the process without graceful shutdown and waits for it.
func (h *Harness) Kill(ctx context.Context) error {
	h.mu.Lock()
	command, done := h.cmd, h.done
	h.mu.Unlock()
	if command == nil || command.Process == nil {
		return errors.New("sentinel process is not running")
	}
	if err := command.Process.Kill(); err != nil {
		return err
	}
	select {
	case waitErr := <-done:
		_ = waitErr
		h.clearProcess(command)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *Harness) clearProcess(command *exec.Cmd) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cmd == command {
		h.cmd, h.done = nil, nil
	}
}

// Logs returns all process output collected so far.
func (h *Harness) Logs() string { return h.logs.String() }

// URL resolves an HTTP path against the process listener.
func (h *Harness) URL(path string) string { return "http://" + h.HTTPAddress + path }

// WaitReady polls the peer's readiness endpoint.
func (p *Peer) WaitReady(ctx context.Context) error {
	return p.Poll(ctx, "/readyz", func(status int, _ []byte) bool { return status == http.StatusOK })
}

// Poll repeatedly fetches a peer endpoint until accept returns true.
func (p *Peer) Poll(ctx context.Context, path string, accept func(int, []byte) bool) error {
	return poll(ctx, p.URL(path), p.clock, accept)
}

// Stop sends signal and waits for the peer process to exit.
func (p *Peer) Stop(ctx context.Context, signal os.Signal) error {
	if p.cmd == nil || p.cmd.Process == nil {
		return errors.New("peer sentinel process is not running")
	}
	if err := p.cmd.Process.Signal(signal); err != nil {
		return err
	}
	select {
	case err := <-p.done:
		p.cmd, p.done = nil, nil
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Logs returns all peer output collected so far.
func (p *Peer) Logs() string { return p.logs.String() }

// URL resolves an HTTP path against the peer listener.
func (p *Peer) URL(path string) string { return "http://" + p.HTTPAddress + path }

// GenerateHistory creates a connected 2.0 send and successful execution.
func (h *Harness) GenerateHistory(seed uint64) (synth.History, error) {
	return synth.GenerateHistory(seed, synth.HistoryConfig{
		Config: synth.Config{
			SourceChain: h.Source.ID, DestinationChain: h.Destination.ID,
			SourceSelector: h.Source.Selector, DestinationSelector: h.Destination.Selector,
			OnRamp: h.Source.Ramp, OffRamp: h.Destination.Ramp,
		},
		Version: core.Version20, IncludeSuccess: true,
	})
}

// MineSend appends the send and optionally moves the finalized tag over it.
func (h *Harness) MineSend(history synth.History, finalized bool) {
	h.t.Helper()
	h.Source.Chain.MineBlock(logSpec(history.Send.Log, "send"))
	if finalized {
		h.Source.Chain.SetFinalized(h.Source.Chain.Head().Number)
	}
}

// MineHistory creates one 2.0 send and successful execution on the two chains.
func (h *Harness) MineHistory(seed uint64, includeExecution bool) (synth.History, error) {
	history, err := h.GenerateHistory(seed)
	if err != nil {
		return synth.History{}, err
	}
	h.MineSend(history, true)
	if includeExecution {
		execution := history.Executions[len(history.Executions)-1]
		h.Destination.Chain.MineBlock(logSpec(execution.Log, "execution"))
		h.Destination.Chain.SetFinalized(h.Destination.Chain.Head().Number)
	}
	return history, nil
}

// MineExecution appends the successful execution from an existing history.
func (h *Harness) MineExecution(history synth.History) {
	h.t.Helper()
	execution := history.Executions[len(history.Executions)-1]
	h.Destination.Chain.MineBlock(logSpec(execution.Log, "execution"))
	h.Destination.Chain.SetFinalized(h.Destination.Chain.Head().Number)
}

func logSpec(log core.Log, transaction string) testkit.LogSpec {
	return testkit.LogSpec{
		Address: log.Address, Topics: log.Topics, Data: log.Data, Tx: transaction,
	}
}

func (h *Harness) writeConfig(path, httpAddress string) {
	h.t.Helper()
	contents := fmt.Sprintf(`database:
  urlEnv: SENTINEL_DATABASE_URL
  maxConns: 12
http:
  listen: %s
log: {level: debug, format: json}
rpc:
  timeout: 500ms
  maxAttempts: 2
  baseBackoff: 5ms
  maxBackoff: 20ms
  ratePerSecond: 1000
  burst: 1000
  maxConcurrency: 16
  probeInterval: 20ms
  statusWindow: 1s
coord:
  leaseTTL: 1s
  standbyInterval: 20ms
  txStatementTimeout: 500ms
  outboxVisibility: 2s
  deliveryTimeout: 500ms
maintenance:
  retentionInterval: 1h
registry:
  refreshInterval: 1h
  statusInterval: 1h
lifecycle:
  maxObservationGap: 1s
alert:
  evaluateInterval: 1s
  delayedAfter: 1m
  stalledAfter: 2m
  delayedLookback: 3m
  failedAfter: 1m
  failedLookback: 3m
  commitExecutionBudget: 1m
  commitLookback: 3m
api:
  queryTimeout: 1s
  streamCoalesce: 20ms
chains:
  - name: %s
    chainId: %d
    selector: %q
    networkType: local
    dataSource: simulated
    finality: {mode: tag, safeTag: true}
    router: %q
    pollInterval: 20ms
    liveLagBlocks: 2
    headStallAfter: 0s
    expectedFinality: 1s
    start: {block: 0}
    extraContracts:
      - {address: %q, role: onramp, family: "2.0", remoteSelector: %q}
    providers:
      - {name: scripted, url: %s}
  - name: %s
    chainId: %d
    selector: %q
    networkType: local
    dataSource: simulated
    finality: {mode: tag, safeTag: true}
    router: %q
    pollInterval: 20ms
    liveLagBlocks: 2
    headStallAfter: 0s
    expectedFinality: 1s
    start: {block: 0}
    extraContracts:
      - {address: %q, role: offramp, family: "2.0", remoteSelector: %q}
    providers:
      - {name: scripted, url: %s}
`, httpAddress,
		h.Source.Name, h.Source.ID, h.Source.Selector.String(), h.Source.Router.Hex(),
		h.Source.Ramp.Hex(), h.Destination.Selector.String(), h.Source.RPC.URL(),
		h.Destination.Name, h.Destination.ID, h.Destination.Selector.String(), h.Destination.Router.Hex(),
		h.Destination.Ramp.Hex(), h.Source.Selector.String(), h.Destination.RPC.URL())
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		h.t.Fatalf("write configuration: %v", err)
	}
}

func reserveAddress(t testing.TB) string {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve HTTP address: %v", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("release HTTP address: %v", err)
	}
	return address
}

func address(value byte) core.Address {
	var result core.Address
	result[len(result)-1] = value
	return result
}

func callSelector(data []byte) uint32 {
	if len(data) < 4 {
		return 0
	}
	return binary.BigEndian.Uint32(data[:4])
}

func abiUint(value uint64) []byte {
	word := make([]byte, 32)
	binary.BigEndian.PutUint64(word[24:], value)
	return word
}

func abiZeroAddress() []byte { return make([]byte, 32) }

func abiWords(words ...[]byte) []byte {
	var result []byte
	for _, word := range words {
		result = append(result, word...)
	}
	return result
}

func abiString(value string) []byte {
	padded := (len(value) + 31) &^ 31
	result := make([]byte, 64+padded)
	copy(result, abiUint(32))
	copy(result[32:], abiUint(uint64(len(value)))) // #nosec G115 -- bounded by the allocated byte slice.
	copy(result[64:], value)
	return result
}

func abiStatic(selector core.ChainSelector, onRamp bool) []byte {
	if onRamp {
		return abiWords(abiUint(uint64(selector)), abiZeroAddress(), abiUint(1), abiZeroAddress())
	}
	return abiWords(abiUint(uint64(selector)), abiUint(1), abiZeroAddress(), abiZeroAddress(), abiUint(1))
}

// TermSignal is the graceful process signal used by boot tests.
var TermSignal os.Signal = syscall.SIGTERM
