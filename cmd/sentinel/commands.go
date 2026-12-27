package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/db"
	"github.com/paulgs9988/ccip-sentinel/internal/buildinfo"
	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/coord"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/ingest"
	"github.com/paulgs9988/ccip-sentinel/internal/lifecycle"
	"github.com/paulgs9988/ccip-sentinel/internal/rpc"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/store/migrate"
)

type resumeChainFunc func(
	context.Context,
	*pgxpool.Pool,
	core.ChainID,
	*uint64,
	core.LeaseManager,
	core.BlockWindowWriter,
	core.IncidentStore,
	core.LogSink,
	core.ChainClient,
	core.Clock,
	prometheus.Registerer,
) error

type decimalBlockFlag struct{ value uint64 }

func (f *decimalBlockFlag) String() string { return strconv.FormatUint(f.value, 10) }

func (f *decimalBlockFlag) Set(value string) error {
	if value == "" {
		return errors.New("block must contain decimal digits")
	}
	for _, character := range value {
		if character < '0' || character > '9' {
			return errors.New("block must contain decimal digits")
		}
	}
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return fmt.Errorf("block must be an unsigned decimal integer: %w", err)
	}
	f.value = parsed
	return nil
}

const (
	versionUsage = "Usage: sentinel version\n"
	migrateUsage = `Usage: sentinel migrate <up|status> [--database-url URL]
`
	configUsage = `Usage: sentinel config check --config FILE
`
	chainUsage = `Usage:
  sentinel chain inspect --config FILE --chain NAME [--provider NAME]
  sentinel chain resume --config FILE --chain NAME [--provider NAME] [--rewind-to BLOCK]
`
	decodeUsage = `Usage: sentinel decode retry --config FILE --chain NAME
`
	liveCheckUsage = `Usage: sentinel live-check --config FILE [--blocks N] [--json]

Reads only: no database is opened and no state is written. The command stops after
five minutes and permits at most 1024 JSON-RPC calls per chain, including every
attempt allowed by rpc.maxAttempts. With the example's four attempts, the call
bound covers 256 logical calls; 1024 calls at 5 requests/second take 3m25s, leaving
time for backoff inside the deadline. The short read permits at most 32 log-range
reads. Reaching a bound is reported. An incomplete short read fails the chain and
lists the block ranges not examined.
A provider reporting another chain id fails its chain; an unreachable provider does
not when another configured provider matches.
`
)

func (a application) runVersion(args []string) error {
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		return &helpRequest{usage: versionUsage}
	}
	if len(args) != 0 {
		return commandUsage(errors.New("version takes no arguments"), versionUsage)
	}
	info := buildinfo.Current()
	_, err := fmt.Fprintf(a.stdout, "sentinel %s (commit %s, built %s)\n", info.Version, info.Commit, info.Date)
	return err
}

func (a application) runMigrate(ctx context.Context, args []string) error {
	if len(args) == 1 && isHelpFlag(args[0]) {
		return &helpRequest{usage: migrateUsage}
	}
	if len(args) == 0 {
		return commandUsage(errors.New("a migrate command is required"), migrateUsage)
	}
	action := args[0]
	if action != "up" && action != "status" {
		return commandUsage(fmt.Errorf("unknown migrate command %q", action), migrateUsage)
	}
	flags := newFlagSet("migrate " + action)
	databaseURL := flags.String("database-url", "", "PostgreSQL connection URL")
	if err := parseFlags(flags, args[1:], migrateUsage); err != nil {
		return err
	}
	if *databaseURL == "" {
		if value, ok := a.env("DATABASE_URL"); ok {
			*databaseURL = value
		}
	}
	if *databaseURL == "" {
		return errors.New("database URL is required through --database-url or DATABASE_URL")
	}
	parsed, err := pgx.ParseConfig(*databaseURL)
	if err != nil {
		return errors.New("invalid database URL")
	}
	_, _ = fmt.Fprintf(a.stdout, "database host=%s name=%s\n", parsed.Host, parsed.Database)
	pool, err := store.Open(ctx, *databaseURL, store.Options{
		ApplicationName: "ccip-sentinel-migrate", MaxConns: 2,
	})
	if err != nil {
		return err
	}
	defer pool.Close()
	if action == "up" {
		result, err := migrate.Up(ctx, pool, db.Migrations)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(a.stdout, "applied=%d total=%d\n", result.Applied, result.Total)
		return err
	}
	entries, err := migrate.Status(ctx, pool, db.Migrations)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		state := "pending"
		if entry.Applied {
			state = "applied"
		}
		if _, err := fmt.Fprintf(a.stdout, "%04d_%s %s\n", entry.Version, entry.Name, state); err != nil {
			return err
		}
	}
	return nil
}

func (a application) runConfig(args []string) error {
	if len(args) == 1 && isHelpFlag(args[0]) {
		return &helpRequest{usage: configUsage}
	}
	if len(args) == 0 || args[0] != "check" {
		if len(args) == 0 {
			return commandUsage(errors.New("a config command is required"), configUsage)
		}
		return commandUsage(fmt.Errorf("unknown config command %q", args[0]), configUsage)
	}
	flags := newFlagSet("config check")
	path := flags.String("config", "", "configuration file")
	if err := parseFlags(flags, args[1:], configUsage); err != nil {
		return err
	}
	if *path == "" {
		return commandUsage(errors.New("--config is required"), configUsage)
	}
	configured, err := config.Load(*path, a.env)
	if err != nil {
		return err
	}
	_, err = a.stdout.Write(configured.Effective())
	return err
}

func (a application) runChain(ctx context.Context, args []string) error {
	if len(args) == 1 && isHelpFlag(args[0]) {
		return &helpRequest{usage: chainUsage}
	}
	if len(args) == 0 {
		return commandUsage(errors.New("a chain command is required"), chainUsage)
	}
	action := args[0]
	if action != "inspect" && action != "resume" {
		return commandUsage(fmt.Errorf("unknown chain command %q", action), chainUsage)
	}
	flags := newFlagSet("chain " + action)
	path := flags.String("config", "", "configuration file")
	chainName := flags.String("chain", "", "configured chain name")
	providerName := flags.String("provider", "", "configured provider name")
	var rewindTo decimalBlockFlag
	flags.Var(&rewindTo, "rewind-to", "last block known to be final")
	if err := parseFlags(flags, args[1:], chainUsage); err != nil {
		return err
	}
	if *path == "" || *chainName == "" {
		return commandUsage(errors.New("--config and --chain are required"), chainUsage)
	}
	if action == "inspect" && flagWasSet(flags, "rewind-to") {
		return commandUsage(errors.New("--rewind-to is valid only for chain resume"), chainUsage)
	}
	if flagWasSet(flags, "provider") && *providerName == "" {
		return commandUsage(errors.New("--provider must not be empty"), chainUsage)
	}
	configured, err := config.Load(*path, a.env)
	if err != nil {
		if action == "resume" {
			return resumeCommandError("", err, false)
		}
		return err
	}
	selected, ok := configured.ChainByName(*chainName)
	if !ok {
		err = fmt.Errorf("chain %q is not configured", *chainName)
		if action == "resume" {
			return resumeCommandError(*chainName, err, false)
		}
		return err
	}
	providers, err := configured.Providers(selected.Selector)
	if err != nil {
		if action == "resume" {
			return resumeCommandError(selected.Name, err, false)
		}
		return err
	}
	provider, available, ok := selectOperatorProvider(providers, *providerName)
	if !ok {
		err = fmt.Errorf("provider %q is not configured for chain %q; available providers: %s",
			*providerName, selected.Name, strings.Join(available, ", "))
		if action == "resume" {
			return resumeCommandError(selected.Name, err, false)
		}
		return err
	}
	pool, _, err := openConfiguredDatabase(ctx, configured, "ccip-sentinel-chain-"+action)
	if err != nil {
		if action == "resume" {
			return resumeCommandError(selected.Name, err, false)
		}
		return err
	}
	defer pool.Close()
	metrics := newSharedRegistry()
	if action == "inspect" {
		client, closeClient, err := a.newOperatorProvider(ctx, configured, selected, provider, metrics)
		if err != nil {
			return err
		}
		defer closeClient()
		result, err := ingest.InspectChain(
			ctx, pool, selected.ChainID, client, configured.Chain.WalkBatchSize,
		)
		if err != nil {
			return err
		}
		return a.printInspection(selected.Name, result)
	}
	logger, err := configuredLogger(configured.Log, ioDiscard{})
	if err != nil {
		return resumeCommandError(selected.Name, err, false)
	}
	runtime, err := a.newIngestionRuntime(configured, pool, metrics, logger)
	if err != nil {
		return resumeCommandError(selected.Name, err, false)
	}
	var client core.ChainClient
	closeClient := func() {}
	var rewind *uint64
	var rewindCursor uint64
	if flagWasSet(flags, "rewind-to") {
		rewind = &rewindTo.value
		var fromBlock uint64
		if err := pool.QueryRow(ctx, `SELECT from_block FROM ingest_cursors
		WHERE chain_id = $1 AND stream = 'live'`, selected.ChainID).Scan(&fromBlock); err != nil {
			return resumeCommandError(selected.Name, store.Classify(err), false)
		}
		rewindCursor = max(*rewind+1, fromBlock)
		client, closeClient, err = a.newOperatorProvider(ctx, configured, selected, provider, metrics)
		if err != nil {
			return resumeCommandError(selected.Name, err, false)
		}
	}
	defer closeClient()
	resume := a.resumeChain
	if resume == nil {
		resume = ingest.ResumeChain
	}
	err = resume(
		ctx, pool, selected.ChainID, rewind, runtime.shared.leases, runtime.window,
		runtime.shared.incidents, runtime.sink, client, a.clock, metrics,
	)
	if err != nil {
		return resumeCommandError(selected.Name, err, ingest.ResumeOutcomeUnknown(err))
	}
	if rewind == nil {
		_, err = fmt.Fprintf(a.stdout, "chain=%s stream=live resumed\n", selected.Name)
		return err
	}
	_, err = fmt.Fprintf(a.stdout,
		"chain=%s stream=live rewound_to=%d cursor_next_block=%d resumed\n",
		selected.Name, *rewind, rewindCursor)
	return err
}

func resumeCommandError(chainName string, err error, outcomeUnknown bool) error {
	command := "chain resume failed"
	if chainName != "" {
		command = "chain " + chainName + " live stream resume failed"
	}
	if core.KindOf(err) == core.KindInvalidRequest {
		command = strings.TrimSuffix(command, " failed") + " refused"
	}
	if outcomeUnknown {
		return fmt.Errorf("%s: %s; outcome is not known; the change is made in one transaction and was therefore made in full or not at all; check the chain's status before running the command again",
			command, oneLine(err))
	}
	return fmt.Errorf("%s: %s; nothing was changed", command, oneLine(err))
}

func selectOperatorProvider(
	providers []rpc.ProviderConfig,
	name string,
) (rpc.ProviderConfig, []string, bool) {
	names := make([]string, 0, len(providers))
	for _, provider := range providers {
		names = append(names, provider.Name)
		if name != "" && provider.Name == name {
			return provider, names, true
		}
	}
	if name == "" && len(providers) != 0 {
		return providers[0], names, true
	}
	return rpc.ProviderConfig{}, names, false
}

func (a application) newOperatorProvider(
	ctx context.Context,
	configured *config.Config,
	chain config.ChainConfig,
	provider rpc.ProviderConfig,
	metrics prometheus.Registerer,
) (core.ChainClient, func(), error) {
	transport := newProviderTransport(1)
	providerPool, err := a.newConfiguredProviderPool(
		configured, chain, []rpc.ProviderConfig{provider}, &http.Client{Transport: transport}, metrics,
	)
	if err != nil {
		transport.CloseIdleConnections()
		return nil, nil, err
	}
	client, release, err := providerPool.Pin(ctx)
	if err != nil {
		transport.CloseIdleConnections()
		return nil, nil, err
	}
	return client, func() {
		release()
		transport.CloseIdleConnections()
	}, nil
}

func (a application) printInspection(
	chainName string,
	result ingest.InspectResult,
) error {
	if _, err := fmt.Fprintf(a.stdout, "chain=%s\nprovider=%s\nstate=%s\n",
		chainName, result.Provider, result.State); err != nil {
		return err
	}
	if result.RecordedFinalized == nil {
		if _, err := fmt.Fprintln(a.stdout, "recorded_finalized_block=none"); err != nil {
			return err
		}
	} else if _, err := fmt.Fprintf(a.stdout, "recorded_finalized_block=%d\n",
		result.RecordedFinalized.Number); err != nil {
		return err
	}
	if result.Agreement != nil {
		if _, err := fmt.Fprintf(a.stdout, "agreement_block=%d\nagreement_hash=%s\n",
			result.Agreement.Number, result.Agreement.Hash.Hex()); err != nil {
			return err
		}
	}
	if result.FirstMismatch != nil {
		if _, err := fmt.Fprintf(a.stdout, "mismatch_block=%d\nmismatch_stored_hash=%s\n",
			result.FirstMismatch.Number, result.FirstMismatch.Hash.Hex()); err != nil {
			return err
		}
	}
	if result.State == ingest.InspectUndetermined {
		if _, err := fmt.Fprintf(a.stdout, "reason=%s\n", oneLine(errors.New(result.Reason))); err != nil {
			return err
		}
	}
	if result.Agreement == nil || result.RecordedFinalized == nil {
		_, err := fmt.Fprintln(a.stdout, "The available evidence supports no conclusion and no --rewind-to block.")
		return err
	}
	if result.Agreement.Number < result.RecordedFinalized.Number {
		_, err := fmt.Fprintf(a.stdout, "Evidence supports --rewind-to %d.\n", result.Agreement.Number)
		return err
	}
	_, err := fmt.Fprintln(a.stdout, "Evidence supports resume without a rewind.")
	return err
}

func (a application) runDecode(ctx context.Context, args []string) error {
	if len(args) == 1 && isHelpFlag(args[0]) {
		return &helpRequest{usage: decodeUsage}
	}
	if len(args) == 0 || args[0] != "retry" {
		if len(args) == 0 {
			return commandUsage(errors.New("a decode command is required"), decodeUsage)
		}
		return commandUsage(fmt.Errorf("unknown decode command %q", args[0]), decodeUsage)
	}
	flags := newFlagSet("decode retry")
	path := flags.String("config", "", "configuration file")
	chainName := flags.String("chain", "", "configured chain name")
	if err := parseFlags(flags, args[1:], decodeUsage); err != nil {
		return err
	}
	if *path == "" || *chainName == "" {
		return commandUsage(errors.New("--config and --chain are required"), decodeUsage)
	}
	configured, err := config.Load(*path, a.env)
	if err != nil {
		return err
	}
	selected, ok := configured.ChainByName(*chainName)
	if !ok {
		return fmt.Errorf("chain %q is not configured", *chainName)
	}
	pool, _, err := openConfiguredDatabase(ctx, configured, "ccip-sentinel-decode-retry")
	if err != nil {
		return err
	}
	defer pool.Close()
	coordConfig := configured.Coord()
	leases, err := coord.NewLeases(pool, a.clock, coordConfig, prometheus.NewRegistry())
	if err != nil {
		return err
	}
	marked := 0
	err = store.InTx(ctx, pool, func(tx pgx.Tx) error {
		if err := leases.Revoke(ctx, tx, "ingest/"+selected.ChainID.String(), a.clock.Now()); err != nil {
			return err
		}
		var retryErr error
		marked, retryErr = lifecycle.RequestRetry(ctx, tx, selected.ChainID)
		return retryErr
	})
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(a.stdout, "chain=%s marked=%d\n", selected.Name, marked)
	return err
}

func newFlagSet(name string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(ioDiscard{})
	return flags
}

func parseFlags(flags *flag.FlagSet, args []string, usage string) error {
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return &helpRequest{usage: usage}
		}
		return commandUsage(err, usage)
	}
	if flags.NArg() != 0 {
		return commandUsage(fmt.Errorf("unexpected positional argument %q", strings.Join(flags.Args(), " ")), usage)
	}
	return nil
}

func flagWasSet(flags *flag.FlagSet, name string) bool {
	found := false
	flags.Visit(func(value *flag.Flag) { found = found || value.Name == name })
	return found
}

func isHelpFlag(value string) bool { return value == "-h" || value == "--help" }

type ioDiscard struct{}

func (ioDiscard) Write(body []byte) (int, error) { return len(body), nil }

func init() {
	// Keep command-only package logs behind the configured logger in run.
	slog.SetDefault(slog.New(slog.NewTextHandler(ioDiscard{}, nil)))
}
