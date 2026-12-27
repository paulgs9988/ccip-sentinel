package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/db"
	"github.com/paulgs9988/ccip-sentinel/internal/buildinfo"
	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/coord"
	"github.com/paulgs9988/ccip-sentinel/internal/lifecycle"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/store/migrate"
)

const (
	versionUsage = "Usage: sentinel version\n"
	migrateUsage = `Usage: sentinel migrate <up|status> [--database-url URL]
`
	configUsage = `Usage: sentinel config check --config FILE
`
	chainUsage = `Usage: sentinel chain <inspect|resume> --config FILE --chain NAME [--rewind-to BLOCK]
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

func (a application) runChain(_ context.Context, args []string) error {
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
	flags.Uint64("rewind-to", 0, "last block known to be final")
	if err := parseFlags(flags, args[1:], chainUsage); err != nil {
		return err
	}
	if *path == "" || *chainName == "" {
		return commandUsage(errors.New("--config and --chain are required"), chainUsage)
	}
	if action == "inspect" && flagWasSet(flags, "rewind-to") {
		return commandUsage(errors.New("--rewind-to is valid only for chain resume"), chainUsage)
	}
	configured, err := config.Load(*path, a.env)
	if err != nil {
		return err
	}
	if _, ok := configured.ChainByName(*chainName); !ok {
		return fmt.Errorf("chain %q is not configured", *chainName)
	}
	if action == "inspect" {
		return errors.New("chain inspect requires an exported ingest inspection operation")
	}
	return errors.New("chain resume requires an exported ingest resume operation")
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
