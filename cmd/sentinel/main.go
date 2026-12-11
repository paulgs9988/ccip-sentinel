package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5"

	"github.com/paulgs9988/ccip-sentinel/db"
	"github.com/paulgs9988/ccip-sentinel/internal/buildinfo"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/store/migrate"
)

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "sentinel:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: sentinel <version|migrate>")
	}
	switch args[0] {
	case "version":
		if len(args) != 1 {
			return errors.New("usage: sentinel version")
		}
		info := buildinfo.Current()
		_, err := fmt.Printf("sentinel %s (commit %s, built %s)\n", info.Version, info.Commit, info.Date)
		return err
	case "migrate":
		return runMigrate(ctx, args[1:])
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func runMigrate(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: sentinel migrate <up|status> [--database-url URL]")
	}
	flags := flag.NewFlagSet("migrate "+args[0], flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	databaseURL := flags.String("database-url", "", "PostgreSQL connection URL (defaults to DATABASE_URL)")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	if *databaseURL == "" {
		*databaseURL = os.Getenv("DATABASE_URL")
	}
	if *databaseURL == "" {
		return errors.New("database URL is required through --database-url or DATABASE_URL")
	}
	config, err := pgx.ParseConfig(*databaseURL)
	if err != nil {
		return errors.New("invalid database URL")
	}
	_, _ = fmt.Printf("database host=%s name=%s\n", config.Host, config.Database)
	pool, err := store.Open(ctx, *databaseURL, store.Options{ApplicationName: "ccip-sentinel-migrate", MaxConns: 2})
	if err != nil {
		return err
	}
	defer pool.Close()

	switch args[0] {
	case "up":
		result, err := migrate.Up(ctx, pool, db.Migrations)
		if err != nil {
			return err
		}
		_, err = fmt.Printf("applied=%d total=%d\n", result.Applied, result.Total)
		return err
	case "status":
		entries, err := migrate.Status(ctx, pool, db.Migrations)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			state := "pending"
			if entry.Applied {
				state = "applied"
			}
			if _, err := fmt.Printf("%04d_%s %s\n", entry.Version, entry.Name, state); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unknown migrate command %q", args[0])
	}
}
