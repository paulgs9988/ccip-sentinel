package testkit

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulgs9988/ccip-sentinel/db"
	"github.com/paulgs9988/ccip-sentinel/internal/store/migrate"
)

func TestNewDBParallelClonesAreDistinctAndMigrated(t *testing.T) {
	var mu sync.Mutex
	var names []string
	t.Run("parallel", func(t *testing.T) {
		for _, name := range []string{"one", "two"} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				pool, url := NewDBURL(t)
				if pool.Config().MaxConns > 4 {
					t.Fatalf("clone pool MaxConns = %d", pool.Config().MaxConns)
				}
				var migrated bool
				if err := pool.QueryRow(context.Background(), `SELECT to_regclass('public.schema_migrations') IS NOT NULL`).Scan(&migrated); err != nil {
					t.Fatal(err)
				}
				if !migrated {
					t.Fatal("schema_migrations is absent")
				}
				byURL, err := pgxpool.New(context.Background(), url)
				if err != nil {
					t.Fatal(err)
				}
				if err := byURL.Ping(context.Background()); err != nil {
					byURL.Close()
					t.Fatal(err)
				}
				var connectedName string
				if err := byURL.QueryRow(context.Background(), `SELECT current_database()`).Scan(&connectedName); err != nil {
					byURL.Close()
					t.Fatal(err)
				}
				byURL.Close()
				if connectedName != pool.Config().ConnConfig.Database {
					t.Fatalf("returned URL connected to %q, clone is %q", connectedName, pool.Config().ConnConfig.Database)
				}
				mu.Lock()
				names = append(names, pool.Config().ConnConfig.Database)
				mu.Unlock()
			})
		}
	})
	if len(names) != 2 || names[0] == names[1] {
		t.Fatalf("database names = %v", names)
	}
}

func TestNewDBTemplateIsReused(t *testing.T) {
	first := NewDB(t)
	_ = first
	admin := testAdminPool(t)
	template, err := templateDatabaseName(migrate.Hash(db.Migrations))
	if err != nil {
		t.Fatal(err)
	}
	var before uint32
	if err := admin.QueryRow(context.Background(), `SELECT oid FROM pg_database WHERE datname=$1`, template).Scan(&before); err != nil {
		t.Fatal(err)
	}
	second := NewDB(t)
	_ = second
	var after uint32
	if err := admin.QueryRow(context.Background(), `SELECT oid FROM pg_database WHERE datname=$1`, template).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatalf("template oid changed from %d to %d", before, after)
	}
}

func TestNewDBDroppedAfterCleanup(t *testing.T) {
	var name string
	t.Run("clone", func(t *testing.T) {
		pool := NewDB(t)
		name = pool.Config().ConnConfig.Database
	})
	admin := testAdminPool(t)
	var exists bool
	if err := admin.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname=$1)`, name).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatalf("database %s still exists after cleanup", name)
	}
}

func TestNewDBSixteenConcurrentClones(t *testing.T) {
	const count = 16
	var mu sync.Mutex
	var names []string
	t.Run("parallel", func(t *testing.T) {
		for index := range count {
			t.Run(fmt.Sprintf("clone-%02d", index), func(t *testing.T) {
				t.Parallel()
				pool := NewDB(t)
				mu.Lock()
				names = append(names, pool.Config().ConnConfig.Database)
				mu.Unlock()
			})
		}
	})
	seen := make(map[string]bool)
	for _, name := range names {
		if seen[name] {
			t.Fatalf("duplicate database name %s", name)
		}
		seen[name] = true
	}
	if len(seen) != count {
		t.Fatalf("created %d databases, want %d", len(seen), count)
	}
}

func TestNewDBRebuildsInterruptedTemplate(t *testing.T) {
	baseURL := testDatabaseURL()
	admin, err := pgx.Connect(context.Background(), baseURL)
	if err != nil {
		handleDatabaseConnectError(t, "connect to test PostgreSQL", err)
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	token, err := randomDatabaseName()
	if err != nil {
		t.Fatal(err)
	}
	name := "sentinel_tmpl_interrupted_" + token[len("sentinel_t_"):]
	temporary := name + templateBuildingSuffix
	if _, err := admin.Exec(context.Background(), "CREATE DATABASE "+identifier(temporary)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+identifier(name)+" WITH (FORCE)")
		_, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+identifier(temporary)+" WITH (FORCE)")
	})
	if err := ensureTemplate(context.Background(), admin, baseURL, name); err != nil {
		t.Fatal(err)
	}
	finalExists, err := databaseExists(context.Background(), admin, name)
	if err != nil {
		t.Fatal(err)
	}
	temporaryExists, err := databaseExists(context.Background(), admin, temporary)
	if err != nil {
		t.Fatal(err)
	}
	if !finalExists || temporaryExists {
		t.Fatalf("published=%t interrupted=%t", finalExists, temporaryExists)
	}
	templateURL, err := databaseURL(baseURL, name)
	if err != nil {
		t.Fatal(err)
	}
	template, err := pgxpool.New(context.Background(), templateURL)
	if err != nil {
		t.Fatal(err)
	}
	var migrated bool
	if err := template.QueryRow(context.Background(), `SELECT to_regclass('public.schema_migrations') IS NOT NULL`).Scan(&migrated); err != nil {
		template.Close()
		t.Fatal(err)
	}
	template.Close()
	if !migrated {
		t.Fatal("published template was not migrated")
	}
}

func TestSeedChainDefaults(t *testing.T) {
	pool := NewDB(t)
	seed := SeedChain(t, pool, ChainSeed{})
	var count int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM chains WHERE chain_id=$1 AND selector=$2::numeric AND enabled`, seed.ChainID, seed.Selector.String()).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("seeded rows = %d", count)
	}
}

func TestTemplateNameRejectsMissingMigrationHash(t *testing.T) {
	if _, err := templateDatabaseName(""); err == nil {
		t.Fatal("empty migration hash produced a template name")
	}
}

func TestTemplateNameIncludesKitVersion(t *testing.T) {
	name, err := templateDatabaseName("0123456789abcdefextra")
	if err != nil {
		t.Fatal(err)
	}
	if name != "sentinel_tmpl_v2_0123456789abcdef" {
		t.Fatalf("template name = %q", name)
	}
}

func TestNewDBURLDropsDatabaseQueryParameters(t *testing.T) {
	for _, parameter := range []string{"dbname", "database"} {
		t.Run(parameter, func(t *testing.T) {
			base, err := url.Parse(testDatabaseURL())
			if err != nil {
				t.Fatal(err)
			}
			query := base.Query()
			query.Set(parameter, base.Path[1:])
			base.RawQuery = query.Encode()
			t.Setenv("SENTINEL_TEST_DATABASE_URL", base.String())
			pool, cloneURL := NewDBURL(t)
			parsedClone, err := url.Parse(cloneURL)
			if err != nil {
				t.Fatal(err)
			}
			if parsedClone.Query().Has("dbname") || parsedClone.Query().Has("database") {
				t.Fatalf("clone URL retained database query parameter: %s", cloneURL)
			}
			byURL, err := pgx.Connect(context.Background(), cloneURL)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = byURL.Close(context.Background()) }()
			var current string
			if err := byURL.QueryRow(context.Background(), `SELECT current_database()`).Scan(&current); err != nil {
				t.Fatal(err)
			}
			if current != pool.Config().ConnConfig.Database {
				t.Fatalf("returned URL connected to %q, clone is %q", current, pool.Config().ConnConfig.Database)
			}
		})
	}
}

func TestNewDBClosesAdministratorConnectionAfterClone(t *testing.T) {
	baseURL := testDatabaseURL()
	parsed, err := url.Parse(baseURL)
	if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") {
		t.Skip("administrator connection assertion requires a PostgreSQL URL")
	}
	token, err := randomDatabaseName()
	if err != nil {
		t.Fatal(err)
	}
	applicationName := "testkit-admin-" + token[len("sentinel_t_"):]
	query := parsed.Query()
	query.Set("application_name", applicationName)
	parsed.RawQuery = query.Encode()
	t.Setenv("SENTINEL_TEST_DATABASE_URL", parsed.String())
	pool := NewDB(t)
	admin := testAdminPoolAt(t, baseURL)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	count, err := awaitNoAdministratorConnections(ctx, 100, func(ctx context.Context) (int, error) {
		var active int
		err := admin.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name=$1`, applicationName).Scan(&active)
		return active, err
	})
	if err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("administrator connections still open after clone: %d", count)
	}
	if pool.Config().MaxConns > 4 {
		t.Fatalf("clone pool MaxConns = %d", pool.Config().MaxConns)
	}
}

func TestAdministratorConnectionCheckPolls(t *testing.T) {
	counts := []int{2, 1, 0}
	calls := 0
	count, err := awaitNoAdministratorConnections(context.Background(), len(counts), func(context.Context) (int, error) {
		value := counts[calls]
		calls++
		return value, nil
	})
	if err != nil || count != 0 || calls != len(counts) {
		t.Fatalf("poll result: count=%d calls=%d err=%v", count, calls, err)
	}
}

func awaitNoAdministratorConnections(ctx context.Context, attempts int, count func(context.Context) (int, error)) (int, error) {
	active := 1
	for range attempts {
		if err := ctx.Err(); err != nil {
			return active, err
		}
		var err error
		active, err = count(ctx)
		if err != nil || active == 0 {
			return active, err
		}
	}
	return active, nil
}

func TestDatabaseConnectionSkipClassification(t *testing.T) {
	if !databaseConnectRefused(fmt.Errorf("dial: %w", syscall.ECONNREFUSED)) {
		t.Fatal("connection refusal was not classified as skippable")
	}
	if databaseConnectRefused(errors.New("too many clients")) {
		t.Fatal("non-refusal connection error was classified as skippable")
	}
}

func TestNewDBConnectionOutcomes(t *testing.T) {
	t.Run("refused skips", func(t *testing.T) {
		var listenConfig net.ListenConfig
		listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		address := listener.Addr().String()
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
		t.Setenv("SENTINEL_TEST_DATABASE_URL", "postgres://sentinel:sentinel@"+address+"/sentinel?sslmode=disable")
		t.Setenv("SENTINEL_TEST_REQUIRE_DB", "")
		recorder := newRecordingTB(t)
		if got := captureTBTermination(func() { NewDB(recorder) }); got != terminalTB("skip") {
			t.Fatalf("refused connection termination = %q", got)
		}
		_, fatals, skips := recorder.counts()
		if fatals != 0 || skips != 1 {
			t.Fatalf("refused connection fatals/skips = %d/%d", fatals, skips)
		}
	})

	t.Run("refused fails when required", func(t *testing.T) {
		var listenConfig net.ListenConfig
		listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		address := listener.Addr().String()
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
		t.Setenv("SENTINEL_TEST_DATABASE_URL", "postgres://sentinel:sentinel@"+address+"/sentinel?sslmode=disable")
		t.Setenv("SENTINEL_TEST_REQUIRE_DB", "1")
		recorder := newRecordingTB(t)
		if got := captureTBTermination(func() { NewDB(recorder) }); got != terminalTB("fatal") {
			t.Fatalf("required refused connection termination = %q", got)
		}
		_, fatals, skips := recorder.counts()
		if fatals != 1 || skips != 0 {
			t.Fatalf("required refused connection fatals/skips = %d/%d", fatals, skips)
		}
	})

	t.Run("authentication rejection fails", func(t *testing.T) {
		base, err := url.Parse(testDatabaseURL())
		if err != nil {
			t.Fatal(err)
		}
		username := "sentinel"
		if base.User != nil && base.User.Username() != "" {
			username = base.User.Username()
		}
		base.User = url.UserPassword(username, "deliberately-wrong-password")
		t.Setenv("SENTINEL_TEST_DATABASE_URL", base.String())
		t.Setenv("SENTINEL_TEST_REQUIRE_DB", "")
		recorder := newRecordingTB(t)
		if got := captureTBTermination(func() { NewDB(recorder) }); got != terminalTB("fatal") {
			t.Fatalf("authentication rejection termination = %q", got)
		}
		_, fatals, skips := recorder.counts()
		if fatals != 1 || skips != 0 {
			t.Fatalf("authentication rejection fatals/skips = %d/%d", fatals, skips)
		}
	})
}

func testAdminPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return testAdminPoolAt(t, testDatabaseURL())
}

func testAdminPoolAt(t *testing.T, url string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		handleDatabaseConnectError(t, "connect to test PostgreSQL", err)
	}
	if err := pool.Ping(context.Background()); err != nil {
		pool.Close()
		handleDatabaseConnectError(t, "ping test PostgreSQL", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func testDatabaseURL() string {
	url := os.Getenv("SENTINEL_TEST_DATABASE_URL")
	if url == "" {
		return defaultTestDatabaseURL
	}
	return url
}
