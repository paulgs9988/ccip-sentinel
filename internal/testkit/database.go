package testkit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulgs9988/ccip-sentinel/db"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store/migrate"
)

// #nosec G101 -- this is the documented local test server, not a production credential.
const defaultTestDatabaseURL = "postgres://sentinel:sentinel@127.0.0.1:55432/sentinel?sslmode=disable"

const (
	templateBuildingSuffix = "_building"
	templateKitVersion     = "v2"
)

// ChainSeed describes a chains row. Zero values are replaced with useful test defaults.
type ChainSeed struct {
	ChainID           core.ChainID
	Selector          core.ChainSelector
	Name              string
	DisplayName       string
	Family            string
	NetworkType       string
	DataSource        string
	FinalityMode      core.FinalityMode
	FinalityDepth     uint64
	FinalityTagOffset uint64
	SafeTag           bool
	Enabled           bool
	Disabled          bool
	UpdatedAt         time.Time
}

// NewDB returns a fresh migrated database and arranges for it to be dropped.
func NewDB(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool, _ := NewDBURL(t)
	return pool
}

// NewDBURL is NewDB plus a URL which names the cloned database.
func NewDBURL(t testing.TB) (*pgxpool.Pool, string) {
	t.Helper()
	ctx := context.Background()
	baseURL := os.Getenv("SENTINEL_TEST_DATABASE_URL")
	if baseURL == "" {
		baseURL = defaultTestDatabaseURL
	}
	if _, err := pgx.ParseConfig(baseURL); err != nil {
		t.Fatalf("parse SENTINEL_TEST_DATABASE_URL: %v", err)
	}
	admin, err := pgx.Connect(ctx, baseURL)
	if err != nil {
		handleDatabaseConnectError(t, "connect to test PostgreSQL", err)
	}

	template, err := templateDatabaseName(migrate.Hash(db.Migrations))
	if err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("hash embedded migrations: %v", err)
	}
	if err := ensureTemplate(ctx, admin, baseURL, template); err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("prepare test database template: %v", err)
	}
	name, err := randomDatabaseName()
	if err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("generate test database name: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+identifier(name)+" TEMPLATE "+identifier(template)); err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("clone test database: %v", err)
	}
	if err := admin.Close(ctx); err != nil {
		t.Fatalf("close test database administrator connection: %v", err)
	}

	cloneURL, err := databaseURL(baseURL, name)
	if err != nil {
		_ = dropDatabase(baseURL, name)
		t.Fatalf("build cloned database URL: %v", err)
	}
	poolConfig, err := pgxpool.ParseConfig(cloneURL)
	if err != nil {
		_ = dropDatabase(baseURL, name)
		t.Fatalf("configure cloned test database: %v", err)
	}
	poolConfig.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		_ = dropDatabase(baseURL, name)
		t.Fatalf("open cloned test database: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		_ = dropDatabase(baseURL, name)
		t.Fatalf("ping cloned test database: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		if err := dropDatabase(baseURL, name); err != nil {
			t.Errorf("drop test database %s: %v", name, err)
		}
	})
	return pool, cloneURL
}

// SeedChain inserts one complete chain registry row and returns its populated values.
func SeedChain(t testing.TB, pool *pgxpool.Pool, seed ChainSeed) ChainSeed {
	t.Helper()
	seed = defaultChainSeed(seed)
	_, err := pool.Exec(context.Background(), `INSERT INTO chains (
chain_id, selector, name, display_name, family, network_type, data_source,
finality_mode, finality_depth, finality_tag_offset, safe_tag, enabled, updated_at
) VALUES ($1, $2::numeric, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`,
		seed.ChainID, seed.Selector.String(), seed.Name, seed.DisplayName, seed.Family,
		seed.NetworkType, seed.DataSource, seed.FinalityMode, seed.FinalityDepth,
		seed.FinalityTagOffset, seed.SafeTag, seed.Enabled, seed.UpdatedAt)
	if err != nil {
		t.Fatalf("seed chain: %v", err)
	}
	return seed
}

func ensureTemplate(ctx context.Context, admin *pgx.Conn, baseURL, name string) error {
	if _, err := admin.Exec(ctx, `SELECT pg_advisory_lock(hashtext($1))`, name); err != nil {
		return fmt.Errorf("lock template: %w", err)
	}
	defer func() { _, _ = admin.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock(hashtext($1))`, name) }()
	exists, err := databaseExists(ctx, admin, name)
	if err != nil {
		return fmt.Errorf("inspect template: %w", err)
	}
	temporary := name + templateBuildingSuffix
	if exists {
		if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+identifier(temporary)+" WITH (FORCE)"); err != nil {
			return fmt.Errorf("remove stale temporary template: %w", err)
		}
		return nil
	}

	if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+identifier(temporary)+" WITH (FORCE)"); err != nil {
		return fmt.Errorf("remove interrupted template: %w", err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+identifier(temporary)); err != nil {
		return fmt.Errorf("create temporary template: %w", err)
	}
	temporaryURL, err := databaseURL(baseURL, temporary)
	if err != nil {
		return fmt.Errorf("build temporary template URL: %w", err)
	}
	templateConfig, err := pgxpool.ParseConfig(temporaryURL)
	if err != nil {
		return fmt.Errorf("configure temporary template: %w", err)
	}
	templateConfig.MaxConns = 1
	templatePool, err := pgxpool.NewWithConfig(ctx, templateConfig)
	if err != nil {
		return fmt.Errorf("open temporary template: %w", err)
	}
	if _, err := migrate.Up(ctx, templatePool, db.Migrations); err != nil {
		templatePool.Close()
		_, _ = admin.Exec(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+identifier(temporary)+" WITH (FORCE)")
		return fmt.Errorf("migrate temporary template: %w", err)
	}
	templatePool.Close()
	if _, err := admin.Exec(ctx, "ALTER DATABASE "+identifier(temporary)+" RENAME TO "+identifier(name)); err != nil {
		_, _ = admin.Exec(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+identifier(temporary)+" WITH (FORCE)")
		return fmt.Errorf("publish template: %w", err)
	}
	return nil
}

func databaseExists(ctx context.Context, admin *pgx.Conn, name string) (bool, error) {
	var exists bool
	err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname=$1)`, name).Scan(&exists)
	return exists, err
}

func dropDatabase(baseURL, name string) error {
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, baseURL)
	if err != nil {
		return fmt.Errorf("connect administrator: %w", err)
	}
	defer func() { _ = admin.Close(ctx) }()
	if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+identifier(name)+" WITH (FORCE)"); err != nil {
		return fmt.Errorf("drop database: %w", err)
	}
	return nil
}

func databaseURL(baseURL, name string) (string, error) {
	parsed, err := url.Parse(baseURL)
	if err == nil && (parsed.Scheme == "postgres" || parsed.Scheme == "postgresql") {
		parsed.Path = "/" + name
		parsed.RawPath = ""
		query := parsed.Query()
		query.Del("dbname")
		query.Del("database")
		parsed.RawQuery = query.Encode()
		return parsed.String(), nil
	}
	config, err := pgx.ParseConfig(baseURL)
	if err != nil {
		return "", err
	}
	user := url.User(config.User)
	if config.Password != "" {
		user = url.UserPassword(config.User, config.Password)
	}
	result := &url.URL{
		Scheme: "postgres", User: user,
		Host: net.JoinHostPort(config.Host, strconv.Itoa(int(config.Port))), Path: "/" + name,
	}
	query := result.Query()
	if config.TLSConfig == nil {
		query.Set("sslmode", "disable")
	} else {
		query.Set("sslmode", "require")
	}
	result.RawQuery = query.Encode()
	return result.String(), nil
}

func identifier(name string) string { return pgx.Identifier{name}.Sanitize() }

func templateDatabaseName(hash string) (string, error) {
	if len(hash) < 16 {
		return "", fmt.Errorf("digest %q is shorter than 16 characters", hash)
	}
	return "sentinel_tmpl_" + templateKitVersion + "_" + hash[:16], nil
}

func randomDatabaseName() (string, error) {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "sentinel_t_" + hex.EncodeToString(b[:]), nil
}

func handleDatabaseConnectError(t testing.TB, action string, err error) {
	t.Helper()
	if databaseConnectRefused(err) {
		if os.Getenv("SENTINEL_TEST_REQUIRE_DB") == "1" {
			t.Fatalf("%s: %v", action, err)
		}
		t.Skipf("%s: %v", action, err)
	}
	t.Fatalf("%s: %v", action, err)
}

func databaseConnectRefused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}

func defaultChainSeed(seed ChainSeed) ChainSeed {
	if seed.ChainID == 0 {
		seed.ChainID = 1
	}
	if seed.Selector == 0 {
		seed.Selector = core.ChainSelector(seed.ChainID)
	}
	if seed.Name == "" {
		seed.Name = "test-" + seed.ChainID.String()
	}
	if seed.DisplayName == "" {
		seed.DisplayName = seed.Name
	}
	if seed.Family == "" {
		seed.Family = "evm"
	}
	if seed.NetworkType == "" {
		seed.NetworkType = "local"
	}
	if seed.DataSource == "" {
		seed.DataSource = "simulated"
	}
	if seed.FinalityMode == "" {
		seed.FinalityMode = core.FinalityByDepth
	}
	if seed.FinalityMode == core.FinalityByDepth && seed.FinalityDepth == 0 {
		seed.FinalityDepth = 1
	}
	seed.Enabled = !seed.Disabled
	if seed.UpdatedAt.IsZero() {
		seed.UpdatedAt = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	return seed
}
