package migrate

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paulgs9988/ccip-sentinel/db"
)

func TestUpAppliesAllInOrder(t *testing.T) {
	pool := openTestDatabase(t)
	migrations := testMigrations()
	result, err := Up(context.Background(), pool, migrations)
	if err != nil {
		t.Fatal(err)
	}
	if result.Applied != 2 || result.Total != 2 {
		t.Fatalf("result = %+v, want applied=2 total=2", result)
	}
	var values []string
	rows, err := pool.Query(context.Background(), `SELECT value FROM migration_order ORDER BY position`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			t.Fatal(err)
		}
		values = append(values, value)
	}
	if strings.Join(values, ",") != "first,second" {
		t.Fatalf("application order = %v", values)
	}
}

func TestUpIsIdempotent(t *testing.T) {
	pool := openTestDatabase(t)
	if _, err := Up(context.Background(), pool, testMigrations()); err != nil {
		t.Fatal(err)
	}
	result, err := Up(context.Background(), pool, testMigrations())
	if err != nil {
		t.Fatal(err)
	}
	if result.Applied != 0 || result.Total != 2 {
		t.Fatalf("second result = %+v", result)
	}
}

func TestUpConcurrentRunnersApplyOnce(t *testing.T) {
	pool := openTestDatabase(t)
	const runners = 8
	results := make(chan Result, runners)
	errs := make(chan error, runners)
	var group sync.WaitGroup
	for range runners {
		group.Add(1)
		go func() {
			defer group.Done()
			result, err := Up(context.Background(), pool, testMigrations())
			results <- result
			errs <- err
		}()
	}
	group.Wait()
	close(results)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	totalApplied := 0
	for result := range results {
		totalApplied += result.Applied
	}
	if totalApplied != 2 {
		t.Fatalf("all runners applied %d migrations, want 2", totalApplied)
	}
}

func TestUpDetectsChangedMigration(t *testing.T) {
	pool := openTestDatabase(t)
	if _, err := Up(context.Background(), pool, testMigrations()); err != nil {
		t.Fatal(err)
	}
	changed := testMigrations()
	changed["migrations/0001_first.sql"] = &fstest.MapFile{Data: []byte(`CREATE TABLE changed (id INTEGER);`)}
	if _, err := Up(context.Background(), pool, changed); err == nil || !strings.Contains(err.Error(), "checksum changed") {
		t.Fatalf("changed migration error = %v", err)
	}
}

func TestUpRefusesNewerDatabase(t *testing.T) {
	pool := openTestDatabase(t)
	if _, err := Up(context.Background(), pool, testMigrations()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `INSERT INTO schema_migrations(version, name, checksum) VALUES (9999, 'future', 'x')`); err != nil {
		t.Fatal(err)
	}
	if _, err := Up(context.Background(), pool, testMigrations()); err == nil || !strings.Contains(err.Error(), "newer than binary") {
		t.Fatalf("newer database error = %v", err)
	}
}

func TestUpFailedMigrationRollsBack(t *testing.T) {
	pool := openTestDatabase(t)
	broken := fstest.MapFS{
		"migrations/0001_broken.sql": &fstest.MapFile{Data: []byte(`CREATE TABLE should_rollback (id INTEGER); SELECT missing_column;`)},
	}
	if _, err := Up(context.Background(), pool, broken); err == nil {
		t.Fatal("broken migration succeeded")
	}
	var exists bool
	if err := pool.QueryRow(context.Background(), `SELECT to_regclass('public.should_rollback') IS NOT NULL`).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("failed migration left its table behind")
	}
	var count int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM schema_migrations`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("failed migration recorded %d rows", count)
	}
}

func TestHashDeterministic(t *testing.T) {
	a := Hash(testMigrations())
	b := Hash(testMigrations())
	if a == "" || a != b {
		t.Fatalf("Hash results %q and %q", a, b)
	}
	if Hash(fstest.MapFS{}) != "" {
		t.Fatal("invalid migration filesystem returned a digest")
	}
}

// TestEmbeddedMigrations applies the migrations compiled into the binary to an
// empty database: every file is applied once, in order, and versions are
// consecutive from 1.
func TestEmbeddedMigrations(t *testing.T) {
	pool := openTestDatabase(t)
	files, err := fs.Glob(db.Migrations, "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	want := len(files)
	if want == 0 {
		t.Fatal("no migrations are embedded")
	}
	result, err := Up(context.Background(), pool, db.Migrations)
	if err != nil {
		t.Fatal(err)
	}
	if result.Applied != want || result.Total != want {
		t.Fatalf("first run = %+v, want %d applied of %d", result, want, want)
	}
	second, err := Up(context.Background(), pool, db.Migrations)
	if err != nil {
		t.Fatal(err)
	}
	if second.Applied != 0 || second.Total != want {
		t.Fatalf("second run = %+v, want 0 applied of %d", second, want)
	}
	entries, err := Status(context.Background(), pool, db.Migrations)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != want {
		t.Fatalf("status lists %d migrations, want %d", len(entries), want)
	}
	for i, entry := range entries {
		if entry.Version != i+1 || !entry.Applied {
			t.Fatalf("status entry %d = %+v, want version %d applied", i, entry, i+1)
		}
	}
}

func testMigrations() fstest.MapFS {
	return fstest.MapFS{
		"migrations/0001_first.sql":  &fstest.MapFile{Data: []byte(`CREATE TABLE migration_order (position INTEGER PRIMARY KEY, value TEXT); INSERT INTO migration_order VALUES (1, 'first');`)},
		"migrations/0002_second.sql": &fstest.MapFile{Data: []byte(`INSERT INTO migration_order VALUES (2, 'second');`)},
	}
}

func openTestDatabase(t *testing.T) *pgxpool.Pool {
	t.Helper()
	baseURL := os.Getenv("SENTINEL_TEST_DATABASE_URL")
	if baseURL == "" {
		// #nosec G101 -- fixed credentials belong to the disposable local test database.
		baseURL = "postgres://sentinel:sentinel@127.0.0.1:55432/sentinel?sslmode=disable"
	}
	admin, err := pgxpool.New(context.Background(), baseURL)
	if err != nil {
		t.Fatal(err)
	}
	var token [8]byte
	if _, err := rand.Read(token[:]); err != nil {
		t.Fatal(err)
	}
	name := "sentinel_migrate_" + hex.EncodeToString(token[:])
	identifier := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(context.Background(), `CREATE DATABASE `+identifier); err != nil {
		admin.Close()
		if os.Getenv("SENTINEL_TEST_REQUIRE_DB") == "" {
			t.Skipf("test database unavailable: %v", err)
		}
		t.Fatal(err)
	}
	config, err := pgxpool.ParseConfig(baseURL)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		if _, err := admin.Exec(context.Background(), fmt.Sprintf("DROP DATABASE %s WITH (FORCE)", identifier)); err != nil {
			t.Errorf("drop test database: %v", err)
		}
		admin.Close()
	})
	return pool
}

var _ fs.FS = fstest.MapFS{}
