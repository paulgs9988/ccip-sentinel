// Package migrate applies embedded, forward-only SQL migrations.
package migrate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"sort"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const advisoryLockID int64 = 0x4343495053454e54

var migrationName = regexp.MustCompile(`^(\d{4})_([a-z0-9][a-z0-9_]*)\.sql$`)

// Result summarizes a completed migration run.
type Result struct {
	Applied int
	Total   int
}

// Entry describes the state of one migration known to the binary.
type Entry struct {
	Version  int
	Name     string
	Checksum string
	Applied  bool
}

type migration struct {
	version  int
	name     string
	checksum string
	sql      string
}

type appliedMigration struct {
	name     string
	checksum string
}

// Up validates applied migrations and applies every pending migration in order.
func Up(ctx context.Context, pool *pgxpool.Pool, migrations fs.FS) (Result, error) {
	files, err := load(migrations)
	if err != nil {
		return Result{}, err
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("acquire migration connection: %w", err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, advisoryLockID); err != nil {
		return Result{}, fmt.Errorf("lock migrations: %w", err)
	}
	defer func() {
		_, _ = conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, advisoryLockID)
	}()

	if err := ensureTable(ctx, conn); err != nil {
		return Result{}, err
	}
	applied, err := readApplied(ctx, conn)
	if err != nil {
		return Result{}, err
	}
	if err := validate(files, applied); err != nil {
		return Result{}, err
	}

	result := Result{Total: len(files)}
	for _, file := range files {
		if _, ok := applied[file.version]; ok {
			continue
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return result, fmt.Errorf("begin migration %04d: %w", file.version, err)
		}
		if _, err = tx.Exec(ctx, file.sql); err == nil {
			_, err = tx.Exec(ctx, `INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)`, file.version, file.name, file.checksum)
		}
		if err != nil {
			rollbackErr := tx.Rollback(context.WithoutCancel(ctx))
			return result, errors.Join(fmt.Errorf("apply migration %04d_%s: %w", file.version, file.name, err), rollbackErr)
		}
		if err := tx.Commit(ctx); err != nil {
			return result, fmt.Errorf("commit migration %04d_%s: %w", file.version, file.name, err)
		}
		result.Applied++
	}
	return result, nil
}

// Status validates the migration history and returns each bundled migration's state.
func Status(ctx context.Context, pool *pgxpool.Pool, migrations fs.FS) ([]Entry, error) {
	files, err := load(migrations)
	if err != nil {
		return nil, err
	}
	exists, err := tableExists(ctx, pool)
	if err != nil {
		return nil, err
	}
	applied := make(map[int]appliedMigration)
	if exists {
		applied, err = readApplied(ctx, pool)
		if err != nil {
			return nil, err
		}
		if err := validate(files, applied); err != nil {
			return nil, err
		}
	}
	entries := make([]Entry, 0, len(files))
	for _, file := range files {
		_, ok := applied[file.version]
		entries = append(entries, Entry{Version: file.version, Name: file.name, Checksum: file.checksum, Applied: ok})
	}
	return entries, nil
}

// Hash returns one deterministic digest over the ordered migration names and contents.
func Hash(migrations fs.FS) string {
	files, err := load(migrations)
	if err != nil {
		return ""
	}
	digest := sha256.New()
	for _, file := range files {
		_, _ = fmt.Fprintf(digest, "%04d_%s.sql\x00%s\x00", file.version, file.name, file.sql)
	}
	return hex.EncodeToString(digest.Sum(nil))
}

type dbtx interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func ensureTable(ctx context.Context, db dbtx) error {
	_, err := db.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
version INTEGER PRIMARY KEY,
name TEXT NOT NULL,
checksum TEXT NOT NULL,
applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
)`)
	if err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}
	return nil
}

func tableExists(ctx context.Context, pool *pgxpool.Pool) (bool, error) {
	var exists bool
	err := pool.QueryRow(ctx, `SELECT to_regclass('public.schema_migrations') IS NOT NULL`).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("inspect schema_migrations: %w", err)
	}
	return exists, nil
}

func readApplied(ctx context.Context, db interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}) (map[int]appliedMigration, error) {
	rows, err := db.Query(ctx, `SELECT version, name, checksum FROM schema_migrations ORDER BY version`)
	if err != nil {
		return nil, fmt.Errorf("read schema_migrations: %w", err)
	}
	defer rows.Close()
	result := make(map[int]appliedMigration)
	for rows.Next() {
		var version int
		var item appliedMigration
		if err := rows.Scan(&version, &item.name, &item.checksum); err != nil {
			return nil, fmt.Errorf("scan schema_migrations: %w", err)
		}
		result[version] = item
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate schema_migrations: %w", err)
	}
	return result, nil
}

func validate(files []migration, applied map[int]appliedMigration) error {
	known := make(map[int]migration, len(files))
	maxVersion := 0
	for _, file := range files {
		known[file.version] = file
		maxVersion = file.version
	}
	for version, record := range applied {
		file, ok := known[version]
		if !ok {
			if version > maxVersion {
				return fmt.Errorf("database migration %04d is newer than binary maximum %04d", version, maxVersion)
			}
			return fmt.Errorf("applied migration %04d_%s is missing from binary", version, record.name)
		}
		if file.name != record.name {
			return fmt.Errorf("migration %04d name changed from %s to %s", version, record.name, file.name)
		}
		if file.checksum != record.checksum {
			return fmt.Errorf("migration %04d_%s checksum changed", version, file.name)
		}
	}
	return nil
}

func load(migrations fs.FS) ([]migration, error) {
	entries, err := fs.ReadDir(migrations, "migrations")
	if err != nil {
		return nil, fmt.Errorf("read migrations: %w", err)
	}
	result := make([]migration, 0, len(entries))
	seen := make(map[int]string)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		matches := migrationName.FindStringSubmatch(entry.Name())
		if matches == nil {
			if path.Ext(entry.Name()) == ".sql" {
				return nil, fmt.Errorf("invalid migration filename %q", entry.Name())
			}
			continue
		}
		version, err := strconv.Atoi(matches[1])
		if err != nil || version == 0 {
			return nil, fmt.Errorf("invalid migration version in %q", entry.Name())
		}
		if previous, ok := seen[version]; ok {
			return nil, fmt.Errorf("migration version %04d used by %s and %s", version, previous, entry.Name())
		}
		seen[version] = entry.Name()
		body, err := fs.ReadFile(migrations, path.Join("migrations", entry.Name()))
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", entry.Name(), err)
		}
		sum := sha256.Sum256(body)
		result = append(result, migration{version: version, name: matches[2], checksum: hex.EncodeToString(sum[:]), sql: string(body)})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].version < result[j].version })
	if len(result) == 0 {
		return nil, errors.New("no migrations found")
	}
	return result, nil
}
