package main

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/db"
	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/store/migrate"
)

func openConfiguredDatabase(
	ctx context.Context,
	configured *config.Config,
	applicationName string,
) (*pgxpool.Pool, int, error) {
	databaseURL, set := configured.Database.URL.Reveal()
	if !set || databaseURL == "" {
		return nil, 0, errors.New("configured database URL is unavailable")
	}
	if configured.Database.MaxConns > math.MaxInt32 {
		return nil, 0, fmt.Errorf("database maxConns exceeds %d", math.MaxInt32)
	}
	pool, err := store.Open(ctx, databaseURL, store.Options{
		ApplicationName: applicationName,
		MaxConns:        int32(configured.Database.MaxConns), // #nosec G115 -- bounded above before conversion.
	})
	if err != nil {
		return nil, 0, err
	}
	version, err := requireEmbeddedSchema(ctx, pool)
	if err != nil {
		pool.Close()
		return nil, 0, err
	}
	return pool, version, nil
}

func requireEmbeddedSchema(ctx context.Context, pool *pgxpool.Pool) (int, error) {
	entries, err := migrate.Status(ctx, pool, db.Migrations)
	if err != nil {
		return 0, fmt.Errorf("verify database schema: %w", err)
	}
	expected, actual := 0, 0
	var missing []string
	for _, entry := range entries {
		expected = max(expected, entry.Version)
		if entry.Applied {
			actual = max(actual, entry.Version)
		} else {
			missing = append(missing, fmt.Sprintf("%04d_%s", entry.Version, entry.Name))
		}
	}
	if len(missing) != 0 {
		return 0, fmt.Errorf("database schema is at version %d and is missing %s; this binary expects version %d",
			actual, strings.Join(missing, ", "), expected)
	}
	return expected, nil
}

func embeddedSchemaVersion() int {
	paths, err := fs.Glob(db.Migrations, "migrations/*.sql")
	if err != nil {
		return 0
	}
	maximum := 0
	for _, path := range paths {
		prefix, _, ok := strings.Cut(filepath.Base(path), "_")
		if !ok {
			continue
		}
		version, err := strconv.Atoi(prefix)
		if err == nil {
			maximum = max(maximum, version)
		}
	}
	return maximum
}

func configuredLogger(configured config.LogConfig, output io.Writer) (*slog.Logger, error) {
	var level slog.Level
	switch configured.Level {
	case "debug":
		level = slog.LevelDebug
	case "info":
		level = slog.LevelInfo
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		return nil, fmt.Errorf("unsupported log level %q", configured.Level)
	}
	options := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	switch configured.Format {
	case "json":
		handler = slog.NewJSONHandler(output, options)
	case "text":
		handler = slog.NewTextHandler(output, options)
	default:
		return nil, fmt.Errorf("unsupported log format %q", configured.Format)
	}
	return slog.New(handler), nil
}

func newRandom() (*rand.Rand, error) {
	var seed [16]byte
	if _, err := cryptorand.Read(seed[:]); err != nil {
		return nil, fmt.Errorf("create scheduling random source: %w", err)
	}
	return rand.New(rand.NewPCG( //nolint:gosec // Scheduling jitter is seeded from crypto/rand above.
		binary.LittleEndian.Uint64(seed[:8]), binary.LittleEndian.Uint64(seed[8:])),
	), nil
}

// sharedRegistry keeps one Prometheus registry while allowing packages that
// construct one collector per configured chain to contribute the same metric
// descriptors. Each collector remains owned and updated by its package.
type sharedRegistry struct {
	registry *prometheus.Registry
	mu       sync.Mutex
	groups   map[string]*collectorGroup
}

func newSharedRegistry() *sharedRegistry {
	return &sharedRegistry{registry: prometheus.NewRegistry(), groups: make(map[string]*collectorGroup)}
}

func (r *sharedRegistry) Register(collector prometheus.Collector) error {
	key, err := collectorKey(collector)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing := r.groups[key]; existing != nil {
		existing.add(collector)
		return nil
	}
	group := &collectorGroup{collectors: []prometheus.Collector{collector}}
	if err := r.registry.Register(group); err != nil {
		return err
	}
	r.groups[key] = group
	return nil
}

func (r *sharedRegistry) MustRegister(collectors ...prometheus.Collector) {
	for _, collector := range collectors {
		if err := r.Register(collector); err != nil {
			panic(err)
		}
	}
}

func (r *sharedRegistry) Unregister(prometheus.Collector) bool { return false }

func collectorKey(collector prometheus.Collector) (string, error) {
	descriptions := make(chan *prometheus.Desc)
	done := make(chan struct{})
	go func() {
		collector.Describe(descriptions)
		close(descriptions)
		close(done)
	}()
	var values []string
	for description := range descriptions {
		values = append(values, description.String())
	}
	<-done
	if len(values) == 0 {
		return "", fmt.Errorf("metrics collector %T has no descriptors", collector)
	}
	slices.Sort(values)
	return strings.Join(values, "\n"), nil
}

type collectorGroup struct {
	mu         sync.RWMutex
	collectors []prometheus.Collector
}

func (g *collectorGroup) add(collector prometheus.Collector) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.collectors = append(g.collectors, collector)
}

func (g *collectorGroup) snapshot() []prometheus.Collector {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return append([]prometheus.Collector(nil), g.collectors...)
}

func (g *collectorGroup) Describe(output chan<- *prometheus.Desc) {
	collectors := g.snapshot()
	if len(collectors) != 0 {
		collectors[0].Describe(output)
	}
}

func (g *collectorGroup) Collect(output chan<- prometheus.Metric) {
	for _, collector := range g.snapshot() {
		collector.Collect(output)
	}
}
