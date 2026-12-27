package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/paulgs9988/ccip-sentinel/internal/alert"
	"github.com/paulgs9988/ccip-sentinel/internal/alert/delivery"
	"github.com/paulgs9988/ccip-sentinel/internal/api"
	"github.com/paulgs9988/ccip-sentinel/internal/buildinfo"
	"github.com/paulgs9988/ccip-sentinel/internal/chain"
	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/coord"
	"github.com/paulgs9988/ccip-sentinel/internal/incident"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
)

const runUsage = `Usage: sentinel run --config FILE [--roles indexer,alerts,api] [--accept-chain-change]
`

const httpShutdownDeadline = 5 * time.Second

type roleSet map[string]bool

type coordination struct {
	leases    *coord.Leases
	runner    *coord.Runner
	outbox    *coord.Outbox
	incidents *incident.Store
	holder    string
}

func (a application) runService(ctx context.Context, args []string) error {
	flags := newFlagSet("run")
	path := flags.String("config", "", "configuration file")
	roleNames := flags.String("roles", "indexer,alerts,api", "comma-separated roles")
	acceptChainChange := flags.Bool("accept-chain-change", false, "accept stored chain identity or finality changes")
	if err := parseFlags(flags, args, runUsage); err != nil {
		return err
	}
	if *path == "" {
		return commandUsage(errors.New("--config is required"), runUsage)
	}
	roles, err := parseRoles(*roleNames)
	if err != nil {
		return commandUsage(err, runUsage)
	}
	configured, err := config.Load(*path, a.env)
	if err != nil {
		return err
	}
	logger, err := configuredLogger(configured.Log, a.stderr)
	if err != nil {
		return err
	}
	slog.SetDefault(logger)
	warnSingleProviders(logger, configured)

	pool, schemaVersion, err := openConfiguredDatabase(ctx, configured, "ccip-sentinel-run")
	if err != nil {
		return err
	}
	defer pool.Close()

	metrics := newSharedRegistry()
	if err := buildinfo.Register(metrics); err != nil {
		return fmt.Errorf("register build metric: %w", err)
	}
	if err := metrics.Register(newPoolCollector(pool)); err != nil {
		return fmt.Errorf("register database pool metrics: %w", err)
	}
	restarts := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sentinel_role_restarts_total",
		Help: "Role runs restarted after a component error.",
	}, []string{"name"})
	if err := metrics.Register(restarts); err != nil {
		return fmt.Errorf("register role restart metric: %w", err)
	}

	var runtime *ingestionRuntime
	var shared *coordination
	if roles["indexer"] {
		runtime, err = a.newIngestionRuntime(configured, pool, metrics, logger)
		if err != nil {
			return err
		}
		shared = runtime.shared
	} else {
		if _, err := chain.NewStore(pool, metrics); err != nil {
			return err
		}
	}
	if roles["alerts"] && shared == nil {
		shared, err = a.newCoordination(configured, pool, metrics)
		if err != nil {
			return err
		}
	}

	var indexer *indexerRole
	if roles["indexer"] {
		indexer, err = a.newIndexer(configured, pool, runtime, metrics, logger, restarts)
		if err != nil {
			return err
		}
	}

	var alerts *alertsRole
	if roles["alerts"] {
		alerts, err = a.newAlerts(configured, pool, shared, metrics, logger, restarts)
		if err != nil {
			return err
		}
	}

	var apiServer *api.Server
	if roles["api"] {
		apiConfig := configured.HTTPAPI()
		info := buildinfo.Current()
		builtAt, _ := time.Parse(time.RFC3339, info.Date)
		apiConfig.Meta = api.MetaConfig{
			Version: info.Version, Commit: info.Commit, BuiltAt: builtAt, StartedAt: a.clock.Now(),
		}
		apiServer, err = api.New(pool, a.clock, apiConfig, metrics)
		if err != nil {
			return err
		}
		defer apiServer.Close()
	}

	handler, err := processHandler(configured, pool, schemaVersion, metrics, apiServer)
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", configured.HTTP.Listen)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", configured.HTTP.Listen, err)
	}
	defer func() { _ = listener.Close() }()
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: configured.API.QueryTimeout,
		IdleTimeout:       2 * configured.API.QueryTimeout,
	}
	if apiServer != nil {
		server.RegisterOnShutdown(apiServer.Close)
	}
	if indexer != nil {
		if err := syncConfiguredChains(ctx, pool, configured, *acceptChainChange, a.clock.Now()); err != nil {
			return err
		}
	}
	components := []namedComponent{{name: "HTTP listener", run: func(context.Context) error {
		err := server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}}}
	if indexer != nil {
		components = append(components, namedComponent{name: "indexer role", run: indexer.Run})
	}
	if alerts != nil {
		components = append(components, namedComponent{name: "alerts role", run: alerts.Run})
	}
	logger.Info("sentinel started", "roles", strings.Join(sortedRoles(roles), ","), "listen", listener.Addr().String())
	err = runComponents(ctx, server, components)
	if err == nil {
		logger.Info("sentinel stopped")
	}
	return err
}

func parseRoles(value string) (roleSet, error) {
	roles := make(roleSet)
	for _, role := range strings.Split(value, ",") {
		role = strings.TrimSpace(role)
		if role == "" {
			return nil, errors.New("roles must not contain an empty name")
		}
		switch role {
		case "indexer", "alerts", "api":
			roles[role] = true
		default:
			return nil, fmt.Errorf("unknown role %q", role)
		}
	}
	return roles, nil
}

func sortedRoles(roles roleSet) []string {
	result := make([]string, 0, len(roles))
	for role := range roles {
		result = append(result, role)
	}
	slices.Sort(result)
	return result
}

func (a application) newCoordination(
	configured *config.Config,
	pool *pgxpool.Pool,
	metrics *sharedRegistry,
) (*coordination, error) {
	coordConfig := configured.Coord()
	random, err := newRandom()
	if err != nil {
		return nil, err
	}
	coordConfig.Rand = random
	leases, err := coord.NewLeases(pool, a.clock, coordConfig, metrics)
	if err != nil {
		return nil, err
	}
	holder, err := coord.NewHolder()
	if err != nil {
		return nil, fmt.Errorf("create process holder: %w", err)
	}
	runner, err := coord.NewRunner(leases, a.clock, holder, coordConfig, metrics)
	if err != nil {
		return nil, err
	}
	outbox := coord.NewOutbox(pool, a.clock, metrics)
	incidents := incident.NewStore(pool, outbox, metrics)
	return &coordination{
		leases: leases, runner: runner, outbox: outbox, incidents: incidents, holder: holder,
	}, nil
}

func syncConfiguredChains(
	ctx context.Context,
	pool *pgxpool.Pool,
	configured *config.Config,
	acceptChanges bool,
	at time.Time,
) error {
	return store.InTx(ctx, pool, func(tx pgx.Tx) error {
		_, err := chain.SyncConfiguredChains(ctx, tx, configured.ConfiguredChains(), acceptChanges, at)
		return err
	})
}

func (a application) newAlerts(
	configured *config.Config,
	pool *pgxpool.Pool,
	shared *coordination,
	metrics *sharedRegistry,
	logger *slog.Logger,
	restarts *prometheus.CounterVec,
) (*alertsRole, error) {
	evaluator, err := alert.NewEvaluator(
		pool, shared.runner, shared.leases, shared.incidents, a.clock,
		configured.AlertEvaluator(), metrics,
	)
	if err != nil {
		return nil, err
	}
	deliveryConfig, channels := configured.Delivery()
	random, err := newRandom()
	if err != nil {
		return nil, err
	}
	deliverer, err := delivery.New(
		pool, shared.outbox, channels, deliveryConfig, a.clock, random, logger, metrics,
	)
	if err != nil {
		return nil, err
	}
	return &alertsRole{
		supervisor: roleSupervisor{
			clock: a.clock, delay: configured.Coordination.StandbyInterval,
			logger: logger, restarts: restarts,
		},
		evaluator: evaluator.Run, delivery: deliverer.Run,
	}, nil
}

func processHandler(
	configured *config.Config,
	pool *pgxpool.Pool,
	schemaVersion int,
	metrics *sharedRegistry,
	apiServer *api.Server,
) (http.Handler, error) {
	mux := http.NewServeMux()
	mux.Handle("/healthz", getAndHeadOnly(api.HealthHandler()))
	mux.Handle("/readyz", getAndHeadOnly(api.ReadinessHandler(pool, schemaVersion, configured.API.QueryTimeout)))
	mux.Handle("/metrics", getAndHeadOnly(promhttp.HandlerFor(metrics.registry, promhttp.HandlerOpts{
		ErrorHandling: promhttp.ContinueOnError,
	})))
	if apiServer != nil {
		apiHandler := withCORS(apiServer.Handler(), configured.HTTP.CORSOrigins)
		mux.Handle("/api/v1", apiHandler)
		mux.Handle("/api/v1/", apiHandler)
	}
	mux.Handle("/api/", http.NotFoundHandler())
	rootHandler := http.NotFoundHandler()
	if configured.HTTP.StaticDir != "" && apiServer != nil {
		static, err := staticHandler(configured.HTTP.StaticDir)
		if err != nil {
			return nil, err
		}
		rootHandler = static
	}
	mux.Handle("/api", rootHandler)
	mux.Handle("/", rootHandler)
	return withListenerHeaders(mux), nil
}

func warnSingleProviders(logger *slog.Logger, configured *config.Config) {
	for _, chain := range configured.Chains {
		providers := 0
		for _, provider := range chain.Providers {
			if !provider.Excluded {
				providers++
			}
		}
		if providers == 1 {
			logger.Warn("chain has a single provider; second reads go to the same provider", "chain", chain.Name)
		}
	}
}

type headOnlyResponseWriter struct{ http.ResponseWriter }

func (*headOnlyResponseWriter) Write(body []byte) (int, error) { return len(body), nil }

func getAndHeadOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		switch request.Method {
		case http.MethodGet:
			next.ServeHTTP(response, request)
		case http.MethodHead:
			getRequest := request.Clone(request.Context())
			getRequest.Method = http.MethodGet
			next.ServeHTTP(&headOnlyResponseWriter{ResponseWriter: response}, getRequest)
		default:
			response.Header().Set("Allow", "GET, HEAD")
			http.Error(response, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
}

var processRequestSequence atomic.Uint64

func withListenerHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		response.Header().Set("X-Content-Type-Options", "nosniff")
		response.Header().Set("X-Frame-Options", "DENY")
		response.Header().Set("Content-Security-Policy", "frame-ancestors 'none'")
		response.Header().Set("Referrer-Policy", "no-referrer")
		response.Header().Set("X-Request-Id", processRequestID())
		next.ServeHTTP(response, request)
	})
}

func processRequestID() string {
	var value [12]byte
	if _, err := rand.Read(value[:]); err == nil {
		return "req-" + hex.EncodeToString(value[:])
	}
	return fmt.Sprintf("req-fallback-%d", processRequestSequence.Add(1))
}

func staticHandler(root string) (http.Handler, error) {
	staticRoot, err := os.OpenRoot(root)
	if err != nil {
		return nil, fmt.Errorf("open static directory: %w", err)
	}
	index, err := staticRoot.Open("index.html")
	if err != nil {
		_ = staticRoot.Close()
		return nil, fmt.Errorf("open static index within configured directory: %w", err)
	}
	indexInfo, err := index.Stat()
	_ = index.Close()
	if err != nil {
		_ = staticRoot.Close()
		return nil, fmt.Errorf("inspect static index: %w", err)
	}
	if !indexInfo.Mode().IsRegular() {
		_ = staticRoot.Close()
		return nil, errors.New("configured static index is not a regular file")
	}
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet && request.Method != http.MethodHead {
			response.Header().Set("Allow", "GET, HEAD")
			http.Error(response, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		relative := strings.TrimPrefix(request.URL.Path, "/")
		relative = strings.TrimSuffix(relative, "/")
		if relative == "" {
			relative = "index.html"
		}
		if !fs.ValidPath(relative) {
			http.NotFound(response, request)
			return
		}
		for _, part := range strings.Split(relative, "/") {
			if strings.HasPrefix(part, ".") {
				http.NotFound(response, request)
				return
			}
		}
		file, fileInfo, missing := openStaticFile(staticRoot, relative)
		if file == nil {
			if !missing || path.Ext(path.Base(relative)) != "" {
				http.NotFound(response, request)
				return
			}
			file, fileInfo, _ = openStaticFile(staticRoot, "index.html")
		}
		if file == nil {
			http.NotFound(response, request)
			return
		}
		defer func() { _ = file.Close() }()
		response.Header().Set("Content-Type", staticContentType(relative, file))
		http.ServeContent(response, request, path.Base(relative), fileInfo.ModTime(), file)
	}), nil
}

func staticContentType(name string, file *os.File) string {
	switch strings.ToLower(path.Ext(name)) {
	case ".html":
		return "text/html; charset=utf-8"
	case ".js", ".mjs":
		return "text/javascript; charset=utf-8"
	case ".css":
		return "text/css; charset=utf-8"
	case ".txt":
		return "text/plain; charset=utf-8"
	case ".svg":
		return "image/svg+xml"
	case ".json", ".map":
		return "application/json"
	case ".webmanifest":
		return "application/manifest+json"
	case ".xml":
		return "application/xml"
	case ".ico":
		return "image/x-icon"
	case ".png":
		return "image/png"
	case ".woff2":
		return "font/woff2"
	}
	var sample [512]byte
	read, _ := file.Read(sample[:])
	_, _ = file.Seek(0, 0)
	return http.DetectContentType(sample[:read])
}

func openStaticFile(root *os.Root, name string) (*os.File, os.FileInfo, bool) {
	file, err := root.Open(name)
	if err != nil {
		return nil, nil, errors.Is(err, fs.ErrNotExist)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, false
	}
	if !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, nil, true
	}
	return file, info, false
}

func withCORS(next http.Handler, origins []string) http.Handler {
	allowed := make(map[string]struct{}, len(origins))
	for _, origin := range origins {
		allowed[origin] = struct{}{}
	}
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		origin := request.Header.Get("Origin")
		if _, ok := allowed[origin]; ok {
			response.Header().Set("Access-Control-Allow-Origin", origin)
			response.Header().Add("Vary", "Origin")
		}
		next.ServeHTTP(response, request)
	})
}

type namedComponent struct {
	name string
	run  func(context.Context) error
}

func runComponents(parent context.Context, server *http.Server, components []namedComponent) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	type result struct {
		name string
		err  error
	}
	results := make(chan result, len(components))
	for _, component := range components {
		go func() {
			results <- result{name: component.name, err: component.run(ctx)}
		}()
	}
	var runErr error
	received := 0
	select {
	case <-parent.Done():
	case result := <-results:
		received = 1
		if parent.Err() != nil {
			break
		}
		if result.err != nil {
			runErr = fmt.Errorf("%s: %w", result.name, result.err)
		} else {
			runErr = fmt.Errorf("%s stopped unexpectedly", result.name)
		}
	}
	cancel()
	shutdownContext, shutdownCancel := context.WithTimeout(context.Background(), httpShutdownDeadline)
	shutdownErr := server.Shutdown(shutdownContext)
	shutdownCancel()
	if shutdownErr != nil {
		_ = server.Close()
	}
	for ; received < len(components); received++ {
		result := <-results
		if runErr == nil && result.err != nil && !errors.Is(result.err, context.Canceled) {
			runErr = fmt.Errorf("%s: %w", result.name, result.err)
		}
	}
	if runErr != nil {
		return runErr
	}
	return shutdownErr
}
