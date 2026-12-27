package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/paulgs9988/ccip-sentinel/internal/api"
	"github.com/paulgs9988/ccip-sentinel/internal/config"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

func TestUnknownCommandsAndFlagsAreUsageErrors(t *testing.T) {
	t.Parallel()
	app := application{stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: closedEnv}
	for _, args := range [][]string{{"unknown"}, {"version", "--unknown"}, {"run", "--unknown"}} {
		err := app.execute(context.Background(), args)
		var usage *usageError
		if !errors.As(err, &usage) || usage.usage == "" {
			t.Fatalf("execute(%q) error = %v, want usage error", args, err)
		}
	}
}

func TestHelpPrintsUsageAndSucceeds(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{"-h"}, {"--help"}, {"run", "-h"}, {"config", "--help"}, {"version", "-h"}} {
		var output bytes.Buffer
		app := application{stdout: &output, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: closedEnv}
		if err := app.execute(context.Background(), args); err != nil {
			t.Fatalf("execute(%q) error = %v", args, err)
		}
		if !strings.Contains(output.String(), "Usage: sentinel") {
			t.Fatalf("execute(%q) output = %q, want usage", args, output.String())
		}
	}
}

func TestConfigCheckPrintsEffectiveConfigurationWithoutSecrets(t *testing.T) {
	t.Parallel()
	path := writeConfig(t, validConfig("127.0.0.1:0", "depth: 2"))
	var output bytes.Buffer
	app := application{
		stdout: &output, stderr: &bytes.Buffer{}, clock: core.SystemClock{},
		env: valuesEnv(map[string]string{
			"TEST_DATABASE_URL": "postgres://private-database-value",
			"TEST_WEBHOOK_URL":  "https://private-webhook-value.invalid",
			"TEST_WEBHOOK_KEY":  "private-signing-value",
		}),
	}
	if err := app.execute(context.Background(), []string{"config", "check", "--config", path}); err != nil {
		t.Fatal(err)
	}
	printed := output.String()
	for _, secret := range []string{"private-database-value", "private-webhook-value", "private-signing-value"} {
		if strings.Contains(printed, secret) {
			t.Fatalf("effective configuration contains secret %q", secret)
		}
	}
	for _, marker := range []string{"urlEnv: TEST_DATABASE_URL", "<set>", "maxAttempts: 7", "walkBatchSize: 71"} {
		if !strings.Contains(printed, marker) {
			t.Fatalf("effective configuration missing %q:\n%s", marker, printed)
		}
	}
}

func TestConfigCheckReportsEveryProblem(t *testing.T) {
	t.Parallel()
	contents := strings.ReplaceAll(validConfig("127.0.0.1:0", "depth: 2"),
		"level: debug", "level: verbose")
	contents = strings.ReplaceAll(contents, "maxConns: 11", "maxConns: 0")
	path := writeConfig(t, contents)
	app := application{stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: testEnv}
	err := app.execute(context.Background(), []string{"config", "check", "--config", path})
	if err == nil || !strings.Contains(err.Error(), "database.maxConns") || !strings.Contains(err.Error(), "log.level") {
		t.Fatalf("config check error = %v, want both independent problems", err)
	}
}

func TestRunRefusesUnknownRoleBeforeOpeningDatabase(t *testing.T) {
	t.Parallel()
	app := application{stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: testEnv}
	for _, roles := range []string{"writer", ""} {
		err := app.runService(context.Background(), []string{"--config", "does-not-exist", "--roles", roles})
		var usage *usageError
		if !errors.As(err, &usage) || !strings.Contains(usage.usage, "sentinel run") {
			t.Fatalf("run roles %q error = %v, want usage error", roles, err)
		}
	}
}

func TestRunRefusesWrongSchemaVersion(t *testing.T) {
	pool, databaseURL := testkit.NewDBURL(t)
	if _, err := pool.Exec(context.Background(), `DELETE FROM schema_migrations
WHERE version = (SELECT max(version) FROM schema_migrations)`); err != nil {
		t.Fatal(err)
	}
	pool.Close()
	path := writeConfig(t, validConfig("127.0.0.1:0", "depth: 2"))
	app := application{
		stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}, clock: core.SystemClock{},
		env: valuesEnv(map[string]string{
			"TEST_DATABASE_URL": databaseURL, "TEST_WEBHOOK_URL": "https://hooks.invalid",
			"TEST_WEBHOOK_KEY": "key",
		}),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := app.runService(ctx, []string{"--config", path, "--roles", "api"})
	if err == nil || !strings.Contains(err.Error(), "this binary expects version") {
		t.Fatalf("run error = %v, want schema refusal", err)
	}
}

func TestRunRefusesAndAcceptsStoredFinalityChange(t *testing.T) {
	pool, databaseURL := testkit.NewDBURL(t)
	env := valuesEnv(map[string]string{
		"TEST_DATABASE_URL": databaseURL, "TEST_WEBHOOK_URL": "https://hooks.invalid",
		"TEST_WEBHOOK_KEY": "key",
	})
	initial, err := config.Parse([]byte(validConfig("bad address", "depth: 2")), env)
	if err != nil {
		t.Fatal(err)
	}
	if err := syncConfiguredChains(context.Background(), pool, initial, false, core.SystemClock{}.Now()); err != nil {
		t.Fatal(err)
	}
	pool.Close()

	changedPath := writeConfig(t, validConfig("127.0.0.1:0", "depth: 3"))
	app := application{stdout: &bytes.Buffer{}, stderr: &bytes.Buffer{}, clock: core.SystemClock{}, env: env}
	err = app.runService(context.Background(), []string{"--config", changedPath, "--roles", "indexer"})
	if err == nil || !strings.Contains(err.Error(), "finality depth stored=2 configured=3") {
		t.Fatalf("run without consent error = %v", err)
	}
	refusedPath := writeConfig(t, validConfig("bad address", "depth: 3"))
	err = app.runService(context.Background(), []string{
		"--config", refusedPath, "--roles", "indexer", "--accept-chain-change",
	})
	if err == nil || !strings.Contains(err.Error(), "listen on bad address") {
		t.Fatalf("run with consent error = %v, want listener refusal", err)
	}

	check, err := config.Parse([]byte(validConfig("127.0.0.1:0", "depth: 3")), env)
	if err != nil {
		t.Fatal(err)
	}
	checkPool, _, err := openConfiguredDatabase(context.Background(), check, "chain-change-check")
	if err != nil {
		t.Fatal(err)
	}
	defer checkPool.Close()
	var depth int64
	if err := checkPool.QueryRow(context.Background(), `SELECT finality_depth FROM chains WHERE chain_id = 111`).Scan(&depth); err != nil {
		t.Fatal(err)
	}
	if depth != 2 {
		t.Fatalf("stored finality depth = %d, want unchanged depth 2", depth)
	}
}

func TestRunComponentsJoinsEveryGoroutine(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	var running atomic.Int64
	entered := make(chan struct{}, 2)
	cancelledComponentExited := make(chan struct{})
	release := make(chan struct{})
	blocking := func(ctx context.Context) error {
		running.Add(1)
		defer running.Add(-1)
		entered <- struct{}{}
		<-release
		return ctx.Err()
	}
	cancellable := func(ctx context.Context) error {
		running.Add(1)
		defer running.Add(-1)
		entered <- struct{}{}
		<-ctx.Done()
		close(cancelledComponentExited)
		return ctx.Err()
	}
	done := make(chan error, 1)
	go func() {
		done <- runComponents(ctx, &http.Server{ReadHeaderTimeout: time.Second}, []namedComponent{
			{name: "cancellable", run: cancellable}, {name: "blocking", run: blocking},
		})
	}()
	for range 2 {
		receiveWithin(t, entered, "component start")
	}
	cancel()
	receiveWithin(t, cancelledComponentExited, "cancellable component exit")
	probe, probeCancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer probeCancel()
	select {
	case err := <-done:
		t.Fatalf("runComponents returned before every component exited: %v", err)
	case <-probe.Done():
	}
	close(release)
	if err := receiveWithin(t, done, "joined components"); err != nil {
		t.Fatal(err)
	}
	if count := running.Load(); count != 0 {
		t.Fatalf("%d component goroutines still running after run returned", count)
	}
}

func TestStaticHandlerServesSPAWithoutListingsOrHiddenFiles(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "index.html"), []byte("dashboard"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "app.js"), []byte("asset"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".secret"), []byte("hidden"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "assets"), 0o700); err != nil {
		t.Fatal(err)
	}
	static, err := staticHandler(root)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		path   string
		status int
		body   string
	}{
		{path: "/app.js", status: http.StatusOK, body: "asset"},
		{path: "/", status: http.StatusOK, body: "dashboard"},
		{path: "/messages", status: http.StatusOK, body: "dashboard"},
		{path: "/messages/0xabc", status: http.StatusOK, body: "dashboard"},
		{path: "/lanes/1-2", status: http.StatusOK, body: "dashboard"},
		{path: "/a.b/c", status: http.StatusOK, body: "dashboard"},
		{path: "/assets/", status: http.StatusOK, body: "dashboard"},
		{path: "/assets/missing.js", status: http.StatusNotFound, body: "404 page not found\n"},
		{path: "/favicon.ico", status: http.StatusNotFound, body: "404 page not found\n"},
		{path: "/.secret", status: http.StatusNotFound, body: "404 page not found\n"},
	}
	for _, test := range tests {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, test.path, nil)
		response := httptest.NewRecorder()
		static.ServeHTTP(response, request)
		if response.Code != test.status || response.Body.String() != test.body {
			t.Errorf("GET %s = %d %q, want %d %q", test.path, response.Code, response.Body.String(), test.status, test.body)
		}
	}
	assetRequest := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/app.js", nil)
	assetResponse := httptest.NewRecorder()
	static.ServeHTTP(assetResponse, assetRequest)
	if contentType := assetResponse.Header().Get("Content-Type"); !strings.Contains(contentType, "javascript") {
		t.Fatalf("app.js content type = %q, want JavaScript", contentType)
	}
	postResponse := serveTestRequest(t, static, http.MethodPost, "/app.js")
	if postResponse.Code != http.StatusMethodNotAllowed || postResponse.Header().Get("Allow") != "GET, HEAD" {
		t.Fatalf("POST /app.js = %d Allow %q, want 405 and GET, HEAD",
			postResponse.Code, postResponse.Header().Get("Allow"))
	}
}

func TestStaticHandlerConfinesSymbolicLinks(t *testing.T) {
	t.Parallel()
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "outside.txt")
	if err := os.WriteFile(outsideFile, []byte("outside secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	outsidePathFile := filepath.Join(outside, "secret")
	if err := os.WriteFile(outsidePathFile, []byte("directory secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("inside file", func(t *testing.T) {
		root := staticTestDirectory(t)
		if err := os.WriteFile(filepath.Join(root, "inside.txt"), []byte("inside asset"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("inside.txt", filepath.Join(root, "link.txt")); err != nil {
			t.Fatal(err)
		}
		static, err := staticHandler(root)
		if err != nil {
			t.Fatal(err)
		}
		response := serveTestRequest(t, static, http.MethodGet, "/link.txt")
		if response.Code != http.StatusOK || response.Body.String() != "inside asset" {
			t.Fatalf("linked asset = %d %q, want 200 inside asset", response.Code, response.Body.String())
		}
	})

	t.Run("outside file", func(t *testing.T) {
		root := staticTestDirectory(t)
		if err := os.Symlink(outsideFile, filepath.Join(root, "link.txt")); err != nil {
			t.Fatal(err)
		}
		static, err := staticHandler(root)
		if err != nil {
			t.Fatal(err)
		}
		response := serveTestRequest(t, static, http.MethodGet, "/link.txt")
		if response.Code != http.StatusNotFound || strings.Contains(response.Body.String(), "outside secret") {
			t.Fatalf("escaping file = %d %q, want 404 without outside content", response.Code, response.Body.String())
		}
	})

	t.Run("outside directory", func(t *testing.T) {
		root := staticTestDirectory(t)
		if err := os.Symlink(outside, filepath.Join(root, "outside")); err != nil {
			t.Fatal(err)
		}
		static, err := staticHandler(root)
		if err != nil {
			t.Fatal(err)
		}
		response := serveTestRequest(t, static, http.MethodGet, "/outside/secret")
		if response.Code != http.StatusNotFound || strings.Contains(response.Body.String(), "directory secret") {
			t.Fatalf("escaping directory = %d %q, want 404 without outside content", response.Code, response.Body.String())
		}
	})

	t.Run("outside index", func(t *testing.T) {
		root := t.TempDir()
		if err := os.Symlink(outsideFile, filepath.Join(root, "index.html")); err != nil {
			t.Fatal(err)
		}
		_, err := staticHandler(root)
		if err == nil || !strings.Contains(err.Error(), "static index within configured directory") {
			t.Fatalf("staticHandler error = %v, want confined-index error", err)
		}
	})
}

func TestProcessHandlerReservesEveryAPISlashPath(t *testing.T) {
	for _, matchingFiles := range []bool{false, true} {
		t.Run(fmt.Sprintf("matching files %t", matchingFiles), func(t *testing.T) {
			root := staticTestDirectory(t)
			if matchingFiles {
				for name, contents := range map[string]string{
					"api/private":     "private file",
					"api/v2/messages": "v2 file",
					"api/index.html":  "api page",
				} {
					fullName := filepath.Join(root, filepath.FromSlash(name))
					if err := os.MkdirAll(filepath.Dir(fullName), 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(fullName, []byte(contents), 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}
			handler := newProcessStaticHandler(t, root)
			for _, requestPath := range []string{"/api/private", "/api/v2/messages", "/api/"} {
				response := serveTestRequest(t, handler, http.MethodGet, requestPath)
				if response.Code != http.StatusNotFound || strings.Contains(response.Body.String(), "dashboard") {
					t.Errorf("GET %s = %d %q, want 404 without dashboard", requestPath, response.Code, response.Body.String())
				}
			}
			response := serveTestRequest(t, handler, http.MethodGet, "/api")
			if response.Code != http.StatusOK || response.Body.String() != "dashboard" {
				t.Fatalf("GET /api = %d %q, want dashboard route", response.Code, response.Body.String())
			}
		})
	}
}

func TestProcessHandlerResponseContract(t *testing.T) {
	root := t.TempDir()
	assets := map[string]struct {
		body        []byte
		contentType string
	}{
		"index.html":       {body: []byte("<!doctype html><title>dashboard</title>"), contentType: "text/html; charset=utf-8"},
		"app.js":           {body: []byte("export {};"), contentType: "text/javascript; charset=utf-8"},
		"module.mjs":       {body: []byte("export {};"), contentType: "text/javascript; charset=utf-8"},
		"app.css":          {body: []byte("body{}"), contentType: "text/css; charset=utf-8"},
		"notes.txt":        {body: []byte("notes"), contentType: "text/plain; charset=utf-8"},
		"logo.svg":         {body: []byte("<svg></svg>"), contentType: "image/svg+xml"},
		"data.json":        {body: []byte("{}"), contentType: "application/json"},
		"site.webmanifest": {body: []byte("{}"), contentType: "application/manifest+json"},
		"feed.xml":         {body: []byte("<feed></feed>"), contentType: "application/xml"},
		"icon.ico":         {body: []byte{0, 0, 1, 0}, contentType: "image/x-icon"},
		"image.png":        {body: []byte("not decoded by the handler"), contentType: "image/png"},
		"font.woff2":       {body: []byte("font"), contentType: "font/woff2"},
		"app.js.map":       {body: []byte("{}"), contentType: "application/json"},
		"NOTICE":           {body: []byte("plain text"), contentType: "text/plain; charset=utf-8"},
	}
	for name, asset := range assets {
		if err := os.WriteFile(filepath.Join(root, name), asset.body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	pool, _ := testkit.NewDBURL(t)
	t.Cleanup(pool.Close)
	metrics := newSharedRegistry()
	apiServer, err := api.New(pool, core.SystemClock{}, api.DefaultConfig(), metrics)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(apiServer.Close)
	configured := &config.Config{
		HTTP: config.HTTPConfig{StaticDir: root, CORSOrigins: []string{"https://dashboard.invalid"}},
		API:  config.APIConfig{QueryTimeout: time.Second},
	}
	var schemaVersion int
	if err := pool.QueryRow(t.Context(), `SELECT max(version) FROM schema_migrations`).Scan(&schemaVersion); err != nil {
		t.Fatal(err)
	}
	handler, err := processHandler(configured, pool, schemaVersion, metrics, apiServer)
	if err != nil {
		t.Fatal(err)
	}
	notReady, err := processHandler(configured, pool, schemaVersion+1, metrics, apiServer)
	if err != nil {
		t.Fatal(err)
	}
	type testCase struct {
		name, method, path string
		handler            http.Handler
		status             int
		allow, contentType string
		origin             string
	}
	tests := []testCase{
		{name: "health get", method: http.MethodGet, path: "/healthz", status: http.StatusOK},
		{name: "health head", method: http.MethodHead, path: "/healthz", status: http.StatusOK},
		{name: "health post", method: http.MethodPost, path: "/healthz", status: http.StatusMethodNotAllowed, allow: "GET, HEAD"},
		{name: "ready head", method: http.MethodHead, path: "/readyz", status: http.StatusOK},
		{name: "ready unavailable", method: http.MethodGet, path: "/readyz", handler: notReady, status: http.StatusServiceUnavailable},
		{name: "metrics get", method: http.MethodGet, path: "/metrics", status: http.StatusOK},
		{name: "metrics head", method: http.MethodHead, path: "/metrics", status: http.StatusOK},
		{name: "metrics post", method: http.MethodPost, path: "/metrics", status: http.StatusMethodNotAllowed, allow: "GET, HEAD"},
		{name: "api bad request", method: http.MethodGet, path: "/api/v1/meta?unexpected=true", status: http.StatusBadRequest},
		{name: "api not found", method: http.MethodGet, path: "/api/v1/not-an-operation", status: http.StatusNotFound},
		{name: "api method", method: http.MethodPost, path: "/api/v1/meta", status: http.StatusMethodNotAllowed, allow: "GET, HEAD"},
		{name: "event stream head", method: http.MethodHead, path: "/api/v1/stream", status: http.StatusOK},
		{name: "reserved api path", method: http.MethodGet, path: "/api/private", status: http.StatusNotFound},
		{name: "static missing", method: http.MethodGet, path: "/missing.js", status: http.StatusNotFound},
		{name: "static fallback get", method: http.MethodGet, path: "/lanes/1/2", status: http.StatusOK, contentType: "text/html; charset=utf-8"},
		{name: "static fallback head", method: http.MethodHead, path: "/lanes/1/2", status: http.StatusOK, contentType: "text/html; charset=utf-8"},
		{name: "cors preflight", method: http.MethodOptions, path: "/api/v1/meta", status: http.StatusMethodNotAllowed,
			allow: "GET, HEAD", origin: "https://dashboard.invalid"},
	}
	for name, asset := range assets {
		tests = append(tests, testCase{name: "static " + name, method: http.MethodGet,
			path: "/" + name, status: http.StatusOK, contentType: asset.contentType})
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			selected := test.handler
			if selected == nil {
				selected = handler
			}
			request := httptest.NewRequestWithContext(t.Context(), test.method, test.path, nil)
			if test.origin != "" {
				request.Header.Set("Origin", test.origin)
			}
			response := httptest.NewRecorder()
			selected.ServeHTTP(response, request)
			if response.Code != test.status {
				t.Fatalf("%s %s = %d body %q, want %d", test.method, test.path,
					response.Code, response.Body.String(), test.status)
			}
			for name, want := range map[string]string{
				"X-Content-Type-Options":  "nosniff",
				"X-Frame-Options":         "DENY",
				"Content-Security-Policy": "frame-ancestors 'none'",
				"Referrer-Policy":         "no-referrer",
			} {
				if got := response.Header().Get(name); got != want {
					t.Errorf("%s = %q, want %q", name, got, want)
				}
			}
			if response.Header().Get("X-Request-Id") == "" {
				t.Error("X-Request-Id is empty")
			}
			if got := response.Header().Get("Allow"); got != test.allow {
				t.Errorf("Allow = %q, want %q", got, test.allow)
			}
			if test.contentType != "" && response.Header().Get("Content-Type") != test.contentType {
				t.Errorf("Content-Type = %q, want %q", response.Header().Get("Content-Type"), test.contentType)
			}
			if test.method == http.MethodHead && response.Body.Len() != 0 {
				t.Errorf("HEAD body = %q, want empty", response.Body.String())
			}
			if test.origin != "" && response.Header().Get("Access-Control-Allow-Origin") != test.origin {
				t.Errorf("Access-Control-Allow-Origin = %q, want %q",
					response.Header().Get("Access-Control-Allow-Origin"), test.origin)
			}
		})
	}
}

func TestSingleProviderWarningUsesResolvedProviders(t *testing.T) {
	t.Parallel()
	var output bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	warnSingleProviders(logger, &config.Config{Chains: []config.ChainConfig{
		{Name: "one", Providers: []config.ProviderConfig{{Name: "only"}}},
		{Name: "optional-missing", Providers: []config.ProviderConfig{{Name: "only"}, {Name: "missing", Excluded: true}}},
		{Name: "two", Providers: []config.ProviderConfig{{Name: "first"}, {Name: "second"}}},
	}})
	logs := output.String()
	if strings.Count(logs, "second reads go to the same provider") != 2 ||
		!strings.Contains(logs, `"chain":"one"`) ||
		!strings.Contains(logs, `"chain":"optional-missing"`) ||
		strings.Contains(logs, `"chain":"two"`) {
		t.Fatalf("warnings = %s", logs)
	}
}

func staticTestDirectory(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "index.html"), []byte("dashboard"), 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

func serveTestRequest(t *testing.T, handler http.Handler, method, requestPath string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), method, requestPath, nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func newProcessStaticHandler(t *testing.T, root string) http.Handler {
	t.Helper()
	pool, _ := testkit.NewDBURL(t)
	t.Cleanup(pool.Close)
	metrics := newSharedRegistry()
	apiServer, err := api.New(pool, core.SystemClock{}, api.DefaultConfig(), metrics)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(apiServer.Close)
	configured := &config.Config{
		HTTP: config.HTTPConfig{StaticDir: root},
		API:  config.APIConfig{QueryTimeout: time.Second},
	}
	handler, err := processHandler(configured, pool, 1, metrics, apiServer)
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

func TestSecondSignalForcesExitWhileAServiceComponentIsStuck(t *testing.T) {
	t.Parallel()
	clock := testkit.NewClock(time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC))
	ctx, cancel := context.WithCancel(context.Background())
	signals := make(chan os.Signal, 2)
	serviceDone := make(chan struct{})
	release := make(chan struct{})
	componentStarted := make(chan struct{})
	runDone := make(chan error, 1)
	go func() {
		runDone <- runComponents(ctx, &http.Server{ReadHeaderTimeout: time.Second}, []namedComponent{{
			name: "stuck role",
			run: func(context.Context) error {
				close(componentStarted)
				<-release
				return nil
			},
		}})
		close(serviceDone)
	}()
	<-componentStarted
	exitCode := make(chan int, 1)
	go superviseSignals(signals, serviceDone, cancel, clock, &bytes.Buffer{}, func(code int) { exitCode <- code })
	signals <- syscall.SIGTERM
	<-ctx.Done()
	select {
	case <-serviceDone:
		t.Fatal("service returned while its component was still stuck")
	default:
	}
	signals <- syscall.SIGINT
	if code := receiveWithin(t, exitCode, "forced exit"); code != 1 {
		t.Fatalf("forced exit code = %d, want 1", code)
	}
	close(release)
	if err := receiveWithin(t, runDone, "service completion"); err != nil {
		t.Fatal(err)
	}
}

func receiveWithin[T any](t *testing.T, channel <-chan T, description string) T {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	select {
	case value := <-channel:
		return value
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s", description)
		var zero T
		return zero
	}
}

func writeConfig(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sentinel.yaml")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func valuesEnv(values map[string]string) config.Env {
	return func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	}
}

func closedEnv(string) (string, bool) { return "", false }

func testEnv(name string) (string, bool) {
	return valuesEnv(map[string]string{
		"TEST_DATABASE_URL": "postgres://database.invalid/sentinel",
		"TEST_WEBHOOK_URL":  "https://hooks.invalid",
		"TEST_WEBHOOK_KEY":  "key",
	})(name)
}

func validConfig(listen, finality string) string {
	return `database:
  urlEnv: TEST_DATABASE_URL
  maxConns: 11
http:
  listen: ` + listen + `
  corsOrigins: [https://dashboard.invalid]
log: {level: debug, format: text}
rpc:
  timeout: 3s
  maxAttempts: 7
  baseBackoff: 100ms
  maxBackoff: 4s
  maxRetryAfter: 5s
  ratePerSecond: 12
  burst: 13
  maxConcurrency: 3
  failureThreshold: 4
  openFor: 6s
  maxOpenFor: 7s
  maxHeadLag: 8s
  probeInterval: 9s
  maxBatch: 5
  maxRange: 900
  methodFailureThreshold: 6
  methodCooldown: 10s
  maxMethodCooldown: 20s
  historyFloorSlack: 17
  maxResponseBytes: 100000
  statusWindow: 30s
chain: {walkBatchSize: 71}
ingest:
  initialSpan: 20
  maxSpan: 30
  maxLogsPerBatch: 40
  spanMemory: 41s
  backfillWorkers: 42
  backfillSegment: 43
  staleObservations: 24
  poisonAttempts: 4
  haltedRetryInterval: 44s
  degradedAfter: 45s
  reconcileInterval: 46s
coord:
  leaseTTL: 47s
  standbyInterval: 48s
  txStatementTimeout: 4s
  outboxVisibility: 50s
  deliveryTimeout: 21s
  outboxMaxAttempts: 9
maintenance:
  outboxRetention: 51h
  reconcileRunRetention: 52h
  orphanedLogRetention: 53h
  retentionBatch: 54
  retentionInterval: 55s
registry: {refreshInterval: 56s, statusInterval: 57s}
lifecycle:
  maxObservationGap: 58s
  advanceBatch: 59
  maxRootSpan: 60
  enrichAttempts: 6
  enrichRetryBase: 7s
alert:
  evaluateInterval: 61s
  delayedAfter: 2m
  stalledAfter: 3m
  delayedLookback: 4m
  failedAfter: 62s
  failedLookback: 5m
  commitExecutionBudget: 63s
  commitLookback: 6m
  evidenceLimit: 64
  scanLimit: 65
  lanes:
    - {source: local-a, dest: "222", delayedAfter: 2m30s, stalledAfter: 3m30s}
  rules:
    lane_disabled: {enabled: false}
  channels:
    - name: webhook
      type: webhook
      minSeverity: warning
      kinds: [messages_delayed]
      dataSources: [simulated]
      urlEnv: TEST_WEBHOOK_URL
      secretEnv: TEST_WEBHOOK_KEY
api:
  queryTimeout: 66s
  flagScanLimit: 67
  commitRootLimit: 68
  streamCoalesce: 68ms
  streamMaxClients: 69
chains:
  - name: local-a
    chainId: 111
    selector: "1111"
    displayName: Local A
    networkType: local
    dataSource: simulated
    finality: {mode: depth, ` + finality + `, safeTag: true}
    router: "0x0000000000000000000000000000000000000001"
    pollInterval: 10s
    liveLagBlocks: 12
    headStallAfter: 13s
    expectedFinality: 14s
    finalityStallAfter: 15m
    start: {headMinus: 16}
    remoteSelectors: ["222"]
    extraContracts:
      - address: "0x0000000000000000000000000000000000000002"
        role: onramp
        family: "2.0"
        remoteSelector: "222"
    providers:
      - name: scripted
        url: http://127.0.0.1:18545
        timeout: 17s
        ratePerSecond: 18
        burst: 19
        maxConcurrency: 2
        maxBatch: 3
        maxRange: 400
        maxResponseBytes: 500000
`
}
