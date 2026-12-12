package api

import (
	"context"
	"net/http"
	"runtime"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestQueriesAreReadOnlyAndTimedOut(t *testing.T) {
	pool, server, httpServer, _ := newMessageTestServer(t)
	server.query("/test/read-only", func(ctx context.Context, tx pgx.Tx, _ *http.Request) (queryResult, *apiError) {
		_, err := tx.Exec(ctx, `INSERT INTO lanes (source_selector, dest_selector, created_at)
VALUES (1, 2, $1)`, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		return queryResult{Status: http.StatusOK, Body: object{"writeRejected": err != nil}}, nil
	})
	result := getObject(t, httpServer.Client(), httpServer.URL+"/test/read-only", http.StatusInternalServerError)
	if result["detail"] != "the request could not be completed" {
		t.Fatalf("write rejection problem = %#v", result)
	}
	var count int64
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM lanes
WHERE source_selector = 1 AND dest_selector = 2`).Scan(&count); err != nil {
		t.Fatalf("count forbidden write: %v", err)
	}
	if count != 0 {
		t.Fatalf("read-only handler wrote %d rows", count)
	}

	server.config.QueryTimeout = 20 * time.Millisecond
	server.query("/test/slow", func(ctx context.Context, tx pgx.Tx, _ *http.Request) (queryResult, *apiError) {
		if _, err := tx.Exec(ctx, `SELECT pg_sleep(1)`); err != nil {
			return queryResult{}, internalError(err)
		}
		return queryResult{Status: http.StatusOK, Body: object{}}, nil
	})
	problem := getObject(t, httpServer.Client(), httpServer.URL+"/test/slow", http.StatusInternalServerError)
	if problem["detail"] != "the request could not be completed" {
		t.Fatalf("timeout problem = %#v", problem)
	}
}

func TestQueryTransactionSettingsAndSnapshot(t *testing.T) {
	pool, server, httpServer, clock := newMessageTestServer(t)
	server.config.QueryTimeout = 1500 * time.Millisecond
	server.query("/test/transaction-settings", func(ctx context.Context, tx pgx.Tx, _ *http.Request) (queryResult, *apiError) {
		var isolation, readOnly, timeout string
		if err := tx.QueryRow(ctx, `SELECT current_setting('transaction_isolation'),
current_setting('transaction_read_only'), current_setting('statement_timeout')`).
			Scan(&isolation, &readOnly, &timeout); err != nil {
			return queryResult{}, internalError(err)
		}
		return queryResult{Status: http.StatusOK, Body: object{
			"isolation": isolation, "readOnly": readOnly, "timeout": timeout,
		}}, nil
	})
	settings := getObject(t, httpServer.Client(), httpServer.URL+"/test/transaction-settings", http.StatusOK)
	if settings["isolation"] != "repeatable read" || settings["readOnly"] != "on" || settings["timeout"] != "1500ms" {
		t.Fatalf("transaction settings = %#v", settings)
	}

	server.query("/test/snapshot", func(ctx context.Context, tx pgx.Tx, _ *http.Request) (queryResult, *apiError) {
		var before, after int64
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM lanes`).Scan(&before); err != nil {
			return queryResult{}, internalError(err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO lanes (source_selector, dest_selector, created_at)
VALUES (11, 12, $1)`, clock.Now()); err != nil {
			return queryResult{}, internalError(err)
		}
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM lanes`).Scan(&after); err != nil {
			return queryResult{}, internalError(err)
		}
		return queryResult{Status: http.StatusOK, Body: object{"before": before, "after": after}}, nil
	})
	snapshot := getObject(t, httpServer.Client(), httpServer.URL+"/test/snapshot", http.StatusOK)
	if snapshot["before"] != snapshot["after"] {
		t.Fatalf("request saw a commit made between reads: %#v", snapshot)
	}
}

func TestPanicReturnsProblemAndReleasesTransaction(t *testing.T) {
	pool, server, httpServer, _ := newMessageTestServer(t)
	server.Close()
	server.query("/test/panic", func(context.Context, pgx.Tx, *http.Request) (queryResult, *apiError) {
		panic("forced handler panic")
	})
	problem := getObject(t, httpServer.Client(), httpServer.URL+"/test/panic", http.StatusInternalServerError)
	if problem["detail"] != "the request could not be completed" {
		t.Fatalf("panic problem = %#v", problem)
	}
	for attempt := 0; attempt < 10_000 && pool.Stat().AcquiredConns() != 0; attempt++ {
		runtime.Gosched()
	}
	if acquired := pool.Stat().AcquiredConns(); acquired != 0 {
		t.Fatalf("pool has %d acquired connections after panic", acquired)
	}
	getObject(t, httpServer.Client(), httpServer.URL+"/api/v1/meta", http.StatusOK)
}
