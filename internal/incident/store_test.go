package incident

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/paulgs9988/ccip-sentinel/internal/coord"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/internal/store"
	"github.com/paulgs9988/ccip-sentinel/internal/testkit"
)

var incidentTestStart = time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)

func awaitIncidentValue[T any](t *testing.T, values <-chan T, description string) T {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	select {
	case value := <-values:
		return value
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s", description)
		panic("unreachable")
	}
}

func newTestStore(t *testing.T) (*Store, *pgxpool.Pool, *testkit.Clock) {
	t.Helper()
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(incidentTestStart)
	outbox := coord.NewOutbox(pool, clock, nil)
	return NewStore(pool, outbox, nil), pool, clock
}

func testIncident(at time.Time) core.Incident {
	return core.Incident{
		Kind:       core.IncidentMessagesDelayed,
		Key:        "message-1",
		Severity:   core.SeverityInfo,
		Title:      "A message is delayed",
		Summary:    "The message has exceeded its expected duration.",
		Provenance: core.Inferred,
		DataSource: core.DataSimulated,
		Evidence:   []core.Evidence{{Label: "age", Value: "10m"}},
		At:         at,
	}
}

func openIncident(t *testing.T, store *Store, pool *pgxpool.Pool, incident core.Incident) (int64, bool) {
	t.Helper()
	var id int64
	var opened bool
	err := storepkgInTx(context.Background(), pool, func(tx pgx.Tx) error {
		var err error
		id, opened, err = store.Open(context.Background(), tx, incident)
		return err
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return id, opened
}

// This alias keeps helper call sites distinct from Store values.
func storepkgInTx(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) error {
	return store.InTx(ctx, pool, fn)
}

func TestOpenCreatesOneIncidentAndOpenedMessage(t *testing.T) {
	store, pool, _ := newTestStore(t)
	incident := testIncident(incidentTestStart)
	id, opened := openIncident(t, store, pool, incident)
	if !opened || id == 0 {
		t.Fatalf("Open = (%d, %v)", id, opened)
	}
	var count int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM incidents`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("incident count = %d", count)
	}
	assertIncidentMessage(t, pool, id, "opened", core.IncidentOpened, core.SeverityInfo)
}

func TestOpenAgainRefreshesWithoutAnotherMessage(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	id, _ := openIncident(t, store, pool, incident)
	clock.Advance(time.Minute)
	incident.Title = "Updated title"
	incident.Summary = "Updated summary"
	incident.Evidence = []core.Evidence{{Label: "age", Value: "11m"}}
	incident.At = clock.Now()
	refreshedID, opened := openIncident(t, store, pool, incident)
	if opened || refreshedID != id {
		t.Fatalf("refresh = (%d, %v), want (%d, false)", refreshedID, opened, id)
	}
	var title, summary string
	var evidence []byte
	var updated time.Time
	if err := pool.QueryRow(context.Background(), `
SELECT title, summary, evidence, updated_at FROM incidents WHERE id = $1`, id).Scan(
		&title, &summary, &evidence, &updated); err != nil {
		t.Fatal(err)
	}
	if title != incident.Title || summary != incident.Summary || !updated.Equal(incident.At) {
		t.Fatalf("refreshed row = (%q, %q, %v)", title, summary, updated)
	}
	var messages int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox`).Scan(&messages); err != nil {
		t.Fatal(err)
	}
	if messages != 1 {
		t.Fatalf("outbox count = %d, want 1", messages)
	}
}

func TestEscalationKeyIncludesSeverityAndEventMilliseconds(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	incident.Severity = core.SeverityWarning
	id, _ := openIncident(t, store, pool, incident)

	incident.Severity = core.SeverityCritical
	incident.At = clock.Now().Add(time.Minute)
	openIncident(t, store, pool, incident)
	firstEscalationAt := incident.At
	incident.Severity = core.SeverityWarning
	incident.At = incident.At.Add(time.Minute)
	openIncident(t, store, pool, incident)
	incident.Severity = core.SeverityCritical
	incident.At = incident.At.Add(time.Minute)
	openIncident(t, store, pool, incident)
	secondEscalationAt := incident.At
	incident.Severity = core.SeverityWarning
	incident.At = incident.At.Add(time.Minute)
	openIncident(t, store, pool, incident)

	var keys []string
	rows, err := pool.Query(context.Background(), `SELECT dedup_key FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	wantOpened := formatKey(id, "opened")
	wantFirst := formatKey(id, fmt.Sprintf("escalated/critical/%d", firstEscalationAt.UnixMilli()))
	wantSecond := formatKey(id, fmt.Sprintf("escalated/critical/%d", secondEscalationAt.UnixMilli()))
	if len(keys) != 3 || keys[0] != wantOpened || keys[1] != wantFirst || keys[2] != wantSecond {
		t.Fatalf("outbox keys = %v, want [%s %s %s]", keys, wantOpened, wantFirst, wantSecond)
	}
	assertIncidentMessage(t, pool, id, fmt.Sprintf("escalated/critical/%d", firstEscalationAt.UnixMilli()), core.IncidentEscalated, core.SeverityCritical)
	assertIncidentMessage(t, pool, id, fmt.Sprintf("escalated/critical/%d", secondEscalationAt.UnixMilli()), core.IncidentEscalated, core.SeverityCritical)
}

func TestSeverityLoweringEnqueuesNothing(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	incident.Severity = core.SeverityCritical
	openIncident(t, store, pool, incident)
	incident.Severity = core.SeverityWarning
	incident.At = clock.Now().Add(time.Minute)
	openIncident(t, store, pool, incident)
	var count int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("outbox count = %d, want opened message only", count)
	}
}

func TestRepeatingSameSeverityRiseEnqueuesOneEscalation(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	id, _ := openIncident(t, store, pool, incident)
	incident.Severity = core.SeverityWarning
	incident.At = incident.At.Add(time.Minute)
	openIncident(t, store, pool, incident)
	incident.At = incident.At.Add(time.Minute)
	openIncident(t, store, pool, incident)
	var escalations int
	if err := pool.QueryRow(context.Background(), `
SELECT count(*) FROM outbox WHERE dedup_key LIKE $1`, fmt.Sprintf("%d/escalated/warning/%%", id)).Scan(&escalations); err != nil {
		t.Fatal(err)
	}
	if escalations != 1 {
		t.Fatalf("warning escalations = %d, want 1", escalations)
	}
}

func TestResolveClosesOpenIncidentAndEnqueuesResolved(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	id, _ := openIncident(t, store, pool, incident)
	clock.Advance(time.Minute)
	var resolved bool
	if err := storepkgInTx(context.Background(), pool, func(tx pgx.Tx) error {
		var err error
		resolved, err = store.Resolve(context.Background(), tx, incident.Kind, incident.Key, core.ResolutionCleared, clock.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !resolved {
		t.Fatal("Resolve reported false")
	}
	var status string
	var resolvedAt *time.Time
	var resolution *string
	if err := pool.QueryRow(context.Background(),
		`SELECT status, resolved_at, resolution FROM incidents WHERE id = $1`, id).Scan(&status, &resolvedAt, &resolution); err != nil {
		t.Fatal(err)
	}
	if status != "resolved" || resolvedAt == nil || !resolvedAt.Equal(clock.Now()) {
		t.Fatalf("resolved row = (%q, %v)", status, resolvedAt)
	}
	if resolution == nil || *resolution != "cleared" {
		t.Fatalf("resolution = %v, want cleared", resolution)
	}
	assertIncidentMessage(t, pool, id, "resolved", core.IncidentResolved, core.SeverityInfo)
}

func TestResolveRecordsThatTheEvidenceExpired(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	id, _ := openIncident(t, store, pool, incident)
	clock.Advance(time.Minute)
	if err := storepkgInTx(context.Background(), pool, func(tx pgx.Tx) error {
		resolved, err := store.Resolve(context.Background(), tx, incident.Kind, incident.Key, core.ResolutionExpired, clock.Now())
		if err == nil && !resolved {
			t.Error("Resolve reported false")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var status, resolution string
	if err := pool.QueryRow(context.Background(),
		`SELECT status, resolution FROM incidents WHERE id = $1`, id).Scan(&status, &resolution); err != nil {
		t.Fatal(err)
	}
	if status != "resolved" || resolution != "expired" {
		t.Fatalf("resolved row = (%q, %q), want (resolved, expired)", status, resolution)
	}
	assertIncidentMessage(t, pool, id, "resolved", core.IncidentResolved, core.SeverityInfo)
}

func TestResolveRefusesAnUnknownResolutionAndWritesNothing(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	id, _ := openIncident(t, store, pool, incident)
	for _, resolution := range []core.IncidentResolution{"", "fixed"} {
		err := storepkgInTx(context.Background(), pool, func(tx pgx.Tx) error {
			_, err := store.Resolve(context.Background(), tx, incident.Kind, incident.Key, resolution, clock.Now())
			return err
		})
		if core.KindOf(err) != core.KindInvalidRequest {
			t.Fatalf("Resolve(%q) error = %v, want an invalid request", resolution, err)
		}
	}
	var status string
	var messages int
	if err := pool.QueryRow(context.Background(), `SELECT status FROM incidents WHERE id = $1`, id).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM outbox WHERE dedup_key = $1`, fmt.Sprintf("%d/resolved", id)).Scan(&messages); err != nil {
		t.Fatal(err)
	}
	if status != "open" || messages != 0 {
		t.Fatalf("after refused resolutions: status %q, resolved messages %d; want open, 0", status, messages)
	}
}

func TestResolveWithNothingOpenIsNoop(t *testing.T) {
	store, pool, clock := newTestStore(t)
	var resolved bool
	if err := storepkgInTx(context.Background(), pool, func(tx pgx.Tx) error {
		var err error
		resolved, err = store.Resolve(context.Background(), tx, core.IncidentChainHalted, "missing", core.ResolutionCleared, clock.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if resolved {
		t.Fatal("Resolve reported true for missing incident")
	}
}

func TestOpenAfterResolveCreatesNewIncidentID(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	first, _ := openIncident(t, store, pool, incident)
	if err := storepkgInTx(context.Background(), pool, func(tx pgx.Tx) error {
		_, err := store.Resolve(context.Background(), tx, incident.Kind, incident.Key, core.ResolutionCleared, clock.Now())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)
	incident.At = clock.Now()
	second, opened := openIncident(t, store, pool, incident)
	if !opened || second == first {
		t.Fatalf("second Open = (%d, %v), first id %d", second, opened, first)
	}
}

func TestIncidentAndOutboxBothRollbackWithCallerTransaction(t *testing.T) {
	store, pool, clock := newTestStore(t)
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Open(context.Background(), tx, testIncident(clock.Now())); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(context.Background()); err != nil {
		t.Fatal(err)
	}
	var incidents, messages int
	if err := pool.QueryRow(context.Background(), `SELECT
 (SELECT count(*) FROM incidents), (SELECT count(*) FROM outbox)`).Scan(&incidents, &messages); err != nil {
		t.Fatal(err)
	}
	if incidents != 0 || messages != 0 {
		t.Fatalf("after rollback incidents=%d messages=%d", incidents, messages)
	}
}

func TestConcurrentOpenWaitsForUncommittedOpenAndCreatesOneIncident(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	tx1, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx1.Rollback(context.Background()) })
	firstID, opened, err := store.Open(context.Background(), tx1, incident)
	if err != nil || !opened {
		t.Fatalf("first Open = (%d, %v, %v)", firstID, opened, err)
	}
	type result struct {
		id     int64
		opened bool
		err    error
	}
	second := make(chan result, 1)
	go func() {
		var got result
		got.err = storepkgInTx(context.Background(), pool, func(tx pgx.Tx) error {
			got.id, got.opened, got.err = store.Open(context.Background(), tx, incident)
			return got.err
		})
		second <- got
	}()
	waitForIncidentQueryBlocked(t, pool, "%INSERT INTO incidents%")
	select {
	case got := <-second:
		t.Fatalf("second Open completed before first committed: %+v", got)
	default:
	}
	if err := tx1.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := awaitIncidentValue(t, second, "concurrent Open after commit")
	if got.err != nil || got.opened || got.id != firstID {
		t.Fatalf("second Open = %+v, want existing id %d", got, firstID)
	}
	var incidentCount, messageCount int
	if err := pool.QueryRow(context.Background(), `SELECT
 (SELECT count(*) FROM incidents), (SELECT count(*) FROM outbox)`).Scan(&incidentCount, &messageCount); err != nil {
		t.Fatal(err)
	}
	if incidentCount != 1 || messageCount != 1 {
		t.Fatalf("incidents=%d messages=%d", incidentCount, messageCount)
	}
}

func TestConcurrentOpenAfterUncommittedOpenRollsBackOpensIncident(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	tx1, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx1.Rollback(context.Background()) })
	firstID, opened, err := store.Open(context.Background(), tx1, incident)
	if err != nil || !opened {
		t.Fatalf("first Open = (%d, %v, %v)", firstID, opened, err)
	}
	type result struct {
		id     int64
		opened bool
		err    error
	}
	second := make(chan result, 1)
	go func() {
		var got result
		got.err = storepkgInTx(context.Background(), pool, func(tx pgx.Tx) error {
			got.id, got.opened, got.err = store.Open(context.Background(), tx, incident)
			return got.err
		})
		second <- got
	}()
	waitForIncidentQueryBlocked(t, pool, "%INSERT INTO incidents%")
	if err := tx1.Rollback(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := awaitIncidentValue(t, second, "concurrent Open after rollback")
	if got.err != nil || !got.opened || got.id == firstID {
		t.Fatalf("second Open after rollback = %+v, rolled-back id %d", got, firstID)
	}
	var incidents, messages int
	if err := pool.QueryRow(context.Background(), `SELECT
 (SELECT count(*) FROM incidents), (SELECT count(*) FROM outbox)`).Scan(&incidents, &messages); err != nil {
		t.Fatal(err)
	}
	if incidents != 1 || messages != 1 {
		t.Fatalf("incidents=%d messages=%d", incidents, messages)
	}
}

func TestOpenBehindInFlightResolveCreatesNewIncidentID(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	firstID, _ := openIncident(t, store, pool, incident)
	tx1, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx1.Rollback(context.Background()) })
	resolved, err := store.Resolve(context.Background(), tx1, incident.Kind, incident.Key, core.ResolutionCleared, clock.Now().Add(time.Minute))
	if err != nil || !resolved {
		t.Fatalf("Resolve = (%v, %v)", resolved, err)
	}
	incident.At = clock.Now().Add(2 * time.Minute)
	type result struct {
		id     int64
		opened bool
		err    error
	}
	second := make(chan result, 1)
	go func() {
		var got result
		got.err = storepkgInTx(context.Background(), pool, func(tx pgx.Tx) error {
			got.id, got.opened, got.err = store.Open(context.Background(), tx, incident)
			return got.err
		})
		second <- got
	}()
	waitForIncidentQueryBlocked(t, pool, "%SELECT id, severity%")
	if err := tx1.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := awaitIncidentValue(t, second, "Open after in-flight Resolve")
	if got.err != nil || !got.opened || got.id == firstID {
		t.Fatalf("Open after in-flight Resolve = %+v, first id %d", got, firstID)
	}
}

func TestOpenJudgesEscalationAgainstLockedIncidentRow(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	id, _ := openIncident(t, store, pool, incident)
	tx1, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx1.Rollback(context.Background()) })
	critical := incident
	critical.Severity = core.SeverityCritical
	critical.At = critical.At.Add(time.Minute)
	if _, opened, err := store.Open(context.Background(), tx1, critical); err != nil || opened {
		t.Fatalf("critical refresh = (%v, %v)", opened, err)
	}
	warning := incident
	warning.Severity = core.SeverityWarning
	warning.At = warning.At.Add(2 * time.Minute)
	second := make(chan error, 1)
	go func() {
		second <- storepkgInTx(context.Background(), pool, func(tx pgx.Tx) error {
			_, _, err := store.Open(context.Background(), tx, warning)
			return err
		})
	}()
	waitForIncidentQueryBlocked(t, pool, "%SELECT id, severity%")
	if err := tx1.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := awaitIncidentValue(t, second, "locked-row severity refresh"); err != nil {
		t.Fatal(err)
	}
	var escalationKeys []string
	rows, err := pool.Query(context.Background(), `
SELECT dedup_key FROM outbox
WHERE dedup_key LIKE $1
ORDER BY id`, fmt.Sprintf("%d/escalated/%%", id))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		escalationKeys = append(escalationKeys, key)
	}
	want := formatKey(id, fmt.Sprintf("escalated/critical/%d", critical.At.UnixMilli()))
	if len(escalationKeys) != 1 || escalationKeys[0] != want {
		t.Fatalf("escalation keys = %v, want [%s]", escalationKeys, want)
	}
}

func TestRefreshReplacesSeverityAndEvidence(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	id, _ := openIncident(t, store, pool, incident)
	incident.Severity = core.SeverityWarning
	incident.Evidence = []core.Evidence{{Label: "age", Value: "20m"}, {Label: "blocks", Value: "100"}}
	incident.At = incident.At.Add(time.Minute)
	openIncident(t, store, pool, incident)
	var severity core.Severity
	var encoded []byte
	if err := pool.QueryRow(context.Background(), `SELECT severity, evidence FROM incidents WHERE id = $1`, id).Scan(&severity, &encoded); err != nil {
		t.Fatal(err)
	}
	var evidence []core.Evidence
	if err := json.Unmarshal(encoded, &evidence); err != nil {
		t.Fatal(err)
	}
	if severity != incident.Severity || len(evidence) != 2 || evidence[0] != incident.Evidence[0] || evidence[1] != incident.Evidence[1] {
		t.Fatalf("refreshed severity=%s evidence=%+v", severity, evidence)
	}
}

func TestRefreshTracksPeakSeverity(t *testing.T) {
	tests := []struct {
		name       string
		severities []core.Severity
		want       core.Severity
		wantPeak   sql.NullString
	}{
		{
			name: "fall", severities: []core.Severity{core.SeverityCritical, core.SeverityWarning},
			want: core.SeverityWarning, wantPeak: sql.NullString{String: string(core.SeverityCritical), Valid: true},
		},
		{
			name: "fall and rise again", severities: []core.Severity{core.SeverityCritical, core.SeverityInfo, core.SeverityWarning},
			want: core.SeverityWarning, wantPeak: sql.NullString{String: string(core.SeverityCritical), Valid: true},
		},
		{
			name: "rise only", severities: []core.Severity{core.SeverityWarning, core.SeverityCritical},
			want: core.SeverityCritical,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store, pool, clock := newTestStore(t)
			value := testIncident(clock.Now())
			value.Key = test.name
			value.Severity = test.severities[0]
			id, _ := openIncident(t, store, pool, value)
			for _, severity := range test.severities[1:] {
				clock.Advance(time.Minute)
				value.Severity = severity
				value.At = clock.Now()
				openIncident(t, store, pool, value)
			}
			var severity core.Severity
			var peak sql.NullString
			if err := pool.QueryRow(context.Background(), `
SELECT severity, peak_severity FROM incidents WHERE id = $1`, id).Scan(&severity, &peak); err != nil {
				t.Fatal(err)
			}
			if severity != test.want || peak != test.wantPeak {
				t.Fatalf("severity=%s peak=%+v, want severity=%s peak=%+v", severity, peak, test.want, test.wantPeak)
			}
		})
	}
}

func TestResolveLeavesAlreadyResolvedIncidentUnchanged(t *testing.T) {
	store, pool, clock := newTestStore(t)
	incident := testIncident(clock.Now())
	id, _ := openIncident(t, store, pool, incident)
	firstAt := clock.Now().Add(time.Minute)
	if err := storepkgInTx(context.Background(), pool, func(tx pgx.Tx) error {
		resolved, err := store.Resolve(context.Background(), tx, incident.Kind, incident.Key, core.ResolutionCleared, firstAt)
		if err == nil && !resolved {
			return fmt.Errorf("first Resolve reported false")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	secondAt := firstAt.Add(time.Minute)
	if err := storepkgInTx(context.Background(), pool, func(tx pgx.Tx) error {
		resolved, err := store.Resolve(context.Background(), tx, incident.Kind, incident.Key, core.ResolutionCleared, secondAt)
		if err == nil && resolved {
			return fmt.Errorf("second Resolve reported true")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var updatedAt, resolvedAt time.Time
	if err := pool.QueryRow(context.Background(), `SELECT updated_at, resolved_at FROM incidents WHERE id = $1`, id).Scan(&updatedAt, &resolvedAt); err != nil {
		t.Fatal(err)
	}
	var messages int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE dedup_key = $1`, formatKey(id, "resolved")).Scan(&messages); err != nil {
		t.Fatal(err)
	}
	if !updatedAt.Equal(firstAt) || !resolvedAt.Equal(firstAt) || messages != 1 {
		t.Fatalf("resolved row updated=%v resolved=%v messages=%d", updatedAt, resolvedAt, messages)
	}
}

func waitForIncidentQueryBlocked(t *testing.T, pool *pgxpool.Pool, pattern string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for {
		var blocked bool
		err := pool.QueryRow(ctx, `
SELECT EXISTS (
    SELECT 1 FROM pg_stat_activity
    WHERE datname = current_database()
      AND pid <> pg_backend_pid()
      AND query LIKE $1
      AND wait_event_type = 'Lock'
)`, pattern).Scan(&blocked)
		if err != nil {
			t.Fatalf("inspect blocked incident query: %v", err)
		}
		if blocked {
			return
		}
	}
}

func TestEvidenceAndOptionalFieldsRoundTrip(t *testing.T) {
	store, pool, clock := newTestStore(t)
	chain := testkit.SeedChain(t, pool, testkit.ChainSeed{ChainID: 99})
	messageID := core.Hash{1, 2, 3, 4}
	incident := testIncident(clock.Now())
	incident.ChainID = chain.ChainID
	incident.LaneID = "lane-1"
	incident.MessageID = &messageID
	incident.Evidence = []core.Evidence{
		{Label: "source", Value: "on-chain", Href: "https://example.invalid/evidence"},
		{Label: "attempts", Value: "3"},
	}
	id, _ := openIncident(t, store, pool, incident)
	var chainID uint64
	var laneID string
	var messageBytes, evidenceBytes []byte
	if err := pool.QueryRow(context.Background(), `
SELECT chain_id, lane_id, message_id, evidence FROM incidents WHERE id = $1`, id).Scan(
		&chainID, &laneID, &messageBytes, &evidenceBytes); err != nil {
		t.Fatal(err)
	}
	var evidence []core.Evidence
	if err := json.Unmarshal(evidenceBytes, &evidence); err != nil {
		t.Fatal(err)
	}
	gotHash, err := core.HashFromBytes(messageBytes)
	if err != nil {
		t.Fatal(err)
	}
	if core.ChainID(chainID) != incident.ChainID || laneID != incident.LaneID || gotHash != messageID {
		t.Fatalf("optional fields = (%d, %q, %s)", chainID, laneID, gotHash)
	}
	if len(evidence) != 2 || evidence[0] != incident.Evidence[0] || evidence[1] != incident.Evidence[1] {
		t.Fatalf("evidence = %+v", evidence)
	}
}

func TestIncidentsOpenMetricUsesStoredRows(t *testing.T) {
	pool := testkit.NewDB(t)
	clock := testkit.NewClock(incidentTestStart)
	reg := prometheus.NewRegistry()
	outbox := coord.NewOutbox(pool, clock, reg)
	store := NewStore(pool, outbox, reg)
	openIncident(t, store, pool, testIncident(clock.Now()))
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == "sentinel_incidents_open" {
			if len(family.Metric) != 1 || family.Metric[0].GetGauge().GetValue() != 1 {
				t.Fatalf("incident metric = %+v", family.Metric)
			}
			return
		}
	}
	t.Fatal("sentinel_incidents_open was not collected")
}

func assertIncidentMessage(
	t *testing.T,
	pool *pgxpool.Pool,
	id int64,
	suffix string,
	transition core.IncidentTransition,
	severity core.Severity,
) {
	t.Helper()
	var payload []byte
	if err := pool.QueryRow(context.Background(), `
SELECT payload FROM outbox WHERE topic = $1 AND dedup_key = $2`,
		core.OutboxTopicIncident, formatKey(id, suffix)).Scan(&payload); err != nil {
		t.Fatalf("select incident message: %v", err)
	}
	var event core.IncidentEvent
	if err := json.Unmarshal(payload, &event); err != nil {
		t.Fatal(err)
	}
	if event.IncidentID != id || event.Transition != transition || event.Severity != severity {
		t.Fatalf("incident event = %+v", event)
	}
}

func formatKey(id int64, suffix string) string {
	return fmt.Sprintf("%d/%s", id, suffix)
}
