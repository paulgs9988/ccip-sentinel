# 0010. Injected clock and deterministic tests
Status: Accepted · Date: 2026-12-10

## Context

The behaviour that most needs testing in this service is timing-dependent (`docs/spec/ARCHITECTURE.md`; bare section
numbers below refer to that file):

- lease expiry, renewal at a third of the TTL, and a holder stopping when its own clock says the lease expired (§9.1);
- full-jitter backoff, `Retry-After` handling and circuit-breaker open periods that double per trip (§5.2);
- outbox visibility periods and redelivery (§9.2);
- status thresholds such as `DegradedAfter` and `HeadStallAfter` (§7.7), and poll intervals (§7.2 step 8);
- reorganisations that happen between two reads of one cycle (§6.4, §7.2 step 6).

With the wall clock these tests either sleep (slow, and flaky under the race detector and shared-server load, §15,
because "after 30 s" on a busy machine is not a sharp event) or are not written.

## Decision

**One source of time.** All code that reads the time, waits or schedules does so through `core.Clock`
(`internal/core/clock.go`: `Now`, `Sleep`, `NewTimer`). Production code receives `core.SystemClock`; tests receive the
fake clock and advance it explicitly. This covers everything that decides when the service does something: polling,
backoff, rate limiting, circuit and cooldown timing, probes, lease expiry, visibility periods, status thresholds,
halted-range retries and retention (§12).

**Countable waits.** The clock has no `After`. A channel nobody reads any more cannot be told apart from one somebody
waits on, so every pending wait is either a goroutine in `Sleep` or an armed timer, and a wait that may be abandoned (one
arm of a `select`) uses a timer that is stopped when no longer needed. Timers behave like `time.Timer` since Go 1.23:
once `Stop` or `Reset` has returned, no earlier value is delivered (§12, `core.Timer`).

**Enforced by the linter.** `forbidigo` rejects `time.Now`, `time.Since`, `time.Until`, `time.Sleep`, `time.After`,
`time.AfterFunc`, `time.Tick`, `time.NewTimer` and `time.NewTicker` everywhere outside `cmd/` and
`internal/core/clock.go` (§12, `.golangci.yml`). `math/rand` (v1) is denied; jitter comes from an injected, seedable
source.

**One permitted use of the wall clock:** a context deadline that bounds a single I/O call (an HTTP request, a database
statement). It protects against a peer that never answers. No test outcome may depend on such a deadline expiring;
a test that needs a timeout makes the fake upstream return the timeout error instead (§12).

**Database time from the application.** Every stored timestamp is supplied by the application clock, never by
`now()` (§12, `db/migrations/0001_foundation.sql` header), so lease expiry and outbox visibility, which are compared in
SQL, follow the fake clock too.

**Test kit** (`internal/testkit`, §14):

- `Clock`: `Advance` is one jump that fires every due wait in deadline order; `AwaitWaiters(ctx, n)` blocks until `n`
  waits are pending, so a test advances time exactly when the code under test is parked; `Run(ctx, d, waiters)` drives
  loops that wait again after each wake-up (a renewal loop, a poller) one deadline at a time, so they run as often as
  they would in real time;
- `NewDB`: a fresh, migrated, uniquely named database per test, cloned from a template keyed by the migration hash,
  dropped at the end; skipped when the server is unreachable unless `SENTINEL_TEST_REQUIRE_DB=1`;
- `NewChain`: a scripted in-memory EVM chain with deterministic hashes, reorganisations, finality control, and
  upstreams that can freeze, lag, fail, cap ranges, disable tags, split a read across two views, and run a hook before
  each call is answered (`OnCall`), which is how "the chain changed between two reads" is scripted;
- `rpcserver` on `127.0.0.1:0` and `faultproxy` for cutting TCP connections, e.g. to PostgreSQL. No sleeps, no fixed
  ports, no shared state, seeded randomness (§14).

## Alternatives considered

**Real time with short durations in tests.** Configure a 50 ms lease TTL and sleep 100 ms. Tests are slower than they
look in aggregate, flaky under the race detector and parallel load, and cannot express "exactly at expiry" or "between
these two calls".

**A third-party mock-clock library.** Its waiter semantics decide whether exact waiter counting is possible, and it
becomes part of the `core` contract, which imports only the standard library and pgx (§3). Three methods suffice.

**Test against a public testnet.** Non-deterministic, and forbidden for unit tests; live checks are opt-in commands.

## Consequences

Better:

- Timing behaviour is testable to the instant: a test can place a reorganisation between `Logs` and
  `HeadersByNumbers`, or a lease takeover between a read and a write, and assert the outcome.
- Tests are fast and reproducible; a failure can be replayed with the same seed.

Worse:

- Every component that waits must accept a `Clock`, which spreads through constructors, and every abandonable wait
  must stop its timer; a forgotten `Stop` shows up as a waiter a test did not expect.
- The lint rule names functions, not intent: context deadlines, `http.Client.Timeout` and pgx's own timeouts pass it,
  so "only to bound a single I/O call" is enforced by review; a deadline that schedules work escapes the fake clock.
- Per-request timeouts (`rpc.Timeout`, `coord.TxStatementTimeout`) are tested through injected errors, not by letting
  them expire; the code path that turns an expired deadline into a classified error is the part tested for real.
- The fake chain is a model. Behaviour of real providers that it does not script (new error messages, header quirks)
  is only caught by the separate integration and end-to-end targets (§15 `make integration`, `make e2e`).
