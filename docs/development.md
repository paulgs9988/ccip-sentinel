# Local development

How to build, test and run CCIP Sentinel from a clone of the repository. `make help` lists the targets; the
[Makefile](../Makefile) is what they run. The design is in [the architecture map](architecture.md) and
[the specification](spec/ARCHITECTURE.md); section numbers in link text refer to the specification.

## Prerequisites

| Tool | Version the tree pins | Used for |
|---|---|---|
| Go | 1.26, toolchain `go1.26.12` ([`go.mod`](../go.mod)); the `go` command fetches it | The service, the simulator, every Go target |
| Node and npm | Node 22 or later ([`web/package.json`](../web/package.json) `engines`); CI uses 22.23.2 ([`web/.nvmrc`](../web/.nvmrc)). npm comes with Node and is not pinned separately | The dashboard: `make web-verify`, `make demo` |
| Docker | Not pinned | The test PostgreSQL (`make test-db-up`), the Compose stack, the container image |
| PostgreSQL | 17 | Tests and the demo; the Docker one above, or your own |
| [Foundry](https://getfoundry.sh) | CI installs v1.5.1 ([`ci.yml`](../.github/workflows/ci.yml)); the contracts use solc 0.8.24 ([`foundry.toml`](../contracts/foundry.toml)) | The harness contracts, the end-to-end tests, the demo's local chains |

The Makefile also uses `git`, to list the files it formats, and `bash`. The demo needs `curl`.

**Without Docker** you can build, format, vet, lint, run `make web-verify` and run the Foundry targets and `make e2e`.
`make verify`, `make integration` and `make demo` need a PostgreSQL 17 server: point the tests at yours with
`SENTINEL_TEST_DATABASE_URL` and the demo with `DATABASE_URL`. The account must be allowed to create databases.

**Without Foundry** `make verify`, `make web-verify` and `make integration` work. `make contracts-test`, `make e2e`
and `make demo` do not.

## The first ten minutes

```bash
git clone https://github.com/paulgs9988/ccip-sentinel.git
cd ccip-sentinel
make test-db-up
make verify
```

`make test-db-up` starts a container named `sentinel-test-pg`: PostgreSQL 17 on `127.0.0.1:55432`, user, password and
database `sentinel`, with its data in memory and `fsync` off. It needs a running Docker daemon, and the first run pulls
the `postgres:17-alpine` image, which needs network access. If the container exists it is started again. The target
prints nothing of its own, and it does not wait for the server to accept connections: if the first tests that follow
are refused a connection, run them again. The data is gone when the container stops. `make test-db-down` removes the
container.

`make verify` is the gate for every Go change: format check, `go vet`, lint, build, then the package tests with the race
detector in shuffled order. The first run downloads modules and builds the pinned linter into `.cache/tools`, so it
needs network access. It has passed when `make` exits with status 0; the last step prints the result of each package's
tests. The build leaves `bin/sentinel`.

The other suites:

| Target | Needs | What it runs |
|---|---|---|
| `make web-verify` | Node, npm | `npm ci`, then in `web/`: generated API types check, lint, type check, tests, production build, a check of the URLs in the bundle |
| `make contracts-test` | Foundry | `forge test` in `contracts/` |
| `make integration` | PostgreSQL | Builds the binary and runs `test/integration`, one package at a time |
| `make e2e` | Foundry | Builds the binary, checks the embedded contract code, then runs the simulator's scenarios on local development chains (`test/e2e`) |
| `make plans` | PostgreSQL | The query-plan tests ([below](#opt-in-large-tests)) |
| `make verify-all` | As `verify` and `web-verify` | Both gates |

The first `make web-verify` downloads the dashboard's dependencies with `npm ci`, and Foundry downloads the Solidity
compiler (0.8.24, set in [`contracts/foundry.toml`](../contracts/foundry.toml)) the first time it compiles the
contracts. Both need network access.

## Running it

### The demo

```bash
make test-db-up
make demo
```

`make demo` needs PostgreSQL, Foundry's `anvil`, Node and `curl`. It builds `bin/sentinel`, `bin/simulator` and the
dashboard (installing the dashboard's dependencies if `web/node_modules` is missing), then runs
[`tools/demo/local.sh`](../tools/demo/local.sh). The script:

- creates the database `sentinel_demo` on the server of `DATABASE_URL`, replacing one of that name;
- starts two `anvil` chains on `127.0.0.1:8545` and `127.0.0.1:8546`, and the simulator;
- generates a configuration from [`config/simulated.yaml`](../config/simulated.yaml) with shorter lateness thresholds
  (delayed after 1 minute, stalled after 5);
- runs `config check`, `migrate up` and `sentinel run`.

The dashboard is at <http://127.0.0.1:8080/>, the API below <http://127.0.0.1:8080/api/v1/> and the metrics at
<http://127.0.0.1:8080/metrics>. Logs are in `.cache/demo/`. The script stops at once if port 8545, 8546 or 8080 is in
use.

Ctrl-C stops everything it started and drops the database. `DEMO_SECONDS=60 make demo` stops by itself and fails
unless a message was tracked to its execution. `DEMO_KEEP_DATABASE=1` leaves the database in place.

### Working on the dashboard

The development server of `web/` listens on `127.0.0.1:5173`. It passes `/api` to `127.0.0.1:8080` (the demo, or a
service you run; `API_PROXY_TARGET` changes it). With `VITE_API_MODE=mock` it answers from a mock API in the browser
instead, so no service is needed ([`web/.env.example`](../web/.env.example)).

```bash
cd web
npm ci
VITE_API_MODE=mock npm run dev
```

### The Compose stack

```bash
make docker-build
make up
make down
```

The [README](../README.md#status) lists this stack as **not yet verified end to end**.
[`deploy/compose.yaml`](../deploy/compose.yaml) defines:

| Service | Published on | Notes |
|---|---|---|
| `postgres` | `127.0.0.1:5432` (`POSTGRES_PORT`) | Data in a volume |
| `migrate` | nothing | Runs `migrate up` once from the image `ccip-sentinel:local`, which `make docker-build` builds (`SENTINEL_IMAGE`) |
| `prometheus` | `127.0.0.1:9090` (`PROMETHEUS_PORT`) | Rules from `deploy/prometheus/rules` |
| `grafana` | `127.0.0.1:3000` (`GRAFANA_PORT`) | Anonymous viewing; dashboards from `deploy/grafana` |

It has no service for `sentinel` itself, although Prometheus is configured to scrape `sentinel:8080`, and it starts no
local chains. `make down` stops the services and keeps the volumes. See
[known limitations](limitations.md#database-and-operations).

### The live check

```bash
make live-check
```

This uses the network. It builds the binary and reads from the public endpoints of
[`config/live.example.yaml`](../config/live.example.yaml), without a database. See [Live check](live-check.md).

## Repository layout

| Path | Contents |
|---|---|
| `api/` | The OpenAPI description of the HTTP API |
| `cmd/` | The `sentinel` and `simulator` binaries |
| `config/` | Example configuration files |
| `contracts/` | Foundry project with the harness contracts for local chains |
| `db/` | The SQL migrations, embedded into the binary |
| `deploy/` | Compose file, Prometheus and Grafana configuration |
| `docs/` | Specification, decision records, research notes and the other documents |
| `fixtures/` | Real CCIP logs used as decoder fixtures |
| `internal/` | The Go packages ([package map](architecture.md#package-map)) |
| `test/` | Suites that test from outside the packages |
| `tools/` | The local demo and the fixture scripts |
| `web/` | The dashboard (React, TypeScript) |

## How the tests are organised

**Package tests** sit beside the code. `make test` runs them once with `-race` and `-shuffle=on`; `make verify`
includes it. They must not depend on their order, and they do not use the internet.

**The database.** A test that needs one asks `internal/testkit` (`NewDB`). The server is named by
`SENTINEL_TEST_DATABASE_URL`; the default is the server of `make test-db-up`. The kit migrates a template database
once per set of migrations (`sentinel_tmpl_...`), clones it into a database with a random name (`sentinel_t_...`) for
the test, and drops that database when the test ends. With `SENTINEL_TEST_REQUIRE_DB=1`, which the Makefile sets, a
refused connection fails the test; without it the test is skipped. So a plain `go test` with no server can pass while
it skips the database tests.

**Time and chains.** Tests use the fake clock of `internal/testkit` and advance it by hand, and a scripted fake chain
(`internal/testkit/rpcserver` serves it over JSON-RPC; `internal/testkit/faultproxy` cuts database connections).

**Suites of the built binary** (`test/integration`) have the build tag `integration` and find the binary through
`SENTINEL_BIN`. `make integration` sets both; `reliability` below it is the fault-injection suite
([32.4](spec/ARCHITECTURE.md#324-reliability-tests)). To run one package by hand:

```bash
make build
SENTINEL_BIN="$PWD/bin/sentinel" env -u GOROOT go test -count=1 -tags integration ./test/integration/boot
```

**End-to-end tests** (`test/e2e`) have the build tag `e2e`. They exercise the simulator on real local nodes and need no
database. They find the node through `ANVIL`, then `PATH`, then `~/.foundry/bin/anvil`. The Makefile finds `forge`
through `FORGE`. The end-to-end scenarios of the whole service are not in the tree yet
([README status](../README.md#status)).

### Opt-in large tests

Some tests fill tables with enough rows for the planner's choice to matter, or push 100,000 events through the binary.
They are skipped unless `SENTINEL_TEST_PLANS=1`, because of their size: the test server of `make test-db-up` keeps its
data in memory.

```bash
make plans
```

runs the query-plan tests one package at a time, and CI runs it. It does not run the fault-injection scenario with
100,000 events (`TestScenarioHighVolumeMixedFaults100000Events`), which the same variable enables. That one is run by
itself, after `make build`:

```bash
SENTINEL_TEST_PLANS=1 SENTINEL_BIN=$PWD/bin/sentinel go test -count=1 -p 1 -tags integration -timeout 60m -run 'TestScenarioHighVolumeMixedFaults100000Events' ./test/integration/reliability/
```

It has not been run yet ([README status](../README.md#status)), so nothing is known about how long it takes or how
much memory the database needs for it.

## Rules the linter enforces

`make lint` runs golangci-lint v2.16.0 with [`.golangci.yml`](../.golangci.yml).

| Rule | Why |
|---|---|
| No `time.Now`, `time.Since`, `time.Until`, `time.Sleep`, `time.After`, `time.Tick`, timers or tickers outside `internal/core/clock.go` and `cmd/`: take a `core.Clock` | Tests control time ([12](spec/ARCHITECTURE.md#12-time), [ADR 0010](adr/0010-injected-clock-and-deterministic-tests.md)) |
| No `math/rand` (v1) | Use `math/rand/v2` with an explicit seed, for deterministic tests |
| No go-ethereum | The indexer uses its own narrow EVM types ([ADR 0009](adr/0009-minimal-json-rpc-client.md)) |
| `internal/testkit` only from test files and from below `internal/testkit/`, `test/` and `bench/` | Test helpers must not enter production binaries |
| `internal/sim` only from the simulator and tests | Only they may reach code that sends transactions |
| A `nolint` comment names its linter and gives a reason | |

Which package owns which table is a rule of the design, not of the linter: only the owner writes a table, and packages
at the same level meet through `core` interfaces
([3](spec/ARCHITECTURE.md#3-repository-layout)).

## Generated code

| Generated | From | Refresh | Check |
|---|---|---|---|
| `web/src/api/schema.d.ts` | `api/openapi.yaml` | `make generate` | `make generate-check`, also part of `make web-verify` |
| `internal/sim/artifacts/*.hex` | `contracts/` | `make sim-artifacts` | `make sim-artifacts-check`, also part of `make e2e` |

`make fmt` rewrites Go files with `gofmt`. The golden fixtures are not generated by any make target; see
[their README](../fixtures/golden/README.md).

## Changing the schema

Migrations are in [`db/migrations/`](../db/migrations/), named `NNNN_name.sql` with a four-digit version, and are
embedded into the binary. They only go forward. Add a new file; do not edit an applied one, because its checksum is
stored and a changed checksum is refused. `migrate up` applies the pending files in order, each in its own
transaction, under an advisory lock.

`make migrate` builds the binary and runs `migrate up` against `DATABASE_URL`, which in the Makefile defaults to the
test server's `sentinel` database. To see what is applied:

```bash
make build
DATABASE_URL='postgres://sentinel:sentinel@127.0.0.1:55432/sentinel?sslmode=disable' bin/sentinel migrate status
```

`sentinel run` and the operator commands never apply migrations. They refuse to start if a migration the binary embeds
has not been applied, if the database is newer than the binary, or if an applied migration has changed. `/readyz`
answers `503` when the schema version is not the one the binary embeds. The schema is described in
[database.md](database.md).

## Configuration for a local run

[`config/simulated.yaml`](../config/simulated.yaml) describes two local development chains on ports 8545 and 8546.
[`config/live.example.yaml`](../config/live.example.yaml) names public networks. The keys are in
[29](spec/ARCHITECTURE.md#29-the-configuration-file).

The binary reads these environment variables:

| Variable | Read when |
|---|---|
| `DATABASE_URL` | `migrate up` and `migrate status` without `--database-url` |
| The names a configuration gives in `urlEnv` and `secretEnv` | The configuration is loaded. The example files use `SENTINEL_DATABASE_URL`, `ETHEREUM_RPC_URL` and `BSC_RPC_URL` |

`config check` validates a file and prints the effective configuration with secrets replaced. It opens no database:

```bash
make build
SENTINEL_DATABASE_URL='postgres://sentinel:sentinel@127.0.0.1:55432/sentinel?sslmode=disable' \
  bin/sentinel config check --config config/simulated.yaml
```

## CI and security checks

[CI](../.github/workflows/ci.yml) runs on every push and pull request, on Ubuntu:

| Job | Runs |
|---|---|
| `verify` | `make verify` and `make plans`, with PostgreSQL 17.7 |
| `web` | `make web-verify` |
| `contracts` | `make contracts-fmt-check`, `make contracts-build`, `make contracts-test` |
| `e2e` | `make integration`, `make e2e` and `make demo` with `DEMO_SECONDS=60`, with PostgreSQL 17.7 |
| `security` | `make security` |

`make security` runs `govulncheck` over the Go code and `gitleaks` over the working tree and the git history. It builds
both tools on first use and needs network access.

## Troubleshooting

| What you see | Cause and remedy |
|---|---|
| A plain `go build` fails because the version of `compile` does not match the `go` tool | `GOROOT` in your shell points at another installation. The make targets ignore it; run Go directly as `env -u GOROOT go ...`. |
| Tests fail with `connect to test PostgreSQL` | No server at `SENTINEL_TEST_DATABASE_URL`, or it is still starting. Run `make test-db-up`, then run the tests again. |
| PostgreSQL answers `No space left on device` in a test | The in-memory test server was full for a moment. Wait, then run the test again on its own. Do not run the large tests in parallel. |
| `demo: port 8545 is in use` (or 8546, 8080) | Stop what listens there. |
| `demo: anvil not found` | Install Foundry, or set `ANVIL`. |
| `demo: no database` | Run `make test-db-up`, or set `DATABASE_URL` to a PostgreSQL 17 on which a database may be created. |
| `database schema is at version ... and is missing ...` | Run `sentinel migrate up` against that database. |
| `environment variable is not set` from `config check` or `run` | Set the variable the configuration names. |
| `SENTINEL_BIN is required` | You ran an integration test by hand: build the binary and set the variable, as above. |
| `src/api/schema.d.ts is stale` | Run `make generate` and commit the result. |
| `generated artifact differs` from `sim-artifacts-check` | The contracts changed: run `make sim-artifacts` and commit the result. |
| `not formatted:` | Run `make fmt`. |

`make clean` removes `bin/` and `.cache/`, including the built tools and the demo's logs.
