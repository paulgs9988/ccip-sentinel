# 0011. One binary with roles
Status: Accepted · Date: 2026-12-10

## Context

The service has three kinds of work with different resource profiles (`docs/spec/ARCHITECTURE.md` §2, §4; bare section
numbers below refer to that file):

- indexing: one engine and one reconciler per chain, bound by RPC budgets and database writes (§7, §8);
- alerting: a detector that must run as a single instance, and delivery workers that compete for outbox rows (§4, §9.2);
- serving: the HTTP API and event stream for the dashboard, stateless, bound by read queries (§4).

They share almost everything else: configuration, the database schema and migrations, the `core` contract, logging,
metrics registration (§16). Coordination between them already goes through PostgreSQL: leases for ownership, the outbox
for side effects, `provider_status` so that any API process can show provider health (§5.2, ADR 0001). Nothing passes
between them in memory that could not pass through the database.

The deployment target is small: a Compose stack for local use (`deploy/`, §15 `make up`) and any number of processes
against one PostgreSQL.

## Decision

There is one binary, `sentinel` (`cmd/sentinel/`), with subcommands `version`, `migrate up|status`, `run` and
`chain resume`, the operator command for a chain halted on a finality violation (§4, §7.7, ADR 0013). `run` starts the
roles named by `--roles`, default all:

- `indexer`: chain engines and reconcilers, each chain under its lease (§9.1), and the retention job, a singleton under
  the lease `maintenance/retention` (§9.4);
- `alerts`: the leased singleton evaluator and the lease-free delivery workers;
- `api`: the HTTP API.

Any number of processes may run with any combination of roles. `cmd/sentinel` contains wiring only: flags,
configuration, start and stop (§3). Packages take plain configuration structs with a `Validate` method; mapping the
YAML file onto them is the job of `cmd/sentinel` and `internal/config` (§3).

Migrations are an explicit subcommand, applied under an advisory lock by the embedded runner (§13), so several
processes starting at once do not race on the schema.

## Alternatives considered

**Separate services per role** (an indexer service, an alert service, an API service, each with its own binary and
image). This gives three build artefacts, three images, three configuration schemas to keep in step, and three
deployment units, for no isolation benefit at this size: the services would share the same database, the same schema
and the same `core` types, so they could not be versioned or deployed independently in any useful way. The isolation
they would give (a crash in one does not stop the others) is already available by running the one binary as separate
processes with different `--roles`.

**One binary with no roles** (every process does everything). Simplest to run, but the API could not be scaled apart
from indexing, and every API replica would also compete for chain leases and hold RPC configuration (provider URLs,
which are secrets, §5.2) it does not need.

## Consequences

Better:

- One artefact to build, scan (§15 `make security`) and deploy; one configuration format.
- Small deployments run a single process with all roles. Larger ones run API replicas with `--roles api` behind a
  load balancer and a few `--roles indexer,alerts` processes, scaling the read path apart from indexing.
- Failover needs no extra machinery: standby indexer processes are just more processes with the same role (ADR 0006).

Worse:

- The binary contains code for every role, including RPC clients in API-only processes; their attack surface includes
  code they never run.
- A process running several roles shares one Go runtime: a memory leak or panic in one role takes down the others in
  that process. Recovery is a restart, which is safe by design (§11 "Process killed at any point"), but co-located roles
  are not isolated from each other.
- Role combinations multiply the configurations to test. At least "all roles" and each role alone must be covered by
  the integration tests (§15 `make integration`).

Must now be true:

- No role may depend on in-process state of another role; anything shared goes through PostgreSQL.
- The API role holds no lease (§4: it is stateless). It reads chain-derived facts from the database, including provider
  health from `provider_status`, rather than from RPC providers.
- A process started without the indexer role must not write `provider_status` or any indexer-owned table.
