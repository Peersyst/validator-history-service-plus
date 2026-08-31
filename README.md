# VHS+

VHS+ is an external XRPL observer. It discovers public nodes, listens to public XRPL streams, and records what it sees as relational history in PostgreSQL.

The database is the product surface. It is designed to be queried directly with SQL, including from tools such as Grafana. VHS+ stores observations and history rather than overwrite-only snapshots, so questions can be answered for both now and a point in the past.

One VHS+ deployment observes one configured XRPL chain and writes to one PostgreSQL database.

## What VHS+ offers

- Public XRPL observation without `rippled` admin access.
- Node discovery and observer-relative topology from `/crawl`.
- WebSocket collection of ledgers, validations, and manifests.
- Validator identity, software version, UNL, NegativeUNL, and amendment history.
- Node software, state, ledger coverage, endpoint, connection, GeoIP, and peer-probe history.
- Ledger branch corroboration and durable fork evidence.
- Collector health, crawl lifecycle, stream freshness, and diagnostic events.
- PostgreSQL constraints, migrations, retention, and long-range rollups.
- Raw facts that allow misses, agreement, lateness, current state, and dashboard counters to be derived in SQL.

All results are observer-relative. VHS+ records what this deployment saw from its own network location, not an authoritative global view of the XRPL.

## How it works

```text
Public XRPL surfaces
  /crawl, WebSocket streams, validator lists, public JSON-RPC, peer probes
        |
        v
packages/xrpl
  validates and normalizes untrusted protocol data
        |
        v
apps/observer
  schedules workers, manages connections, tracks lifecycle, queues facts
        |
        v
packages/facts                  packages/domain
  typed fact contracts          identities and pure domain rules
        |                              |
        +------------------------------+
        |
        v
packages/postgres
  repositories, transactions, schema, retention, rollups
        |
        v
PostgreSQL
  relational history queried directly with SQL
```

The observer runs as one process with internal workers:

1. The crawler recursively discovers public nodes and peer relationships.
2. The stream supervisor connects to crawl-discovered nodes and subscribes to `ledger`, `validations`, and `manifests`.
3. Other scheduled workers refresh validator lists, NegativeUNL state, amendment metadata, GeoIP data, and retention jobs.
4. Collectors parse untrusted input into domain values and typed facts.
5. A bounded writer batches appendable facts. Stateful lifecycle operations use narrow direct database store methods.
6. PostgreSQL constraints and transactions protect identity, replay, and history invariants.

The writer may drop the oldest sample facts under severe backpressure and records that event. Changelog facts are never silently dropped. During shutdown, producers stop first, the writer drains, and PostgreSQL closes last.

## How data is stored

VHS+ uses PostgreSQL as its only durable datastore. The schema is declared with Drizzle ORM and applied through migrations in [`packages/postgres/migrations`](packages/postgres/migrations).

### Identity is stable

- Validators use the canonical XRPL validator master public key.
- Nodes use the canonical XRPL node public key.
- Validator and node identities are separate, even when their encoded keys look similar.
- Signing keys, manifests, domains, IPs, ports, and URLs are facts or connection context, not identity.

### History keeps its meaning

The schema uses several storage shapes:

- **Raw observations:** one row for an observed event or sample, such as a validation, ledger branch, probe, or observer status sample.
- **Changelogs:** a new row when a value changes, such as validator software, node state, GeoIP, or manifest history.
- **Intervals:** open and closed periods for connection sessions and observed topology relationships.
- **Current state:** updated only where the fact itself represents current state, such as directly observed node ledger coverage.
- **Rollups:** decomposable hourly and daily summaries for long-range validation and probe trends after hot raw data expires.
- **Views:** query-oriented projections such as `ledger`, `ledger_fork`, and `node_peer_listing_current`, plus the `*_current` vocabulary views (`unl_list_current`, `unl_list_entry_current`, `unl_validator_current`, `manifest_current`, `amendment_status_current`, `amendment_vote_current`, `observer_status_current`) that pin one shared definition of current UNL membership, identity, amendment state, and observer heartbeat for external SQL consumers such as Grafana.

Representative table families:

| Area               | Stored data                                                                                                |
| ------------------ | ---------------------------------------------------------------------------------------------------------- |
| Validators         | `validator`, `validation`, `validator_status`, `manifest`                                                  |
| Ledgers            | `ledger_branch`, fork validation evidence, `ledger` and `ledger_fork` views                                |
| UNL and governance | publishers, publisher manifests, UNL lists and entries, NegativeUNL intervals, amendments and votes        |
| Nodes              | identity, endpoints, software, state, coverage, prune events, topology, connection sessions, GeoIP, probes |
| Operations         | crawl runs, observer status samples, collector events                                                      |
| Long-range history | hourly and daily validation and node-probe rollups                                                         |

VHS+ stores irreducible evidence and derives answers from it. For example, a miss is not inserted as a row. It is derived from the validators expected by the effective UNL at a ledger minus the full validations observed in the accepted window. Agreement, lateness, current liveness, and most dashboard counters follow the same principle.

High-volume raw validations and probes are partitioned and retention-managed. Rare identity and change history is retained according to its own semantics.

## Repository layout

```text
apps/observer       Process wiring, workers, scheduling, lifecycle, health server
packages/domain     Canonical values and pure domain rules, no IO
packages/xrpl       Public XRPL adapters, wire parsing, and normalization
packages/facts      Typed queued facts and sample/changelog retention shape
packages/postgres   Drizzle schema, migrations, repositories, stores, retention
packages/tsconfig   Shared TypeScript configuration
docker/             Local container images
```

The dependency direction is deliberate: protocol adapters do not know about PostgreSQL, workers do not contain SQL, and the observer application is the composition root.

## Run locally

### Requirements

- Docker with Docker Compose
- Node.js 24 and pnpm, for local development outside Docker

The included Docker stack starts PostgreSQL, applies migrations, and starts the observer. The example configuration targets XRPL mainnet public endpoints.

```bash
cp .env.example .env
make local-test
```

Useful commands:

```bash
# Follow observer logs
docker compose logs -f observer

# Check process liveness and current readiness
curl http://localhost:8080/healthz
curl http://localhost:8080/readyz

# Open a PostgreSQL shell
docker compose exec postgres psql -U vhs -d vhs_plus

# Stop the stack without deleting its database volume
docker compose down
```

`/healthz` reports process liveness. `/readyz` also checks PostgreSQL, the number of connected stream nodes, and stream freshness, so it can return `503` while the observer is still discovering and connecting to nodes.

To recreate the local database from scratch:

```bash
RESET_DB=1 make local-test
```

For a non-local deployment, configure at least `DATABASE_URL`, `CRAWL_SEEDS`, and `MANIFEST_RPC_URLS`. Production PostgreSQL connections must explicitly require TLS.

## Development

```bash
make install       # Install workspace dependencies
make run           # Run the observer in watch mode
make build         # Build all packages
make test          # Run all tests
make lint          # Lint all packages
make typecheck     # Type-check all packages
make migrate       # Apply migrations using DATABASE_URL
```

PostgreSQL integration tests use Testcontainers and require Docker.
