# AGENTS.md

VHS+ is not a generic monitoring stack. It is an external XRPL observer that records relational history in PostgreSQL. The code is intentionally split so each layer owns one kind of decision:

```text
Public XRPL surfaces only (/crawl, WebSocket streams)
    -> packages/xrpl: protocol adapters, untrusted wire parsing, normalization
    -> apps/observer: process wiring, scheduler, workers, lifecycle, writer queue
    -> packages/facts: typed irreducible facts and sample/changelog retention shape
    -> packages/postgres: schema, migrations, repositories, fact persistence
    -> PostgreSQL: relational history store read directly by Grafana SQL

packages/domain sits beside the flow:
    branded values, observation types, pure domain rules, no IO
```

When in doubt, keep behavior in the narrowest layer that owns the decision.

## Working Rules

- Be surgical. Touch only files needed for the requested change.
- Prefer the smallest working solution. Do not add future-proofing, scaffolding, or abstractions unless the task needs them now.
- State assumptions when the request is unclear. If a required source is missing, say so instead of inventing details.
- Match existing TypeScript, formatting, naming, tests, and package structure.
- Never use em dashes. Use commas, parentheses, or rewrite.
- Never use the unicode arrow. Use `->`.
- Use conventional commits only when the user asks you to commit.

## Source Of Truth

- Repository workflow conventions for Postgres live in `packages/postgres/src/repositories/README.md`.
- Package manifests and tsconfigs are authoritative for tooling and import behavior.

## Product Invariants

- One deployment observes one configured XRPL chain and writes to one PostgreSQL database.
- Use public XRPL surfaces only. Do not require rippled admin access.
- One observer process owns internal workers, a shared bounded writer queue, and one datastore.
- Validators key on canonical XRPL validator master public keys.
- Nodes key on canonical XRPL node public keys.
- Never merge validator identity and node identity into one key, even if codecs look similar.
- Endpoint URLs, IPs, ports, GeoIP, and crawl seed hosts are connection or metadata context, never identity.
- Store irreducible facts. Derive current state, misses, agreement, late status, rolling scores, and dashboard counters in SQL.
- Do not write synthetic miss rows. Misses come from expected UNL membership minus observed in-window full validations.
- Use changelog tables for values that change and sample tables for repeated observations.
- Under backpressure, sample facts may be dropped oldest-first. Changelog facts must not be dropped silently.
- Use observer-relative language. The observer records what it saw from its vantage point, not global network truth.

## Package Dependency Rules

Allowed workspace dependency direction:

```text
packages/domain       -> no workspace packages
packages/facts        -> packages/domain
packages/xrpl         -> packages/domain
packages/postgres     -> packages/domain, packages/facts
apps/observer         -> packages/domain, packages/facts, packages/postgres, packages/xrpl
```

Rules:

- No package imports from `apps/observer`.
- `packages/domain` must not import from any workspace package.
- `packages/facts` must not import PostgreSQL, XRPL adapters, observer runtime, logging, or env config.
- `packages/xrpl` must not import PostgreSQL, facts, or observer runtime.
- `packages/postgres` must not import observer runtime or XRPL adapters.
- `apps/observer` is the composition root. It may wire concrete packages together, mostly in `main.ts`.
- Source-relative TypeScript imports include `.ts` extensions.

## Layer Contracts

### `packages/domain`

Owns pure product meaning:

- branded values
- canonical parsers
- observation types
- pure domain decisions

Patterns to follow:

- File names are concept names, for example `ledger-index.ts`, `node-public-key.ts`.
- Parser shape is `parseX(input: unknown): Result<X, InvalidXError>`.
- Invalid reasons are stable snake-case strings, for example `not_string`, `undecodable`.
- Projection functions use names like `xToString` or `xToNumber`.
- Domain objects use `readonly` fields.
- Expected invalid boundary data returns `Result.err`, not thrown exceptions.
- Comments should explain domain meaning, observer-relative semantics, or identity boundaries.

Do:

- Keep this package IO-free.
- Use `ripple-address-codec` or another XRPL-backed source for canonical key parsing.
- Keep node and validator key types separate.
- Add tests for invalid reasons, boundary values, and branch behavior.

Do not:

- Read env vars, log, open sockets, query databases, or import app code.
- Add domain parsers before a current collector or write path needs them.
- Expose raw primitives where an existing branded value should be used.
- Put persistence or dashboard concerns into domain rules.

### `packages/xrpl`

Owns public XRPL protocol adapters and wire parsing:

- `/crawl` HTTP fetching and response parsing
- WebSocket stream connection and frame parsing
- public IP and crawl safety checks
- normalization into domain-facing shapes

Patterns to follow:

- Treat XRPL JSON as untrusted boundary data.
- Use small parser helpers for `unknown` to primitive coercion.
- Expected bad wire data returns `null` or a discriminated rejection with a stable reason.
- Resource-owning adapters return closeable handles or closeable stream objects.
- Inject IO seams for tests, for example HTTP getter, WebSocket implementation, clocks, abort signals.
- Keep reconnect loops, active set policy, scheduler cadence, and persistence outside this package.

Do:

- Use domain parsers for canonical node and validator keys.
- Preserve SSRF/public-IP guards.
- Preserve captured or real XRPL fixture style in tests when possible.
- Keep stream subscribe acknowledgements separate from fact messages.

Do not:

- Hand-roll XRPL key validation.
- Import PostgreSQL, facts, or observer lifecycle.
- Make configured seed hosts stream candidates by themselves.
- Treat crawl peer ports as WebSocket stream ports.
- Recurse into hostnames, private IPs, loopback, link-local, multicast, or reserved ranges.

### `packages/facts`

Owns the queued fact contract:

- semantic fact type constants and payload typing
- fact type to `sample` or `changelog` retention shape
- typed queue-envelope construction
- collector diagnostic events
- `PersistFactBatch`, the writer to persistence seam

Patterns to follow:

- `FactType` is the closed runtime vocabulary of queued fact families, not physical table names.
- `FactPayloadByType` correlates each fact type with its payload.
- `shapeByFactType` is the single source for sample vs changelog behavior.
- `queuedFact` constructs envelopes so producers do not supply routing identifiers by hand.
- Facts do not carry a caller-provided shape field.
- Collector event factories are small, deterministic, and groupable.
- Diagnostic event `kind` can stay open when DB/reporting flexibility matters.

Do:

- Add a new queued fact family by updating `FactType`, payload typing, `shapeByFactType`, and `queuedFact` together.
- Reuse domain observation types for product facts.
- Test constructor output, envelope narrowing, retention shape, and event factory output.

Do not:

- Treat a fact type as a physical table name. One fact family may persist through a multi-table workflow.
- Hand-construct fact envelopes in observer producers.
- Add SQL, env reads, logging, network calls, or XRPL parsing.
- Put stateful lifecycle writes into the queued fact model.
- Store derived counters or synthetic miss rows as source facts.
- Make the writer know repository details.

### `packages/postgres`

Owns persistence:

- Drizzle schema
- migrations
- repository workflows
- store facades
- fact persistence routing
- SQL views when current-state or dashboard derivation is needed

Patterns to follow:

- Schema files define persistence shape, constraints, indexes, and invariant backstops.
- Repository files follow `packages/postgres/src/repositories/README.md`.
- Keep exported repository functions above private helpers.
- Use pure projection functions before DB writes, for example `toXRow` and `toXAnchors`.
- Use naming consistently: `insertX`, `appendX`, `upsertX`, `recordX`, `loadX`, `mergeX`, `changedXRows`.
- Empty batches return early.
- Idempotent replay is preferred through primary keys and `onConflictDoNothing` or narrow conflict updates.
- Use transactions when anchors and dependent facts must commit together.
- The `PersistFactBatch` adapter switches on shared `FactType` constants and maps each type to a repository workflow.
- Physical table names stay in Postgres schema and repository modules, never in the facts contract.

Do:

- Put domain decisions in `packages/domain`, then call them from repositories.
- Use constraints, checks, foreign keys, and partial unique indexes to protect invariants.
- Keep merge rules commutative and idempotent when replay can happen.
- Add tests for constraints, idempotence, transaction rollback, routing, and merge semantics.
- Use views or SQL queries for derivable current-state panels instead of caching source facts.

Do not:

- Put SQL in domain, facts, XRPL, or observer workers.
- Reimplement domain rules in repositories.
- Hand-edit generated migrations to encode TypeScript merge rules.
- Route must-not-drop lifecycle writes through the bounded writer.
- Cache derivable counters or current state as source facts.
- Merge validator identity and node identity.

### `apps/observer`

Owns the running process:

- `main.ts` composition root
- runtime config and logging
- lifecycle and signal handling
- scheduler
- workers
- bounded writer queue
- health endpoint

Patterns to follow:

- `main.ts` wires concrete dependencies together. Keep business logic out of it.
- Long-running participants implement `Component` with `name`, `start`, and `stop`.
- Dependencies are passed through small `deps` or `opts` objects with `readonly` fields.
- Workers depend on narrow interfaces, not concrete Postgres repositories.
- Use injected clocks, stores, clients, fetchers, writers, and loggers for testability.
- Logs use structured fields such as `{ module, data, err }` plus a clear message.
- Comments are appropriate for lifecycle ordering, backpressure, abort races, and failure semantics.

Lifecycle rule:

- Preserve component order in `main.ts`. The store is registered first so it closes last. The writer must drain before Postgres closes.

Writer rule:

- The writer accepts typed facts and flushes same-type batches through `PersistFactBatch`.
- It may drop oldest `sample` facts under pressure and record a backpressure event.
- It must not drop `changelog` facts silently.
- Do not teach the writer fact-specific repository behavior.

Worker rules:

- Keep SQL out of workers.
- Use store facades for lifecycle or stateful writes that need current DB state or must not be dropped.
- Keep stream message callbacks free of normal Postgres awaits.
- Use stable collector events for rejected or diagnostic conditions.

## How To Add A Vertical Feature

Start by deciding which kind of path the task needs.

### Queued fact path

Use this for appendable observations that can be batched by semantic fact type:

```text
domain type or parser, if needed
    -> packages/facts payload and shape
    -> packages/postgres schema and repository workflow
    -> packages/postgres fact-persistence routing
    -> apps/observer collector or worker emits fact
    -> focused tests at each touched boundary
```

Keep the writer generic. A new fact type should not require new writer grouping or retry logic.

### Stateful store path

Use this for operations that need current DB state, lifecycle transitions, or must-not-drop writes:

```text
domain rule, if needed
    -> packages/postgres repository workflow
    -> packages/postgres store facade method
    -> apps/observer worker-local interface
    -> main.ts wiring
    -> focused tests
```

Examples include crawl run lifecycle, node coverage epochs, and stream connection sessions.

### XRPL ingestion path

For new protocol data:

```text
packages/xrpl parses unknown wire shape
    -> packages/domain brands values or defines meaning
    -> apps/observer converts parsed messages to facts or store writes
    -> packages/postgres persists only through the proper seam
```

Do not skip the parser boundary by trusting raw XRPL JSON in workers or repositories.

### Config path

For new runtime config:

- Add parsing and validation in `apps/observer/src/runtime/config.ts`.
- Fail fast on inconsistent values.
- Add config tests.
- Wire the value in `main.ts` or the narrow runtime module that needs it.

## Code Taste

Clean code in this repo means clear ownership and small seams, not lots of abstraction.

- Prefer functions and small interfaces until a class owns lifecycle or resource state.
- Use discriminated unions with `kind` for state and decisions.
- Use branded primitives for domain values, not wrapper classes, unless existing code shows otherwise.
- Use `readonly` for public data shapes and option objects.
- Use explicit names that say what layer you are in, for example `parseX`, `normalizeX`, `toXRow`, `recordX`, `createX`.
- Use simple, direct, real names. Do not use clever names, metaphors, jokes, puns, or cute abstractions. Prefer names that describe the actual product concept, data, action, or layer behavior.
- Keep pure projections separate from writes.
- Keep boundary parsing separate from domain decisions.
- Throw for programmer errors and startup invariants. Return `Result` or stable rejection values for expected invalid input.
- Avoid comments that restate code. Keep comments that explain why ordering, identity, retention, or failure behavior matters.
- Do not introduce barrel exports casually. Public package exports are part of the package contract.

SOLID as practiced here:

- Single responsibility: each module owns one decision type.
- Dependency inversion: workers receive interfaces and injected dependencies.
- Interface segregation: worker stores expose only the operations that worker needs.
- Open/closed: add a vertical path without changing generic writer or scheduler mechanics.
- Liskov is mostly about preserving contracts, especially `Component`, store facades, and parser result shapes.

## Tooling And Style

- Private pnpm workspace using Turborepo and TypeScript ESM.
- Node version is in `.nvmrc`.
- TypeScript uses NodeNext and strict options from `packages/tsconfig`.
- Source-relative imports use `.ts` extensions.
- Prettier uses 4 spaces, single quotes, semicolons, trailing commas, and 120 print width.
- ESLint runs with max warnings zero through package scripts.
- Tests use Jest with ESM support.

Common commands:

- Install: `pnpm install` or `make install`
- Run observer in watch mode: `make run`
- Build all packages: `pnpm build` or `make build`
- Test all packages: `pnpm test` or `make test`
- Lint all packages: `pnpm lint` or `make lint`
- Type-check all packages: `pnpm check-types` or `make typecheck`
- Package tests: `pnpm --filter @vhs-plus/observer test`, `pnpm --filter @vhs-plus/domain test`, `pnpm --filter @vhs-plus/facts test`, `pnpm --filter @vhs-plus/postgres test`, `pnpm --filter @vhs-plus/xrpl test`

Postgres tests use Testcontainers. If Docker is unavailable, say that DB validation was skipped instead of treating skipped tests as proof.

## Testing Expectations

Add tests for non-trivial logic. Good test targets include:

- parser invalid reasons
- boundary values
- scheduler and lifecycle behavior
- writer backpressure and retry behavior
- stream state-machine races
- repository idempotence and merge rules
- DB constraints and transaction rollback
- SQL derivations or views

Validation guidance:

- For a small package-local change, run that package's test first.
- For cross-package type contracts, run targeted tests plus `pnpm check-types`.
- For schema or repository changes, run `pnpm --filter @vhs-plus/postgres test` when Docker is available.
- For import, lint, or formatting risks, run the relevant package lint.
- Before finishing, report commands run and any skipped validation plainly.

## Anti-Patterns

Avoid these unless the user explicitly approves an architecture change:

- Generic monitoring architecture replacing relational history storage.
- Raw primitive identifiers where branded domain values exist.
- Hand-rolled XRPL key canonicalization.
- Validator and node identity merged into one type or table key.
- SQL in observer workers or XRPL adapters.
- Env reads outside runtime config.
- Network or DB access in `packages/domain`.
- Derived counters, synthetic misses, rolling scores, or current-state cache rows as source facts.
- Changelog facts dropped under backpressure.
- New generic writer behavior for one fact family.
- Future-looking modules, store methods, parsers, or config that no current path uses.
- Comments that narrate obvious code.
- Tests that only assert the happy path when the feature has branch behavior.

## Before Finishing

- Inspect `git diff` and make sure only intended files changed.
- Run the smallest relevant validation command.
- If validation is skipped, explain why.
- Summarize the changed files and the architectural seam used.
