# AGENTS.md

## Working Rules

- Be surgical. Touch only the files needed for the requested change.
- Prefer the smallest working solution. Do not add future-proofing, scaffolding, or abstractions unless the task needs them now.
- State assumptions when the request is unclear. If a required source is missing, say so instead of inventing details.
- Match existing TypeScript, formatting, and package structure.
- Preserve unrelated worktree changes. This repo may already be dirty.
- Use conventional commits. Do not write commit descriptions.
- Never use em dashes. Use commas, parentheses, or rewrite.
- Never use the unicode arrow. Use `->`.

## Source Of Truth

- This checkout does not currently contain a `TASK-NOTION` file. If a task depends on it, ask for the source or clearly note that it is unavailable.
- Do not replace the spec with a generic monitoring architecture. VHS+ is a relational history store, not a metrics exporter.

## Product Shape

VHS+ is an external, chain-wide XRPL observer. One deployment observes one configured XRPL chain and writes relational facts into one PostgreSQL database. Grafana reads PostgreSQL directly through SQL views.

- Public XRPL surfaces only. Do not require rippled admin access.
- One process with internal workers, a shared bounded writer queue, and one PostgreSQL datastore.
- Validators key on canonical XRPL validator master public keys.
- Nodes key on canonical XRPL node public keys.
- Never merge validator identity and node identity into one key.
- Store irreducible facts, derive the rest in SQL.
- Do not write signed, missed, agreement, late, current-state, or rolling-score counters as source facts.
- Do not write synthetic miss rows. Misses are derived from expected UNL membership minus observed in-window full validations.
- Use changelog tables for values that change and sample tables for repeated observations.
- Under backpressure, sample facts may be dropped oldest-first. Changelog facts must not be dropped.

## Current Repo Shape

- Root is a private pnpm workspace using Turborepo and TypeScript ESM.
- `apps/observer` is the service entrypoint. Today it has runtime config, logging, lifecycle, scheduler, and `/healthz`.
- `packages/domain` is for pure domain rules and shared domain types. Keep it IO-free.
- `packages/postgres` is reserved for the data layer, migrations, schema, and typed SQL views.
- `packages/xrpl` is reserved for XRPL collection adapters and protocol-facing code.
- `packages/tsconfig` holds shared TypeScript config.

## Layering

- Domain code decides what facts mean. It must not read env vars, open sockets, or talk to PostgreSQL.
- XRPL-facing code observes, parses, deduplicates, and stamps facts. It must not contain dashboard SQL.
- PostgreSQL code owns schema, migrations, write paths, and reusable views. Keep SQL out of feature workers.
- App code wires config, workers, scheduler, health, shutdown, and process lifecycle.

If a change crosses layers, keep the boundary obvious and add the smallest test that would catch a broken contract.

## Commands

- Install: `pnpm install` or `make install`
- Run observer in watch mode: `make run`
- Build all packages: `pnpm build` or `make build`
- Test all packages: `pnpm test` or `make test`
- Lint all packages: `pnpm lint` or `make lint`
- Type-check all packages: `pnpm check-types` or `make typecheck`
- Package-specific checks: `pnpm --filter @vhs-plus/observer test`, `pnpm --filter @vhs-plus/domain test`

## Runtime Config

`apps/observer` currently reads:

- `NETWORK`, default `mainnet`
- `NODE_ENV`, default `development`
- `LOG_LEVEL`, default `info`
- `HEALTH_PORT`, default `8080`
- `HEARTBEAT_INTERVAL_MS`, default `30000`

Health endpoint: `GET /healthz`.

## Implementation Notes

- Add tests with non-trivial logic. A branch, parser, scheduler behavior, retention rule, or SQL derivation should have a focused check.
- When adding a fact family, wire one vertical path at a time: domain observation type -> writer fact table -> Postgres fact route -> store method -> focused tests.
- Keep the writer generic. New fact tables should not require writer grouping or retry changes.
- Add domain parsers only for values used by the current path. Do not add future identifier modules, constructors, or store methods before their collector or write path exists.
- Parse boundary values into domain values, then let `packages/postgres` project them back to primitive DB columns at the persistence boundary.
- Do not invent XRPL canonical key parsing rules. Use an XRPL-backed source or codec when adding validator, node, signing-key, amendment, or publisher identifier parsers.
- For schema work, prefer constraints and views over duplicated application-side derivation.
- For retention work, stay scoped to the table family requested. Do not generalize across the whole model unless asked.
- For XRPL observations, keep observer-relative language precise. Do not claim global network truth when the observer can only see its own vantage point.
- For GeoIP, treat it as node metadata only. Do not turn it into validator identity.
- For current-state panels, add or update views. Do not cache derivable current values on dimension rows.

## Before Finishing

- Run the smallest relevant command for the change.
- For TypeScript changes, prefer targeted package tests first, then `pnpm check-types` when the change crosses package boundaries.
- Report any skipped validation plainly.
