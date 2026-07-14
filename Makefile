OBSERVER := @vhs-plus/observer

.DEFAULT_GOAL := help

.PHONY: help install run dev start build local-test test test-release-image lint typecheck format generate-migrations migrate dev-migrate skills clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

install: ## Install workspace dependencies
	pnpm install

run: ## Run the observer in watch mode (alias: dev)
	pnpm --filter $(OBSERVER) dev

dev: run ## Alias for run

start: build ## Build then run the compiled observer
	pnpm --filter $(OBSERVER) start

build: ## Build all packages (turbo)
	pnpm build

local-test: ## Rebuild and run the observer against local Postgres
	bash local-test.sh

test: ## Run all tests (turbo)
	pnpm test

test-release-image: ## Build and launch the observer release image
	bash docker/observer-release-smoke.sh

lint: ## Lint all packages (turbo)
	pnpm lint

typecheck: ## Type-check all packages (turbo)
	pnpm check-types

format: ## Format all supported files with Prettier
	pnpm exec prettier --write .

generate-migrations: ## Generate Postgres migration files from the Drizzle schema
	pnpm db:generate

migrate: ## Apply existing Postgres migrations using DATABASE_URL
	pnpm db:migrate

dev-migrate: ## Apply existing Postgres migrations to the local Docker database
	pnpm db:migrate:dev

skills: ## Install skills
	npx skills experimental_install

clean: ## Remove build artifacts (turbo)
	pnpm clean
