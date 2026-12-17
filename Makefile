.DEFAULT_GOAL := help
.PHONY: help setup libduckdb duckdb-versions data deps build lint-sql evaluate unit publish mode slim replay nb notebooks export test lint format check clean

# Two weeks of the shop: enough for late events to arrive a day or two after they happened.
FROM ?= 2026-01-25
TO   ?= 2026-02-07
DBT  := uv run dbt
# dbt runs from the repository's root: the sources' paths (data/...) are relative to it.
DBT_DIRS := --project-dir dbt --profiles-dir dbt
CLI  := uv run python -m dbt_automation
export DBT_SEND_ANONYMOUS_USAGE_STATS := false

help: ## Show available targets
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

setup: ## Install the locked dependencies into .venv
	uv sync

# dbt v2 runs a system libduckdb when there is one, else its own 1.5.4; Python runs duckdb 2.0.0.
SUDO := $(shell [ "$$(id -u)" = 0 ] || echo sudo)

libduckdb: ## Linux: install libduckdb 2.0.0 for dbt (macOS: brew install duckdb)
	$(SUDO) sh scripts/install_libduckdb.sh

duckdb-versions: deps ## Fail unless dbt and Python run the same DuckDB
	$(CLI) versions

data: ## Write the shop's files of days FROM..TO with clickstream-gen
	uv run python -m clickstream_gen --out data --from $(FROM) --to $(TO)

# Packages are installed only when missing or when their pins change.
dbt/dbt_packages: dbt/packages.yml dbt/package-lock.yml
	$(DBT) deps $(DBT_DIRS)
	@touch $@

deps: dbt/dbt_packages ## Install the dbt packages (dbt_project_evaluator)

build: deps ## dbt build as of day TO: models, tests, unit tests and the project's checks
	$(DBT) build $(DBT_DIRS) --vars '{as_of: $(TO)}'

# The checks that need no data: they read the project, not the warehouse (the `lint` target).
# Every warning fails; the notice about the evaluator's agent skills stays silent.
STRICT := --warn-error-options '{"error": "all", "silence": ["AiProviderUnset"]}'

lint-sql: deps ## dbt lint: SQLFluff's rules on the dbt SQL, every finding an error (no data)
	$(DBT) lint $(DBT_DIRS) --target lint $(STRICT)

evaluate: deps ## dbt check: dbt_project_evaluator's rules on the project's graph (no data)
	$(DBT) check $(DBT_DIRS) --target lint $(STRICT)

unit: deps ## dbt's unit tests: models on hand-made rows (after `make build`, which they read types from)
	$(DBT) test $(DBT_DIRS) --select test_type:unit

publish: deps ## Build main into the production state: data/prod/warehouse.duckdb and its manifest
	$(CLI) publish

mode: deps ## Slim or full for the working copy of dbt/, and why
	$(CLI) mode

slim: deps ## Build what dbt/ changed against data/prod, and read every other model from it
	$(CLI) slim

replay: deps ## Build once per day FROM..TO and once in one go, and require the same tables (~1 min)
	$(CLI) replay

nb: ## Open the notebooks in marimo
	uv run marimo edit notebooks

notebooks: deps ## Run every notebook and solution as a script: each assert must hold
	@for nb in notebooks/*.py notebooks/solutions/*.py; do \
		echo "== $$nb"; uv run python $$nb > /dev/null || exit 1; \
	done

export: deps ## Run the notebooks and write them as HTML into docs/, for GitHub Pages (needs make data)
	mkdir -p docs && touch docs/.nojekyll
	for nb in notebooks/[0-9]*.py; do \
	  uv run marimo export html "$$nb" -o "docs/$$(basename "$$nb" .py).html" -f || exit 1; \
	done
	{ echo '<!DOCTYPE html><html><head><meta charset="utf-8"><title>$(notdir $(CURDIR)) notebooks</title></head><body>'; \
	  echo '<h1>$(notdir $(CURDIR))</h1><p>The notebooks, run and exported. Source: <a href="https://github.com/jjabuk/$(notdir $(CURDIR))">github.com/jjabuk/$(notdir $(CURDIR))</a></p><ul>'; \
	  for nb in notebooks/[0-9]*.py; do \
	    name=$$(basename "$$nb" .py); \
	    title=$$(grep -m1 -E '^ *# ' "$$nb" | sed -E 's/^ *# //'); \
	    echo "<li><a href=\"$$name.html\">$$title</a></li>"; \
	  done; \
	  echo '</ul></body></html>'; } > docs/index.html

test: ## Tests of the Python helpers
	uv run pytest -q

lint: ## Lint with ruff
	uv run ruff check .

format: ## Format with ruff
	uv run ruff format .

check: duckdb-versions lint lint-sql evaluate test ## No data needed: DuckDB versions, ruff, dbt lint, dbt check, pytest
	uv run ruff format --check .

clean: ## Remove the data, the warehouses and dbt's target
	rm -rf data dbt/target dbt/logs dbt/dbt_packages .pytest_cache .ruff_cache
