# dbt-automation

Checks a small dbt project the way a team's pipeline would, with dbt v2 on DuckDB. The project
turns two weeks of a web shop's clickstream into an incremental table of page views and a
table of daily traffic. Around it are the checks that run before anything is merged:

- `dbt lint` on the SQL;
- `dbt check` with dbt_project_evaluator on the project's graph;
- unit tests and enforced contracts;
- a slim build of what a pull request changed, deferred to the production warehouse;
- a replay of the incremental model, day by day, against a full rebuild.

The files come from [clickstream-gen](https://github.com/jjabuk/clickstream-gen). The
pipeline's design comes from an older project of the same shop.

Read the notebooks without running anything, run and exported to HTML by `make export`:
[checks before the data](https://jjabuk.github.io/dbt-automation/01_checks_before_the_data.html),
[a slim build, deferred to production](https://jjabuk.github.io/dbt-automation/02_slim_build_and_defer.html),
[an incremental model, replayed day by day](https://jjabuk.github.io/dbt-automation/03_incremental_replay.html).

```bash
make setup         # dbt v2, DuckDB, marimo and polars into .venv
make libduckdb     # Linux only: DuckDB 2.0.0 for dbt (macOS: brew install duckdb)
make data          # 2026-01-25..2026-02-07 as daily JSONL files, into data/
make check         # no data needed: DuckDB versions, ruff, dbt lint, dbt check, pytest
make build         # dbt build as of the last day: 3 models, 11 tests, 3 unit tests, 27 checks
make replay        # a build per day from an empty warehouse, against one full build (~1 min)
make nb            # the notebooks: every step, each claim an assert
```

## The project

| Model | One row per | Kind |
|---|---|---|
| `stg_clickstream__events` | event that arrived by `as_of`, its first delivery | view over the files |
| `fct_page_views` | page view of a human | incremental, by arrival day; contract |
| `fct_traffic_daily` | day the page views happened on (UTC) | table; contract |

The files are read in place by DuckDB, one directory per arrival day. `as_of` (a dbt var) is
the last day the warehouse has seen, so one set of files replays any day. The incremental
model takes the page views that arrived after the newest arrival day in its table, so a page
view that arrives two days late still gets in.

## The pipeline

| Step | Make target | Needs |
|---|---|---|
| DuckDB versions, ruff, `dbt lint`, `dbt check`, pytest | `make check` | nothing: the `lint` target is an in-memory DuckDB |
| models, data tests, unit tests, checks | `make build` | the files |
| unit tests on their own | `make unit` | a built warehouse (see below) |
| production state | `make publish` | the files; writes `data/prod` |
| slim or full, and why | `make mode` | the production state |
| slim build of the working copy | `make slim` | the production state |
| replay against a full build | `make replay` | the files |

`.github/workflows/check.yml` installs the DuckDB library and runs `make check`, then
`make data build replay`. It runs on demand only (Actions, then Run workflow, or
`gh workflow run check.yml`), not on every push. The slim build runs locally (notebook 02);
in CI it would need the production state of the last green run on `main`, as an artifact.

## The notebooks

1. **`01_checks_before_the_data.py`** breaks the project in a copy, once per check.
   - **`dbt lint`** reports an unqualified column and a keyword used as a table alias, with
     rule, file and line, and no warehouse.
   - **`dbt check`** reports a mart without a description and a mart that reads a source
     directly: six rules of dbt_project_evaluator.
   - **A unit test** is the only check that sees a broken bot pattern. Every bot in these
     two weeks also comes without a cookie, so the data never reaches that half of the rule,
     and the tables come out the same.
   - **A contract** stops a build that turns `visitors` from `bigint` into `integer`, and
     the table stays as it was.
2. **`02_slim_build_and_defer.py`** publishes production, then builds two pull requests.
   - **One changed model:** the slim build creates `fct_traffic_daily` alone, in its own
     file, and reads `fct_page_views` from the production file.
   - **The database is part of the state:** without a fixed database name on the source,
     dbt v2 sees every model as changed, because the pull request's file has another name.
   - **A changed incremental model:** the slim build creates it from scratch, so its
     incremental path never runs. `choose_mode` sends such a pull request to the replay.
3. **`03_incremental_replay.py`** replays the incremental model over fourteen days.
   - **The replay** equals the full build, table by table, as multisets.
   - **A bug planted in a copy:** the incremental filter takes the page views that happened
     after the newest one in the table, instead of those that arrived after the last run.
     The copy loses for good the 1,286 page views that arrived a day or two late, and gets
     the traffic of 14 days wrong, while every build, test and check passes. The replay
     fails.

Each notebook ends with exercises. `notebooks/solutions/` has the answers, each checked by
an `assert`:

- a unit test of `fct_page_views`;
- a unit test of its incremental path, which catches the event-time filter in a second;
- what a change to the staging view selects, and which mode it gets;
- a pull request that only adds a test, run against production's table;
- a replay every other day;
- an incremental daily aggregate, wrong the obvious way, then right.

## Choices worth knowing

- **dbt v2, the `dbt` package.** One binary with the DuckDB adapter built in, `dbt lint` and
  `dbt check` included. It is free to use under a proprietary licence. `dbt-oss`, the
  Apache-2.0 build, has no `dbt lint`.
- **dbt and Python run the same DuckDB, 2.0.0, and `make check` checks it.** dbt v2 loads a
  system `libduckdb` when there is one and otherwise its bundled 1.5.4, without a word. On
  macOS, Homebrew's `duckdb` is that library; on Linux, `make libduckdb` installs it from
  DuckDB's releases, checked against its sha256. `make duckdb-versions` asks dbt for
  `version()` and fails when it differs from the Python package's. Python also opens every
  warehouse read-only, since DuckDB 1.5 cannot open a file that 2.0 has written to.
- **dbt_project_evaluator's rules are errors.** In dbt v2 they are `dbt check` rules, and
  `dbt build` runs them too. Freshness is off: the files are of days in the past of the wall
  clock, so any threshold would always be exceeded.
- **The source is a subquery,** `(select * from read_json(...))`. dbt's unit tests DESCRIBE
  their inputs, and DuckDB describes a query but not a table function.
- **The source has a fixed database name** (`database: files`), which nothing reads. dbt v2
  counts a node's database as part of its state, and a slim build writes to a file with
  another name than production's.
- **A unit test of an incremental model needs the model's table.** dbt reads the column
  types of its expected rows from it, so a build from an empty warehouse fails on such a
  test before it creates the table. A project with one builds without the unit tests, then
  runs them (`make unit`); the solutions of notebook 01 do.
- **Timestamps are cast to `timestamptz` before they become UTC.** DuckDB 2.0 reads the
  files' timestamps as `timestamptz`, 1.5 as plain timestamps. With the cast, the model does
  not depend on how a version of DuckDB guesses the types of the files.
- **`on_schema_change='append_new_columns'`, not `'fail'`.** On dbt 2.0.20 with DuckDB,
  `'fail'` stops the second incremental run over `timestamp`, `date` and `bigint` columns
  that have not changed. The enforced contract still rejects a model whose columns differ.
- **dbt runs in the notebook's process** (`dbt.runner.dbtRunner`). It returns the results of
  its nodes but not its diagnostics, so each call writes dbt's log as JSON lines to a
  directory of its own and reads the warnings and errors back
  (`src/dbt_automation/warehouse.py`).

## Running it locally

- **Nothing runs in the background:** no Docker, no server. Every warehouse is a file in
  `data/`: `warehouse.duckdb`, `prod/`, `slim/`, `replay/`, and one per notebook.
- **dbt runs from the repository's root,** with `--project-dir dbt --profiles-dir dbt` (see
  the Makefile), because the paths to the files are relative to it.
- `make notebooks` runs every notebook and solution as a script, in about five minutes; the
  replays take most of it.

`make clean` deletes the data, the warehouses and the dbt packages.

## Layout

```
dbt/                  the dbt project: models/staging/clickstream (the source and its view),
                      models/marts (the two marts, tests, contracts, unit tests),
                      tests/ (a singular test), profiles.yml (dev, slim, lint), .sqlfluff
src/dbt_automation/   warehouse (dbt in this process, results as polars), pipeline
                      (production state, slim build, mode, replay, compare), CLI
notebooks/            marimo notebooks, plain .py files; solutions/ answers the exercises
docs/                 the notebooks run and exported to HTML (make export), served by GitHub Pages
tests/                the comparison, the mode and the log reader, on hand-made files
scripts/              install_libduckdb.sh (make libduckdb)
.github/workflows/    make libduckdb check, then make data build replay
```
