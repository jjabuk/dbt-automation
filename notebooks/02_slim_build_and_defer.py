import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium")


@app.cell(hide_code=True)
def _():
    import marimo as mo

    return (mo,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # A slim build, deferred to production

    *dbt-automation · dbt v2, DuckDB, polars*

    A pull request that changes one model should not rebuild the whole warehouse to be checked.
    dbt compares the pull request's project with the manifest of the last production build,
    selects what changed and everything below it (`state:modified+`), and builds only that. Every
    other `ref` it reads from production (`--defer`). Here production is a DuckDB file, the
    pull request's build another one, and the production file is attached to it read-only.
    Each claim below is an `assert`.

    **What it shows**

    1. **The production state:** a warehouse and the manifest it was built from.
    2. **A pull request:** what `state:modified+` selects, and what the slim build reads from
       production.
    3. **A trap of dbt v2:** a source that looks changed in every build.
    4. **When slim is not enough:** a change to the incremental model, built from scratch,
       never runs its incremental path.

    *Run it yourself:* `make setup`, `make data`, then `make nb`.
    """)


@app.cell
def _():
    import polars as pl

    from dbt_automation import pipeline, warehouse

    prod_wh = pipeline.PROD / "warehouse.duckdb"
    pr_wh = warehouse.DATA / "slim" / "pr.duckdb"

    def tables(at) -> list[str]:
        """The tables a warehouse file holds itself, not those of a database attached to it."""
        name = at.stem
        return sorted(
            warehouse.query(
                "select table_name from information_schema.tables "
                f"where table_catalog = '{name}' and table_type = 'BASE TABLE'",
                at,
            )["table_name"]
        )

    def compiled(project, model: str) -> str:
        """The SQL dbt ran for a model in its last build of this project."""
        return next((project / "target" / "compiled").rglob(f"{model}.sql")).read_text()

    return compiled, pipeline, pl, pr_wh, prod_wh, tables, warehouse


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1 · The production state

    `make publish` builds `main` from nothing into `data/prod`: the warehouse, and in
    `data/prod/state` the `manifest.json` of that build. The manifest is what a pull request is
    compared with; the warehouse is where its deferred refs are read from. In a real pipeline
    both are the artifact of the last green run on `main`.
    """)


@app.cell
def _(pipeline, prod_wh, tables):
    published = pipeline.publish_prod()
    assert published.success, published.failed()
    assert (pipeline.PROD / "state" / "manifest.json").exists()
    assert tables(prod_wh) == ["fct_page_views", "fct_traffic_daily"]
    tables(prod_wh)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2 · A pull request: one changed model, one built

    The pull request adds a column to `fct_traffic_daily`: how many of each day's visitors were
    signed in. It changes the model and its contract, nothing else. `state:modified+` selects
    that model alone, since nothing is built from it. The slim build creates it in its own file,
    `data/slim/pr.duckdb`, and reads `fct_page_views` from the production file: the compiled SQL
    names the production database, `warehouse`.
    """)


@app.cell
def _(compiled, pipeline, pl, pr_wh, tables, warehouse):
    pr = warehouse.project_copy("nb02_pr")
    warehouse.edit(
        pr / "models/marts/fct_traffic_daily.sql",
        "    count(distinct cookie_id) as visitors,\n",
        "    count(distinct cookie_id) as visitors,\n"
        "    count(distinct user_id) as signed_in_visitors,\n",
    )
    warehouse.edit(
        pr / "models/marts/_marts.yml",
        "      - {name: visitors, data_type: bigint}\n",
        "      - {name: visitors, data_type: bigint}\n"
        "      - {name: signed_in_visitors, data_type: bigint}\n",
    )
    assert pipeline.modified(pr) == ["fct_traffic_daily"]
    assert pipeline.choose_mode(pr) == ("slim", "no incremental model affected")

    slim = pipeline.slim_build(pr)
    assert slim.success, slim.failed()
    assert slim.ran() == ["fct_traffic_daily"]
    # The model's two tests and its unit test run too, and the project's 27 checks, which read
    # the whole graph whatever the selection; nothing of the other models.
    per_kind = dict(slim.nodes.group_by("kind").len().iter_rows())
    assert per_kind == {"model": 1, "test": 2, "unit_test": 1, "check": 27}, per_kind
    assert tables(pr_wh) == ["fct_traffic_daily"]
    assert 'from "warehouse"."main"."fct_page_views"' in compiled(pr, "fct_traffic_daily")
    slim.nodes.filter(pl.col("kind") != "check").select("kind", "name", "status")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    The new table holds production's numbers, and the new column beside them:
    """)


@app.cell
def _(pl, pr_wh, prod_wh, warehouse):
    old = warehouse.query("select * from fct_traffic_daily order by traffic_date", prod_wh)
    new = warehouse.query("select * from pr.main.fct_traffic_daily order by traffic_date", pr_wh)
    assert new.drop("signed_in_visitors").equals(old)
    assert (new["signed_in_visitors"] < new["visitors"]).all()
    new.with_columns(share_signed_in=(pl.col("signed_in_visitors") / pl.col("visitors")).round(3))
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3 · A trap of dbt v2: the database is part of the state

    The pull request's file is `pr.duckdb` and production's is `warehouse.duckdb`, and DuckDB
    names a database after its file. dbt v2 compares a node's database with the manifest's, so
    every source would look changed in a slim build, and with it everything built from it. The
    source of this project has a fixed `database: files` in `_sources.yml`, a name nothing
    reads, since the source is a `read_json` of files. In a copy without that line, the same
    pull request rebuilds every model.
    """)


@app.cell
def _(pipeline, warehouse):
    unpinned = warehouse.project_copy("nb02_unpinned")
    warehouse.edit(
        unpinned / "models/staging/clickstream/_sources.yml", "    database: files\n", ""
    )
    # Production is published from this copy, so the only difference is the build's database.
    assert pipeline.publish_prod(unpinned).success
    everything = pipeline.modified(unpinned)
    assert everything == ["fct_page_views", "fct_traffic_daily", "stg_clickstream__events"]
    assert pipeline.modified(unpinned, "state:modified") == []
    assert pipeline.publish_prod().success
    everything
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    `state:modified` lists no model, since the change is in the source, and `ls` was asked for
    models. `state:modified+` lists every model below it. Production is published again from
    the project as it is, for the next section.

    ## 4 · When slim is not enough

    A second pull request changes `fct_page_views`, the incremental model: it keeps when each
    page view was received, too. `state:modified+` now selects it and `fct_traffic_daily`
    below it. The slim build creates `fct_page_views` in its own, empty file, so dbt runs the
    model's full-refresh path: `is_incremental()` is false, and the compiled SQL has no filter
    on arrival days at all. The build is green, and it has not run the code that every
    production run will run. That is the rule of `choose_mode`: when an incremental model is
    affected, the pull request gets the full replay of notebook 03 instead.
    """)


@app.cell
def _(compiled, pipeline, warehouse):
    incremental = warehouse.project_copy("nb02_incremental")
    warehouse.edit(
        incremental / "models/marts/fct_page_views.sql",
        "    occurred_at,\n    arrived_on,\n",
        "    occurred_at,\n    received_at,\n    arrived_on,\n",
    )
    warehouse.edit(
        incremental / "models/marts/_marts.yml",
        "      - {name: arrived_on, data_type: date, data_tests: [not_null]}\n",
        "      - {name: received_at, data_type: timestamp}\n"
        "      - {name: arrived_on, data_type: date, data_tests: [not_null]}\n",
    )
    assert pipeline.modified(incremental) == ["fct_page_views", "fct_traffic_daily"]

    from_scratch = pipeline.slim_build(incremental)
    assert from_scratch.success, from_scratch.failed()
    assert from_scratch.ran() == ["fct_page_views", "fct_traffic_daily"]
    sql = compiled(incremental, "fct_page_views")
    assert "arrived_on >" not in sql and "loaded" not in sql

    mode = pipeline.choose_mode(incremental)
    assert mode == ("full", "incremental models affected: fct_page_views")
    mode
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## What this shows

    - A slim build needs two things from production: the manifest, to know what changed, and
      the warehouse, to read what did not. On DuckDB the second is a file attached read-only
      under its own database name.
    - `state:modified+` is only as good as dbt's idea of a change. In dbt v2 a different
      database name is a change, so a source that does not need one gets a fixed one.
    - A slim build tests what it builds, and it builds an incremental model from scratch. A
      change to one needs a replay, and the pipeline decides that before it builds anything.

    ## Exercises

    Answers, checked by `make notebooks`, are in `notebooks/solutions/02_slim_build_and_defer.py`.

    1. **A change to the staging view.** Add `headless` to the bot pattern. What does
       `state:modified+` select, and which mode does the pull request get? Why?
    2. **A pull request that adds only a test.** Add a `not_null` test on `visitors` of
       `fct_traffic_daily`. Which models does the slim build create, and what table does the
       new test query?
    """)


if __name__ == "__main__":
    app.run()
