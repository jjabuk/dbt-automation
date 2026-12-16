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
    # Solutions · 02 A slim build, deferred to production

    The exercises of `notebooks/02_slim_build_and_defer.py`. Both start from a production state
    published from the project as it is.
    """)


@app.cell
def _():
    from dbt_automation import pipeline, warehouse

    assert pipeline.publish_prod().success
    pr_wh = warehouse.DATA / "slim" / "pr.duckdb"
    return pipeline, pr_wh, warehouse


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1 · A change to the staging view

    The view is at the top of the graph, so `state:modified+` selects it and every model below
    it, the incremental `fct_page_views` included. A slim build would create that model from
    scratch, so the pull request gets the full replay.
    """)


@app.cell
def _(pipeline, warehouse):
    headless = warehouse.project_copy("solutions02_headless")
    warehouse.edit(
        headless / "models/staging/clickstream/stg_clickstream__events.sql",
        "'bot|crawler|spider|curl|python-requests'",
        "'bot|crawler|spider|curl|python-requests|headless'",
    )
    assert pipeline.modified(headless) == [
        "fct_page_views",
        "fct_traffic_daily",
        "stg_clickstream__events",
    ]
    mode = pipeline.choose_mode(headless)
    assert mode == ("full", "incremental models affected: fct_page_views")
    mode
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2 · A pull request that adds only a test

    A new test changes no model, so `state:modified+` selects no model, and the slim build
    creates no table. It runs the new test, and the test's `ref` is deferred like any other:
    it queries production's `fct_traffic_daily`. That is the useful part: a new test is checked
    against the data it will meet, without building anything.
    """)


@app.cell
def _(pipeline, pr_wh, warehouse):
    tested = warehouse.project_copy("solutions02_test")
    warehouse.edit(
        tested / "models/marts/_marts.yml",
        "      - {name: visitors, data_type: bigint}\n",
        "      - {name: visitors, data_type: bigint, data_tests: [not_null]}\n",
    )
    assert pipeline.modified(tested) == []
    assert pipeline.choose_mode(tested) == ("slim", "no incremental model affected")

    only_the_test = pipeline.slim_build(tested)
    assert only_the_test.success, only_the_test.failed()
    assert only_the_test.ran() == []
    assert only_the_test.ran("test") == ["not_null_fct_traffic_daily_visitors"]

    test_sql = next(
        (tested / "target" / "compiled").rglob("not_null_fct_traffic_daily_visitors.sql")
    ).read_text()
    assert '"warehouse"."main"."fct_traffic_daily"' in test_sql
    own_tables = warehouse.query(
        "select count(*) from information_schema.tables where table_catalog = 'pr'", pr_wh
    ).item()
    assert own_tables == 0
    print(test_sql)
    return


if __name__ == "__main__":
    app.run()
