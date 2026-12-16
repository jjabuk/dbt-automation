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
    # Solutions · 03 An incremental model, replayed day by day

    The exercises of `notebooks/03_incremental_replay.py`. Each replay is compared with one full
    build of the same project as of the last day.
    """)


@app.cell
def _():
    from dbt_automation import pipeline, warehouse

    daily_wh = warehouse.DATA / "solutions03_daily.duckdb"
    full_wh = warehouse.DATA / "solutions03_full.duckdb"
    return daily_wh, full_wh, pipeline, warehouse


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1 · A daily job that skips days

    Every other day, and the last: eight builds instead of fourteen. The table still equals the
    full build. The filter takes whatever arrived after the newest arrival day in the table, so
    a run after a gap takes the two days' files at once; nothing depends on how often it runs.
    """)


@app.cell
def _(daily_wh, full_wh, pipeline):
    assert pipeline.full(full_wh).success
    sparse = pipeline.replay(daily_wh, every=2)
    assert len(sparse) == 8 and all(run.success for run in sparse)
    every_other_day = pipeline.compare(daily_wh, full_wh)
    assert every_other_day["same"].all(), every_other_day
    every_other_day
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2 · An incremental aggregate

    `fct_traffic_daily` becomes incremental, `delete+insert` on `traffic_date`. Its table keeps
    no arrival day, so the newest day in it stands in for the last arrival day: the page views
    of every day happen on that day, and only a few arrive later. The obvious version counts
    only the page views that arrived since then, and replaces the days they happened on. For
    the day a late page view happened on, that replaces the day's count by the count of its late
    arrivals.

    A unit test of an incremental model needs its table (solutions to notebook 01), so the
    replay of this copy runs without the unit tests.
    """)


@app.cell
def _(daily_wh, full_wh, pipeline, warehouse):
    incremental_config = """{{
        config(
            materialized='incremental',
            unique_key='traffic_date',
            incremental_strategy='delete+insert',
            on_schema_change='append_new_columns',
        )
    }}
    """.replace("\n    ", "\n")
    since_last_run = "(select max(loaded.traffic_date) from {{ this }} as loaded)"

    naive = warehouse.project_copy("solutions03_naive")
    _model = naive / "models/marts/fct_traffic_daily.sql"
    _model.write_text(
        incremental_config
        + _model.read_text().replace(
            "from {{ ref('fct_page_views') }}\n",
            "from {{ ref('fct_page_views') }}\n"
            "{% if is_incremental() %}\n"
            f"    where arrived_on > {since_last_run}\n"
            "{% endif %}\n",
        )
    )
    no_unit = ("--exclude", "test_type:unit")
    assert all(run.success for run in pipeline.replay(daily_wh, project=naive, args=no_unit))
    assert pipeline.full(full_wh, project=naive, args=no_unit).success
    naive_diff = pipeline.compare(daily_wh, full_wh)
    assert naive_diff.filter(table="fct_page_views")["same"].item()
    wrong_days = naive_diff.filter(table="fct_traffic_daily")
    assert wrong_days["only_left"].item() == wrong_days["only_right"].item() > 0
    naive_diff
    return incremental_config, no_unit, since_last_run, wrong_days


@app.cell(hide_code=True)
def _(mo, wrong_days):
    mo.md(f"""
    The page views agree; the traffic does not, on {wrong_days["only_left"].item()} days: each
    has one row in both warehouses, with different counts. Each of those days had a late
    page view, and the run that loaded it counted only the late ones.

    The fix keeps the obvious watermark and changes what is recomputed: every day a new page
    view happened on, from all the page views of that day.
    """)


@app.cell
def _(daily_wh, full_wh, incremental_config, no_unit, pipeline, since_last_run, warehouse):
    fixed = warehouse.project_copy("solutions03_fixed")
    _model = fixed / "models/marts/fct_traffic_daily.sql"
    _model.write_text(
        incremental_config
        + _model.read_text().replace(
            "from {{ ref('fct_page_views') }}\n",
            "from {{ ref('fct_page_views') }}\n"
            "{% if is_incremental() %}\n"
            "    where cast(occurred_at as date) in (\n"
            "        select cast(arrivals.occurred_at as date)\n"
            "        from {{ ref('fct_page_views') }} as arrivals\n"
            f"        where arrivals.arrived_on > {since_last_run}\n"
            "    )\n"
            "{% endif %}\n",
        )
    )
    assert all(run.success for run in pipeline.replay(daily_wh, project=fixed, args=no_unit))
    assert pipeline.full(full_wh, project=fixed, args=no_unit).success
    fixed_diff = pipeline.compare(daily_wh, full_wh)
    assert fixed_diff["same"].all(), fixed_diff
    fixed_diff
    return


if __name__ == "__main__":
    app.run()
