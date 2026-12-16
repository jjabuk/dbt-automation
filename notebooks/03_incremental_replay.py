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
    # An incremental model, replayed day by day

    *dbt-automation · dbt v2, DuckDB, polars*

    An incremental model is two programs: the full build, which reads everything, and the
    incremental run, which reads what is new and merges it into what is there. The data tests
    check whichever of the two ran last, on whatever data it saw. A replay checks that the two
    agree: it builds from an empty warehouse once per day, as production would, with each day's
    files arriving in turn, then builds once from nothing as of the last day, and requires the
    two warehouses to hold the same rows. `make replay` does that. Each claim below is an
    `assert`.

    **What it shows**

    1. **Late events:** the page views that arrive a day or two after they happen.
    2. **The replay:** fourteen incremental builds against one full build.
    3. **A bug every test passes:** an incremental filter by the time an event happened.
    4. **Why a multiset:** the comparison counts duplicates.

    *Run it yourself:* `make setup`, `make data`, then `make nb`. A replay takes under a minute.
    """)


@app.cell
def _():
    import duckdb
    import polars as pl

    from dbt_automation import pipeline, warehouse

    daily_wh = warehouse.DATA / "nb03_daily.duckdb"
    full_wh = warehouse.DATA / "nb03_full.duckdb"
    return daily_wh, duckdb, full_wh, pipeline, pl, warehouse


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1 · Late events

    The files are by arrival day: `dt=2026-02-03/events.jsonl` holds what the server received
    that day. Most page views arrive the day they happen; some arrive one or two days later,
    from a phone that was offline. The full build, as of the last day, sees them all.
    """)


@app.cell
def _(full_wh, pipeline, warehouse):
    reference = pipeline.full(full_wh)
    assert reference.success, reference.failed()
    lag = warehouse.query(
        "select arrived_on - cast(occurred_at as date) as days_late, count(*) as page_views "
        "from fct_page_views group by days_late order by days_late",
        full_wh,
    )
    late = dict(lag.iter_rows())
    assert set(late) == {0, 1, 2}
    assert late[1] > 100 and late[2] > 100
    lag
    return (late,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2 · The replay

    `fct_page_views` takes, in an incremental run, every page view that arrived after the
    newest arrival day already in the table. The replay builds as of each of the fourteen days,
    from an empty warehouse, so a late page view reaches the table on the day it arrives. Every
    build runs the tests and the checks as well. Then every table is compared with the full
    build's, row by row.
    """)


@app.cell
def _(daily_wh, full_wh, pipeline):
    runs = pipeline.replay(daily_wh)
    assert len(runs) == 14 and all(run.success for run in runs)
    same = pipeline.compare(daily_wh, full_wh)
    assert same["same"].all(), same
    assert same.select("table", "rows").rows() == [
        ("fct_page_views", 54637),
        ("fct_traffic_daily", 16),
    ]
    same
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3 · A bug every test passes

    A plausible change: take the page views that happened after the newest one in the table,
    instead of those that arrived after the newest arrival day. On a full build the two filters
    are never used. In an incremental run they differ only for a late page view: it happened
    before the newest one already loaded, so the new filter skips it, for good. In a copy of
    the project with that filter, every one of the fourteen builds is green: every data test,
    every unit test, every check. The replay is not.
    """)


@app.cell
def _(daily_wh, full_wh, late, pipeline, warehouse):
    by_event_time = warehouse.project_copy("nb03_event_time")
    warehouse.edit(
        by_event_time / "models/marts/fct_page_views.sql",
        "and arrived_on > (select max(loaded.arrived_on) from {{ this }} as loaded)",
        "and occurred_at > (select max(loaded.occurred_at) from {{ this }} as loaded)",
    )
    buggy_runs = pipeline.replay(daily_wh, project=by_event_time)
    assert all(run.success for run in buggy_runs)
    assert all(run.failed().is_empty() for run in buggy_runs)

    differ = pipeline.compare(daily_wh, full_wh)
    lost = differ.filter(table="fct_page_views")
    missing = lost["only_right"].item()
    assert lost["only_left"].item() == 0 and 0 < missing <= late[1] + late[2]
    assert not differ.filter(table="fct_traffic_daily")["same"].item()
    differ
    return (missing,)


@app.cell
def _(daily_wh, full_wh, missing, warehouse):
    # Which page views were lost: attach both warehouses and take what only the full one has.
    lost_by_lag = warehouse.query(
        f"attach '{daily_wh}' as daily (read_only); "
        "select f.arrived_on - cast(f.occurred_at as date) as days_late, count(*) as lost "
        "from fct_page_views f anti join daily.main.fct_page_views d using (event_id) "
        "group by days_late order by days_late",
        full_wh,
    )
    assert lost_by_lag["lost"].sum() == missing
    assert 0 not in lost_by_lag["days_late"].to_list()
    lost_by_lag
    return


@app.cell(hide_code=True)
def _(mo, missing):
    mo.md(f"""
    {missing:,} page views are missing from the replayed table, every one of them late: none
    arrived on the day it happened. The table they are missing from is unique, not null and of
    known page types, so no data test can tell. A slim build of this change (notebook 02) would
    have built the model from scratch and been right. The replay is the only check here that
    runs the incremental path over days, and so the only one that fails.
    """)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4 · Why a multiset

    `compare` counts the rows only one side has with `EXCEPT ALL`, which keeps duplicates. With
    `EXCEPT`, a set operation, a table that holds a row twice equals one that holds it once,
    and a merge that loads a day twice would pass the replay.
    """)


@app.cell
def _(duckdb):
    with duckdb.connect() as con:
        con.execute("create table once as select * from (values (1), (2)) t(id)")
        con.execute("create table twice as select * from (values (1), (1), (2)) t(id)")
        as_sets = con.execute("select count(*) from (from twice except from once)").fetchone()[0]
        as_multisets = con.execute(
            "select count(*) from (from twice except all from once)"
        ).fetchone()[0]
    assert (as_sets, as_multisets) == (0, 1)
    {"except": as_sets, "except all": as_multisets}
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## What this shows

    - An incremental model needs a check of its own: the full build and the incremental runs
      are different SQL, and the tests only ever see one of them.
    - A replay from an empty warehouse, one build per day of files, is that check. Here it takes
      fourteen builds of a few seconds; it grows with the number of days, not with the change.
    - The comparison is of multisets, table by table, with columns matched by name.

    ## Exercises

    Answers, checked by `make notebooks`, are in `notebooks/solutions/03_incremental_replay.py`.

    1. **A daily job that skips days.** Replay every other day (`every=2`): does the table still
       equal the full build? Why, for this filter?
    2. **An incremental aggregate.** Make `fct_traffic_daily` incremental the obvious way: in an
       incremental run, count only the page views that arrived since the last run and replace
       those days (`delete+insert` on `traffic_date`). What does the replay say? Fix it so it
       agrees with the full build.
    """)


if __name__ == "__main__":
    app.run()
