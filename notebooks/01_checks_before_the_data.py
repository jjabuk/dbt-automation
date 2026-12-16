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
    # Checks before the data

    *dbt-automation · dbt v2, DuckDB, polars*

    A small dbt project on two weeks of a web shop's clickstream: a staging view over the daily
    files, an incremental table of page views, and a table of daily traffic built from it.
    dbt v2 checks it in four ways before anyone looks at a number, and three of them need no
    data at all. This notebook breaks the project in a copy, once per check, and shows which
    check catches what. Each claim below is an `assert`.

    **What it shows**

    1. **One build, four kinds of node:** models, data tests, unit tests and the project's checks.
    2. **`dbt lint`:** SQLFluff's rules on the SQL, with no warehouse.
    3. **`dbt check`:** dbt_project_evaluator's rules on the project's graph, with no warehouse.
    4. **A unit test:** the case the data does not have, and a bug only the unit test sees.
    5. **A contract:** a changed column type stops the build, and the table stays as it was.

    *Run it yourself:* `make setup`, `make data`, then `make nb`. Each build takes a few seconds.
    """)


@app.cell
def _():
    import polars as pl

    from dbt_automation import warehouse

    # This notebook's own warehouse, built from nothing, so the other notebooks cannot change it.
    wh = warehouse.fresh(warehouse.DATA / "nb01.duckdb")

    def q(sql: str, at=None) -> pl.DataFrame:
        return warehouse.query(sql, at or wh)

    return pl, q, warehouse, wh


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1 · One build, four kinds of node

    `dbt build` runs the models in the order of the graph and, around each model, its checks:
    its unit tests before it (they run the model's SQL on hand-made rows), its data tests after
    it (they query the table it built). dbt v2 adds a fourth kind, the checks of the packages
    in the project. Here that is dbt_project_evaluator, whose rules this project turns from
    warnings into errors (`dbt_project.yml`).
    """)


@app.cell
def _(warehouse, wh):
    build = warehouse.build(warehouse=wh)
    assert build.success, build.failed()
    per_kind = dict(build.nodes.group_by("kind").len().iter_rows())
    assert per_kind == {"model": 3, "test": 11, "unit_test": 3, "check": 27}, per_kind
    build.nodes.group_by("kind", "status").len().sort("kind")
    return


@app.cell
def _(q):
    page_views = q("select count(*) from fct_page_views").item()
    days = q("select count(*) from fct_traffic_daily").item()
    assert page_views == 54637
    # 14 days of files; the first ones hold a few events that happened a day or two before.
    assert days == 16
    q("select * from fct_traffic_daily order by traffic_date")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2 · `dbt lint`: the SQL, without the data

    `dbt lint` reads `dbt/.sqlfluff` and applies SQLFluff's rules to the SQL after rendering
    its Jinja. It runs on the `lint` target, an in-memory DuckDB: no file, no data. By default
    a finding is a warning; `make lint-sql` makes every finding an error, so it fails the
    pipeline. The project as it is has no finding.
    """)


@app.cell
def _(warehouse):
    clean = warehouse.dbt("lint", target="lint", strict=True)
    assert clean.success and clean.messages.is_empty(), clean.messages
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    In a copy, the incremental filter of `fct_page_views` loses its table alias, and that
    alias was `existing`, a SQL keyword. Both versions run, and give the same rows. `dbt lint`
    reports each finding with its rule (RF02, RF04), the file and the line.
    """)


@app.cell
def _(pl, warehouse):
    sloppy = warehouse.project_copy("nb01_lint")
    warehouse.edit(
        sloppy / "models/marts/fct_page_views.sql",
        "(select max(loaded.arrived_on) from {{ this }} as loaded)",
        "(select max(arrived_on) from {{ this }})",
    )
    found = warehouse.dbt("lint", project=sloppy, target="lint", strict=True)
    assert not found.success
    assert set(found.errors()) == {"ReferenceNotQualified"}, found.errors()

    warehouse.edit(
        sloppy / "models/marts/fct_page_views.sql",
        "(select max(arrived_on) from {{ this }})",
        "(select max(existing.arrived_on) from {{ this }} as existing)",
    )
    keyword = warehouse.dbt("lint", project=sloppy, target="lint", strict=True)
    assert set(keyword.errors()) == {"KeywordUsedAsIdentifier"}, keyword.errors()
    pl.concat([found.messages, keyword.messages]).unique("message").select(
        "name", pl.col("message").str.extract(r"\]: (.*)").alias("finding")
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3 · `dbt check`: the project's graph, without the data

    dbt_project_evaluator 2.x is a set of `dbt check` rules: every model documented and tested
    on its primary key, a model in the folder its name says, a mart reading staging rather than
    a source. They read the project's graph, not the warehouse, so they too run on the `lint`
    target. In a copy, `fct_traffic_daily` loses its description, and a new mart counts events
    straight from the source files.
    """)


@app.cell
def _(warehouse):
    assert warehouse.dbt("check", target="lint", strict=True).success

    shortcut = warehouse.project_copy("nb01_check")
    warehouse.edit(
        shortcut / "models/marts/_marts.yml",
        "    description: One row per day the page views happened on, in UTC.\n",
        "",
    )
    (shortcut / "models/marts/fct_events_daily.sql").write_text(
        "select cast(server_ts as date) as event_date, count(*) as events\n"
        "from {{ source('clickstream', 'events') }}\n"
        "group by event_date\n"
    )
    checked = warehouse.dbt("check", project=shortcut, target="lint", strict=True)
    assert not checked.success
    broken_rules = checked.failed().select("name", "failures")
    assert dict(broken_rules.iter_rows()) == {
        "fct_documentation_coverage": 1,
        "fct_marts_or_intermediate_dependent_on_source": 1,
        "fct_missing_primary_key_tests": 1,
        "fct_source_fanout": 1,
        "fct_test_coverage": 1,
        # fct_traffic_daily, and the new model, which has no description either.
        "fct_undocumented_models": 2,
    }
    broken_rules
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4 · A unit test: the case the data does not have

    The staging view flags an event as a bot's when it has no cookie or when its user agent
    says so: `bot|crawler|spider|curl|python-requests`. In a copy, the first word of that
    pattern is gone, so a Googlebot with a cookie would count as a visitor. Built on the two
    weeks of files, the copy gives exactly the same tables, and every data test passes: every
    bot in these files also comes without a cookie, so the data never reaches the second half
    of the rule. Only the unit test, which feeds the model four hand-made events, says what
    the rule is for.
    """)


@app.cell
def _(q, warehouse, wh):
    bots = q(
        "select count(*) filter (where is_bot) as bot_events, "
        "count(*) filter (where is_bot and cookie_id is not null) as with_a_cookie "
        "from stg_clickstream__events"
    )
    assert bots["bot_events"].item() > 40000 and bots["with_a_cookie"].item() == 0

    lenient = warehouse.project_copy("nb01_unit")
    warehouse.edit(
        lenient / "models/staging/clickstream/stg_clickstream__events.sql",
        "'bot|crawler|spider|curl|python-requests'",
        "'crawler|spider|curl|python-requests'",
    )
    lenient_wh = warehouse.fresh(warehouse.DATA / "nb01_unit.duckdb")

    without_unit = warehouse.build(
        warehouse=lenient_wh, project=lenient, args=("--exclude", "test_type:unit")
    )
    assert without_unit.success, without_unit.failed()
    data_tests = without_unit.nodes.filter(kind="test")
    assert data_tests.height == 11 and set(data_tests["status"]) == {"pass"}
    for table in ("fct_page_views", "fct_traffic_daily"):
        assert q(f"select * from {table} order by all").equals(
            q(f"select * from {table} order by all", lenient_wh)
        ), table

    with_unit = warehouse.build(warehouse=lenient_wh, project=lenient)
    assert not with_unit.success
    assert with_unit.failed()["name"].to_list() == ["bots_have_no_cookie_or_say_so"]
    bots
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Without the unit test the build is green and the tables are right, today. The day a
    crawler keeps a cookie, it is counted as a visitor, and no data test notices. With the
    unit test, the build fails, and dbt skips the model and everything below it: nothing is
    written.
    """)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5 · A contract: the type is part of the interface

    Both marts have an enforced contract: the column names and types in `_marts.yml`. dbt
    compares the model's SQL with it before it creates the table. In a copy, `visitors` becomes
    an `integer` instead of a `bigint`, a change a reader of the table could break on. The build
    of `fct_traffic_daily` fails, and the table built in section 1 is still there, unchanged.
    """)


@app.cell
def _(q, warehouse, wh):
    narrower = warehouse.project_copy("nb01_contract")
    warehouse.edit(
        narrower / "models/marts/fct_traffic_daily.sql",
        "count(distinct cookie_id) as visitors",
        "count(distinct cookie_id)::integer as visitors",
    )
    broken = warehouse.build(warehouse=wh, project=narrower)
    assert not broken.success
    assert broken.failed()["name"].to_list() == ["fct_traffic_daily"]
    reason = broken.messages["message"][0]
    assert "enforced contract that failed" in reason
    assert "| visitors    | integer         | bigint        | data type mismatch |" in reason

    kept = q(
        "select data_type from information_schema.columns "
        "where table_name = 'fct_traffic_daily' and column_name = 'visitors'"
    ).item()
    assert kept == "BIGINT"
    assert q("select count(*) from fct_traffic_daily").item() == 16
    print(reason[reason.index("| column_name") : reason.index("(in run")])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## What this shows

    | check | needs data | catches |
    |---|---|---|
    | `dbt lint` | no | how the SQL is written: an unqualified column, a keyword as a name |
    | `dbt check` | no | the project's shape: what is documented and tested, what reads what |
    | unit test | its inputs' column types | what a model's logic is for, on rows made for it |
    | data test | yes | what the data is: unique, not null, accepted values |
    | contract | no | the columns and types a model promises its readers |

    Three of these run in a second with no data, which is why `make check` runs them on every
    change. The data tests and the incremental logic need a warehouse: notebooks 02 and 03.

    ## Exercises

    Answers, checked by `make notebooks`, are in `notebooks/solutions/01_checks_before_the_data.py`.

    1. **A unit test of `fct_page_views`.** Write one that gives the staging view a human's
       page view, a bot's page view and a human's cart event, and expects only the first.
       Then show it fails when the model forgets `not is_bot`.
    2. **A unit test of the incremental path.** With `overrides: macros: {is_incremental: true}`
       and an input for `this`, test that an incremental run picks up exactly the events that
       arrived after the newest arrival day already in the table, late ones included. Why can
       it not run on a fresh warehouse?
    """)


if __name__ == "__main__":
    app.run()
