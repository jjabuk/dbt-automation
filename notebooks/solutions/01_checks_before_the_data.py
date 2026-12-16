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
    # Solutions · 01 Checks before the data

    The exercises of `notebooks/01_checks_before_the_data.py`. Each answer adds unit tests to a
    copy of the project, runs them, then breaks the model they test and runs them again.
    """)


@app.cell
def _():
    import textwrap

    from dbt_automation import warehouse

    wh = warehouse.fresh(warehouse.DATA / "solutions01.duckdb")

    def unit_test_yaml(text: str) -> str:
        """A unit test written in a cell, as an item of the `unit_tests:` list in _marts.yml."""
        return textwrap.indent(textwrap.dedent(text).lstrip("\n"), "  ")

    def unit_tests(project, at=None):
        """Run only the unit tests: they read the upstream tables' column types, not their rows."""
        return warehouse.dbt(
            "test", "--select", "test_type:unit", warehouse=at or wh, project=project
        )

    return unit_test_yaml, unit_tests, warehouse, wh


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1 · A unit test of `fct_page_views`

    The model keeps the page views of humans. The test gives the staging view three events,
    a human's page view, a bot's page view and a human's cart event, and expects the first
    one only. Its columns are those the model selects; the rest of the input can be left out.

    `fct_page_views` is incremental, and dbt reads the column types of a unit test's expected
    rows from the model's own table, even when the test runs the full-refresh path. So a
    `dbt build` from an empty warehouse fails on this test, before it ever creates the table.
    The answer is the order the pipeline uses: build without the unit tests, then run them.
    """)


@app.cell
def _(unit_test_yaml, unit_tests, warehouse, wh):
    human_page_views = """
      - name: only_the_page_views_of_humans
        model: fct_page_views
        given:
          - input: ref('stg_clickstream__events')
            rows:
              - {event_id: a, event_type: page_view, is_bot: false, page_type: home}
              - {event_id: b, event_type: page_view, is_bot: true, page_type: home}
              - {event_id: c, event_type: add_to_cart, is_bot: false, page_type: product}
        expect:
          rows:
            - {event_id: a, page_type: home}
    """
    first = warehouse.project_copy("solutions01_humans")
    _marts = first / "models/marts/_marts.yml"
    _marts.write_text(_marts.read_text() + unit_test_yaml(human_page_views))

    from_nothing = warehouse.build(warehouse=wh, project=first)
    assert from_nothing.failed()["name"].to_list() == ["only_the_page_views_of_humans"]
    assert "incremental unit test model-under-test" in from_nothing.messages["message"][0]

    without_unit = ("--exclude", "test_type:unit")
    assert warehouse.build(warehouse=wh, project=first, args=without_unit).success
    passing = unit_tests(first)
    assert passing.success and len(passing.nodes) == 4, passing.failed()

    warehouse.edit(first / "models/marts/fct_page_views.sql", "    and not is_bot\n", "")
    failing = unit_tests(first)
    assert failing.failed()["name"].to_list() == ["only_the_page_views_of_humans"]
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2 · A unit test of the incremental path

    Without overrides, a unit test runs a model's full-refresh path: `is_incremental()` is
    false. `overrides: macros: {is_incremental: true}` runs the other one, and an input for
    `this` stands for the table as an earlier run left it. Here the table has seen arrivals
    up to 2026-02-02. Staging holds four page views: one that arrived on 02-01, one on 02-02,
    one that happened and arrived on 02-03, and one that happened on 01-30 and arrived late,
    on 02-03. The run must pick the last two. The expected rows are what the model selects in
    this run, not the table after the merge.
    """)


@app.cell
def _(unit_test_yaml, unit_tests, warehouse):
    incremental_path = """
      - name: an_incremental_run_takes_what_arrived_since
        model: fct_page_views
        overrides:
          macros: {is_incremental: true}
        given:
          - input: ref('stg_clickstream__events')
            rows:
              - {event_id: a, event_type: page_view, is_bot: false,
                 occurred_at: "2026-02-01 10:00:00", arrived_on: 2026-02-01}
              - {event_id: b, event_type: page_view, is_bot: false,
                 occurred_at: "2026-02-02 10:00:00", arrived_on: 2026-02-02}
              - {event_id: c, event_type: page_view, is_bot: false,
                 occurred_at: "2026-02-03 10:00:00", arrived_on: 2026-02-03}
              - {event_id: d, event_type: page_view, is_bot: false,
                 occurred_at: "2026-01-30 10:00:00", arrived_on: 2026-02-03}
          - input: this
            rows:
              - {event_id: a, occurred_at: "2026-02-01 10:00:00", arrived_on: 2026-02-01}
              - {event_id: b, occurred_at: "2026-02-02 10:00:00", arrived_on: 2026-02-02}
        expect:
          rows:
            - {event_id: c}
            - {event_id: d}
    """
    second = warehouse.project_copy("solutions01_incremental")
    _marts = second / "models/marts/_marts.yml"
    _marts.write_text(_marts.read_text() + unit_test_yaml(incremental_path))

    # As in answer 1: the table must exist first, here for `this` as well as for `expect`.
    built = warehouse.fresh(warehouse.DATA / "solutions01_built.duckdb")
    assert warehouse.build(
        warehouse=built, project=second, args=("--exclude", "test_type:unit")
    ).success
    assert unit_tests(second, built).success

    # Filtering by when a page view happened, rather than when it arrived, loses the late one.
    warehouse.edit(
        second / "models/marts/fct_page_views.sql",
        "and arrived_on > (select max(loaded.arrived_on) from {{ this }} as loaded)",
        "and occurred_at > (select max(loaded.occurred_at) from {{ this }} as loaded)",
    )
    by_event_time = unit_tests(second, built)
    assert by_event_time.failed()["name"].to_list() == [
        "an_incremental_run_takes_what_arrived_since"
    ]
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    The unit test pins the rule a late event depends on, in a second and on four rows. It
    is no replacement for the replay of notebook 03: it checks the filter the author thought
    of, on the rows the author thought of. The replay checks the table the incremental runs
    actually build, against a full rebuild.
    """)


if __name__ == "__main__":
    app.run()
