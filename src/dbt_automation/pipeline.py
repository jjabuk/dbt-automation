"""The three things a pipeline does with the project: keep a production state, build a pull
request slim against it, and replay the incremental models day by day against a full rebuild.
"""

from __future__ import annotations

import datetime as dt
import pathlib
import shutil

import duckdb
import polars as pl

from dbt_automation.warehouse import (
    DATA,
    FIRST_DAY,
    LAST_DAY,
    ROOT,
    Result,
    build,
    days,
    dbt,
    fresh,
)

PROD = DATA / "prod"


def publish_prod(project: pathlib.Path | None = None, day: dt.date = LAST_DAY) -> Result:
    """Build `main` into the production state: data/prod/warehouse.duckdb and its manifest.

    A slim build needs both: the manifest to tell what a pull request changed, and the
    warehouse to read every model it did not change.
    """
    shutil.rmtree(PROD, ignore_errors=True)
    project = project or ROOT / "dbt"
    return dbt(
        "build",
        "--target-path",
        str(PROD / "state"),
        warehouse=PROD / "warehouse.duckdb",
        project=project,
        as_of=day,
    )


def modified(project: pathlib.Path, selector: str = "state:modified+") -> list[str]:
    """The nodes a pull request's project changed, and below them, against the production state."""
    res = dbt(
        "ls",
        "--select",
        selector,
        "--state",
        str(PROD / "state"),
        "--resource-type",
        "model",
        warehouse=DATA / "slim" / "pr.duckdb",
        project=project,
        target="slim",
    )
    # Each name comes as the node's path in the project, automation.marts.fct_traffic_daily.
    return sorted(name.rsplit(".", 1)[-1] for name in res.listed)


def slim_build(project: pathlib.Path, day: dt.date = LAST_DAY) -> Result:
    """Build only what the pull request changed, and below it; read the rest from production."""
    return dbt(
        "build",
        "--select",
        "state:modified+",
        "--defer",
        "--state",
        str(PROD / "state"),
        warehouse=fresh(DATA / "slim" / "pr.duckdb"),
        project=project,
        target="slim",
        prod=PROD / "warehouse.duckdb",
        as_of=day,
    )


def choose_mode(project: pathlib.Path) -> tuple[str, str]:
    """`slim` or `full` for a pull request, and why.

    A slim build creates a changed incremental model from scratch, so it never runs the model's
    incremental path, the part most likely to break. Such a change gets the full replay.
    """
    if not (PROD / "state" / "manifest.json").exists():
        return "full", "there is no production state to defer to"
    incremental = modified(project, "state:modified+,config.materialized:incremental")
    if incremental:
        return "full", "incremental models affected: " + ", ".join(incremental)
    return "slim", "no incremental model affected"


def replay(
    warehouse: pathlib.Path,
    first: dt.date = FIRST_DAY,
    last: dt.date = LAST_DAY,
    project: pathlib.Path | None = None,
    every: int = 1,
    args: tuple[str, ...] = (),
) -> list[Result]:
    """From an empty warehouse, build as of each `every`-th day first..last, and the last day.

    Each build sees the files up to its day, so a late event reaches the incremental models on
    the day it arrives, as it would in production. `args` go to every build: a unit test of an
    incremental model needs its table, so a project with one excludes them here.
    """
    fresh(warehouse)
    runs = days(first, last)[::every]
    if runs[-1] != last:
        runs.append(last)
    return [build(day, warehouse, project=project, args=args) for day in runs]


def full(
    warehouse: pathlib.Path,
    last: dt.date = LAST_DAY,
    project: pathlib.Path | None = None,
    args: tuple[str, ...] = (),
) -> Result:
    """The reference: one build from an empty warehouse, as of the last day."""
    return build(last, fresh(warehouse), project=project, args=args)


def compare(left: pathlib.Path, right: pathlib.Path) -> pl.DataFrame:
    """Every table of two warehouses, compared as multisets: rows only on one side, each way.

    EXCEPT ALL keeps duplicates, so a row loaded twice counts. Columns are matched by name, since
    an incremental model appends a new column at the end where a rebuild puts it in place.
    """
    with duckdb.connect() as con:
        con.execute("set TimeZone = 'UTC'")
        con.execute(f"attach '{left}' as l (read_only)")
        con.execute(f"attach '{right}' as r (read_only)")

        def tables(db: str) -> set[str]:
            return {
                row[0]
                for row in con.execute(
                    "select table_name from information_schema.tables "
                    "where table_catalog = ? and table_schema = 'main' "
                    "and table_type = 'BASE TABLE'",
                    [db],
                ).fetchall()
            }

        rows = []
        for table in sorted(tables("l") | tables("r")):
            if table not in tables("l") or table not in tables("r"):
                rows.append({"table": table, "rows": None, "only_left": None, "only_right": None})
                continue
            cols = ", ".join(
                f'"{c}"'
                for (c,) in con.execute(
                    "select column_name from information_schema.columns "
                    "where table_catalog = 'l' and table_schema = 'main' and table_name = ? "
                    "order by ordinal_position",
                    [table],
                ).fetchall()
            )
            lt, rt = f'l.main."{table}"', f'r.main."{table}"'
            n, only_l, only_r = con.execute(
                f"select (select count(*) from {lt}), "
                f"(select count(*) from (select {cols} from {lt} except all "
                f"select {cols} from {rt})), "
                f"(select count(*) from (select {cols} from {rt} except all "
                f"select {cols} from {lt}))"
            ).fetchone()
            rows.append({"table": table, "rows": n, "only_left": only_l, "only_right": only_r})
    schema = {"table": pl.String, "rows": pl.Int64, "only_left": pl.Int64, "only_right": pl.Int64}
    return pl.DataFrame(rows, schema=schema).with_columns(
        same=((pl.col("only_left") == 0) & (pl.col("only_right") == 0)).fill_null(False)
    )
