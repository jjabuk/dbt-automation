"""The pipeline's steps on the command line, for the Makefile: python -m dbt_automation STEP."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys

import duckdb

from dbt_automation import pipeline
from dbt_automation.warehouse import DATA, ROOT, Result


def _report(res: Result) -> int:
    print(f"{len(res.nodes)} nodes, {len(res.failed())} failed")
    for row in res.failed().iter_rows(named=True):
        print(f"  {row['kind']} {row['name']}: {row['status']} {row['message']}")
    for row in res.messages.iter_rows(named=True):
        print(f"  {row['level']}: {row['message']}")
    return 0 if res.success else 1


def dbt_duckdb_version() -> str:
    """The DuckDB that dbt v2 runs: the system libduckdb if there is one, else its own.

    `dbt show` in a new process, because the in-process runner prints its results rather than
    returning them. The `lint` target is an in-memory DuckDB, so this needs no data.
    """
    out = subprocess.run(
        [
            "dbt",
            "show",
            "--project-dir",
            "dbt",
            "--profiles-dir",
            "dbt",
            "--target",
            "lint",
            "--inline",
            "select version() as v",
            "--output",
            "json",
            "--quiet",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
        env=os.environ | {"DBT_SEND_ANONYMOUS_USAGE_STATS": "false"},
    ).stdout
    return json.loads(out[out.index("[") :])[0]["v"].removeprefix("v")


def _same_duckdb() -> int:
    in_dbt, in_python = dbt_duckdb_version(), duckdb.__version__
    print(f"DuckDB in dbt: {in_dbt}, in Python: {in_python}")
    if in_dbt != in_python:
        print(
            "dbt runs another DuckDB than Python: install the library of the pinned version "
            "(macOS: brew install duckdb; Linux: make libduckdb)",
            file=sys.stderr,
        )
        return 1
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(prog="dbt_automation")
    sub = parser.add_subparsers(dest="step", required=True)
    sub.add_parser("publish", help="build main into the production state, data/prod")
    sub.add_parser("mode", help="slim or full for the working copy of dbt/, and why")
    sub.add_parser("slim", help="build what dbt/ changed against data/prod, deferring the rest")
    sub.add_parser("replay", help="build day by day and in one go, and compare the warehouses")
    sub.add_parser("versions", help="fail unless dbt and Python run the same DuckDB")
    step = parser.parse_args().step

    if step == "versions":
        sys.exit(_same_duckdb())
    if step == "publish":
        sys.exit(_report(pipeline.publish_prod()))
    if step == "mode":
        mode, why = pipeline.choose_mode(ROOT / "dbt")
        print(f"mode={mode} ({why})")
    elif step == "slim":
        res = pipeline.slim_build(ROOT / "dbt")
        print("built:", ", ".join(res.ran()) or "nothing")
        sys.exit(_report(res))
    elif step == "replay":
        incremental, reference = DATA / "replay" / "daily.duckdb", DATA / "replay" / "full.duckdb"
        for res in pipeline.replay(incremental):
            if not res.success:
                sys.exit(_report(res))
        if _report(pipeline.full(reference)):
            sys.exit(1)
        diff = pipeline.compare(incremental, reference)
        print(diff)
        sys.exit(0 if diff["same"].all() else 1)


if __name__ == "__main__":
    main()
