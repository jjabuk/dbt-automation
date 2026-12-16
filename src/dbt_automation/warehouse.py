"""Run dbt v2 in this process and read the warehouses it builds, as polars DataFrames.

dbt runs from the repository's root (the sources' paths, data/..., are relative to it), with
the profile in dbt/. A warehouse is one DuckDB file; AUTOMATION_WAREHOUSE picks it, so several
can be built side by side: the production state, a pull request's slim build, the two halves of
a replay.

dbt v2 hands back the results of the nodes it ran, but not its diagnostics (a lint finding, a
broken contract): those go to its log. Every call here writes the log as JSON lines to a
directory of its own and reads the warnings and errors back into `Result.messages`.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import json
import os
import pathlib
import shutil
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass

import duckdb
import polars as pl
from dbt.runner import dbtRunner

ROOT = pathlib.Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
DEFAULT_WAREHOUSE = DATA / "warehouse.duckdb"
FIRST_DAY = dt.date(2026, 1, 25)
LAST_DAY = dt.date(2026, 2, 7)

# The agent skills that dbt_project_evaluator ships are not installed here; the notice about them
# is silenced in dbt_project.yml, and a --warn-error-options on the command line replaces that.
SILENCED = ["AiProviderUnset"]

_NODES = {
    "kind": pl.String,
    "name": pl.String,
    "status": pl.String,
    "failures": pl.Int64,
    "message": pl.String,
}
_MESSAGES = {"level": pl.String, "name": pl.String, "message": pl.String}


@dataclass
class Result:
    """What one dbt command did: whether it passed, its nodes, and its warnings and errors."""

    success: bool
    nodes: pl.DataFrame
    messages: pl.DataFrame
    listed: list[str]

    def failed(self) -> pl.DataFrame:
        return self.nodes.filter(pl.col("status").is_in(["error", "fail"]))

    def ran(self, kind: str = "model") -> list[str]:
        """The names of the nodes of this kind that ran, in order of name."""
        return sorted(self.nodes.filter(pl.col("kind") == kind)["name"])

    def errors(self) -> list[str]:
        """The names of the errors dbt reported (ReferenceNotQualified, ...), one per finding."""
        return list(self.messages.filter(pl.col("level") == "error")["name"])


@contextlib.contextmanager
def _env(**values: str | None) -> Iterator[None]:
    old = {k: os.environ.get(k) for k in values}
    old_cwd = os.getcwd()
    os.environ.update({k: v for k, v in values.items() if v is not None})
    os.chdir(ROOT)
    try:
        yield
    finally:
        os.chdir(old_cwd)
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def _node_rows(result: object) -> list[dict]:
    rows = []
    for r in getattr(result, "results", None) or []:
        kind, _, rest = r.unique_id.partition(".")
        rows.append(
            {
                "kind": kind,
                "name": rest.rsplit(".", 1)[-1] if kind != "test" else rest.split(".")[1],
                "status": str(r.status),
                "failures": r.failures,
                "message": r.message or "",
            }
        )
    return rows


def _messages(log: pathlib.Path) -> list[dict]:
    rows = []
    if log.exists():
        for line in log.read_text().splitlines():
            info = json.loads(line).get("info", {})
            if info.get("level") in ("warn", "error"):
                rows.append(
                    {"level": info["level"], "name": info.get("name", ""), "message": info["msg"]}
                )
    return rows


def dbt(
    *args: str,
    warehouse: pathlib.Path = DEFAULT_WAREHOUSE,
    project: pathlib.Path | None = None,
    target: str = "dev",
    prod: pathlib.Path | None = None,
    strict: bool = False,
    **variables: object,
) -> Result:
    """Run one dbt command (`dbt("build")`, `dbt("ls", "--select", "x")`) with these vars.

    Never raises on a failing model, test or check: the Result says what failed. `project` points
    at another copy of the dbt project, `prod` at the production warehouse a slim build defers to,
    and `strict` turns every warning into an error (as `make lint` does).
    """
    project = project or ROOT / "dbt"
    warehouse.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as logs:
        cli = [
            *args,
            "--project-dir",
            str(project),
            "--profiles-dir",
            str(ROOT / "dbt"),
            "--target",
            target,
            "--log-path",
            logs,
            "--quiet",
            "--log-level",
            "off",
            "--log-level-file",
            "warn",
            "--log-format-file",
            "json",
        ]
        options = {"silence": SILENCED} | ({"error": "all"} if strict else {})
        cli += ["--warn-error-options", json.dumps(options)]
        if variables:
            cli += ["--vars", json.dumps({k: str(v) for k, v in variables.items()})]
        with _env(
            AUTOMATION_WAREHOUSE=str(warehouse),
            AUTOMATION_PROD_WAREHOUSE=str(prod) if prod else None,
            DBT_SEND_ANONYMOUS_USAGE_STATS="false",
        ):
            res = dbtRunner().invoke(cli)
        messages = _messages(pathlib.Path(logs) / "dbt.log")
    return Result(
        success=res.success,
        nodes=pl.DataFrame(_node_rows(res.result), schema=_NODES),
        messages=pl.DataFrame(messages, schema=_MESSAGES),
        listed=list(res.result) if isinstance(res.result, list) else [],
    )


def build(
    day: dt.date = LAST_DAY,
    warehouse: pathlib.Path = DEFAULT_WAREHOUSE,
    *,
    args: tuple[str, ...] = (),
    project: pathlib.Path | None = None,
) -> Result:
    """dbt build as of `day`: the models, their tests and unit tests, and the project's checks.

    `args` are more of dbt's arguments, such as ("--exclude", "test_type:unit").
    """
    return dbt("build", *args, warehouse=warehouse, project=project, as_of=day)


def days(first: dt.date = FIRST_DAY, last: dt.date = LAST_DAY) -> list[dt.date]:
    return [first + dt.timedelta(days=i) for i in range((last - first).days + 1)]


def query(sql: str, warehouse: pathlib.Path = DEFAULT_WAREHOUSE) -> pl.DataFrame:
    """One query on a warehouse, read-only, as polars.

    Read-only matters: without a system libduckdb, dbt v2 writes with DuckDB 1.5, which cannot
    open a file that DuckDB 2.0 (this Python package) has written to.
    """
    with duckdb.connect(str(warehouse), read_only=True) as con:
        con.execute("set TimeZone = 'UTC'")
        return con.sql(sql).pl()


def fresh(warehouse: pathlib.Path) -> pathlib.Path:
    """Delete a warehouse file, so the next build starts from nothing."""
    for path in (warehouse, warehouse.with_suffix(".duckdb.wal")):
        path.unlink(missing_ok=True)
    return warehouse


def project_copy(name: str) -> pathlib.Path:
    """A fresh copy of the dbt project in data/<name>, to change without touching dbt/."""
    copy = DATA / name
    shutil.rmtree(copy, ignore_errors=True)
    shutil.copytree(ROOT / "dbt", copy, ignore=shutil.ignore_patterns("target", "logs"))
    return copy


def edit(path: pathlib.Path, old: str, new: str) -> None:
    """Replace one piece of text in a file of a project copy; it must be there exactly once."""
    text = path.read_text()
    assert text.count(old) == 1, f"{old!r} is in {path} {text.count(old)} times"
    path.write_text(text.replace(old, new))
