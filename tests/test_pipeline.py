"""The comparison of two warehouses, and the choice of mode, on hand-made files: no dbt runs."""

import json
import pathlib

import duckdb
import pytest

from dbt_automation import pipeline, warehouse


def make_warehouse(path: pathlib.Path, **tables: str) -> pathlib.Path:
    """A DuckDB file with one table per keyword, each made by the given SELECT."""
    with duckdb.connect(str(path)) as con:
        for name, select in tables.items():
            con.execute(f"create table {name} as {select}")
    return path


def test_the_same_rows_are_the_same(tmp_path):
    rows = "select * from (values (1, 'a'), (2, 'b')) t(id, page)"
    left = make_warehouse(tmp_path / "l.duckdb", views=rows)
    right = make_warehouse(tmp_path / "r.duckdb", views=rows)
    diff = pipeline.compare(left, right)
    assert diff.rows(named=True) == [
        {"table": "views", "rows": 2, "only_left": 0, "only_right": 0, "same": True}
    ]


def test_a_duplicate_counts(tmp_path):
    left = make_warehouse(tmp_path / "l.duckdb", views="select * from (values (1), (1)) t(id)")
    right = make_warehouse(tmp_path / "r.duckdb", views="select * from (values (1)) t(id)")
    row = pipeline.compare(left, right).row(0, named=True)
    assert (row["only_left"], row["only_right"], row["same"]) == (1, 0, False)


def test_columns_are_matched_by_name(tmp_path):
    left = make_warehouse(tmp_path / "l.duckdb", views="select 1 as id, 'a' as page")
    right = make_warehouse(tmp_path / "r.duckdb", views="select 'a' as page, 1 as id")
    assert pipeline.compare(left, right)["same"].all()


def test_a_table_on_one_side_only_differs(tmp_path):
    left = make_warehouse(tmp_path / "l.duckdb", views="select 1 as id", extra="select 1 as x")
    right = make_warehouse(tmp_path / "r.duckdb", views="select 1 as id")
    diff = pipeline.compare(left, right)
    assert dict(diff.select("table", "same").iter_rows()) == {"extra": False, "views": True}


def test_no_production_state_means_a_full_replay(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "PROD", tmp_path / "prod")
    assert pipeline.choose_mode(tmp_path) == ("full", "there is no production state to defer to")


def test_messages_are_read_from_the_json_log(tmp_path):
    log = tmp_path / "dbt.log"
    lines = [
        {"info": {"level": "info", "name": "Started", "msg": "started"}},
        {"info": {"level": "error", "name": "ReferenceNotQualified", "msg": "[RF02] ..."}},
        {"info": {"level": "warn", "name": "CheckWarned", "msg": "check ..."}},
    ]
    log.write_text("\n".join(json.dumps(line) for line in lines))
    assert warehouse._messages(log) == [
        {"level": "error", "name": "ReferenceNotQualified", "message": "[RF02] ..."},
        {"level": "warn", "name": "CheckWarned", "message": "check ..."},
    ]


def test_edit_wants_the_text_exactly_once(tmp_path):
    model = tmp_path / "model.sql"
    model.write_text("select 1\nselect 1\n")
    with pytest.raises(AssertionError):
        warehouse.edit(model, "select 1", "select 2")
    warehouse.edit(model, "select 1\nselect 1", "select 2")
    assert model.read_text() == "select 2\n"
