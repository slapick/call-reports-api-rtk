"""Тесты готовых датасетов, виджетов и дашбордов (rtk_templates.py)."""
from __future__ import annotations

import pytest

import rtk_templates as t
from infopanel_connect.templates import problems_of
from rtk_connector import COLUMNS, RtkConnector, _call_row, _directory_index
from test_rtk_connector import CALL_IN, CALL_MISSED, CALL_OUT, USERS_INFO

DATASETS = {d.id: d for d in t.DATASETS}


def test_sdk_accepts_templates():
    assert problems_of(RtkConnector()) == []


def test_fifteen_views_all_on_widgets():
    assert len(t.DATASETS) == 15
    assert {w.dataset for w in t.WIDGETS} == set(DATASETS)


def test_quick_start():
    assert t.QUICK_START.dashboards == ("pulse", "month")


def source_columns(dataset) -> set[str]:
    columns = {f"{dataset.base_alias}.{c.name}" for c in COLUMNS[dataset.entity]}
    for join in dataset.joins:
        columns |= {f"{join.alias}.{c.name}" for c in COLUMNS[join.entity]}
    return columns


def walk(steps, columns: set[str], where: str) -> dict[str, set[str]]:
    after: dict[str, set[str]] = {"": set(columns)}

    def need(field: str, what: str) -> None:
        assert field in columns, f"{where}: {what} {field!r} нет среди {sorted(columns)}"

    for index, step in enumerate(steps, start=1):
        kind = step["type"]
        if kind == "period":
            need(step["field"], "период по")
        elif kind == "filter":
            for cond in step["conditions"]:
                need(cond["field"], "условие на")
        elif kind == "sort":
            for rule in step["rules"]:
                need(rule["field"], "сортировка по")
        elif kind == "group":
            for field in step["by"]:
                need(field, "группировка по")
            for agg in step["aggregates"]:
                if agg["fn"] != "count":
                    need(agg["field"], f"{agg['fn']} по")
            columns = set(step["by"]) | {a["key"] for a in step["aggregates"]}
        elif kind == "fields":
            for col in step["columns"]:
                need(col["key"], "колонка")
            columns = {c.get("label") or c["key"] for c in step["columns"]}
        elif kind == "computed":
            columns = columns | {c["key"] for c in step["columns"]}
        after[step.get("id") or f"s{index}"] = set(columns)
    after["*"] = set(columns)
    return after


@pytest.mark.parametrize("dataset", t.DATASETS, ids=lambda d: d.id)
def test_columns_exist(dataset):
    chains = {"": walk(dataset.steps, source_columns(dataset), dataset.id)}
    for branch in dataset.branches:
        start = chains[branch.parent][branch.after or ""]
        chains[branch.id] = walk(branch.steps, start, f"{dataset.id}/{branch.id}")
    for output in dataset.outputs:
        result = chains[output.branch]["*"]
        for field in (output.value, output.by, *output.columns):
            if field:
                assert field in result, f"{dataset.id}.{output.id}: нет колонки {field!r} среди {sorted(result)}"


PERCENT_COLUMNS = {"calls.answered_percent", "calls.missed_percent"}


@pytest.mark.parametrize("dataset", t.DATASETS, ids=lambda d: d.id)
def test_percents_are_averages_of_100_0_flags(dataset):
    for output in dataset.outputs:
        if output.format == "percent":
            assert (output.fn, output.value) in {("avg", c) for c in PERCENT_COLUMNS}, f"{dataset.id}.{output.id}"
        if output.value in PERCENT_COLUMNS:
            assert output.format == "percent", f"{dataset.id}.{output.id}: процент без format=percent"


def test_percent_widgets_show_percent_outputs():
    outputs = {(d.id, o.id): o for d in t.DATASETS for o in d.outputs}
    for widget in t.WIDGETS:
        output = outputs[(widget.dataset, widget.output)]
        is_percent = widget.options.get("number_format") == "percent"
        assert is_percent == (output.format == "percent"), widget.id


@pytest.mark.parametrize("dashboard", t.DASHBOARDS, ids=lambda d: d.id)
def test_dashboard_widgets_do_not_overlap(dashboard):
    widgets = {w.id: w for w in t.WIDGETS}
    taken: dict[tuple[int, int], str] = {}
    for place in dashboard.widgets:
        size = place.as_dict(widgets)
        assert size["x"] + size["w"] <= 12, f"{place.widget} выходит за 12 колонок"
        for x in range(size["x"], size["x"] + size["w"]):
            for y in range(size["y"], size["y"] + size["h"]):
                assert (x, y) not in taken, f"{place.widget} налезает на {taken[(x, y)]}"
                taken[(x, y)] = place.widget
    assert len({p.widget for p in dashboard.widgets}) == len(dashboard.widgets)


OPS = {
    "eq": lambda a, b: a == b,
    "ne": lambda a, b: a != b,
    "gt": lambda a, b: a is not None and a > b,
    "lt": lambda a, b: a is not None and a < b,
    "empty": lambda a, _: a in (None, ""),
    "not_empty": lambda a, _: a not in (None, ""),
}
FNS = {
    "count": lambda rows, f: len(rows),
    "sum": lambda rows, f: sum(r[f] or 0 for r in rows),
    "max": lambda rows, f: max((r[f] for r in rows if r[f] is not None), default=None),
    "count_distinct": lambda rows, f: len({r[f] for r in rows if r[f] is not None}),
}


def run(steps, rows: list[dict]) -> list[dict]:
    for step in steps:
        kind = step["type"]
        if kind == "filter":
            rows = [
                r
                for r in rows
                if all(OPS[c["op"]](r.get(c["field"]), c.get("value")) for c in step["conditions"])
            ]
        elif kind == "group":
            groups: dict[tuple, list[dict]] = {}
            for row in rows:
                groups.setdefault(tuple(row[f] for f in step["by"]), []).append(row)
            rows = [
                {
                    **dict(zip(step["by"], key)),
                    **{a["key"]: FNS[a["fn"]](items, a.get("field")) for a in step["aggregates"]},
                }
                for key, items in groups.items()
            ]
        elif kind == "fields":
            rows = [{c.get("label") or c["key"]: r[c["key"]] for c in step["columns"]} for r in rows]
        elif kind == "sort":
            for rule in reversed(step["rules"]):
                rows = sorted(rows, key=lambda r: r[rule["field"]], reverse=rule["dir"] == "desc")
        elif kind == "limit":
            rows = rows[: step["value"]]
    return rows


def rows_of(*calls: dict) -> list[dict]:
    by_pin, by_name, dept_by_pin = _directory_index(USERS_INFO)
    return [{f"calls.{k}": v for k, v in _call_row(c, by_pin, by_name, dept_by_pin).items()} for c in calls]


def branch_rows(dataset, branch_id: str, rows: list[dict]) -> list[dict]:
    branches = {b.id: b for b in dataset.branches}
    chain = []
    current = branches[branch_id]
    while current:
        chain.append(current)
        current = branches.get(current.parent)
    steps = list(dataset.steps)
    for branch in reversed(chain):
        if branch.after:
            ids = [s.get("id") for s in steps]
            steps = steps[: ids.index(branch.after) + 1]
        steps += list(branch.steps)
    return run(steps, rows)


def test_callback_today_lists_numbers_without_conversation():
    numbers = run(t.CALLBACK_TODAY.steps, rows_of(CALL_IN, CALL_OUT, CALL_MISSED))
    assert [n["Номер"] for n in numbers] == ["79990000001"]
    assert numbers[0]["Пропущено"] == 1


def test_callback_disappears_after_successful_callback():
    callback = {
        **CALL_OUT,
        "session_id": "s4",
        "state": "1",
        "duration": "60",
        "dest_number": "sip:79990000001@rt.ru",
        "start_call_date": "2026-10-01 13:05:00",
    }
    assert run(t.CALLBACK_TODAY.steps, rows_of(CALL_IN, CALL_MISSED, callback)) == []


def test_internal_calls_are_not_clients():
    internal = {**CALL_MISSED, "session_id": "s5", "direction": "3", "orig_number": "sip:201@domain.rt.ru"}
    numbers = run(t.CALLBACK_TODAY.steps, rows_of(CALL_MISSED, internal))
    assert [n["Номер"] for n in numbers] == ["79990000001"]


def test_lost_and_frequent_clients():
    rows = rows_of(CALL_IN, CALL_OUT, CALL_MISSED)
    lost = branch_rows(t.CLIENTS_MONTH, "lost", rows)
    assert [r["Номер"] for r in lost] == ["79990000001"]
    frequent = branch_rows(t.CLIENTS_MONTH, "frequent", rows)
    assert [(r["Номер"], r["Звонков"], r["Разговоров"]) for r in frequent] == [
        ("79000000001", 2, 1),
        ("79990000001", 1, 0),
    ]


def test_outbound_result_has_two_values():
    placed = {**CALL_OUT, "session_id": "s6", "state": "1"}
    rows = run(t.OUTBOUND_MONTH.steps, rows_of(CALL_IN, CALL_OUT, CALL_MISSED, placed))
    by = next(o.by for o in t.OUTBOUND_MONTH.outputs if o.id == "by_result")
    assert sorted(r[by] for r in rows) == ["Дозвонился", "Не дозвонился"]


def test_missed_share_is_in_percent():
    rows = run(t.INBOUND_MONTH.steps, rows_of(CALL_IN, CALL_OUT, CALL_MISSED))
    values = [r["calls.missed_percent"] for r in rows]
    assert sum(values) / len(values) == 50
