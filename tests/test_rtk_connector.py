"""Тесты коннектора Ростелеком: API подменяется ответами по документации."""
from __future__ import annotations

import asyncio
import csv
import gzip
import io
import json

import httpx
import pytest
from starlette.testclient import TestClient

import rtk_app
import rtk_connector
from infopanel_connect import Condition, ConfigError, Context, UpstreamError
from infopanel_connect.testing import check_connector
from rtk_connector import OrderRegistry, RtkConnector, make_sign, verify_sign

USERS_INFO = {
    "result": "0",
    "resultMessage": "OK",
    "users": [
        {
            "display_name": "Иванов Иван",
            "name": "ivanov",
            "pin": "101",
            "is_supervisor": False,
            "is_operator": True,
            "email": "ivanov@example.ru",
            "recording": 1,
        },
        {
            "display_name": "Петров Пётр",
            "name": "petrov",
            "pin": "102",
            "is_supervisor": True,
            "is_operator": True,
            "email": "petrov@example.ru",
            "recording": 0,
        },
    ],
    "groups": [
        {
            "name": "Продажи",
            "pin": "700",
            "email": "sales@example.ru",
            "users_list": ["101", "102"],
        },
    ],
}

CSV_HEADER = [
    "session_id",
    "call_type",
    "direction",
    "state",
    "orig_number",
    "orig_pin",
    "dest_number",
    "answering_sipuri",
    "answering_pin",
    "start_call_date",
    "duration",
    "is_voicemail",
    "is_record",
    "is_fax",
    "status_code",
    "status_string",
]

CALL_IN = {
    "session_id": "s1",
    "call_type": "1",
    "direction": "1",
    "state": "1",
    "orig_number": "sip:79000000001@rt.ru",
    "orig_pin": "",
    "dest_number": "sip:74950000021@domain.rt.ru",
    "answering_sipuri": "sip:ivanov@domain.rt.ru",
    "answering_pin": "101",
    "start_call_date": "2026-10-01 13:00:00",
    "duration": "23",
    "is_voicemail": "false",
    "is_record": "true",
    "is_fax": "false",
    "status_code": "",
    "status_string": "",
}

CALL_OUT = {
    "session_id": "s2",
    "call_type": "1",
    "direction": "2",
    "state": "2",
    "orig_number": "sip:petrov@domain.rt.ru",
    "orig_pin": "102",
    "dest_number": "sip:79000000001@rt.ru",
    "answering_sipuri": "",
    "answering_pin": "",
    "start_call_date": "2026-10-01 13:01:00",
    "duration": "0",
    "is_voicemail": "false",
    "is_record": "false",
    "is_fax": "false",
    "status_code": "486",
    "status_string": "Busy Here",
}

CALL_MISSED = {
    "session_id": "s3",
    "call_type": "1",
    "direction": "1",
    "state": "2",
    "orig_number": "sip:79990000001@rt.ru",
    "orig_pin": "",
    "dest_number": "sip:74950000021@domain.rt.ru",
    "answering_sipuri": "",
    "answering_pin": "",
    "start_call_date": "2026-10-01 13:02:00",
    "duration": "0",
    "is_voicemail": "false",
    "is_record": "false",
    "is_fax": "false",
    "status_code": "487",
    "status_string": "Request Terminated",
}


def build_csv_gz(rows: list[dict[str, str]], *, compressed: bool = True) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=CSV_HEADER)
    writer.writeheader()
    for row in rows:
        writer.writerow(row)
    raw = buf.getvalue().encode("utf-8")
    return gzip.compress(raw) if compressed else raw


def ctx() -> Context:
    return Context(
        RtkConnector(),
        settings={"domain": "company.rt.ru", "client_id": "cid-1"},
        secrets={"sign_key": "secret-1"},
    )


@pytest.fixture
def api(monkeypatch):
    """Подменяет egress.fetch; возвращает список запросов (path, body, headers)."""
    requests_log: list[tuple[str, dict, dict]] = []
    csv_gz = build_csv_gz([CALL_IN, CALL_OUT, CALL_MISSED])

    async def fake_fetch(method, url, *, content=None, headers=None, **_):
        path = httpx.URL(url).path
        body = json.loads(content.decode("utf-8")) if content else {}
        hdrs = dict(headers or {})
        requests_log.append((path, body, hdrs))
        if path == rtk_connector.USERS_INFO_PATH:
            return httpx.Response(200, json=USERS_INFO)
        if path == rtk_connector.CALL_HISTORY_PATH:
            return httpx.Response(200, json={"result": "0", "order_id": "ord-1"})
        if path == rtk_connector.DOWNLOAD_HISTORY_PATH:
            return httpx.Response(
                200,
                content=csv_gz,
                headers={"content-type": "application/gzip"},
            )
        raise AssertionError(f"Unexpected path: {path}")

    monkeypatch.setattr(rtk_connector.egress, "fetch", fake_fetch)
    return requests_log


def test_signing_and_verification():
    body = b'{"domain":"company.rt.ru"}'
    sig = make_sign("cid-1", body, "secret-1")
    assert len(sig) == 64 and sig == sig.lower()
    assert verify_sign("cid-1", body, "secret-1", sig)
    assert verify_sign("cid-1", body, "secret-1", sig.upper())
    assert not verify_sign("cid-1", body, "wrong", sig)


async def test_check_passes(api):
    report = await check_connector(
        RtkConnector(),
        settings={"domain": "company.rt.ru", "client_id": "cid-1"},
        secrets={"sign_key": "secret-1"},
    )
    assert report.ok, report.text()


async def test_calls_and_period(api):
    conditions = (
        Condition("date", "gte", "2026-10-01T13:00:00+03:00"),
        Condition("date", "lt", "2026-10-02T23:00:00+03:00"),
    )
    result = await RtkConnector().fetch(ctx(), "calls", conditions)
    assert result.applied == conditions

    history_req = next(b for p, b, _ in api if p == rtk_connector.CALL_HISTORY_PATH)
    assert history_req["date_start"] == "2026-10-01 13:00:00"
    assert history_req["date_end"] == "2026-10-02 23:00:00"
    assert history_req["direction"] == 0 and history_req["state"] == 0

    for _, body, hdrs in api:
        raw = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        assert hdrs["X-Client-ID"] == "cid-1"
        assert hdrs["X-Client-Sign"] == make_sign("cid-1", raw, "secret-1")

    incoming, outgoing, missed = result.rows
    assert incoming["date"] == "2026-10-01T10:00:00Z"
    assert (incoming["hour"], incoming["weekday"]) == ("13:00", "4 Чт")
    assert incoming["duration"] == 23 and incoming["minutes"] == 0.38
    assert (incoming["direction"], incoming["direction_name"]) == ("INB", "Входящие")
    assert (incoming["status"], incoming["status_name"]) == ("ANSWERED", "Принят")
    assert (incoming["has_recording"], incoming["is_internal"]) == (True, False)
    assert incoming["inbound_phone"] == "74950000021"
    assert incoming["client_phone"] == "79000000001"
    assert incoming["employee_user_id"] == "ivanov"
    assert incoming["employee_name"] == "Иванов Иван"
    assert incoming["employee_department"] == "Продажи"
    assert incoming["employee_extension"] == "101"

    assert outgoing["employee_user_id"] == "petrov"
    assert outgoing["employee_name"] == "Петров Пётр"
    assert outgoing["client_phone"] == "79000000001"
    assert outgoing["inbound_phone"] is None

    assert missed["is_missed"] is True and missed["missed_percent"] == 100
    assert missed["client_phone"] == "79990000001"


async def test_operators_groups_and_members(api):
    conn = RtkConnector()
    operators = (await conn.fetch(ctx(), "operators", ())).rows
    assert len(operators) == 2
    assert operators[0]["user_id"] == "ivanov"
    assert operators[0]["department"] == "Продажи"
    assert operators[0]["extension"] == "101"

    groups = (await conn.fetch(ctx(), "groups", ())).rows
    assert groups == [{"id": "700", "name": "Продажи", "email": "sales@example.ru", "users_count": 2}]

    members = (await conn.fetch(ctx(), "group_members", ())).rows
    assert len(members) == 2
    assert members[0] == {
        "group_id": "700",
        "group_name": "Продажи",
        "user_id": "ivanov",
        "extension": "101",
        "name": "Иванов Иван",
    }


async def test_webhook_wakes_pending_export(monkeypatch):
    reg = OrderRegistry()
    conn = RtkConnector(registry=reg)
    app = rtk_app.create_app(secret="dev-secret", registry=reg)
    client = TestClient(app)

    attempts = {"download": 0}
    csv_gz = build_csv_gz([CALL_IN])

    async def fake_fetch(method, url, *, content=None, headers=None, **_):
        path = httpx.URL(url).path
        if path == rtk_connector.USERS_INFO_PATH:
            return httpx.Response(200, json=USERS_INFO)
        if path == rtk_connector.CALL_HISTORY_PATH:
            return httpx.Response(200, json={"result": "0", "order_id": "ord-webhook"})
        if path == rtk_connector.DOWNLOAD_HISTORY_PATH:
            attempts["download"] += 1
            if attempts["download"] == 1:
                return httpx.Response(200, json={"result": "1", "resultMessage": "File is not ready yet"})
            return httpx.Response(200, content=csv_gz, headers={"content-type": "application/gzip"})
        raise AssertionError(f"Unexpected path: {path}")

    monkeypatch.setattr(rtk_connector.egress, "fetch", fake_fetch)

    async def send_webhook():
        await asyncio.sleep(0.05)
        payload = json.dumps({"order_id": "ord-webhook", "result": "0", "resultMessage": "OK"}).encode("utf-8")
        resp = client.post(
            "/history_file_completed",
            content=payload,
            headers={
                "Content-Type": "application/json",
                "X-Client-ID": "cid-1",
                "X-Client-Sign": make_sign("cid-1", payload, "secret-1"),
            },
        )
        assert resp.status_code == 200

    task = asyncio.create_task(send_webhook())
    res = await conn.fetch(ctx(), "calls", ())
    await task
    assert len(res.rows) == 1
    assert res.rows[0]["id"] == "s1"


def test_webhook_rejects_bad_signature():
    reg = OrderRegistry()
    reg.register_client("cid-1", "secret-1")
    app = rtk_app.create_app(secret="dev-secret", registry=reg)
    client = TestClient(app)

    payload = b'{"order_id":"ord-1","result":"0"}'
    resp = client.post(
        "/history_file_completed",
        content=payload,
        headers={"X-Client-ID": "cid-1", "X-Client-Sign": "bad"},
    )
    assert resp.status_code == 403


async def test_bad_auth_raises_config_error(monkeypatch):
    async def fake_fetch(*_, **__):
        return httpx.Response(401)

    monkeypatch.setattr(rtk_connector.egress, "fetch", fake_fetch)
    with pytest.raises(ConfigError):
        await RtkConnector().test(ctx())


async def test_api_error_raises_upstream_error(monkeypatch):
    async def fake_fetch(*_, **__):
        return httpx.Response(200, json={"result": "5", "resultMessage": "Internal error"})

    monkeypatch.setattr(rtk_connector.egress, "fetch", fake_fetch)
    with pytest.raises(UpstreamError):
        await RtkConnector().test(ctx())
