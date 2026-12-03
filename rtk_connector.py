"""Коннектор Инфопанели для Виртуальной АТС Ростелеком.

Данные берутся из Интеграционного API (https://api.cloudpbx.rt.ru):

- звонки — асинхронная выгрузка ``POST /domain_call_history`` →
  уведомление ``POST /history_file_completed`` → ``POST /download_call_history`` (.csv.gz);
- сотрудники и отделы — ``POST /users_info``;
- кнопка «Проверить» — ``POST /users_info``.

Авторизация и подпись — заголовки ``X-Client-ID`` и ``X-Client-Sign``
(SHA-256 hex в нижнем регистре от ``client_id + json_body + sign_key``).

Запуск из корня репозитория (PowerShell):

    $env:INFOPANEL_SIGNING_SECRET = "dev"
    uvicorn rtk_app:app --host 0.0.0.0 --port 8090

Проверка без платформы:

    infopanel-connect check rtk_connector:RtkConnector --settings settings.json --secrets secrets.json
"""
from __future__ import annotations

import asyncio
import csv
import gzip
import hashlib
import hmac
import io
import json
import os
import ssl
import zipfile
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

from infopanel_connect import (
    Column,
    Condition,
    ConfigError,
    Connector,
    Context,
    Entity,
    FetchResult,
    Field,
    UpstreamError,
    egress,
)

from rtk_templates import DASHBOARDS, DATASETS, QUICK_START, WIDGETS

# --------------------------------------------------------------------------- #
# Сущности (таблицы), которые коннектор отдаёт платформе.
# --------------------------------------------------------------------------- #

CALLS = Entity("calls", "Звонки")
OPERATORS = Entity("operators", "Сотрудники")
GROUPS = Entity("groups", "Отделы")
GROUP_MEMBERS = Entity("group_members", "Состав отделов")

# --------------------------------------------------------------------------- #
# Параметры Интеграционного API Ростелекома.
# --------------------------------------------------------------------------- #

BASE_URL = "https://api.cloudpbx.rt.ru"
USERS_INFO_PATH = "/users_info"
CALL_HISTORY_PATH = "/domain_call_history"
DOWNLOAD_HISTORY_PATH = "/download_call_history"
DATE_COLUMN = "date"
DEFAULT_PERIOD = timedelta(days=30)

MSK_TZ = ZoneInfo("Europe/Moscow")
WEEKDAYS = ("1 Пн", "2 Вт", "3 Ср", "4 Чт", "5 Пт", "6 Сб", "7 Вс")

# Настройки ожидания асинхронной выгрузки /domain_call_history.
EXPORT_WAIT_TIMEOUT = 120.0
EXPORT_POLL_INTERVAL = 5.0

_ORIG_EGRESS_FETCH = egress.fetch
_DEFAULT_CA_FILE = Path(__file__).with_name("STAR_cloudpbx_rt_ru.crt")


def _ssl_context() -> ssl.SSLContext | None:
    """SSL-контекст с сертификатом API Ростелекома (если файл найден)."""
    for candidate in (
        os.environ.get("RTK_CA_CERT", "").strip(),
        os.environ.get("SSL_CERT_FILE", "").strip(),
        str(_DEFAULT_CA_FILE),
    ):
        if candidate and Path(candidate).is_file():
            ctx = ssl.create_default_context(cafile=candidate)
            ctx.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN
            return ctx
    return None

CALL_TYPES: dict[int, str] = {
    1: "Обычный звонок",
    3: "Обратный звонок (callback)",
}

DIRECTIONS: dict[int, tuple[str, str]] = {
    1: ("INB", "Входящие"),
    2: ("OUT", "Исходящие"),
    3: ("INT", "Внутренние"),
}


# --------------------------------------------------------------------------- #
# Подпись запросов X-Client-Sign и реестр асинхронных выгрузок.
# --------------------------------------------------------------------------- #

def make_sign(client_id: str, body_bytes: bytes, sign_key: str) -> str:
    """SHA-256 hex в нижнем регистре от client_id + body_bytes + sign_key."""
    payload = client_id.encode("utf-8") + body_bytes + sign_key.encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def verify_sign(client_id: str, body_bytes: bytes, sign_key: str, signature: str | None) -> bool:
    """Проверка подписи входящего запроса от API Ростелекома."""
    if not signature:
        return False
    expected = make_sign(client_id, body_bytes, sign_key)
    return hmac.compare_digest(expected, signature.strip().lower())


@dataclass
class _OrderEntry:
    event: asyncio.Event = field(default_factory=asyncio.Event)
    result: str | None = None
    message: str | None = None


class OrderRegistry:
    """Связывает входящий вебхук /history_file_completed с ожидающим fetch()."""

    def __init__(self) -> None:
        self._orders: dict[str, _OrderEntry] = {}
        self._keys: dict[str, str] = {}

    def register_client(self, client_id: str, sign_key: str) -> None:
        if client_id and sign_key:
            self._keys[client_id] = sign_key

    def sign_key_for(self, client_id: str) -> str | None:
        return self._keys.get(client_id)

    def watch(self, order_id: str) -> _OrderEntry:
        entry = self._orders.get(order_id)
        if entry is None:
            entry = _OrderEntry()
            self._orders[order_id] = entry
        return entry

    def complete(self, order_id: str, result: str, message: str | None = None) -> bool:
        entry = self._orders.get(order_id)
        if entry is None:
            entry = _OrderEntry()
            self._orders[order_id] = entry
        entry.result = str(result)
        entry.message = message
        entry.event.set()
        return True

    def discard(self, order_id: str) -> None:
        self._orders.pop(order_id, None)


ORDER_REGISTRY = OrderRegistry()


# --------------------------------------------------------------------------- #
# Колонки сущностей.
# --------------------------------------------------------------------------- #

COLUMNS: dict[str, list[Column]] = {
    "calls": [
        Column("id", "ID сессии", "string"),
        Column("date", "Дата и время начала", "datetime"),
        Column("call_type", "Тип вызова (код)", "number"),
        Column("call_type_name", "Тип вызова", "string"),
        Column("direction", "Направление (INB/OUT/INT)", "string"),
        Column("direction_name", "Направление", "string"),
        Column("status", "Статус (код)", "string"),
        Column("status_name", "Статус", "string"),
        Column("duration", "Длительность разговора, сек", "number"),
        Column("inbound_phone", "Многоканальный номер", "string"),
        Column("from_phone", "Сторона А: номер", "string"),
        Column("from_extension", "Сторона А: внутренний номер", "string"),
        Column("to_phone", "Сторона Б: номер", "string"),
        Column("received_user_id", "Принял: логин", "string"),
        Column("received_extension", "Принял: внутренний номер", "string"),
        Column("employee_user_id", "Сотрудник: логин", "string"),
        Column("employee_name", "Сотрудник: ФИО", "string"),
        Column("employee_department", "Сотрудник: отдел", "string"),
        Column("employee_extension", "Сотрудник: внутренний номер", "string"),
        Column("has_recording", "Есть запись разговора", "boolean"),
        Column("is_voicemail", "Голосовое сообщение", "boolean"),
        Column("is_fax", "Факс", "boolean"),
        Column("status_code", "Код ошибки соединения", "string"),
        Column("status_string", "Текст ошибки соединения", "string"),
        Column("is_internal", "Внутренний звонок", "boolean"),
        # Вычисляемые для готовых отчётов и дашбордов.
        Column("client_phone", "Номер клиента", "string"),
        Column("is_inbound", "Входящий", "boolean"),
        Column("is_answered", "Разговор состоялся", "boolean"),
        Column("is_missed", "Пропущенный входящий", "boolean"),
        Column("answered_percent", "Разговор состоялся, % (100/0)", "number"),
        Column("missed_percent", "Пропущенный входящий, % (100/0)", "number"),
        Column("minutes", "Длительность разговора, мин", "number"),
        Column("hour", "Час начала (по времени АТС)", "string"),
        Column("weekday", "День недели (по времени АТС)", "string"),
    ],
    "operators": [
        Column("user_id", "Логин", "string"),
        Column("name", "ФИО", "string"),
        Column("extension", "Внутренний номер", "string"),
        Column("email", "Электронная почта", "string"),
        Column("department", "Отдел", "string"),
        Column("is_supervisor", "Администратор домена", "boolean"),
        Column("is_operator", "Оператор", "boolean"),
        Column("recording", "Режим записи разговоров", "number"),
    ],
    "groups": [
        Column("id", "Внутренний номер отдела", "string"),
        Column("name", "Отдел", "string"),
        Column("email", "Электронная почта", "string"),
        Column("users_count", "Сотрудников в отделе", "number"),
    ],
    "group_members": [
        Column("group_id", "Внутренний номер отдела", "string"),
        Column("group_name", "Отдел", "string"),
        Column("user_id", "Логин сотрудника", "string"),
        Column("extension", "Внутренний номер сотрудника", "string"),
        Column("name", "ФИО сотрудника", "string"),
    ],
}


# --------------------------------------------------------------------------- #
# Помощники: даты, строки, SIP-URI, разбор CSV.
# --------------------------------------------------------------------------- #

def _error_detail(response: httpx.Response) -> str | None:
    """Короткое сообщение об ошибке из JSON или текста ответа API."""
    try:
        data = response.json()
        if isinstance(data, dict):
            msg = _text(data.get("resultMessage") or data.get("message") or data.get("error"))
            if msg:
                return msg[:200]
    except ValueError:
        pass
    text = _text(response.text)
    return text[:200] if text else None


def _text(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    text = value if isinstance(value, str) else str(value)
    return text.strip() or None


def _number(value):
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return value
    try:
        number = float(str(value).strip().replace(",", "."))
        return int(number) if number.is_integer() else number
    except (TypeError, ValueError):
        return None


def _flag(value) -> bool | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on", "да"):
        return True
    if text in ("0", "false", "no", "off", "нет"):
        return False
    return None


def _strip_sip(value: str | None) -> str | None:
    """«sip:79001234567@domain.rt.ru» → «79001234567»."""
    text = _text(value)
    if not text:
        return None
    if text.lower().startswith("sip:"):
        text = text[4:]
    if "@" in text:
        text = text.split("@", 1)[0]
    return text.strip() or None


def _parse_iso_dt(value) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=MSK_TZ)
    return moment


def _format_msk(moment: datetime) -> str:
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=MSK_TZ)
    return moment.astimezone(MSK_TZ).strftime("%Y-%m-%d %H:%M:%S")


def _period(conditions: tuple[Condition, ...]) -> tuple[str | None, str | None, tuple[Condition, ...]]:
    start = end = None
    applied: list[Condition] = []
    for cond in conditions:
        if cond.field != DATE_COLUMN or cond.op not in ("gte", "lt"):
            continue
        moment = _parse_iso_dt(cond.value)
        if moment is None:
            continue
        formatted = _format_msk(moment)
        if cond.op == "gte" and start is None:
            start = formatted
            applied.append(cond)
        elif cond.op == "lt" and end is None:
            end = formatted
            applied.append(cond)
    return start, end, tuple(applied)


def _parse_call_dt(value: str | None) -> datetime | None:
    text = _text(value)
    if not text:
        return None
    cleaned = text.replace("Z", "+00:00")
    try:
        moment = datetime.fromisoformat(cleaned)
    except ValueError:
        for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
            try:
                moment = datetime.strptime(text, fmt)
                break
            except ValueError:
                continue
        else:
            return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=MSK_TZ)
    return moment


CALL_CSV_COLUMNS = (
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
)


def _decode_csv_bytes(content: bytes) -> list[dict[str, str]]:
    """Распаковывает .csv.gz/.zip (или обычный .csv) в список словарей."""
    if content[:2] == b"\x1f\x8b":
        raw = gzip.decompress(content)
    elif content[:4] == b"PK\x03\x04":
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            names = [name for name in archive.namelist() if name.lower().endswith(".csv")]
            if not names:
                names = archive.namelist()
            raw = archive.read(names[0]) if names else b""
    else:
        raw = content
    text = raw.decode("utf-8-sig", errors="replace").strip()
    if not text:
        return []
    first_line = text.splitlines()[0]
    delimiter = ";" if first_line.count(";") > first_line.count(",") else ","
    rows = list(csv.reader(io.StringIO(text, newline=""), delimiter=delimiter))
    if not rows:
        return []
    header = [cell.strip() for cell in rows[0]]
    if [cell.lower() for cell in header[:3]] == ["session_id", "call_type", "direction"]:
        data_rows = rows[1:]
    else:
        # RTK отдаёт CSV без строки заголовка — колонки идут в порядке CALL_CSV_COLUMNS.
        header = list(CALL_CSV_COLUMNS)
        data_rows = rows
    return [
        {
            name: (row[index].strip() if index < len(row) else "")
            for index, name in enumerate(header)
        }
        for row in data_rows
        if any(cell.strip() for cell in row)
    ]


def _directory_index(users_data: dict) -> tuple[dict[str, dict], dict[str, dict], dict[str, str]]:
    """Индексы сотрудников по pin/name и отделов по pin пользователя."""
    by_pin: dict[str, dict] = {}
    by_name: dict[str, dict] = {}
    dept_by_pin: dict[str, str] = {}

    for grp in users_data.get("groups") or []:
        if not isinstance(grp, dict):
            continue
        g_name = _text(grp.get("name"))
        if not g_name:
            continue
        for member_pin in grp.get("users_list") or []:
            pin = _text(member_pin)
            if pin and pin not in dept_by_pin:
                dept_by_pin[pin] = g_name

    for usr in users_data.get("users") or []:
        if not isinstance(usr, dict):
            continue
        pin = _text(usr.get("pin"))
        name = _text(usr.get("name"))
        if pin:
            by_pin[pin] = usr
        if name:
            by_name[name] = usr

    return by_pin, by_name, dept_by_pin


def _call_row(
    item: dict[str, str],
    by_pin: dict[str, dict],
    by_name: dict[str, dict],
    dept_by_pin: dict[str, str],
) -> dict:
    """Строка CSV журнала вызовов → словарь с ключами из COLUMNS['calls']."""
    dir_code = _number(item.get("direction"))
    dir_int = int(dir_code) if dir_code is not None else 0
    direction, direction_name = DIRECTIONS.get(dir_int, (str(dir_int or ""), str(dir_int or "")))

    state_code = _number(item.get("state"))
    state_int = int(state_code) if state_code is not None else 0
    is_answered = True if state_int == 1 else (False if state_int == 2 else None)
    is_internal = dir_int == 3
    is_inbound = dir_int == 1
    is_missed = (is_inbound and state_int == 2) if state_int in (1, 2) else None

    if state_int == 1:
        status = "ANSWERED"
        status_name = "Принят" if is_inbound or is_internal else "Дозвонился"
    elif state_int == 2:
        status = "MISSED" if is_inbound else "NOANSWER"
        status_name = "Пропущен" if is_inbound else "Не дозвонился"
    else:
        status, status_name = None, None

    call_type_num = _number(item.get("call_type"))
    call_type_int = int(call_type_num) if call_type_num is not None else None
    call_type_name = CALL_TYPES.get(call_type_int, str(call_type_int)) if call_type_int is not None else None

    moment = _parse_call_dt(item.get("start_call_date"))
    utc_moment = moment.astimezone(timezone.utc) if moment else None
    msk_moment = moment.astimezone(MSK_TZ) if moment else None

    seconds = _number(item.get("duration"))
    from_phone = _strip_sip(item.get("orig_number"))
    from_ext = _text(item.get("orig_pin"))
    to_phone = _strip_sip(item.get("dest_number"))
    received_user = _strip_sip(item.get("answering_sipuri"))
    received_ext = _text(item.get("answering_pin"))

    # Определяем сотрудника АТС, к которому относится звонок.
    emp_ext = from_ext if dir_int == 2 else (received_ext or from_ext)
    emp_user = by_pin.get(emp_ext or "") or (by_name.get(received_user or "") if dir_int == 1 else None)
    emp_login = _text(emp_user.get("name")) if emp_user else (received_user if dir_int == 1 else None)
    emp_name = _text(emp_user.get("display_name")) or emp_login if emp_user else emp_login
    emp_pin = _text(emp_user.get("pin")) if emp_user else emp_ext
    emp_dept = dept_by_pin.get(emp_pin or "")

    client_phone = None
    if not is_internal:
        client_phone = from_phone if is_inbound else to_phone

    return {
        "id": _text(item.get("session_id")),
        "date": utc_moment.strftime("%Y-%m-%dT%H:%M:%SZ") if utc_moment else None,
        "call_type": call_type_int,
        "call_type_name": call_type_name,
        "direction": direction or None,
        "direction_name": direction_name or None,
        "status": status,
        "status_name": status_name,
        "duration": seconds,
        "inbound_phone": to_phone if is_inbound else None,
        "from_phone": from_phone,
        "from_extension": from_ext,
        "to_phone": to_phone,
        "received_user_id": received_user,
        "received_extension": received_ext,
        "employee_user_id": emp_login,
        "employee_name": emp_name,
        "employee_department": emp_dept,
        "employee_extension": emp_pin,
        "has_recording": _flag(item.get("is_record")),
        "is_voicemail": _flag(item.get("is_voicemail")),
        "is_fax": _flag(item.get("is_fax")),
        "status_code": _text(item.get("status_code")),
        "status_string": _text(item.get("status_string")),
        "is_internal": is_internal,
        "client_phone": client_phone,
        "is_inbound": is_inbound,
        "is_answered": is_answered,
        "is_missed": is_missed,
        "answered_percent": (100 if is_answered else 0) if is_answered is not None else None,
        "missed_percent": (100 if is_missed else 0) if is_missed is not None else None,
        "minutes": round(seconds / 60, 2) if seconds is not None else None,
        "hour": f"{msk_moment.hour:02d}:00" if msk_moment else None,
        "weekday": WEEKDAYS[msk_moment.weekday()] if msk_moment else None,
    }


def _operator_rows(users_data: dict) -> list[dict]:
    _, _, dept_by_pin = _directory_index(users_data)
    rows: list[dict] = []
    for usr in users_data.get("users") or []:
        if not isinstance(usr, dict):
            continue
        pin = _text(usr.get("pin"))
        login = _text(usr.get("name"))
        rows.append({
            "user_id": login,
            "name": _text(usr.get("display_name")) or login,
            "extension": pin,
            "email": _text(usr.get("email")),
            "department": dept_by_pin.get(pin or ""),
            "is_supervisor": _flag(usr.get("is_supervisor")),
            "is_operator": _flag(usr.get("is_operator")),
            "recording": _number(usr.get("recording")),
        })
    return rows


def _group_rows(users_data: dict) -> list[dict]:
    rows: list[dict] = []
    for grp in users_data.get("groups") or []:
        if not isinstance(grp, dict):
            continue
        members = [m for m in (grp.get("users_list") or []) if _text(m)]
        rows.append({
            "id": _text(grp.get("pin")),
            "name": _text(grp.get("name")),
            "email": _text(grp.get("email")),
            "users_count": len(members),
        })
    return rows


def _group_member_rows(users_data: dict) -> list[dict]:
    by_pin, _, _ = _directory_index(users_data)
    rows: list[dict] = []
    for grp in users_data.get("groups") or []:
        if not isinstance(grp, dict):
            continue
        g_id = _text(grp.get("pin"))
        g_name = _text(grp.get("name"))
        for member_pin in grp.get("users_list") or []:
            pin = _text(member_pin)
            if not pin:
                continue
            usr = by_pin.get(pin, {})
            login = _text(usr.get("name"))
            rows.append({
                "group_id": g_id,
                "group_name": g_name,
                "user_id": login,
                "extension": pin,
                "name": _text(usr.get("display_name")) or login,
            })
    return rows


# --------------------------------------------------------------------------- #
# Коннектор Инфопанели.
# --------------------------------------------------------------------------- #

class RtkConnector(Connector):
    """Телефония Ростелеком: звонки, сотрудники и отделы Виртуальной АТС."""

    name = "rtk-telephony"
    label = "Телефония Ростелеком"
    description = "Звонки, сотрудники и отделы Виртуальной АТС Ростелеком."
    version = "0.1.0"
    publisher = "ITGRN"
    docs_url = ""

    fields = (
        Field(
            "domain",
            "Домен ВАТС",
            help="Название домена в личном кабинете Виртуальной АТС Ростелеком",
        ),
        Field(
            "client_id",
            "Идентификатор клиента (X-Client-ID)",
            help="Уникальный код идентификации из настроек Интеграционного API",
        ),
        Field(
            "sign_key",
            "Ключ для подписи (X-Client-Sign)",
            type="password",
            secret=True,
            help="Уникальный ключ для подписи из настроек Интеграционного API",
        ),
    )

    pushdown_operators = frozenset({"gte", "lt"})
    pushdown_fields = frozenset({DATE_COLUMN})
    entity_catalog = (CALLS, OPERATORS, GROUPS, GROUP_MEMBERS)

    datasets = DATASETS
    widgets = WIDGETS
    dashboards = DASHBOARDS
    quick_start = QUICK_START

    def __init__(self, registry: OrderRegistry | None = None) -> None:
        self._registry = registry or ORDER_REGISTRY

    async def fetch(
        self, ctx: Context, entity: str, conditions: tuple[Condition, ...]
    ) -> FetchResult:
        self.entity(entity)

        if entity in (OPERATORS.id, GROUPS.id, GROUP_MEMBERS.id):
            users_data = await self._users_info(ctx)
            if entity == OPERATORS.id:
                return FetchResult(_operator_rows(users_data))
            if entity == GROUPS.id:
                return FetchResult(_group_rows(users_data))
            return FetchResult(_group_member_rows(users_data))

        start, end, applied = _period(conditions)
        now_msk = datetime.now(MSK_TZ)
        if start is None:
            start = _format_msk(now_msk - DEFAULT_PERIOD)
        if end is None:
            end = _format_msk(now_msk)

        users_data = await self._users_info(ctx)
        by_pin, by_name, dept_by_pin = _directory_index(users_data)
        csv_rows = await self._fetch_calls_csv(ctx, start, end)
        return FetchResult(
            [_call_row(r, by_pin, by_name, dept_by_pin) for r in csv_rows],
            applied=applied,
        )

    async def describe(
        self, ctx: Context, entity_ids: list[str]
    ) -> dict[str, list[Column]]:
        return {i: COLUMNS[i] for i in entity_ids if i in COLUMNS}

    async def test(self, ctx: Context) -> str:
        """Лёгкая проверка авторизации и подписи — адресная книга домена."""
        data = await self._users_info(ctx)
        users_count = len(data.get("users") or [])
        groups_count = len(data.get("groups") or [])
        return (
            f"Подключение к ВАТС Ростелеком работает; "
            f"сотрудников: {users_count}, отделов: {groups_count}"
        )

    def entity(self, entity_id: str) -> Entity:
        for item in self.entity_catalog:
            if item.id == entity_id:
                return item
        raise ConfigError(f"Нет сущности «{entity_id}»")

    def _credentials(self, ctx: Context) -> tuple[str, str]:
        client_id = _text(ctx.require("client_id")) or ""
        sign_key = _text(ctx.require("sign_key")) or ""
        if not client_id or not sign_key:
            raise ConfigError("Укажите «Идентификатор клиента» и «Ключ для подписи»")
        self._registry.register_client(client_id, sign_key)
        return client_id, sign_key

    def _base_url(self, ctx: Context) -> str:
        raw = _text(ctx.value("api_url")) or _text(os.environ.get("RTK_API_URL")) or BASE_URL
        return raw.rstrip("/")

    async def _post_raw(
        self, ctx: Context, path: str, body: dict, *, allow_not_found: bool = False
    ):
        client_id, sign_key = self._credentials(ctx)
        body_bytes = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        headers = {
            "Content-Type": "application/json; charset=utf-8",
            "X-Client-ID": client_id,
            "X-Client-Sign": make_sign(client_id, body_bytes, sign_key),
        }
        url = f"{self._base_url(ctx)}{path}"
        ssl_ctx = _ssl_context() if egress.fetch is _ORIG_EGRESS_FETCH else None
        if ssl_ctx is not None:
            await egress.check_url(url)
            try:
                async with egress.client(verify=ssl_ctx, timeout=60.0) as http:
                    response = await http.post(url, content=body_bytes, headers=headers)
            except httpx.TimeoutException as exc:
                raise UpstreamError("Сервер не ответил вовремя") from exc
            except httpx.TransportError as exc:
                raise UpstreamError(f"Не удалось соединиться: {type(exc).__name__}") from exc
        else:
            response = await egress.fetch(
                "POST",
                url,
                content=body_bytes,
                headers=headers,
                timeout=60.0,
            )
        if response.status_code == 404 and allow_not_found:
            return response
        if response.status_code in (401, 403):
            detail = _error_detail(response)
            suffix = f" ({detail})" if detail else ""
            raise ConfigError(f"Ростелеком отверг подпись или X-Client-ID{suffix} — проверьте реквизиты")
        if response.status_code >= 400:
            detail = _error_detail(response)
            suffix = f": {detail}" if detail else ""
            raise UpstreamError(f"ВАТС Ростелеком ответила ошибкой (HTTP {response.status_code}{suffix})")
        return response

    async def _post_json(self, ctx: Context, path: str, body: dict) -> dict:
        response = await self._post_raw(ctx, path, body)
        try:
            data = response.json()
        except ValueError:
            raise UpstreamError("ВАТС Ростелеком ответила не в формате JSON") from None
        if not isinstance(data, dict):
            raise UpstreamError("ВАТС Ростелеком ответила в неожиданном формате")
        raw_result = data.get("result")
        result = str(raw_result).strip() if raw_result is not None else ""
        msg = _text(data.get("resultMessage")) or ""
        is_ok = (
            not result
            or result.lower() in ("0", "ok", "success", "true")
            or (
                result == "1"
                and (
                    "успешно" in msg.lower()
                    or "success" in msg.lower()
                    or any(k in data for k in ("users", "groups", "order_id", "calls", "info"))
                )
            )
        )
        if not is_ok:
            if result in ("401", "403"):
                raise ConfigError(f"Ошибка авторизации Ростелеком: {msg or f'код {result}'}")
            raise UpstreamError(f"ВАТС Ростелеком вернула ошибку ({result}): {msg or f'код {result}'}")
        return data

    async def _users_info(self, ctx: Context) -> dict:
        domain = _text(ctx.require("domain"))
        if not domain:
            raise ConfigError("Укажите «Домен ВАТС»")
        return await self._post_json(ctx, USERS_INFO_PATH, {"domain": domain})

    async def _fetch_calls_csv(self, ctx: Context, date_start: str, date_end: str) -> list[dict[str, str]]:
        order = await self._post_json(
            ctx,
            CALL_HISTORY_PATH,
            {
                "date_start": date_start,
                "date_end": date_end,
                "direction": 0,
                "state": 0,
            },
        )
        order_id = _text(order.get("order_id"))
        if not order_id:
            raise UpstreamError("ВАТС Ростелеком не вернула order_id для выгрузки звонков")

        entry = self._registry.watch(order_id)
        deadline = asyncio.get_running_loop().time() + EXPORT_WAIT_TIMEOUT
        try:
            while True:
                if entry.event.is_set():
                    if entry.result and entry.result != "0":
                        msg = entry.message or f"код {entry.result}"
                        raise UpstreamError(f"Ошибка формирования выгрузки звонков: {msg}")
                    content = await self._try_download(ctx, order_id)
                    if content is not None:
                        return _decode_csv_bytes(content)
                    raise UpstreamError("Файл выгрузки не получен после уведомления /history_file_completed")

                content = await self._try_download(ctx, order_id)
                if content is not None:
                    return _decode_csv_bytes(content)

                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    raise UpstreamError(
                        "Превышено время ожидания файла выгрузки звонков от ВАТС Ростелеком "
                        "(проверьте доступность /history_file_completed)"
                    )
                try:
                    await asyncio.wait_for(entry.event.wait(), timeout=min(EXPORT_POLL_INTERVAL, remaining))
                except asyncio.TimeoutError:
                    continue
        finally:
            self._registry.discard(order_id)

    async def _try_download(self, ctx: Context, order_id: str) -> bytes | None:
        """Пытается скачать .csv.gz; возвращает None, если файл ещё не готов."""
        response = await self._post_raw(
            ctx, DOWNLOAD_HISTORY_PATH, {"order_id": order_id}, allow_not_found=True
        )
        if response.status_code == 404:
            return None
        content_type = (response.headers.get("content-type") or "").lower()
        if "application/json" in content_type or response.content.lstrip().startswith(b"{"):
            try:
                data = response.json()
            except ValueError:
                return None
            if isinstance(data, dict):
                result = str(data.get("result") or "")
                msg = _text(data.get("resultMessage")) or ""
                if "успешно" in msg.lower() or "success" in msg.lower():
                    raise UpstreamError(
                        "ВАТС Ростелеком вернула JSON вместо файла .csv.gz "
                        "(тестовый стенд api-test не формирует реальный файл выгрузки)"
                    )
                # Если файл ещё формируется — даём циклу подождать вебхук/следующую попытку.
                if result in ("", "0"):
                    return None
                if "not ready" in msg.lower() or "готов" in msg.lower() or "process" in msg.lower():
                    return None
                raise UpstreamError(f"ВАТС Ростелеком вернула ошибку при скачивании: {msg or result}")
            return None
        return response.content
