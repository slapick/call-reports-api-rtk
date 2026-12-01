"""ASGI-приложение коннектора Ростелеком с обработчиком вебхука /history_file_completed.

Поверх стандартного транспорта infopanel-connect (POST .../v1/{op}, GET /health)
добавляет эндпоинт POST /history_file_completed, который принимает уведомления
от Виртуальной АТС Ростелеком, проверяет подпись X-Client-Sign и будит
ожидающий запрос fetch().

Запуск:
    $env:INFOPANEL_SIGNING_SECRET = "dev"
    uvicorn rtk_app:app --host 0.0.0.0 --port 8090
"""
from __future__ import annotations

import json
import os

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from infopanel_connect.http import create_app as sdk_create_app
from rtk_connector import ORDER_REGISTRY, OrderRegistry, RtkConnector, verify_sign


def _env_sign_keys() -> dict[str, str]:
    keys: dict[str, str] = {}
    raw_json = os.environ.get("RTK_SIGN_KEYS", "").strip()
    if raw_json:
        try:
            parsed = json.loads(raw_json)
            if isinstance(parsed, dict):
                for k, v in parsed.items():
                    if k and v:
                        keys[str(k)] = str(v)
        except ValueError:
            pass
    cid = os.environ.get("RTK_CLIENT_ID", "").strip()
    skey = os.environ.get("RTK_SIGN_KEY", "").strip()
    if cid and skey:
        keys[cid] = skey
    return keys


def create_app(
    *,
    secret: str | list[str] | dict[str, str | list[str]] | None = None,
    allow_unsigned: bool = False,
    debug: bool = False,
    registry: OrderRegistry | None = None,
    sign_keys: dict[str, str] | None = None,
) -> Starlette:
    reg = registry or ORDER_REGISTRY
    static_keys = {**_env_sign_keys(), **(sign_keys or {})}

    if secret is None and not allow_unsigned:
        raw_secret = os.environ.get("INFOPANEL_SIGNING_SECRET", "")
        parsed = [s.strip() for s in raw_secret.split(",") if s.strip()]
        secret = parsed if len(parsed) > 1 else (parsed[0] if parsed else None)

    connector = RtkConnector(registry=reg)
    sdk_app = sdk_create_app(
        connector,
        secret=secret,
        allow_unsigned=allow_unsigned,
        debug=debug,
    )

    async def history_file_completed(request: Request) -> JSONResponse:
        client_id = (request.headers.get("x-client-id") or "").strip()
        signature = (request.headers.get("x-client-sign") or "").strip()
        if not client_id or not signature:
            return JSONResponse(
                {"result": "1", "resultMessage": "Missing X-Client-ID or X-Client-Sign"},
                status_code=401,
            )

        sign_key = reg.sign_key_for(client_id) or static_keys.get(client_id)
        if not sign_key:
            return JSONResponse(
                {"result": "1", "resultMessage": "Unknown X-Client-ID"},
                status_code=403,
            )

        body = await request.body()
        if not verify_sign(client_id, body, sign_key, signature):
            return JSONResponse(
                {"result": "1", "resultMessage": "Invalid X-Client-Sign"},
                status_code=403,
            )

        try:
            payload = json.loads(body or b"{}")
        except ValueError:
            return JSONResponse(
                {"result": "1", "resultMessage": "Invalid JSON"},
                status_code=400,
            )

        order_id = str(payload.get("order_id") or "").strip()
        if not order_id:
            return JSONResponse(
                {"result": "1", "resultMessage": "Missing order_id"},
                status_code=400,
            )

        result = str(payload.get("result") or "0")
        message = payload.get("resultMessage")
        reg.complete(order_id, result, str(message) if message is not None else None)
        return JSONResponse({"result": "0", "resultMessage": "OK"})

    sdk_app.router.routes.insert(
        0,
        Route("/history_file_completed", history_file_completed, methods=["POST"]),
    )
    return sdk_app


def _default_app() -> Starlette | None:
    if os.environ.get("INFOPANEL_SIGNING_SECRET", "").strip():
        return create_app()
    return None


app = _default_app()
