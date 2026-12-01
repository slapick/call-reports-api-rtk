# Коннектор Инфопанели: телефония Ростелеком

Выгружает данные Виртуальной АТС Ростелеком (`https://api.cloudpbx.rt.ru`).
Построен на SDK [infopanel-connect](https://gitlab.itgrn.ru/infopanel/connector-sdk).

| Сущность | Метод API | Связь |
|---|---|---|
| `calls` — звонки | `POST /domain_call_history` → `POST /history_file_completed` → `POST /download_call_history` | `employee_user_id` → `operators.user_id` |
| `operators` — сотрудники | `POST /users_info` | `user_id` |
| `groups` — отделы | `POST /users_info` | `id` |
| `group_members` — состав отделов | `POST /users_info` | `group_id` → `groups.id`, `user_id` → `operators.user_id` |

Период датасета передаётся в API (`date_start`/`date_end` по московскому времени); без периода выгружаются последние 30 дней.

```
rtk_connector.py     коннектор (класс RtkConnector) и подпись X-Client-Sign
rtk_app.py           ASGI-приложение с эндпоинтом POST /history_file_completed
rtk_templates.py     готовые датасеты (15), виджеты и дашборды (6) + быстрый старт
tests/               тесты (API подменяется ответами по схемам документации)
requirements.txt     зависимости: infopanel-connect, tzdata
requirements-dev.txt + pytest, pytest-asyncio
Dockerfile           образ сервиса
.github/workflows/   CI: тесты на Python 3.10–3.12 и сборка образа
```

## Подпись и вебхук `/history_file_completed`

Все запросы к API Ростелекома отправляются методом `POST` с JSON-телом и заголовками:
- `X-Client-ID` — уникальный код клиента;
- `X-Client-Sign` — SHA-256 hex в нижнем регистре от `<X-Client-ID> + <JSON-тело> + <ключ подписи>`.

Выгрузка звонков в Ростелекоме асинхронная:
1. Коннектор вызывает `POST /domain_call_history` и получает `order_id`.
2. После готовности файла АТС отправляет уведомление `POST /history_file_completed` на публичный HTTPS-адрес внешней системы.
3. Коннектор проверяет `X-Client-Sign` входящего уведомления, пробуждает ожидающий запрос `fetch()` и скачивает `.csv.gz` через `POST /download_call_history` (дополнительно поддерживается опрос `/download_call_history` с интервалом, пока файл формируется).

Для работы вебхука в личном кабинете ВАТС Ростелеком должен быть указан публичный HTTPS-адрес сервиса, на который проксируется `POST /history_file_completed`, а при необходимости проверки подписи до первого `fetch()` можно задать `RTK_CLIENT_ID` и `RTK_SIGN_KEY` (или `RTK_SIGN_KEYS` в формате JSON).

## Запуск без Docker

```bash
pip install -r requirements.txt \
  --index-url https://gitlab.itgrn.ru/api/v4/projects/infopanel%2Fconnector-sdk/packages/pypi/simple \
  --extra-index-url https://pypi.org/simple

infopanel-connect check rtk_connector:RtkConnector --settings settings.json --secrets secrets.json
INFOPANEL_SIGNING_SECRET=dev uvicorn rtk_app:app --host 0.0.0.0 --port 8090
```

Тесты: `pip install -r requirements-dev.txt` (с тем же `--index-url`), затем `pytest -q`.

## Docker

```bash
docker build -t call-reports-api-rtk .
docker run --rm -p 8090:8090 -e INFOPANEL_SIGNING_SECRET=dev call-reports-api-rtk
curl http://localhost:8090/health
```

## Подключение источника

Кнопка «Проверить» обращается к `POST /users_info`.

- **Домен ВАТС** (`domain`) — название домена в личном кабинете Виртуальной АТС Ростелеком.
- **Идентификатор клиента (X-Client-ID)** (`client_id`) — уникальный код идентификации.
- **Ключ для подписи (X-Client-Sign)** (`sign_key`) — секретный ключ для вычисления SHA-256 подписи.
- **Сертификат API (`STAR_cloudpbx_rt_ru.crt`)** — скачивается из ЛК ВАТС Ростелеком; в Docker/проде при необходимости монтируется в контейнер и задаётся через `RTK_CA_CERT` или `SSL_CERT_FILE`.
