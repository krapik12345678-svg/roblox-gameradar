"""
main.py: FastAPI-приложение GameRadar.

ENV:
  DATABASE_URL    строка подключения Supabase (pooler)               [обязательно]
  SESSION_SECRET  длинная случайная строка (>=16 симв.) для cookie    [обязательно]
  ADMIN_SECRET    доступ к /admin/keys?secret=...  (пусто = админка выключена)
  CRON_SECRET     доступ к /cron/collect?secret=... (пусто = cron выключен)
  SESSION_DAYS    срок жизни cookie-сессии, дней (по умолчанию 30)

Запуск на Render (Start Command):
  uvicorn main:app --host 0.0.0.0 --port $PORT --proxy-headers --forwarded-allow-ips="*"
"""
import asyncio
import base64
import hashlib
import hmac
import logging
import os
import time
from collections import deque
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Optional
from urllib.parse import urlparse

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

import collector
import db
import roblox

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("gameradar.main")

BASE_DIR = Path(__file__).resolve().parent
APP_HTML = BASE_DIR / "static" / "app.html"

SESSION_SECRET = os.getenv("SESSION_SECRET", "")
ADMIN_SECRET = os.getenv("ADMIN_SECRET", "")
CRON_SECRET = os.getenv("CRON_SECRET", "")
SESSION_DAYS = max(1, int(os.getenv("SESSION_DAYS", "30")))
COOKIE_NAME = "gr_session"

RANGES = {"24h": 24, "7d": 24 * 7, "30d": 24 * 30}


# ───────────────────────── rate limiter (в памяти) ─────────────────────────

class RateLimiter:
    """Скользящее окно: не более `limit` событий за `window` секунд на ключ."""

    def __init__(self, limit: int, window: float):
        self.limit = limit
        self.window = window
        self._hits: dict[str, deque] = {}

    def _prune(self, key: str, now: float) -> Optional[deque]:
        q = self._hits.get(key)
        if q is None:
            return None
        while q and now - q[0] > self.window:
            q.popleft()
        if not q:
            self._hits.pop(key, None)
            return None
        return q

    def _gc(self, now: float) -> None:
        for k in list(self._hits):
            self._prune(k, now)

    def blocked(self, key: str) -> bool:
        q = self._prune(key, time.monotonic())
        return q is not None and len(q) >= self.limit

    def hit(self, key: str) -> None:
        now = time.monotonic()
        if len(self._hits) > 5000:
            self._gc(now)
        self._hits.setdefault(key, deque()).append(now)

    def allow(self, key: str) -> bool:
        """Проверяет и сразу фиксирует попытку."""
        if self.blocked(key):
            return False
        self.hit(key)
        return True

    def reset(self, key: str) -> None:
        self._hits.pop(key, None)


login_fail_limiter = RateLimiter(limit=10, window=600)   # неудачные входы по IP
add_game_limiter = RateLimiter(limit=15, window=60)      # добавление игр по кабинету
webhook_test_limiter = RateLimiter(limit=1, window=10)   # проверка вебхука по кабинету


# ───────────────────────── подписанные сессии ─────────────────────────

def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


def _sign(payload: str) -> str:
    mac = hmac.new(SESSION_SECRET.encode(), payload.encode(), hashlib.sha256).digest()
    return _b64(mac)


def make_session(key_id: int) -> str:
    exp = int(time.time()) + SESSION_DAYS * 86400
    payload = f"{key_id}.{exp}"
    return f"{payload}.{_sign(payload)}"


def read_session(token: Optional[str]) -> Optional[int]:
    """Возвращает key_id, если подпись верна и срок не истёк."""
    if not token:
        return None
    parts = token.split(".")
    if len(parts) != 3:
        return None
    key_id_s, exp_s, sig = parts
    if not hmac.compare_digest(sig, _sign(f"{key_id_s}.{exp_s}")):
        return None
    try:
        key_id, exp = int(key_id_s), int(exp_s)
    except ValueError:
        return None
    if exp < time.time():
        return None
    return key_id


def _eq(a: Optional[str], b: Optional[str]) -> bool:
    """Сравнение секретов за постоянное время; пустой секрет никогда не совпадает."""
    if not a or not b:
        return False
    return hmac.compare_digest(a.encode(), b.encode())


def client_ip(request: Request) -> str:
    xff = request.headers.get("x-forwarded-for", "")
    if xff:
        return xff.split(",")[0].strip()[:64]
    return request.client.host if request.client else "unknown"


def is_https(request: Request) -> bool:
    proto = request.headers.get("x-forwarded-proto", request.url.scheme)
    return proto.split(",")[0].strip() == "https"


# ───────────────────────── приложение ─────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    if len(SESSION_SECRET) < 16:
        raise RuntimeError("SESSION_SECRET is missing or too short (need >= 16 chars)")
    if not os.getenv("DATABASE_URL"):
        raise RuntimeError("DATABASE_URL is not set")
    await db.init_pool()
    await db.init_schema()
    bg = asyncio.create_task(collector.background_loop())
    log.info("GameRadar started")
    try:
        yield
    finally:
        bg.cancel()
        with suppress(asyncio.CancelledError):
            await bg
        await collector.shutdown()
        await db.close_pool()
        log.info("GameRadar stopped")


async def same_origin(request: Request) -> None:
    """Базовая защита от CSRF: у изменяющих запросов Origin (если есть) должен совпадать с хостом."""
    if request.method in ("GET", "HEAD", "OPTIONS"):
        return
    origin = request.headers.get("origin")
    if not origin:
        return
    allowed = {
        request.headers.get("host", "").lower(),
        request.headers.get("x-forwarded-host", "").lower(),
    }
    allowed.discard("")
    if urlparse(origin).netloc.lower() not in allowed:
        raise HTTPException(403, "bad_origin")


app = FastAPI(
    title="GameRadar",
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
    dependencies=[Depends(same_origin)],
)


@app.middleware("http")
async def security_headers(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"  # секрет в URL админки не утечёт через Referer
    path = request.url.path
    if path.startswith(("/api/", "/admin/", "/cron/")):
        response.headers["Cache-Control"] = "no-store"
    return response


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(status_code=422, content={"detail": "invalid_request"})


@app.exception_handler(Exception)
async def unhandled_error_handler(request: Request, exc: Exception):
    """Любая непойманная ошибка: пишем трейсбек в лог и отдаём JSON, а не голый текст."""
    log.error("unhandled error on %s %s", request.method, request.url.path, exc_info=exc)
    return JSONResponse(status_code=500, content={"detail": "server_error"})


# ───────────────────────── зависимости ─────────────────────────

async def current_key(request: Request) -> dict:
    key_id = read_session(request.cookies.get(COOKIE_NAME))
    if key_id is None:
        raise HTTPException(401, "unauthorized")
    key = await db.get_key_by_id(key_id)  # проверяет is_active и expires_at
    if key is None:
        raise HTTPException(401, "unauthorized")
    return key


async def admin_auth(request: Request) -> None:
    if not _eq(request.headers.get("x-admin-secret"), ADMIN_SECRET):
        raise HTTPException(403, "forbidden")


# ───────────────────────── модели запросов ─────────────────────────

class LoginIn(BaseModel):
    key: str = Field(..., min_length=1, max_length=40)


class AddGameIn(BaseModel):
    input: str = Field(..., min_length=1, max_length=500)
    tag: str = Field("competitor", max_length=20)


class TagIn(BaseModel):
    tag: str = Field(..., max_length=20)


class SettingsIn(BaseModel):
    # None = оставить сохранённый вебхук, "" = удалить, иначе = новый вебхук
    webhook: Optional[str] = Field(None, max_length=300)
    alert_update: bool = True
    alert_brand: bool = True
    alert_spike: bool = True
    spike_pct: int = Field(30, ge=5, le=500)


class TestWebhookIn(BaseModel):
    webhook: Optional[str] = Field(None, max_length=300)


class CreateKeysIn(BaseModel):
    count: int = Field(1, ge=1, le=100)
    max_games: int = Field(25, ge=1, le=500)
    duration_days: Optional[int] = Field(None, ge=1, le=3650)
    note: str = Field("", max_length=200)


class ActiveIn(BaseModel):
    active: bool


# ───────────────────────── вспомогательные ─────────────────────────

async def key_view(key: dict) -> dict:
    """Что можно показывать пользователю о его кабинете (вебхук целиком не отдаём)."""
    games_count = await db.pool().fetchval(
        "SELECT count(*) FROM tracked_games WHERE key_id=$1", key["id"]
    )
    hook = key.get("discord_webhook") or ""
    return {
        "code": key["code"],
        "max_games": key["max_games"],
        "games_count": games_count,
        "activated_at": key.get("activated_at"),
        "expires_at": key.get("expires_at"),
        "webhook_set": bool(hook),
        "webhook_hint": f"…{hook[-6:]}" if hook else None,
        "alerts": {
            "update": key["alert_update"],
            "brand": key["alert_brand"],
            "spike": key["alert_spike"],
            "spike_pct": key["spike_pct"],
        },
    }


def _normalize_webhook(value: str) -> str:
    url = value.strip()
    if not collector.is_valid_webhook(url):
        raise HTTPException(400, "invalid_webhook")
    return url


# ───────────────────────── страницы ─────────────────────────

def _serve_app() -> FileResponse:
    if not APP_HTML.is_file():
        raise HTTPException(500, "app_html_missing")
    return FileResponse(APP_HTML, media_type="text/html; charset=utf-8",
                        headers={"Cache-Control": "no-cache"})


@app.get("/", include_in_schema=False)
async def page_index():
    return _serve_app()


@app.get("/game/{universe_id}", include_in_schema=False)
async def page_game(universe_id: int):
    return _serve_app()


@app.api_route("/health", methods=["GET", "HEAD"], include_in_schema=False)
async def health():
    """Лёгкий пинг (без БД): им можно будить Render."""
    return PlainTextResponse("ok")


# ───────────────────────── cron ─────────────────────────

@app.get("/cron/collect")
async def cron_collect(secret: str = Query("", max_length=200), force: int = 0):
    if not _eq(secret, CRON_SECRET):
        raise HTTPException(403, "forbidden")
    # Сбор идёт в фоне, ответ мгновенный: у cron-job.org жёсткий таймаут
    return {"status": collector.trigger_collect(force=bool(force))}


# ───────────────────────── авторизация ─────────────────────────

@app.post("/api/login")
async def api_login(body: LoginIn, request: Request):
    ip = client_ip(request)
    if login_fail_limiter.blocked(ip):
        raise HTTPException(429, "too_many_attempts")
    key = await db.login_with_key(body.key)
    if key is None:
        login_fail_limiter.hit(ip)
        raise HTTPException(401, "invalid_key")
    login_fail_limiter.reset(ip)

    # ВАЖНО: key_view содержит datetime (activated_at / expires_at),
    # обычный JSONResponse их не сериализует, поэтому оборачиваем в jsonable_encoder.
    response = JSONResponse(jsonable_encoder(await key_view(key)))
    response.set_cookie(
        COOKIE_NAME,
        make_session(key["id"]),
        max_age=SESSION_DAYS * 86400,
        httponly=True,
        samesite="lax",
        secure=is_https(request),
        path="/",
    )
    return response


@app.post("/api/logout")
async def api_logout():
    response = JSONResponse({"ok": True})
    response.delete_cookie(COOKIE_NAME, path="/")
    return response


@app.get("/api/me")
async def api_me(key: dict = Depends(current_key)):
    return await key_view(key)


# ───────────────────────── игры ─────────────────────────

@app.get("/api/games")
async def api_games(key: dict = Depends(current_key)):
    games = await db.get_dashboard(key["id"])
    return {"games": games, "limit": key["max_games"], "count": len(games)}


@app.post("/api/games")
async def api_add_game(body: AddGameIn, key: dict = Depends(current_key)):
    tag = body.tag if body.tag in db.VALID_TAGS else None
    if tag is None:
        raise HTTPException(400, "invalid_tag")
    if not add_game_limiter.allow(str(key["id"])):
        raise HTTPException(429, "too_many_requests")

    # Проверяем лимит до обращения к Roblox, чтобы не тратить запросы впустую
    count = await db.pool().fetchval(
        "SELECT count(*) FROM tracked_games WHERE key_id=$1", key["id"]
    )
    if count >= key["max_games"]:
        raise HTTPException(409, "limit_reached")

    try:
        rec = await roblox.resolve_game(body.input)
    except roblox.InvalidInput:
        raise HTTPException(400, "invalid_input")
    except roblox.RobloxNotFound:
        raise HTTPException(404, "game_not_found")
    except roblox.RobloxUnavailable:
        raise HTTPException(503, "roblox_unavailable")

    uid = rec["universe_id"]

    # Если игра уже есть в общем пуле, её состояние НЕ перезаписываем:
    # иначе коллектор не заметит реальное обновление/смену иконки.
    existing = await db.get_game(uid)
    is_new_game = existing is None
    if is_new_game:
        rec["likes"] = rec["likes"] if rec.get("likes") is not None else 0
        rec["dislikes"] = rec["dislikes"] if rec.get("dislikes") is not None else 0
        await db.upsert_games([rec])

    result = await db.add_tracked(key["id"], uid, tag, key["max_games"])
    if result == "exists":
        raise HTTPException(409, "already_tracked")
    if result == "limit":
        raise HTTPException(409, "limit_reached")

    if is_new_game:
        await db.save_snapshots([rec])  # первая точка графика сразу

    game = await db.get_tracked_game(key["id"], uid)
    return {"status": "ok", "universe_id": uid, "game": game}


@app.get("/api/games/{universe_id}")
async def api_game(universe_id: int, key: dict = Depends(current_key)):
    game = await db.get_tracked_game(key["id"], universe_id)
    if game is None:
        raise HTTPException(404, "not_found")
    events = await db.get_events(universe_id, days=30)
    return {"game": game, "events": events}


@app.get("/api/games/{universe_id}/history")
async def api_history(
    universe_id: int,
    range: str = Query("24h", pattern="^(24h|7d|30d)$"),
    key: dict = Depends(current_key),
):
    if await db.get_tracked_game(key["id"], universe_id) is None:
        raise HTTPException(404, "not_found")
    points = await db.get_history(universe_id, RANGES[range])
    return {"range": range, "points": points}


@app.patch("/api/games/{universe_id}")
async def api_set_tag(universe_id: int, body: TagIn, key: dict = Depends(current_key)):
    if body.tag not in db.VALID_TAGS:
        raise HTTPException(400, "invalid_tag")
    if not await db.set_tag(key["id"], universe_id, body.tag):
        raise HTTPException(404, "not_found")
    return {"status": "ok"}


@app.delete("/api/games/{universe_id}")
async def api_remove_game(universe_id: int, key: dict = Depends(current_key)):
    if not await db.remove_tracked(key["id"], universe_id):
        raise HTTPException(404, "not_found")
    return {"status": "ok"}


# ───────────────────────── настройки алертов ─────────────────────────

@app.get("/api/settings")
async def api_get_settings(key: dict = Depends(current_key)):
    return await key_view(key)


@app.put("/api/settings")
async def api_put_settings(body: SettingsIn, key: dict = Depends(current_key)):
    if body.webhook is None:
        webhook = key.get("discord_webhook")          # оставить как есть
    elif body.webhook.strip() == "":
        webhook = None                                # удалить
    else:
        webhook = _normalize_webhook(body.webhook)    # новый

    await db.update_settings(
        key["id"], webhook, body.alert_update, body.alert_brand,
        body.alert_spike, body.spike_pct,
    )
    fresh = await db.get_key_by_id(key["id"])
    if fresh is None:
        raise HTTPException(401, "unauthorized")
    return await key_view(fresh)


@app.post("/api/settings/test-webhook")
async def api_test_webhook(body: TestWebhookIn, key: dict = Depends(current_key)):
    if body.webhook and body.webhook.strip():
        url = _normalize_webhook(body.webhook)
    else:
        url = key.get("discord_webhook") or ""
        if not collector.is_valid_webhook(url):
            raise HTTPException(400, "webhook_not_set")
    if not webhook_test_limiter.allow(str(key["id"])):
        raise HTTPException(429, "too_many_requests")
    if not await collector.send_test_message(url):
        raise HTTPException(502, "webhook_failed")
    return {"status": "ok"}


# ───────────────────────── админка ─────────────────────────

@app.get("/admin/keys", include_in_schema=False)
async def admin_page(secret: str = Query("", max_length=200)):
    if not _eq(secret, ADMIN_SECRET):
        raise HTTPException(403, "forbidden")
    return HTMLResponse(ADMIN_HTML)


@app.get("/admin/api/keys", dependencies=[Depends(admin_auth)])
async def admin_list_keys():
    return await db.list_keys()


@app.post("/admin/api/keys", dependencies=[Depends(admin_auth)])
async def admin_create_keys(body: CreateKeysIn):
    keys = await db.create_keys(
        count=body.count, max_games=body.max_games,
        duration_days=body.duration_days, note=body.note,
    )
    return {"keys": keys}


@app.post("/admin/api/keys/{key_id}/active", dependencies=[Depends(admin_auth)])
async def admin_set_active(key_id: int, body: ActiveIn):
    await db.set_key_active(key_id, body.active)
    return {"ok": True}


@app.delete("/admin/api/keys/{key_id}", dependencies=[Depends(admin_auth)])
async def admin_delete_key(key_id: int):
    await db.delete_key(key_id)
    return {"ok": True}


@app.get("/admin/api/stats", dependencies=[Depends(admin_auth)])
async def admin_stats():
    return await db.admin_stats()


@app.post("/admin/api/collect", dependencies=[Depends(admin_auth)])
async def admin_collect():
    return {"status": collector.trigger_collect(force=True)}


# ───────────────────────── HTML админки ─────────────────────────

ADMIN_HTML = r"""<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex,nofollow">
<title>GameRadar Admin</title>
<style>
  :root { color-scheme: dark; }
  * { box-sizing: border-box; }
  body { margin: 0; background: #0b0f17; color: #e5e9f0; font: 14px/1.5 system-ui, -apple-system, Segoe UI, Roboto, sans-serif; }
  .wrap { max-width: 1100px; margin: 0 auto; padding: 24px 16px 60px; }
  h1 { font-size: 22px; margin: 0 0 4px; }
  h2 { font-size: 16px; margin: 0 0 12px; display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
  .muted { color: #8b95a7; margin-bottom: 16px; }
  .card { background: #131a26; border: 1px solid #222c3d; border-radius: 12px; padding: 16px; margin-bottom: 16px; }
  .row { display: flex; gap: 12px; flex-wrap: wrap; align-items: flex-end; margin-bottom: 12px; }
  label { display: flex; flex-direction: column; gap: 4px; font-size: 12px; color: #8b95a7; }
  input, textarea { background: #0b0f17; color: #e5e9f0; border: 1px solid #2a3547; border-radius: 8px; padding: 8px 10px; font: inherit; }
  input[type=number] { width: 130px; }
  input[type=text] { width: 240px; }
  textarea { width: 100%; font-family: ui-monospace, Consolas, monospace; resize: vertical; }
  button { background: #2563eb; color: #fff; border: 0; border-radius: 8px; padding: 8px 12px; font: inherit; cursor: pointer; }
  button:hover { background: #1d4ed8; }
  button.danger { background: #b91c1c; }
  button.danger:hover { background: #991b1b; }
  .tablewrap { overflow-x: auto; }
  table { width: 100%; border-collapse: collapse; min-width: 820px; }
  th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid #1f2837; white-space: nowrap; }
  th { color: #8b95a7; font-weight: 500; font-size: 12px; }
  td.mono { font-family: ui-monospace, Consolas, monospace; }
  td.ok { color: #4ade80; } td.warn { color: #fbbf24; } td.bad { color: #f87171; }
  td.actions { display: flex; gap: 6px; }
  td.actions button { padding: 4px 8px; font-size: 12px; }
</style>
</head>
<body>
<div class="wrap">
  <h1>GameRadar · Ключи доступа</h1>
  <div id="stats" class="muted">Загрузка…</div>

  <div class="card">
    <h2>Создать ключи</h2>
    <div class="row">
      <label>Количество <input id="count" type="number" min="1" max="100" value="1"></label>
      <label>Игр на кабинет <input id="maxg" type="number" min="1" max="500" value="25"></label>
      <label>Срок, дней (пусто = бессрочно) <input id="days" type="number" min="1" max="3650"></label>
      <label>Заметка <input id="note" type="text" maxlength="200" placeholder="например: FunPay #123"></label>
      <button id="gen">Сгенерировать</button>
    </div>
    <textarea id="out" rows="4" readonly placeholder="Новые ключи появятся здесь (по одному в строке)"></textarea>
  </div>

  <div class="card">
    <h2>Ключи <button id="reload">Обновить</button> <button id="collect">Запустить сбор сейчас</button></h2>
    <div class="tablewrap">
      <table>
        <thead>
          <tr><th>Ключ</th><th>Заметка</th><th>Игры</th><th>Срок</th><th>Статус</th><th>Активирован</th><th>Истекает</th><th></th></tr>
        </thead>
        <tbody id="rows"></tbody>
      </table>
    </div>
  </div>
</div>

<script>
const $ = id => document.getElementById(id);
const secret = new URLSearchParams(location.search).get('secret') || '';

async function api(method, path, body) {
  const r = await fetch(path, {
    method,
    headers: { 'X-Admin-Secret': secret, 'Content-Type': 'application/json' },
    body: body ? JSON.stringify(body) : undefined
  });
  if (!r.ok) {
    let d = '';
    try { d = (await r.json()).detail; } catch (e) {}
    throw new Error(r.status + ' ' + d);
  }
  return r.json();
}

function fmt(iso) { return iso ? new Date(iso).toLocaleString() : '—'; }

function statusOf(k) {
  if (!k.is_active) return ['отключён', 'bad'];
  if (k.expires_at && new Date(k.expires_at) <= new Date()) return ['истёк', 'bad'];
  if (!k.activated_at) return ['не активирован', 'warn'];
  return ['активен', 'ok'];
}

function cell(text, cls) {
  const td = document.createElement('td');
  td.textContent = text;
  if (cls) td.className = cls;
  return td;
}

function btn(label, fn, cls) {
  const b = document.createElement('button');
  b.textContent = label;
  if (cls) b.className = cls;
  b.onclick = fn;
  return b;
}

async function act(fn) {
  try { await fn(); await load(); }
  catch (e) { alert('Ошибка: ' + e.message); }
}

async function load() {
  const [keys, st] = await Promise.all([
    api('GET', '/admin/api/keys'),
    api('GET', '/admin/api/stats')
  ]);
  $('stats').textContent =
    'Ключей: ' + st.keys + ' · Игр: ' + st.games + ' · Снимков: ' + st.snapshots + ' · БД: ' + st.db_size;

  const tb = $('rows');
  tb.replaceChildren();
  for (const k of keys) {
    const tr = document.createElement('tr');
    const st2 = statusOf(k);
    tr.append(
      cell(k.code, 'mono'),
      cell(k.note || '—'),
      cell(k.games_count + '/' + k.max_games),
      cell(k.duration_days ? k.duration_days + ' д.' : '∞'),
      cell(st2[0], st2[1]),
      cell(fmt(k.activated_at)),
      cell(fmt(k.expires_at))
    );
    const td = document.createElement('td');
    td.className = 'actions';
    td.append(
      btn('Копировать', () => navigator.clipboard.writeText(k.code)),
      btn(k.is_active ? 'Отключить' : 'Включить', () =>
        act(() => api('POST', '/admin/api/keys/' + k.id + '/active', { active: !k.is_active }))),
      btn('Удалить', () => {
        if (confirm('Удалить ключ ' + k.code + ' вместе со списком его игр?')) {
          act(() => api('DELETE', '/admin/api/keys/' + k.id));
        }
      }, 'danger')
    );
    tr.append(td);
    tb.append(tr);
  }
}

$('gen').onclick = () => act(async () => {
  const body = {
    count: +$('count').value || 1,
    max_games: +$('maxg').value || 25,
    duration_days: $('days').value ? +$('days').value : null,
    note: $('note').value
  };
  const r = await api('POST', '/admin/api/keys', body);
  $('out').value = r.keys.join('\n');
});

$('reload').onclick = () => act(async () => {});
$('collect').onclick = () => act(async () => {
  const r = await api('POST', '/admin/api/collect');
  alert('Сбор: ' + r.status);
});

act(async () => {});
</script>
</body>
</html>
"""
