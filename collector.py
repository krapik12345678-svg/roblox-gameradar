"""
collector.py: сбор снимков, детект событий и отправка алертов в Discord.

ENV (все необязательны):
  COLLECT_INTERVAL_MIN     интервал фонового цикла, мин (по умолчанию 20)
  COLLECT_MIN_INTERVAL_SEC минимальная пауза между сборами (по умолчанию 600)
  SPIKE_MIN_BASE           минимальный CCU «час назад» для детекта скачка (по умолчанию 20)
"""
import asyncio
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

import httpx

import db
import roblox

log = logging.getLogger("gameradar.collector")

COLLECT_INTERVAL_MIN = max(5, int(os.getenv("COLLECT_INTERVAL_MIN", "20")))
MIN_INTERVAL_SEC = int(os.getenv("COLLECT_MIN_INTERVAL_SEC", "600"))
SPIKE_MIN_BASE = int(os.getenv("SPIKE_MIN_BASE", "20"))

SPIKE_WINDOW_MIN = 60        # с чем сравниваем: онлайн ~час назад
SPIKE_COOLDOWN_MIN = 45      # не чаще одного спайк-события на игру за это время
SPIKE_MAX_GAP_MIN = 90       # если сбор простаивал дольше: серия прерывиста, спайк не считаем
DEFAULT_SPIKE_PCT = 30
CLEANUP_EVERY_SEC = 6 * 3600

WEBHOOK_PREFIXES = (
    "https://discord.com/api/webhooks/",
    "https://discordapp.com/api/webhooks/",
    "https://canary.discord.com/api/webhooks/",
    "https://ptb.discord.com/api/webhooks/",
)

TAG_LABELS = {
    "mine": "Моя игра / My game",
    "competitor": "Конкурент / Competitor",
    "idea": "Идея ниши / Niche idea",
}
COLORS = {"update": 0x3B82F6, "brand": 0xF59E0B, "spike": 0x22C55E, "test": 0x8B5CF6}

_lock = asyncio.Lock()
_hook_sem = asyncio.Semaphore(5)
_hook_client: Optional[httpx.AsyncClient] = None
_bg_tasks: set = set()
_last_run = float("-inf")
_last_cleanup = float("-inf")


# ───────────────────────── Discord ─────────────────────────

def is_valid_webhook(url: Optional[str]) -> bool:
    """Принимаем только настоящие вебхуки Discord (защита от SSRF в произвольные URL)."""
    return bool(url) and url.startswith(WEBHOOK_PREFIXES) and len(url) < 300


def _get_hook_client() -> httpx.AsyncClient:
    global _hook_client
    if _hook_client is None:
        _hook_client = httpx.AsyncClient(timeout=10, headers={"User-Agent": "GameRadar/1.0"})
    return _hook_client


async def shutdown() -> None:
    """Вызывать при остановке приложения."""
    global _hook_client
    if _hook_client is not None:
        await _hook_client.aclose()
        _hook_client = None
    await roblox.aclose()


async def _post_webhook(url: str, embeds: list[dict]) -> bool:
    payload = {"username": "GameRadar", "embeds": embeds[:10]}
    client = _get_hook_client()
    async with _hook_sem:
        for attempt in range(2):
            try:
                r = await client.post(url, json=payload)
            except httpx.HTTPError as e:
                log.warning("webhook network error: %s", e.__class__.__name__)
                return False
            if r.status_code in (200, 204):
                return True
            if r.status_code == 429 and attempt == 0:
                try:
                    wait = float(r.json().get("retry_after", 1))
                except Exception:
                    wait = 1.0
                await asyncio.sleep(min(max(wait, 0.5), 5.0))
                continue
            log.warning("webhook rejected: HTTP %s", r.status_code)  # 401/404 = вебхук удалён
            return False
    return False


async def send_test_message(url: str) -> bool:
    """Для кнопки «Проверить вебхук» в настройках."""
    if not is_valid_webhook(url):
        return False
    embed = {
        "title": "✅ GameRadar подключён / connected",
        "description": "Алерты об обновлениях, смене иконки/названия и скачках онлайна будут приходить сюда.\n"
                       "Update, branding and CCU-spike alerts will be delivered here.",
        "color": COLORS["test"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return await _post_webhook(url, [embed])


def _trim(s, n: int = 200) -> str:
    s = str(s or "—")
    return s if len(s) <= n else s[: n - 1] + "…"


def _game_url(game: dict) -> Optional[str]:
    pid = game.get("root_place_id")
    return f"https://www.roblox.com/games/{pid}" if pid else None


def _base_embed(game: dict, tag: str, title: str, color: int) -> dict:
    e = {
        "title": title,
        "description": f"**{_trim(game.get('name') or game['universe_id'], 100)}**",
        "color": color,
        "footer": {"text": f"{TAG_LABELS.get(tag, tag)} • GameRadar"},
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    url = _game_url(game)
    if url:
        e["url"] = url
    return e


def _embeds_for(sub: dict, game: dict, events: list[dict]) -> list[dict]:
    """Собирает embed-ы под настройки конкретного кабинета."""
    tag = sub.get("tag") or "competitor"
    out: list[dict] = []

    if sub["alert_update"]:
        for ev in events:
            if ev["kind"] == "update":
                ts = int(ev["dt"].timestamp())
                e = _base_embed(game, tag, "🛠 Обновление игры / Game updated", COLORS["update"])
                if game.get("icon_url"):
                    e["thumbnail"] = {"url": game["icon_url"]}
                e["fields"] = [
                    {"name": "Дата обновления / Updated", "value": f"<t:{ts}:F> (<t:{ts}:R>)", "inline": False},
                    {"name": "Онлайн сейчас / CCU now", "value": f"{int(game.get('playing') or 0):,}", "inline": True},
                ]
                out.append(e)

    if sub["alert_brand"]:
        brand = [ev for ev in events if ev["kind"] in ("name", "icon")]
        if brand:
            e = _base_embed(game, tag, "🎨 Смена оформления / Branding changed", COLORS["brand"])
            fields = []
            for ev in brand:
                if ev["kind"] == "name":
                    fields.append({"name": "Название / Name",
                                   "value": f"{_trim(ev['old'], 100)} → **{_trim(ev['new'], 100)}**",
                                   "inline": False})
                else:
                    fields.append({"name": "Иконка / Icon",
                                   "value": "Старая: справа вверху • Новая: внизу\nOld: top-right • New: below",
                                   "inline": False})
                    e["thumbnail"] = {"url": ev["old"]}
                    e["image"] = {"url": ev["new"]}
            e["fields"] = fields
            out.append(e)

    if sub["alert_spike"]:
        for ev in events:
            if ev["kind"] == "spike" and ev["pct"] >= sub["spike_pct"]:
                e = _base_embed(game, tag, "📈 Скачок онлайна / CCU spike", COLORS["spike"])
                if game.get("icon_url"):
                    e["thumbnail"] = {"url": game["icon_url"]}
                e["fields"] = [
                    {"name": f"Было (~{SPIKE_WINDOW_MIN} мин) / Before", "value": f"{ev['ref']:,}", "inline": True},
                    {"name": "Стало / Now", "value": f"{ev['cur']:,}", "inline": True},
                    {"name": "Рост / Growth", "value": f"**+{ev['pct']:.0f}%**", "inline": True},
                ]
                out.append(e)
    return out


async def _dispatch(game: dict, subs: list[dict], events: list[dict]) -> tuple[int, int]:
    jobs = []
    for s in subs:
        if not is_valid_webhook(s.get("discord_webhook")):
            continue
        embeds = _embeds_for(s, game, events)
        if embeds:
            jobs.append(_post_webhook(s["discord_webhook"], embeds))
    if not jobs:
        return 0, 0
    results = await asyncio.gather(*jobs, return_exceptions=True)
    ok = sum(1 for r in results if r is True)
    return ok, len(results) - ok


# ───────────────────────── детект событий ─────────────────────────

async def _handle_game(uid: int, old: Optional[dict], new: dict, now: datetime) -> dict:
    """Сравнивает старое и новое состояние, пишет события, шлёт алерты."""
    stat = {"events": 0, "sent": 0, "failed": 0}
    if not old:
        return stat  # первый раз видим игру: сравнивать не с чем

    game = {**old, **{k: v for k, v in new.items() if v is not None}}
    events: list[dict] = []

    # 1) обновление игры
    ou, nu = old.get("roblox_updated"), new.get("roblox_updated")
    if ou and nu and nu > ou:
        events.append({"kind": "update", "old": ou.isoformat(), "new": nu.isoformat(), "dt": nu})

    # 2) смена названия
    on, nn = old.get("name"), new.get("name")
    if on and nn and on != nn:
        events.append({"kind": "name", "old": on, "new": nn})

    # 3) смена иконки (по хешу картинки)
    oi, ni = old.get("icon_url"), new.get("icon_url")
    if oi and ni and roblox.icon_key(oi) != roblox.icon_key(ni):
        events.append({"kind": "icon", "old": oi, "new": ni})

    # 4) скачок онлайна
    cur = int(new.get("playing") or 0)
    pct: Optional[float] = None
    ref: Optional[int] = None
    last_checked = old.get("last_checked")
    continuous = last_checked is not None and (now - last_checked) <= timedelta(minutes=SPIKE_MAX_GAP_MIN)
    if continuous and cur >= SPIKE_MIN_BASE:
        ref = await db.get_ccu_ago(uid, SPIKE_WINDOW_MIN)
        if ref and ref >= SPIKE_MIN_BASE and cur > ref:
            pct = (cur - ref) * 100.0 / ref

    subs: Optional[list[dict]] = None
    if events or (pct is not None and pct >= 5):  # 5% = минимально возможный порог в настройках
        subs = await db.get_subscribers(uid)

    if pct is not None and subs is not None:
        thresholds = [s["spike_pct"] for s in subs if s["alert_spike"]]
        event_threshold = min(thresholds) if thresholds else DEFAULT_SPIKE_PCT
        if pct >= event_threshold:
            since = await db.minutes_since_event(uid, "spike")
            if since is None or since >= SPIKE_COOLDOWN_MIN:
                events.append({"kind": "spike", "old": str(ref), "new": str(cur),
                               "ref": ref, "cur": cur, "pct": pct})

    if not events:
        return stat

    # сначала фиксируем события в БД, чтобы сбой Discord не вызвал повторных алертов
    for ev in events:
        await db.add_event(uid, ev["kind"], ev.get("old"), ev.get("new"))
    stat["events"] = len(events)

    if subs:
        ok, failed = await _dispatch(game, subs, events)
        stat["sent"], stat["failed"] = ok, failed
    return stat


# ───────────────────────── основной сбор ─────────────────────────

async def _collect() -> dict:
    t0 = time.monotonic()
    now = datetime.now(timezone.utc)
    stats = {"status": "ok", "targets": 0, "fetched": 0, "missing": 0,
             "events": 0, "alerts_sent": 0, "alerts_failed": 0}

    targets = await db.get_collect_targets()
    stats["targets"] = len(targets)

    if targets:
        old_map = await db.get_games_map(targets)
        fresh = await roblox.fetch_all(targets)
        stats["fetched"] = len(fresh)
        stats["missing"] = len(targets) - len(fresh)

        if not fresh:
            stats["status"] = "roblox_unavailable"
        else:
            # недополученные голоса не затираем нулями: берём прошлые значения
            for uid, new in fresh.items():
                old = old_map.get(uid)
                if new.get("likes") is None:
                    new["likes"] = (old or {}).get("likes", 0)
                    new["dislikes"] = (old or {}).get("dislikes", 0)

            # данные сохраняем в первую очередь
            await db.upsert_games(list(fresh.values()))
            await db.save_snapshots(list(fresh.values()))

            # события: параллельно, но бережно к пулу соединений
            sem = asyncio.Semaphore(4)

            async def work(uid: int, new: dict) -> dict:
                async with sem:
                    try:
                        return await _handle_game(uid, old_map.get(uid), new, now)
                    except Exception:
                        log.exception("event handling failed for %s", uid)
                        return {"events": 0, "sent": 0, "failed": 0}

            results = await asyncio.gather(*(work(u, n) for u, n in fresh.items()))
            for r in results:
                stats["events"] += r["events"]
                stats["alerts_sent"] += r["sent"]
                stats["alerts_failed"] += r["failed"]

    await _maybe_cleanup(stats)
    stats["duration_sec"] = round(time.monotonic() - t0, 1)
    return stats


async def _maybe_cleanup(stats: dict) -> None:
    global _last_cleanup
    if time.monotonic() - _last_cleanup < CLEANUP_EVERY_SEC:
        return
    try:
        stats["cleanup"] = await db.cleanup()
        _last_cleanup = time.monotonic()
    except Exception:
        log.exception("cleanup failed")


async def run_collect(force: bool = False) -> dict:
    """
    Один цикл сбора. Безопасно вызывать из нескольких мест (cron + фоновый цикл):
    параллельный запуск и слишком частые вызовы игнорируются.
    """
    global _last_run
    if _lock.locked():
        return {"status": "busy"}
    async with _lock:
        if not force and time.monotonic() - _last_run < MIN_INTERVAL_SEC:
            return {"status": "skipped", "reason": "too_soon"}
        try:
            stats = await _collect()
        finally:
            _last_run = time.monotonic()
    log.info("collect done: %s", stats)
    return stats


async def _safe_run(force: bool) -> None:
    try:
        await run_collect(force)
    except Exception:
        log.exception("collect crashed")


def trigger_collect(force: bool = False) -> str:
    """
    Запускает сбор в фоне и сразу возвращает 'started' / 'busy'.
    Нужно для /cron/collect: у cron-job.org жёсткий таймаут ответа (~30 с),
    а сбор может идти дольше.
    """
    if _lock.locked():
        return "busy"
    task = asyncio.create_task(_safe_run(force))
    _bg_tasks.add(task)  # держим ссылку, чтобы задачу не съел сборщик мусора
    task.add_done_callback(_bg_tasks.discard)
    return "started"


async def background_loop() -> None:
    """Фоновый цикл на случай, когда сервис не спит. Запускается из lifespan в main.py."""
    await asyncio.sleep(30)  # даём приложению подняться
    while True:
        try:
            await run_collect()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("background collect failed")
        await asyncio.sleep(COLLECT_INTERVAL_MIN * 60)
