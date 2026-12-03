"""
roblox.py: клиент публичных API Roblox для GameRadar.

Основной хост (roproxy.com) и резерв (roblox.com) берутся из ENV:
  ROBLOX_HOSTS        "roproxy.com,roblox.com" (порядок = приоритет)
  ROBLOX_TIMEOUT      таймаут одного запроса, сек (по умолчанию 10)
  ROBLOX_CONCURRENCY  макс. одновременных запросов (по умолчанию 3)

Используемые эндпоинты (проверь их вручную в браузере перед запуском):
  games.{host}/v1/games?universeIds=...            данные игр
  games.{host}/v1/games/votes?universeIds=...      лайки/дизлайки
  thumbnails.{host}/v1/games/icons?universeIds=... иконки
  apis.{host}/universes/v1/places/{placeId}/universe  place -> universe
"""
import asyncio
import logging
import os
import re
from datetime import datetime, timezone
from typing import Iterable, Optional

import httpx

log = logging.getLogger("gameradar.roblox")

HOSTS = [h.strip() for h in os.getenv("ROBLOX_HOSTS", "roproxy.com,roblox.com").split(",") if h.strip()]
TIMEOUT = float(os.getenv("ROBLOX_TIMEOUT", "10"))
CONCURRENCY = int(os.getenv("ROBLOX_CONCURRENCY", "3"))

BATCH = 50               # universe ID на один запрос
ATTEMPTS_PER_HOST = 2
MAX_429_WAIT = 8.0       # дольше ждать не будем: переключаемся на резервный хост
PAUSE_BETWEEN_CHUNKS = 0.3


# ───────────────────────── исключения ─────────────────────────

class RobloxError(Exception):
    pass


class RobloxUnavailable(RobloxError):
    """Все хосты недоступны / вернули ошибку / лимит запросов."""


class RobloxNotFound(RobloxError):
    """Ресурс не существует (404/400): повторять и переключать хост бессмысленно."""


class InvalidInput(ValueError):
    """Из введённого текста не удалось получить Place ID."""


# ───────────────────────── HTTP-клиент ─────────────────────────

_client: Optional[httpx.AsyncClient] = None
_sem: Optional[asyncio.Semaphore] = None


def _get_client() -> httpx.AsyncClient:
    global _client
    if _client is None:
        _client = httpx.AsyncClient(
            timeout=TIMEOUT,
            headers={"User-Agent": "GameRadar/1.0", "Accept": "application/json"},
            follow_redirects=True,
            limits=httpx.Limits(max_connections=10, max_keepalive_connections=5),
        )
    return _client


def _get_sem() -> asyncio.Semaphore:
    global _sem
    if _sem is None:
        _sem = asyncio.Semaphore(CONCURRENCY)
    return _sem


async def aclose() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None


def _retry_after(r: httpx.Response, default: float) -> float:
    try:
        return max(0.5, float(r.headers.get("retry-after", default)))
    except (TypeError, ValueError):
        return default


async def _get_json(sub: str, path: str, params: Optional[dict] = None):
    """
    GET https://{sub}.{host}{path} с перебором хостов.
    200 -> json; 400/404 -> RobloxNotFound; иначе после всех попыток -> RobloxUnavailable.
    """
    client = _get_client()
    async with _get_sem():  # семафор держим и на время backoff: общий «тормоз» при 429
        for host in HOSTS:
            url = f"https://{sub}.{host}{path}"
            for attempt in range(ATTEMPTS_PER_HOST):
                try:
                    r = await client.get(url, params=params)
                except httpx.HTTPError as e:
                    log.warning("network error %s: %s", url, e.__class__.__name__)
                    await asyncio.sleep(0.5 * (attempt + 1))
                    continue

                if r.status_code == 200:
                    try:
                        return r.json()
                    except ValueError:
                        log.warning("bad json from %s", url)
                        break
                if r.status_code in (400, 404):
                    raise RobloxNotFound(f"{r.status_code} {url}")
                if r.status_code == 429:
                    wait = _retry_after(r, 2.0 * (attempt + 1))
                    log.warning("429 from %s, retry-after=%.1fs", url, wait)
                    if wait > MAX_429_WAIT:
                        break  # на следующий хост
                    await asyncio.sleep(wait)
                    continue
                if r.status_code >= 500:
                    log.warning("%s from %s", r.status_code, url)
                    await asyncio.sleep(0.5 * (attempt + 1))
                    continue
                log.warning("unexpected %s from %s", r.status_code, url)
                break  # 403 и т.п.: повторять нет смысла, пробуем другой хост
    raise RobloxUnavailable(f"{sub}{path}")


async def _safe_json(sub: str, path: str, params: Optional[dict] = None):
    """Как _get_json, но вместо исключения возвращает None (для необязательных данных)."""
    try:
        return await _get_json(sub, path, params)
    except RobloxError as e:
        log.warning("request failed: %s (%s)", path, e.__class__.__name__)
        return None


# ───────────────────────── парсинг ввода ─────────────────────────

_PLACE_IN_PATH = re.compile(r"(?:roblox|roproxy)\.com/(?:[a-z]{2}(?:-[a-z]{2})?/)?games/(\d{1,15})", re.I)
_PLACE_IN_QUERY = re.compile(r"[?&]placeid=(\d{1,15})", re.I)


def parse_game_input(text: str) -> Optional[int]:
    """
    Достаёт Place ID из:
      https://www.roblox.com/games/920587237/Adopt-Me
      https://www.roblox.com/ru/games/920587237
      https://www.roblox.com/games/start?placeId=920587237
      920587237
    """
    s = (text or "").strip()
    if not s:
        return None
    if s.isdigit() and len(s) <= 15:
        return int(s) or None
    m = _PLACE_IN_PATH.search(s) or _PLACE_IN_QUERY.search(s)
    return int(m.group(1)) if m else None


def _parse_dt(value) -> Optional[datetime]:
    """'2024-05-01T12:34:56.1234567Z' -> aware datetime (UTC). Дробную часть режем до 6 знаков."""
    if not value or not isinstance(value, str):
        return None
    s = value.strip().replace("Z", "+00:00")
    s = re.sub(r"(\.\d{6})\d+", r"\1", s)
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


_ICON_HASH = re.compile(r"rbxcdn\.com/([^/]+)/")


def icon_key(url: Optional[str]) -> Optional[str]:
    """Стабильный ключ иконки (хеш из CDN-ссылки) для сравнения «сменилась / нет»."""
    if not url:
        return None
    m = _ICON_HASH.search(url)
    key = m.group(1) if m else url.split("?")[0]
    return re.sub(r"^\d+DAY-", "", key)


def _chunks(seq: list, n: int) -> Iterable[list]:
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


# ───────────────────────── публичные функции ─────────────────────────

async def place_to_universe(place_id: int) -> Optional[int]:
    """
    Place ID -> Universe ID.
    Бросает RobloxNotFound (плейса нет) или RobloxUnavailable (Roblox/прокси недоступны).
    """
    data = await _get_json("apis", f"/universes/v1/places/{int(place_id)}/universe")
    uid = data.get("universeId") if isinstance(data, dict) else None
    return int(uid) if uid else None


async def fetch_all(universe_ids: Iterable[int]) -> dict[int, dict]:
    """
    Данные + голоса + иконки для списка игр пачками по BATCH.
    Возвращает {universe_id: запись}. Игры, которых нет в ответе Roblox
    (удалены/приватны), в результат не попадают.

    Запись: universe_id, root_place_id, name, creator_name, playing, visits,
            favorites, roblox_updated, и:
            likes/dislikes -> None, если голоса получить не удалось
            icon_url       -> None, если иконка недоступна/не готова
    """
    ids = list(dict.fromkeys(int(i) for i in universe_ids))
    result: dict[int, dict] = {}

    for n, chunk in enumerate(_chunks(ids, BATCH)):
        if n:
            await asyncio.sleep(PAUSE_BETWEEN_CHUNKS)
        params = {"universeIds": ",".join(map(str, chunk))}
        games_j, votes_j, icons_j = await asyncio.gather(
            _safe_json("games", "/v1/games", params),
            _safe_json("games", "/v1/games/votes", params),
            _safe_json(
                "thumbnails", "/v1/games/icons",
                {**params, "returnPolicy": "PlaceHolder", "size": "150x150",
                 "format": "Png", "isCircular": "false"},
            ),
        )

        for g in (games_j or {}).get("data", []) or []:
            try:
                uid = int(g["id"])
            except (KeyError, TypeError, ValueError):
                continue
            result[uid] = {
                "universe_id": uid,
                "root_place_id": g.get("rootPlaceId"),
                "name": g.get("name"),
                "creator_name": (g.get("creator") or {}).get("name"),
                "playing": int(g.get("playing") or 0),
                "visits": int(g.get("visits") or 0),
                "favorites": int(g.get("favoritedCount") or 0),
                "roblox_updated": _parse_dt(g.get("updated")),
                "likes": None,
                "dislikes": None,
                "icon_url": None,
            }

        for v in (votes_j or {}).get("data", []) or []:
            rec = result.get(v.get("id"))
            if rec is not None:
                rec["likes"] = int(v.get("upVotes") or 0)
                rec["dislikes"] = int(v.get("downVotes") or 0)

        for ic in (icons_j or {}).get("data", []) or []:
            rec = result.get(ic.get("targetId"))
            if rec is not None and ic.get("state") == "Completed" and ic.get("imageUrl"):
                rec["icon_url"] = ic["imageUrl"]

    return result


async def resolve_game(text: str) -> dict:
    """
    Ссылка или Place ID -> готовая запись игры (для db.upsert_games).
    Исключения: InvalidInput, RobloxNotFound, RobloxUnavailable.
    """
    place_id = parse_game_input(text)
    if not place_id:
        raise InvalidInput("cannot parse place id")
    universe_id = await place_to_universe(place_id)
    if not universe_id:
        raise RobloxNotFound("place has no universe")
    data = await fetch_all([universe_id])
    rec = data.get(universe_id)
    if rec is None:
        # игра есть, но недоступна публично (приватная / удалена)
        raise RobloxNotFound("game is not publicly available")
    return rec# roblox-gameradar
