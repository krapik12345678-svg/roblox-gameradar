"""
db.py: слой работы с PostgreSQL (Supabase) для GameRadar.

ENV:
  DATABASE_URL  строка подключения Supabase. Бери Session/Transaction pooler
                (IPv4), а не Direct connection: прямой хост на free-плане IPv6-only.
  DB_POOL_MAX   размер пула (по умолчанию 5; free-лимит соединений мал)
  DB_SSL        "0" чтобы отключить SSL (только для локальной БД)
"""
import os
import secrets
from datetime import datetime
from typing import Optional

import asyncpg

_pool: Optional[asyncpg.Pool] = None

# Алфавит без похожих символов (нет 0/O, 1/I)
KEY_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
VALID_TAGS = ("mine", "competitor", "idea")

SCHEMA = """
CREATE TABLE IF NOT EXISTS access_keys (
    id              SERIAL PRIMARY KEY,
    code            TEXT UNIQUE NOT NULL,
    note            TEXT NOT NULL DEFAULT '',
    max_games       INT  NOT NULL DEFAULT 25,
    duration_days   INT,
    expires_at      TIMESTAMPTZ,
    activated_at    TIMESTAMPTZ,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    discord_webhook TEXT,
    alert_update    BOOLEAN NOT NULL DEFAULT TRUE,
    alert_brand     BOOLEAN NOT NULL DEFAULT TRUE,
    alert_spike     BOOLEAN NOT NULL DEFAULT TRUE,
    spike_pct       INT NOT NULL DEFAULT 30,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS games (
    universe_id     BIGINT PRIMARY KEY,
    root_place_id   BIGINT,
    name            TEXT,
    icon_url        TEXT,
    creator_name    TEXT,
    playing         INT    NOT NULL DEFAULT 0,
    visits          BIGINT NOT NULL DEFAULT 0,
    favorites       BIGINT NOT NULL DEFAULT 0,
    likes           INT    NOT NULL DEFAULT 0,
    dislikes        INT    NOT NULL DEFAULT 0,
    roblox_updated  TIMESTAMPTZ,
    last_checked    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS tracked_games (
    id          SERIAL PRIMARY KEY,
    key_id      INT    NOT NULL REFERENCES access_keys(id) ON DELETE CASCADE,
    universe_id BIGINT NOT NULL REFERENCES games(universe_id) ON DELETE CASCADE,
    tag         TEXT   NOT NULL DEFAULT 'competitor'
                CHECK (tag IN ('mine','competitor','idea')),
    added_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (key_id, universe_id)
);
CREATE INDEX IF NOT EXISTS idx_tracked_universe ON tracked_games(universe_id);

CREATE TABLE IF NOT EXISTS snapshots (
    id          BIGSERIAL PRIMARY KEY,
    universe_id BIGINT NOT NULL REFERENCES games(universe_id) ON DELETE CASCADE,
    ts          TIMESTAMPTZ NOT NULL DEFAULT now(),
    playing     INT    NOT NULL DEFAULT 0,
    visits      BIGINT NOT NULL DEFAULT 0,
    favorites   BIGINT NOT NULL DEFAULT 0,
    likes       INT    NOT NULL DEFAULT 0,
    dislikes    INT    NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_snap_universe_ts ON snapshots(universe_id, ts DESC);

CREATE TABLE IF NOT EXISTS game_events (
    id          BIGSERIAL PRIMARY KEY,
    universe_id BIGINT NOT NULL REFERENCES games(universe_id) ON DELETE CASCADE,
    kind        TEXT   NOT NULL,   -- update | icon | name | spike
    old_value   TEXT,
    new_value   TEXT,
    ts          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_events_universe_ts ON game_events(universe_id, ts DESC);
"""

_ACTIVE_KEY_SQL = "k.is_active AND (k.expires_at IS NULL OR k.expires_at > now())"


# ───────────────────────── пул и схема ─────────────────────────

async def init_pool() -> None:
    global _pool
    if _pool is not None:
        return
    ssl = None if os.getenv("DB_SSL", "1") == "0" else "require"
    _pool = await asyncpg.create_pool(
        dsn=os.environ["DATABASE_URL"],
        min_size=1,
        max_size=int(os.getenv("DB_POOL_MAX", "5")),
        ssl=ssl,
        statement_cache_size=0,                 # обязательно для pgbouncer (pooler Supabase)
        max_inactive_connection_lifetime=240,   # не держим «мёртвые» коннекты
        command_timeout=30,
    )


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


def pool() -> asyncpg.Pool:
    if _pool is None:
        raise RuntimeError("DB pool is not initialized")
    return _pool


async def init_schema() -> None:
    async with pool().acquire() as c:
        await c.execute(SCHEMA)


def _d(row) -> Optional[dict]:
    return dict(row) if row is not None else None


# ───────────────────────── ключи доступа ─────────────────────────

def normalize_key(raw: str) -> str:
    return (raw or "").strip().upper()


def _gen_code() -> str:
    part = lambda: "".join(secrets.choice(KEY_ALPHABET) for _ in range(4))
    return f"GR-{part()}-{part()}"


async def create_keys(count: int = 1, max_games: int = 25,
                      duration_days: Optional[int] = None, note: str = "") -> list[str]:
    """Генерирует count уникальных ключей GR-XXXX-XXXX. Возвращает список кодов."""
    count = max(1, min(count, 100))
    created: list[str] = []
    async with pool().acquire() as c:
        while len(created) < count:
            code = _gen_code()
            row = await c.fetchrow(
                """INSERT INTO access_keys (code, max_games, duration_days, note)
                   VALUES ($1, $2, $3, $4)
                   ON CONFLICT (code) DO NOTHING RETURNING code""",
                code, max_games, duration_days, note[:200],
            )
            if row:
                created.append(row["code"])
    return created


async def list_keys() -> list[dict]:
    rows = await pool().fetch(
        """SELECT k.id, k.code, k.note, k.max_games, k.duration_days, k.expires_at,
                  k.activated_at, k.is_active, k.created_at,
                  (SELECT count(*) FROM tracked_games t WHERE t.key_id = k.id) AS games_count
           FROM access_keys k ORDER BY k.id DESC LIMIT 500"""
    )
    return [dict(r) for r in rows]


async def set_key_active(key_id: int, active: bool) -> None:
    await pool().execute("UPDATE access_keys SET is_active=$2 WHERE id=$1", key_id, active)


async def delete_key(key_id: int) -> None:
    await pool().execute("DELETE FROM access_keys WHERE id=$1", key_id)


async def login_with_key(raw_code: str) -> Optional[dict]:
    """
    Проверяет ключ. При первом входе активирует его (и ставит expires_at,
    если задан duration_days). Возвращает кабинет или None (неверный/истёкший/отключённый).
    """
    code = normalize_key(raw_code)
    async with pool().acquire() as c:
        async with c.transaction():
            k = await c.fetchrow("SELECT * FROM access_keys WHERE code=$1 FOR UPDATE", code)
            if not k or not k["is_active"]:
                return None
            if k["activated_at"] is None:
                await c.execute(
                    """UPDATE access_keys
                       SET activated_at = now(),
                           expires_at = CASE WHEN duration_days IS NOT NULL
                                        THEN now() + make_interval(days => duration_days)
                                        ELSE expires_at END
                       WHERE id=$1""",
                    k["id"],
                )
                k = await c.fetchrow("SELECT * FROM access_keys WHERE id=$1", k["id"])
            if k["expires_at"] is not None and k["expires_at"] <= datetime.now(k["expires_at"].tzinfo):
                return None
            return dict(k)


async def get_key_by_id(key_id: int) -> Optional[dict]:
    """Для проверки сессии на каждом запросе (учитывает отключение/истечение)."""
    row = await pool().fetchrow(
        f"SELECT k.* FROM access_keys k WHERE k.id=$1 AND {_ACTIVE_KEY_SQL}", key_id
    )
    return _d(row)


async def update_settings(key_id: int, webhook: Optional[str], alert_update: bool,
                          alert_brand: bool, alert_spike: bool, spike_pct: int) -> None:
    await pool().execute(
        """UPDATE access_keys
           SET discord_webhook=$2, alert_update=$3, alert_brand=$4,
               alert_spike=$5, spike_pct=$6
           WHERE id=$1""",
        key_id, (webhook or None), alert_update, alert_brand, alert_spike,
        max(5, min(spike_pct, 500)),
    )


# ───────────────────────── игры ─────────────────────────

async def upsert_games(games: list[dict]) -> None:
    """
    games: [{universe_id, root_place_id, name, icon_url, creator_name,
             playing, visits, favorites, likes, dislikes, roblox_updated(datetime|None)}]
    icon_url/name не затираются пустыми значениями.
    """
    if not games:
        return
    args = [
        (g["universe_id"], g.get("root_place_id"), g.get("name"), g.get("icon_url"),
         g.get("creator_name"), int(g.get("playing") or 0), int(g.get("visits") or 0),
         int(g.get("favorites") or 0), int(g.get("likes") or 0), int(g.get("dislikes") or 0),
         g.get("roblox_updated"))
        for g in games
    ]
    async with pool().acquire() as c:
        await c.executemany(
            """INSERT INTO games (universe_id, root_place_id, name, icon_url, creator_name,
                                  playing, visits, favorites, likes, dislikes,
                                  roblox_updated, last_checked)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11, now())
               ON CONFLICT (universe_id) DO UPDATE SET
                   root_place_id  = COALESCE(EXCLUDED.root_place_id, games.root_place_id),
                   name           = COALESCE(EXCLUDED.name, games.name),
                   icon_url       = COALESCE(EXCLUDED.icon_url, games.icon_url),
                   creator_name   = COALESCE(EXCLUDED.creator_name, games.creator_name),
                   playing        = EXCLUDED.playing,
                   visits         = EXCLUDED.visits,
                   favorites      = EXCLUDED.favorites,
                   likes          = EXCLUDED.likes,
                   dislikes       = EXCLUDED.dislikes,
                   roblox_updated = COALESCE(EXCLUDED.roblox_updated, games.roblox_updated),
                   last_checked   = now()""",
            args,
        )


async def get_games_map(universe_ids: list[int]) -> dict[int, dict]:
    """Текущее (прошлое) состояние игр: нужно коллектору для сравнения до upsert."""
    if not universe_ids:
        return {}
    rows = await pool().fetch(
        "SELECT * FROM games WHERE universe_id = ANY($1::bigint[])", universe_ids
    )
    return {r["universe_id"]: dict(r) for r in rows}


async def get_game(universe_id: int) -> Optional[dict]:
    return _d(await pool().fetchrow("SELECT * FROM games WHERE universe_id=$1", universe_id))


# ───────────────────────── отслеживание ─────────────────────────

async def add_tracked(key_id: int, universe_id: int, tag: str, max_games: int) -> str:
    """Возвращает: 'ok' | 'exists' | 'limit'. Лимит проверяется под блокировкой ключа."""
    tag = tag if tag in VALID_TAGS else "competitor"
    async with pool().acquire() as c:
        async with c.transaction():
            await c.fetchval("SELECT id FROM access_keys WHERE id=$1 FOR UPDATE", key_id)
            if await c.fetchval(
                "SELECT 1 FROM tracked_games WHERE key_id=$1 AND universe_id=$2",
                key_id, universe_id,
            ):
                return "exists"
            cnt = await c.fetchval("SELECT count(*) FROM tracked_games WHERE key_id=$1", key_id)
            if cnt >= max_games:
                return "limit"
            await c.execute(
                "INSERT INTO tracked_games (key_id, universe_id, tag) VALUES ($1,$2,$3)",
                key_id, universe_id, tag,
            )
            return "ok"


async def remove_tracked(key_id: int, universe_id: int) -> bool:
    res = await pool().execute(
        "DELETE FROM tracked_games WHERE key_id=$1 AND universe_id=$2", key_id, universe_id
    )
    return res.endswith("1")


async def set_tag(key_id: int, universe_id: int, tag: str) -> bool:
    if tag not in VALID_TAGS:
        return False
    res = await pool().execute(
        "UPDATE tracked_games SET tag=$3 WHERE key_id=$1 AND universe_id=$2",
        key_id, universe_id, tag,
    )
    return res.endswith("1")


async def get_dashboard(key_id: int) -> list[dict]:
    rows = await pool().fetch(
        """SELECT g.universe_id, t.tag, t.added_at, g.root_place_id, g.name, g.icon_url,
                  g.creator_name, g.playing, g.visits, g.favorites, g.likes, g.dislikes,
                  g.roblox_updated, g.last_checked,
                  CASE WHEN g.likes + g.dislikes > 0
                       THEN round(100.0 * g.likes / (g.likes + g.dislikes), 1)::float
                  END AS like_pct,
                  (SELECT max(s.playing) FROM snapshots s
                    WHERE s.universe_id = g.universe_id
                      AND s.ts > now() - interval '24 hours') AS peak_24h
           FROM tracked_games t
           JOIN games g ON g.universe_id = t.universe_id
           WHERE t.key_id = $1
           ORDER BY t.added_at DESC""",
        key_id,
    )
    return [dict(r) for r in rows]


async def get_tracked_game(key_id: int, universe_id: int) -> Optional[dict]:
    """Игра + тег, только если она в кабинете (защита страницы /game/{id})."""
    row = await pool().fetchrow(
        """SELECT g.*, t.tag,
                  CASE WHEN g.likes + g.dislikes > 0
                       THEN round(100.0 * g.likes / (g.likes + g.dislikes), 1)::float
                  END AS like_pct
           FROM tracked_games t JOIN games g ON g.universe_id = t.universe_id
           WHERE t.key_id=$1 AND t.universe_id=$2""",
        key_id, universe_id,
    )
    return _d(row)


# ───────────────────────── сбор данных ─────────────────────────

async def get_collect_targets() -> list[int]:
    """Все universe_id, за которыми следит хотя бы один активный кабинет."""
    rows = await pool().fetch(
        f"""SELECT DISTINCT t.universe_id
            FROM tracked_games t JOIN access_keys k ON k.id = t.key_id
            WHERE {_ACTIVE_KEY_SQL}"""
    )
    return [r["universe_id"] for r in rows]


async def get_subscribers(universe_id: int) -> list[dict]:
    """Кабинеты с Discord-вебхуком, следящие за игрой (для рассылки алертов)."""
    rows = await pool().fetch(
        f"""SELECT k.id, k.discord_webhook, k.alert_update, k.alert_brand,
                   k.alert_spike, k.spike_pct, t.tag
            FROM tracked_games t JOIN access_keys k ON k.id = t.key_id
            WHERE t.universe_id = $1 AND {_ACTIVE_KEY_SQL}
              AND k.discord_webhook IS NOT NULL AND k.discord_webhook <> ''""",
        universe_id,
    )
    return [dict(r) for r in rows]


async def save_snapshots(rows: list[dict]) -> None:
    if not rows:
        return
    await pool().executemany(
        """INSERT INTO snapshots (universe_id, playing, visits, favorites, likes, dislikes)
           VALUES ($1,$2,$3,$4,$5,$6)""",
        [(r["universe_id"], int(r.get("playing") or 0), int(r.get("visits") or 0),
          int(r.get("favorites") or 0), int(r.get("likes") or 0), int(r.get("dislikes") or 0))
         for r in rows],
    )


async def add_event(universe_id: int, kind: str,
                    old: Optional[str] = None, new: Optional[str] = None) -> None:
    await pool().execute(
        "INSERT INTO game_events (universe_id, kind, old_value, new_value) VALUES ($1,$2,$3,$4)",
        universe_id, kind, (old or "")[:500], (new or "")[:500],
    )


async def minutes_since_event(universe_id: int, kind: str) -> Optional[float]:
    """Сколько минут прошло с последнего события данного типа (кулдаун спайк-алертов)."""
    return await pool().fetchval(
        """SELECT extract(epoch FROM (now() - max(ts))) / 60.0
           FROM game_events WHERE universe_id=$1 AND kind=$2""",
        universe_id, kind,
    )


async def get_ccu_ago(universe_id: int, minutes: int = 60) -> Optional[int]:
    """CCU примерно `minutes` минут назад (ближайший снимок не новее этого момента)."""
    return await pool().fetchval(
        """SELECT playing FROM snapshots
           WHERE universe_id=$1 AND ts <= now() - make_interval(mins => $2::int)
           ORDER BY ts DESC LIMIT 1""",
        universe_id, minutes,
    )


# ───────────────────────── история для графиков ─────────────────────────

async def get_history(universe_id: int, hours: int = 24) -> list[dict]:
    """
    ≤48ч: сырые точки. ≤8д: агрегат по 60 мин. Иначе: по 180 мин.
    Поля: t, playing (среднее), peak (максимум), visits, favorites.
    """
    hours = max(1, min(hours, 24 * 30))
    if hours <= 48:
        rows = await pool().fetch(
            """SELECT ts AS t, playing, playing AS peak, visits, favorites
               FROM snapshots
               WHERE universe_id=$1 AND ts > now() - make_interval(hours => $2::int)
               ORDER BY ts""",
            universe_id, hours,
        )
    else:
        bucket = 60 if hours <= 24 * 8 else 180
        rows = await pool().fetch(
            """SELECT date_bin(make_interval(mins => $3::int), ts,
                               TIMESTAMPTZ '2000-01-01') AS t,
                      round(avg(playing))::int AS playing,
                      max(playing) AS peak,
                      max(visits) AS visits,
                      max(favorites) AS favorites
               FROM snapshots
               WHERE universe_id=$1 AND ts > now() - make_interval(hours => $2::int)
               GROUP BY 1 ORDER BY 1""",
            universe_id, hours, bucket,
        )
    return [dict(r) for r in rows]


async def get_events(universe_id: int, days: int = 30) -> list[dict]:
    rows = await pool().fetch(
        """SELECT kind, old_value, new_value, ts FROM game_events
           WHERE universe_id=$1 AND ts > now() - make_interval(days => $2::int)
           ORDER BY ts DESC LIMIT 100""",
        universe_id, max(1, min(days, 90)),
    )
    return [dict(r) for r in rows]


# ───────────────────────── обслуживание ─────────────────────────

async def cleanup() -> dict:
    """Снимки >30 дней, события >90 дней, «осиротевшие» игры (никто не следит >1 дня)."""
    out = {}
    async with pool().acquire() as c:
        r = await c.execute("DELETE FROM snapshots WHERE ts < now() - interval '30 days'")
        out["snapshots"] = int(r.split()[-1])
        r = await c.execute("DELETE FROM game_events WHERE ts < now() - interval '90 days'")
        out["events"] = int(r.split()[-1])
        r = await c.execute(
            """DELETE FROM games g
               WHERE g.created_at < now() - interval '1 day'
                 AND NOT EXISTS (SELECT 1 FROM tracked_games t WHERE t.universe_id = g.universe_id)"""
        )
        out["orphan_games"] = int(r.split()[-1])
    return out


async def admin_stats() -> dict:
    row = await pool().fetchrow(
        """SELECT (SELECT count(*) FROM access_keys)  AS keys,
                  (SELECT count(*) FROM games)        AS games,
                  (SELECT count(*) FROM snapshots)    AS snapshots,
                  pg_size_pretty(pg_database_size(current_database())) AS db_size"""
    )
    return dict(row)
