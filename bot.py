import asyncio
from collections import OrderedDict
import html
import itertools
import logging
import os
import random
import re
import time
import uuid
import aiosqlite
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.filters import Command
from aiogram.types import (
    Message, InlineKeyboardMarkup, InlineKeyboardButton,
    CallbackQuery, InputMediaPhoto, InputMediaVideo,
    ReplyParameters, BufferedInputFile
)
from aiogram.exceptions import TelegramRetryAfter, TelegramForbiddenError, TelegramBadRequest

# Enable ultra-fast Cython event loop on Railway/Linux if installed
try:
    import uvloop
    uvloop.install()
except Exception:
    pass

# ================== LOGGING SETUP ==================
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# ================== CONFIGURATION ==================
BOT_TOKEN="9232710753:AAGnBOF1KOi1IrTKRWuVMkYebJaMMI3UvnA"
DB_FILE = "/data/lobby.db"
ADMIN_ID = "8633391285"
WELCOME_IMAGE = "https://files.catbox.moe/z5a53h.jpg"

NAME_EMOJIS = ["🦊", "🐯", "🐶", "🐼", "🦁", "🐰", "🦄", "🐉", "🦉", "🐙", "🦅", "🐺"]

# ================== LIVE-FIRST RATE LIMIT SETTINGS ==================
USER_COOLDOWN = 5.0          # Normal users: 1 message/album every 5 seconds
VIP_COOLDOWN = 2.0           # VIP users: 1 message/album every 2 seconds
REPORT_COOLDOWN = 30.0       # 1 report every 30 seconds per user
ACTIVE_WINDOW_MINUTES = 30   # Users active in last 30 min get Wave 1 (instant) delivery
ACTIVE_WINDOW_SECONDS = ACTIVE_WINDOW_MINUTES * 60
TARGET_MSG_PER_SEC = 28.0    # Near Telegram max (~30/s), auto-scales down on FloodWait
MIN_MSG_PER_SEC = 14.0       # Lowest speed floor during heavy FloodWait
MAX_CONCURRENT_SENDS = 30    # Global max parallel HTTP requests to Telegram
NUM_LIVE_WORKERS = 2         # Dedicated workers ONLY for currently active users (Wave 1)
ALBUM_COLLECT_DELAY = 0.7    # Smart debounce: resets on each new video/photo in album
MAP_RETENTION_HOURS = 12     # Auto-clean old reply mappings from DB every 30 min
MAX_RAM_MAPPINGS = 80000     # Bounded RAM reply cache (~10 MB max)

LINK_PATTERN = re.compile(
    r"(https?://\S+|www\.\S+|t\.me/\S+|telegram\.me/\S+|discord\.gg/\S+|@[A-Za-z0-9_]{4,})",
    re.IGNORECASE
)

session = AiohttpSession(limit=100)
session.timeout = 12.0
bot = Bot(token=BOT_TOKEN, session=session, default=DefaultBotProperties(parse_mode="HTML"))
dp = Dispatcher()

# ================== PRIORITY-AWARE ADAPTIVE RATE LIMITER ==================
LIVE_IN_FLIGHT = 0  # Counter of active Wave 1 broadcasts; pauses Wave 2 automatically

class RateLimiter:
    def __init__(self, max_rate: float, min_rate: float, burst: int):
        self.max_rate = float(max_rate)
        self.min_rate = float(min_rate)
        self.rate = float(max_rate)
        self.burst = float(burst)
        self.tokens = float(burst)
        self.updated_at = time.monotonic()
        self.paused_until = 0.0
        self.last_flood_at = 0.0
        self.last_recovery_at = time.monotonic()
        self.lock = asyncio.Lock()

    async def acquire(self, cost: float = 1.0, is_live: bool = True):
        needed = min(float(cost), self.burst)
        while True:
            # Wave 2 (offline users) yields immediately whenever Wave 1 (active users) is sending
            if not is_live and (LIVE_IN_FLIGHT > 0 or not LIVE_QUEUE.empty()):
                await asyncio.sleep(0.05)
                continue

            async with self.lock:
                now = time.monotonic()
                if self.paused_until > now:
                    wait = self.paused_until - now
                else:
                    if (
                        self.rate < self.max_rate
                        and (now - self.last_flood_at) >= 120.0
                        and (now - self.last_recovery_at) >= 45.0
                    ):
                        self.rate = min(self.max_rate, self.rate + 1.0)
                        self.last_recovery_at = now
                        logging.info(f"RateLimiter recovered speed to {self.rate:.1f} msg/s.")

                    elapsed = now - self.updated_at
                    self.tokens = min(self.burst, self.tokens + elapsed * self.rate)
                    self.updated_at = now
                    if self.tokens >= needed:
                        self.tokens -= needed
                        return
                    wait = (needed - self.tokens) / self.rate
            await asyncio.sleep(min(wait, 0.2))

    async def trigger_flood_wait(self, seconds: float):
        async with self.lock:
            now = time.monotonic()
            self.paused_until = max(self.paused_until, now + seconds)
            self.last_flood_at = now
            self.last_recovery_at = now
            self.rate = max(self.min_rate, self.rate - 2.0)
            self.tokens = 0.0
            self.updated_at = now
            logging.warning(f"FloodWait triggered: pausing {seconds:.0f}s, auto-adjusted speed to {self.rate:.1f} msg/s.")

RATE_LIMITER = RateLimiter(
    max_rate=TARGET_MSG_PER_SEC,
    min_rate=MIN_MSG_PER_SEC,
    burst=int(TARGET_MSG_PER_SEC)
)
SEND_SEMAPHORE = asyncio.Semaphore(MAX_CONCURRENT_SENDS)

# ================== IN-MEMORY STATE & TWO-WAVE QUEUES ==================
DB: aiosqlite.Connection = None
DB_WRITE_LOCK = asyncio.Lock()

USERS_CACHE = {}           # {user_id_str: {tg_name, alias, media_count, banned, vip, blocked_bot, muted, last_active}}
ACTIVE_RECIPIENTS = set()  # {user_id_str} where banned=0, blocked_bot=0, muted=0
DIRTY_ACTIVITY = {}        # {user_id_str: [delta_count, last_active]}

RECENT_BROADCASTS = OrderedDict()  # {b_id: (sender_id, {chat_id: first_msg_id}, [(chat_id, msg_id), ...])}
RECENT_MSG_TO_BID = {}             # {(chat_id, msg_id): b_id}

# Wave 1 (LIVE_QUEUE): Admin + users active in last 30 min (0 = Media, 1 = Text)
LIVE_QUEUE: asyncio.PriorityQueue = asyncio.PriorityQueue(maxsize=300)
# Wave 2 (BG_QUEUE): Offline users + Admin /broadcast & /pin
BG_QUEUE: asyncio.PriorityQueue = asyncio.PriorityQueue(maxsize=500)
QUEUE_SEQ = itertools.count()
DB_MAP_QUEUE: asyncio.Queue = asyncio.Queue()

ALBUMS = {}
ALBUM_TASKS = {}
REJECTED_ALBUMS = {}
USER_LAST_MSG = {}
USER_LAST_TEXT = {}
USER_LAST_REPORT = {}
WAITING_ALIAS = set()

# ================== PERSISTENT ASYNC SQLITE (WAL + CACHE) ==================
def sync_recipient_status(user_id_str: str):
    u = USERS_CACHE.get(user_id_str)
    if u and not u["banned"] and not u["blocked_bot"] and not u["muted"]:
        ACTIVE_RECIPIENTS.add(user_id_str)
    else:
        ACTIVE_RECIPIENTS.discard(user_id_str)

def bg_db_execute(sql: str, params: tuple = ()):
    """Non-blocking background SQLite write so handlers never stall on disk I/O."""
    async def _run():
        try:
            async with DB_WRITE_LOCK:
                await DB.execute(sql, params)
                await DB.commit()
        except Exception as e:
            logging.error(f"Background DB Write Error: {e}")
    asyncio.create_task(_run())

async def init_db():
    global DB
    os.makedirs(os.path.dirname(DB_FILE), exist_ok=True)
    DB = await aiosqlite.connect(DB_FILE)
    await DB.execute("PRAGMA journal_mode=WAL;")
    await DB.execute("PRAGMA synchronous=NORMAL;")
    await DB.execute("PRAGMA temp_store=MEMORY;")
    await DB.execute("PRAGMA cache_size=-48000;")
    await DB.execute("PRAGMA wal_autocheckpoint=2000;")
    await DB.execute("PRAGMA busy_timeout=5000;")

    await DB.execute('''CREATE TABLE IF NOT EXISTS users (
                        user_id TEXT PRIMARY KEY,
                        tg_name TEXT DEFAULT '',
                        alias TEXT,
                        media_count INTEGER DEFAULT 0,
                        banned INTEGER DEFAULT 0,
                        last_active REAL,
                        vip INTEGER DEFAULT 0,
                        blocked_bot INTEGER DEFAULT 0,
                        muted INTEGER DEFAULT 0
                    )''')

    for col_sql in [
        "ALTER TABLE users ADD COLUMN vip INTEGER DEFAULT 0",
        "ALTER TABLE users ADD COLUMN blocked_bot INTEGER DEFAULT 0",
        "ALTER TABLE users ADD COLUMN tg_name TEXT DEFAULT ''",
        "ALTER TABLE users ADD COLUMN muted INTEGER DEFAULT 0",
    ]:
        try:
            await DB.execute(col_sql)
        except Exception:
            pass

    await DB.execute('''CREATE TABLE IF NOT EXISTS message_map (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        broadcast_id TEXT,
                        chat_id TEXT,
                        message_id INTEGER,
                        sender_id TEXT DEFAULT '',
                        created_at REAL
                    )''')
    try:
        await DB.execute("ALTER TABLE message_map ADD COLUMN sender_id TEXT DEFAULT ''")
    except Exception:
        pass

    await DB.execute("CREATE INDEX IF NOT EXISTS idx_map_chat_msg ON message_map(chat_id, message_id)")
    await DB.execute("CREATE INDEX IF NOT EXISTS idx_map_bid ON message_map(broadcast_id)")
    await DB.execute("CREATE INDEX IF NOT EXISTS idx_map_created ON message_map(created_at)")

    cutoff = time.time() - (MAP_RETENTION_HOURS * 3600)
    await DB.execute("DELETE FROM message_map WHERE created_at < ?", (cutoff,))
    await DB.commit()

    USERS_CACHE.clear()
    ACTIVE_RECIPIENTS.clear()
    async with DB.execute(
        "SELECT user_id, COALESCE(tg_name, ''), alias, COALESCE(media_count, 0), "
        "COALESCE(banned, 0), COALESCE(last_active, 0), COALESCE(vip, 0), "
        "COALESCE(blocked_bot, 0), COALESCE(muted, 0) FROM users ORDER BY rowid ASC"
    ) as cursor:
        rows = await cursor.fetchall()

    for u_id, tg_name, alias, m_cnt, banned, last_act, vip, blocked, muted in rows:
        uid = str(u_id)
        USERS_CACHE[uid] = {
            "tg_name": tg_name,
            "alias": alias or "Anonymous",
            "media_count": m_cnt,
            "banned": bool(banned),
            "last_active": float(last_act or 0.0),
            "vip": bool(vip),
            "blocked_bot": bool(blocked),
            "muted": bool(muted),
        }
        sync_recipient_status(uid)

    logging.info(
        f"Live-First SQLite + RAM Cache Ready: {len(USERS_CACHE)} total users, "
        f"{len(ACTIVE_RECIPIENTS)} active recipients."
    )

def touch_user_activity(user_id_str: str, increment: int = 0):
    """Marks user as currently active in RAM immediately; flushes to DB in background."""
    now = time.time()
    u = USERS_CACHE.get(user_id_str)
    if u:
        u["media_count"] += increment
        u["last_active"] = now
    prev = DIRTY_ACTIVITY.get(user_id_str)
    if prev:
        prev[0] += increment
        prev[1] = now
    else:
        DIRTY_ACTIVITY[user_id_str] = [increment, now]

def ensure_user(user_id_str: str, full_name: str, username: str = None):
    """Zero-wait RAM lookup; also marks user as currently active."""
    safe_name = html.escape(full_name or "Anonymous")
    tg_name = f"{safe_name} (@{html.escape(username)})" if username else safe_name

    cached = USERS_CACHE.get(user_id_str)
    if cached is None:
        alias = f"{random.choice(NAME_EMOJIS)} {safe_name}"
        now = time.time()
        cached = {
            "tg_name": tg_name,
            "alias": alias,
            "media_count": 0,
            "banned": False,
            "last_active": now,
            "vip": False,
            "blocked_bot": False,
            "muted": False,
        }
        USERS_CACHE[user_id_str] = cached
        sync_recipient_status(user_id_str)
        bg_db_execute(
            "INSERT OR IGNORE INTO users "
            "(user_id, tg_name, alias, media_count, banned, last_active, vip, blocked_bot, muted) "
            "VALUES (?, ?, ?, 0, 0, ?, 0, 0, 0)",
            (user_id_str, tg_name, alias, now)
        )
        logging.info(f"New User Registered: {tg_name} | ID: {user_id_str} | Alias: {alias}")
        return cached

    updates = []
    params = []

    if cached["blocked_bot"]:
        cached["blocked_bot"] = False
        sync_recipient_status(user_id_str)
        updates.append("blocked_bot=0")

    if cached["tg_name"] != tg_name:
        cached["tg_name"] = tg_name
        updates.append("tg_name=?")
        params.append(tg_name)

    if updates:
        params.append(user_id_str)
        bg_db_execute(f"UPDATE users SET {', '.join(updates)} WHERE user_id=?", tuple(params))

    # Any interaction marks this user as currently active for Wave 1 priority
    touch_user_activity(user_id_str, increment=0)
    return cached

def set_user_mute(user_id_str: str, muted: bool):
    if user_id_str in USERS_CACHE:
        USERS_CACHE[user_id_str]["muted"] = muted
        sync_recipient_status(user_id_str)
    bg_db_execute("UPDATE users SET muted=? WHERE user_id=?", (1 if muted else 0, user_id_str))

def format_header(alias: str, is_vip: bool, user_id_str: str = None) -> str:
    base = f"👑 <b>[VIP] {alias}</b>\n" if is_vip else f"<b>{alias}</b>\n"
    if user_id_str:
        return f"{base}🆔 <code>{user_id_str}</code>\n"
    return base

def contains_blocked_link(text: str) -> bool:
    if not text:
        return False
    return bool(LINK_PATTERN.search(text))

def is_duplicate_spam(user_id_str: str, text: str) -> bool:
    if user_id_str == ADMIN_ID:
        return False
    normalized = " ".join(text.lower().split())
    now = time.time()
    prev = USER_LAST_TEXT.get(user_id_str)
    if prev and prev[0] == normalized and (now - prev[1]) < 60:
        return True
    USER_LAST_TEXT[user_id_str] = (normalized, now)
    return False

def update_alias(user_id_str: str, new_alias: str):
    safe_alias = html.escape(new_alias.strip())
    if user_id_str in USERS_CACHE:
        USERS_CACHE[user_id_str]["alias"] = safe_alias
    bg_db_execute("UPDATE users SET alias=? WHERE user_id=?", (safe_alias, user_id_str))
    return safe_alias

async def mark_users_blocked(user_ids: list):
    if not user_ids:
        return
    unique_ids = set(user_ids)
    for uid in unique_ids:
        if uid in USERS_CACHE:
            USERS_CACHE[uid]["blocked_bot"] = True
            sync_recipient_status(uid)
    async with DB_WRITE_LOCK:
        await DB.executemany(
            "UPDATE users SET blocked_bot=1 WHERE user_id=?",
            [(uid,) for uid in unique_ids]
        )
        await DB.commit()

def get_stats():
    """Instant RAM stats including currently active (Wave 1) user count."""
    now = time.time()
    total = len(USERS_CACHE)
    active = len(ACTIVE_RECIPIENTS)
    banned = 0
    vips = 0
    blocked = 0
    muted = 0
    live_now = 0
    for uid, u in USERS_CACHE.items():
        if u["banned"]:
            banned += 1
        elif u["muted"]:
            muted += 1
        if u["vip"]:
            vips += 1
        if u["blocked_bot"]:
            blocked += 1
        if uid in ACTIVE_RECIPIENTS and (now - u["last_active"]) <= ACTIVE_WINDOW_SECONDS:
            live_now += 1
    return total, active, banned, vips, blocked, muted, live_now

def admin_action(user_id_str: str, action: str):
    now = time.time()
    if action == "ban":
        if user_id_str in USERS_CACHE:
            USERS_CACHE[user_id_str]["banned"] = True
            sync_recipient_status(user_id_str)
        bg_db_execute("UPDATE users SET banned=1 WHERE user_id=?", (user_id_str,))
    elif action == "unban":
        if user_id_str in USERS_CACHE:
            USERS_CACHE[user_id_str]["banned"] = False
            USERS_CACHE[user_id_str]["last_active"] = now
            sync_recipient_status(user_id_str)
        bg_db_execute("UPDATE users SET banned=0, last_active=? WHERE user_id=?", (now, user_id_str))
    elif action == "unbanall":
        for uid, u in USERS_CACHE.items():
            if u["banned"]:
                u["banned"] = False
                u["last_active"] = now
                sync_recipient_status(uid)
        bg_db_execute("UPDATE users SET banned=0, last_active=?", (now,))

# ================== FAST REPLY & REPORT MAPPING (MERGES WAVE 1 + WAVE 2) ==================
def cache_broadcast_mappings(b_id: str, sender_id: str, mapped_rows: list):
    existing = RECENT_BROADCASTS.get(b_id)
    if existing:
        _, chat_first_msg, all_keys = existing
    else:
        chat_first_msg = {}
        all_keys = []

    for _, c_id, m_id, _, _ in mapped_rows:
        if c_id not in chat_first_msg:
            chat_first_msg[c_id] = m_id
        key = (c_id, m_id)
        RECENT_MSG_TO_BID[key] = b_id
        all_keys.append(key)

    RECENT_BROADCASTS[b_id] = (sender_id, chat_first_msg, all_keys)
    RECENT_BROADCASTS.move_to_end(b_id)

    while len(RECENT_MSG_TO_BID) > MAX_RAM_MAPPINGS and len(RECENT_BROADCASTS) > 1:
        old_bid, (_, _, old_keys) = RECENT_BROADCASTS.popitem(last=False)
        for k in old_keys:
            if RECENT_MSG_TO_BID.get(k) == old_bid:
                RECENT_MSG_TO_BID.pop(k, None)

async def get_reply_map(chat_id_str: str, replied_msg_id: int) -> dict:
    if not replied_msg_id:
        return {}

    b_id = RECENT_MSG_TO_BID.get((chat_id_str, replied_msg_id))
    if b_id and b_id in RECENT_BROADCASTS:
        return dict(RECENT_BROADCASTS[b_id][1])

    async with DB.execute(
        "SELECT broadcast_id FROM message_map WHERE chat_id=? AND message_id=? ORDER BY id DESC LIMIT 1",
        (chat_id_str, replied_msg_id)
    ) as c:
        row = await c.fetchone()
    if not row:
        return {}
    b_id = row[0]
    async with DB.execute(
        "SELECT chat_id, message_id FROM message_map WHERE broadcast_id=? ORDER BY id ASC",
        (b_id,)
    ) as c:
        rows = await c.fetchall()

    reply_map = {}
    for c_id, m_id in rows:
        if c_id not in reply_map:
            reply_map[c_id] = m_id
    return reply_map

async def get_message_sender(chat_id_str: str, replied_msg_id: int):
    b_id = RECENT_MSG_TO_BID.get((chat_id_str, replied_msg_id))
    if b_id and b_id in RECENT_BROADCASTS:
        return RECENT_BROADCASTS[b_id][0]

    async with DB.execute(
        "SELECT sender_id FROM message_map WHERE chat_id=? AND message_id=? ORDER BY id DESC LIMIT 1",
        (chat_id_str, replied_msg_id)
    ) as c:
        row = await c.fetchone()
    if not row or not row[0]:
        return None
    return str(row[0])

# ================== BACKGROUND MAINTENANCE & DB FLUSH WORKERS ==================
async def db_map_writer_worker():
    while True:
        rows = await DB_MAP_QUEUE.get()
        try:
            batch = list(rows)
            while not DB_MAP_QUEUE.empty() and len(batch) < 30000:
                batch.extend(DB_MAP_QUEUE.get_nowait())
                DB_MAP_QUEUE.task_done()
            async with DB_WRITE_LOCK:
                await DB.executemany(
                    "INSERT INTO message_map (broadcast_id, chat_id, message_id, sender_id, created_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    batch
                )
                await DB.commit()
        except Exception as e:
            logging.error(f"DB Map Writer Error: {e}")
        finally:
            DB_MAP_QUEUE.task_done()

async def flush_dirty_activity():
    if not DIRTY_ACTIVITY:
        return
    snapshot = list(DIRTY_ACTIVITY.items())
    DIRTY_ACTIVITY.clear()
    async with DB_WRITE_LOCK:
        await DB.executemany(
            "UPDATE users SET media_count = COALESCE(media_count, 0) + ?, last_active=? WHERE user_id=?",
            [(delta, ts, uid) for uid, (delta, ts) in snapshot]
        )
        await DB.commit()

async def maintenance_worker():
    last_db_cleanup = time.time()
    while True:
        await asyncio.sleep(15)
        try:
            await flush_dirty_activity()

            now = time.time()
            if now - last_db_cleanup >= 1800:
                last_db_cleanup = now
                cutoff = now - (MAP_RETENTION_HOURS * 3600)
                async with DB_WRITE_LOCK:
                    await DB.execute("DELETE FROM message_map WHERE created_at < ?", (cutoff,))
                    await DB.commit()

                for d, ttl in ((USER_LAST_MSG, 120), (USER_LAST_REPORT, 120), (REJECTED_ALBUMS, 60)):
                    for k in [k for k, ts in d.items() if now - ts > ttl]:
                        d.pop(k, None)
                for k in [k for k, (_, ts) in USER_LAST_TEXT.items() if now - ts > 120]:
                    USER_LAST_TEXT.pop(k, None)

                logging.info("Background maintenance & DB cleanup complete.")
        except Exception as e:
            logging.error(f"Maintenance Worker Error: {e}")

def get_main_menu(is_muted: bool = False):
    mute_btn = (
        InlineKeyboardButton(text="🔔 Unmute Lobby", callback_data="toggle_mute")
        if is_muted else
        InlineKeyboardButton(text="🔕 Pause Lobby", callback_data="toggle_mute")
    )
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="📊 My Profile", callback_data="my_profile"),
            InlineKeyboardButton(text="🌐 Lobby Stats", callback_data="lobby_stats")
        ],
        [
            InlineKeyboardButton(text="✏️ Choose Alias", callback_data="choose_alias"),
            mute_btn
        ]
    ])

def check_user_cooldown(user_id_str: str, is_vip: bool) -> float:
    if user_id_str == ADMIN_ID:
        return 0.0
    limit = VIP_COOLDOWN if is_vip else USER_COOLDOWN
    now = time.time()
    last = USER_LAST_MSG.get(user_id_str, 0.0)
    remaining = limit - (now - last)
    if remaining > 0:
        return remaining
    USER_LAST_MSG[user_id_str] = now
    return 0.0

# ================== TWO-WAVE LIVE-FIRST BROADCASTER ==================
async def safe_send(chat_id: int, func, token_cost: float = 1.0, is_live: bool = True, reply_to_id: int = None, **kwargs):
    call_kwargs = dict(kwargs)
    if reply_to_id:
        call_kwargs["reply_parameters"] = ReplyParameters(
            message_id=reply_to_id,
            allow_sending_without_reply=True
        )

    for attempt in range(3):
        await RATE_LIMITER.acquire(token_cost, is_live=is_live)
        async with SEND_SEMAPHORE:
            try:
                res = await func(chat_id=chat_id, **call_kwargs)
                return str(chat_id), res, False
            except TelegramRetryAfter as e:
                wait_time = e.retry_after + 1
                await RATE_LIMITER.trigger_flood_wait(wait_time)
            except TelegramForbiddenError:
                return str(chat_id), None, True
            except TelegramBadRequest as e:
                err_msg = str(e).lower()
                if "chat not found" in err_msg or "user is deactivated" in err_msg:
                    return str(chat_id), None, True
                logging.warning(f"BadRequest ({chat_id}): {e}")
                return str(chat_id), None, False
            except Exception as e:
                logging.error(f"Send Error ({chat_id}): {e}")
                if attempt >= 1:
                    break
                await asyncio.sleep(0.25)
    return str(chat_id), None, False

async def execute_wave(
    b_id: str,
    sender_id_str: str,
    recipients: list,
    func,
    is_live: bool,
    reply_map: dict = None,
    token_cost: float = 1.0,
    admin_kwargs: dict = None,
    kwargs: dict = None
):
    if not recipients:
        return

    now = time.time()
    mapped_rows = []
    blocked_ids = []
    send_args = kwargs or {}

    recipient_iter = iter(recipients)
    results = []

    async def send_worker():
        while True:
            u_id_str = next(recipient_iter, None)
            if u_id_str is None:
                return
            target_reply_id = reply_map.get(u_id_str) if reply_map else None
            per_user_kwargs = admin_kwargs if (admin_kwargs and u_id_str == ADMIN_ID) else send_args
            res = await safe_send(
                int(u_id_str),
                func,
                token_cost=token_cost,
                is_live=is_live,
                reply_to_id=target_reply_id,
                **per_user_kwargs
            )
            results.append(res)

    num_workers = min(MAX_CONCURRENT_SENDS, len(recipients))
    await asyncio.gather(*(send_worker() for _ in range(num_workers)))

    for chat_id_str, res, is_blocked in results:
        if is_blocked:
            blocked_ids.append(chat_id_str)
            continue
        if not res:
            continue
        if isinstance(res, list):
            for msg in res:
                mapped_rows.append((b_id, chat_id_str, msg.message_id, sender_id_str, now))
        elif hasattr(res, "message_id"):
            mapped_rows.append((b_id, chat_id_str, res.message_id, sender_id_str, now))

    if blocked_ids:
        asyncio.create_task(mark_users_blocked(blocked_ids))

    if mapped_rows:
        cache_broadcast_mappings(b_id, sender_id_str, mapped_rows)
        await DB_MAP_QUEUE.put(mapped_rows)

async def dispatch_broadcast(
    sender_id_str: str,
    func,
    origin_msg_ids: list = None,
    reply_map: dict = None,
    token_cost: float = 1.0,
    admin_kwargs: dict = None,
    priority: int = 1,          # 0 = Media/Video, 1 = Text, 2 = Admin Bulk
    bg_only: bool = False,
    **kwargs
):
    """Splits recipients into Wave 1 (currently active -> INSTANT) and Wave 2 (rest -> background)."""
    now = time.time()
    b_id = uuid.uuid4().hex

    # Immediately register sender's original message IDs for reply/report mapping
    if origin_msg_ids:
        origin_rows = [(b_id, sender_id_str, m_id, sender_id_str, now) for m_id in origin_msg_ids]
        cache_broadcast_mappings(b_id, sender_id_str, origin_rows)
        await DB_MAP_QUEUE.put(origin_rows)

    live_recipients = []
    bg_recipients = []

    for uid in ACTIVE_RECIPIENTS:
        if uid == sender_id_str:
            continue
        last_act = USERS_CACHE.get(uid, {}).get("last_active", 0.0)
        if not bg_only and (uid == ADMIN_ID or (now - last_act) <= ACTIVE_WINDOW_SECONDS):
            live_recipients.append(uid)
        else:
            bg_recipients.append(uid)

    # Sort both waves so the MOST recently active users get the message first
    if live_recipients:
        live_recipients.sort(
            key=lambda uid: (uid == ADMIN_ID, USERS_CACHE.get(uid, {}).get("last_active", 0.0)),
            reverse=True
        )
        await LIVE_QUEUE.put((
            priority,
            next(QUEUE_SEQ),
            {
                "b_id": b_id,
                "sender_id_str": sender_id_str,
                "recipients": live_recipients,
                "func": func,
                "reply_map": reply_map,
                "token_cost": token_cost,
                "admin_kwargs": admin_kwargs,
                "kwargs": kwargs,
            }
        ))

    if bg_recipients:
        bg_recipients.sort(
            key=lambda uid: USERS_CACHE.get(uid, {}).get("last_active", 0.0),
            reverse=True
        )
        bg_job = (
            priority,
            next(QUEUE_SEQ),
            {
                "b_id": b_id,
                "sender_id_str": sender_id_str,
                "recipients": bg_recipients,
                "func": func,
                "reply_map": reply_map,
                "token_cost": token_cost,
                "admin_kwargs": admin_kwargs,
                "kwargs": kwargs,
            }
        )
        try:
            BG_QUEUE.put_nowait(bg_job)
        except asyncio.QueueFull:
            logging.warning("BG_QUEUE full: skipped offline wave to keep live chat instant.")

async def live_broadcast_worker(worker_id: int):
    """Dedicated Wave 1 worker: delivers to currently active users immediately."""
    global LIVE_IN_FLIGHT
    logging.info(f"⚡ Live Wave-1 Worker #{worker_id} Started.")
    while True:
        _, _, job = await LIVE_QUEUE.get()
        LIVE_IN_FLIGHT += 1
        try:
            await execute_wave(is_live=True, **job)
        except Exception as e:
            logging.error(f"Live Worker #{worker_id} Error: {e}")
        finally:
            LIVE_IN_FLIGHT -= 1
            LIVE_QUEUE.task_done()

async def bg_broadcast_worker():
    """Dedicated Wave 2 worker: delivers to offline users only when Wave 1 is idle."""
    logging.info("📦 Background Wave-2 Worker Started.")
    while True:
        _, _, job = await BG_QUEUE.get()
        try:
            await execute_wave(is_live=False, **job)
        except Exception as e:
            logging.error(f"BG Worker Error: {e}")
        finally:
            BG_QUEUE.task_done()

async def broadcast_album(
    group_id: str,
    sender_id_str: str,
    public_header: str,
    admin_header: str,
    reply_to_msg_id: int = None
):
    try:
        await asyncio.sleep(ALBUM_COLLECT_DELAY)
    except asyncio.CancelledError:
        return

    ALBUM_TASKS.pop(group_id, None)
    album_items = ALBUMS.pop(group_id, [])
    if not album_items:
        return

    public_media = []
    admin_media = []
    origin_ids = []
    for i, item in enumerate(album_items):
        origin_ids.append(item["message_id"])
        pub_caption = f"{public_header}\n{item['caption']}" if (i == 0 and item["caption"]) else (public_header if i == 0 else "")
        adm_caption = f"{admin_header}\n{item['caption']}" if (i == 0 and item["caption"]) else (admin_header if i == 0 else "")
        if item["type"] == "photo":
            public_media.append(InputMediaPhoto(media=item["file_id"], caption=pub_caption))
            admin_media.append(InputMediaPhoto(media=item["file_id"], caption=adm_caption))
        else:
            public_media.append(InputMediaVideo(media=item["file_id"], caption=pub_caption, supports_streaming=True))
            admin_media.append(InputMediaVideo(media=item["file_id"], caption=adm_caption, supports_streaming=True))

    reply_map = await get_reply_map(sender_id_str, reply_to_msg_id) if reply_to_msg_id else {}
    await dispatch_broadcast(
        sender_id_str,
        bot.send_media_group,
        origin_msg_ids=origin_ids,
        reply_map=reply_map,
        token_cost=float(len(public_media)),
        admin_kwargs={"media": admin_media},
        priority=0,
        media=public_media
    )

# ================== ADMIN PANEL COMMANDS ==================
@dp.message(Command("users", "userlist", "ban", "unban", "unbanall", "vip", "unvip", "vips", "broadcast", "pin"))
async def admin_controls(message: Message):
    if str(message.from_user.id) != ADMIN_ID:
        return

    parts = message.text.split(" ", 1)
    command = parts[0].lower()

    if command == "/users":
        t, a, b, v, blk, m, live_now = get_stats()
        text = (
            f"📊 <b>BOT STATISTICS</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"👥 Total Users: {t}\n"
            f"🟢 Live Active ({ACTIVE_WINDOW_MINUTES}m): {live_now}\n"
            f"✅ Reachable: {a}\n"
            f"🔇 Muted: {m}\n👑 VIP Users: {v}\n"
            f"🚫 Banned: {b}\n🔕 Blocked Bot: {blk}\n"
            f"⚡ Speed: {RATE_LIMITER.rate:.1f} msg/s\n"
            f"🚀 Live Queue: {LIVE_QUEUE.qsize()} | 📦 BG Queue: {BG_QUEUE.qsize()}\n━━━━━━━━━━━━━━━━━━\n"
            f"📋 Full list dekhne ke liye: /userlist"
        )
        return await message.reply(text)

    if command == "/userlist":
        if not USERS_CACHE:
            return await message.reply("👥 Database mein abhi koi user nahi hai.")

        if len(USERS_CACHE) <= 35:
            lines = [f"📋 <b>ALL USERS LIST ({len(USERS_CACHE)})</b>\n━━━━━━━━━━━━━━━━━━"]
            for idx, (u_id, u) in enumerate(USERS_CACHE.items(), start=1):
                display_name = u["tg_name"] if u["tg_name"] else "Unknown"
                tags = ""
                if u["vip"]:
                    tags += " 👑"
                if u["muted"]:
                    tags += " 🔇"
                if u["banned"]:
                    tags += " 🚫"
                if u["blocked_bot"]:
                    tags += " 🔕"
                lines.append(
                    f"<b>{idx}.</b>{tags}\n"
                    f"👤 <b>Name:</b> {display_name}\n"
                    f"🎭 <b>Alias:</b> {u['alias']}\n"
                    f"🆔 <b>Chat ID:</b> <code>{u_id}</code>\n"
                    f"──────────────"
                )
            return await message.answer("\n".join(lines))

        file_lines = [f"ALL USERS LIST ({len(USERS_CACHE)})\n" + ("=" * 45)]
        for idx, (u_id, u) in enumerate(USERS_CACHE.items(), start=1):
            display_name = html.unescape(u["tg_name"]) if u["tg_name"] else "Unknown"
            alias_plain = html.unescape(u["alias"])
            status_parts = []
            if u["vip"]:
                status_parts.append("VIP")
            if u["muted"]:
                status_parts.append("MUTED")
            if u["banned"]:
                status_parts.append("BANNED")
            if u["blocked_bot"]:
                status_parts.append("BLOCKED")
            status_str = f" [{', '.join(status_parts)}]" if status_parts else ""
            file_lines.append(
                f"{idx}. Name: {display_name} | Alias: {alias_plain} | Chat ID: {u_id}{status_str}"
            )

        data = "\n".join(file_lines).encode("utf-8")
        doc = BufferedInputFile(data, filename="users_list.txt")
        return await message.answer_document(
            doc,
            caption=f"📋 <b>All Users List ({len(USERS_CACHE)} users)</b>"
        )

    if command == "/vips":
        vip_rows = [(uid, u["alias"]) for uid, u in USERS_CACHE.items() if u["vip"]]
        if not vip_rows:
            return await message.reply("👑 There are currently no VIP users.")
        lines = [f"• <b>{alias}</b> — <code>{u_id}</code>" for u_id, alias in vip_rows]
        text = f"👑 <b>VIP USERS ({len(vip_rows)})</b>\n━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines)
        if len(text) <= 4000:
            return await message.reply(text)
        plain = "\n".join([f"{html.unescape(alias)} | {u_id}" for u_id, alias in vip_rows]).encode("utf-8")
        return await message.answer_document(
            BufferedInputFile(plain, filename="vip_users.txt"),
            caption=f"👑 <b>VIP Users ({len(vip_rows)})</b>"
        )

    if command in ["/vip", "/unvip"]:
        if len(parts) < 2:
            return await message.reply(f"⚠️ Usage: {command} USER_ID")
        target_id = parts[1].strip()
        target = USERS_CACHE.get(target_id)
        if not target:
            return await message.reply(f"⚠️ User <code>{target_id}</code> was not found in the database.")

        if command == "/vip":
            target["vip"] = True
            target["last_active"] = time.time()
            bg_db_execute("UPDATE users SET vip=1, last_active=? WHERE user_id=?", (target["last_active"], target_id))
            try:
                await bot.send_message(
                    int(target_id),
                    "👑 <b>Congratulations! You are now a VIP Member!</b>\n\n"
                    "All of your messages will now display the 👑 <b>[VIP]</b> badge.",
                    reply_markup=get_main_menu(target["muted"])
                )
            except Exception:
                pass
            return await message.reply(f"👑 User <b>{target['alias']}</b> (<code>{target_id}</code>) is now a VIP member!")
        else:
            target["vip"] = False
            bg_db_execute("UPDATE users SET vip=0 WHERE user_id=?", (target_id,))
            return await message.reply(f"✅ VIP status has been removed from user <b>{target['alias']}</b> (<code>{target_id}</code>).")

    if command == "/unbanall":
        admin_action("", "unbanall")
        return await message.reply("✅ All banned users have been unbanned!")

    if command in ["/ban", "/unban"]:
        if len(parts) < 2:
            return await message.reply(f"⚠️ Usage: {command} USER_ID")
        target_id = parts[1].strip()
        if command == "/ban":
            admin_action(target_id, "ban")
            await message.reply(f"🚫 User {target_id} has been banned.")
        else:
            admin_action(target_id, "unban")
            await message.reply(f"✅ User {target_id} has been unbanned.")

    elif command == "/broadcast":
        if len(parts) < 2:
            return
        await dispatch_broadcast(
            ADMIN_ID, bot.send_message,
            origin_msg_ids=[message.message_id],
            priority=2,
            bg_only=True,
            text=f"📢 <b>ADMIN ANNOUNCEMENT</b>\n━━━━━━━━━━━━━━━━━━\n{html.escape(parts[1])}"
        )
        await message.reply("✅ Announcement queued (active users will get it first).")

    elif command == "/pin":
        if len(parts) < 2:
            return
        async def send_and_pin(chat_id: int, text: str, **kwargs):
            msg = await bot.send_message(chat_id, f"📌 <b>PINNED LINK</b>\n━━━━━━━━━━━━━━━━━━\n{html.escape(text)}")
            try:
                await bot.pin_chat_message(chat_id, msg.message_id)
            except Exception:
                pass
            return msg

        await dispatch_broadcast(ADMIN_ID, send_and_pin, token_cost=2.0, priority=2, bg_only=True, text=parts[1])
        await message.reply("✅ Pinning message queued across the Lobby.")

# ================== MUTE / UNMUTE COMMANDS ==================
@dp.message(Command("mute", "unmute"))
async def mute_commands(message: Message):
    if message.chat.type != "private":
        return

    user_id_str = str(message.from_user.id)
    u_data = ensure_user(
        user_id_str,
        message.from_user.full_name or "Anonymous",
        message.from_user.username
    )
    if u_data["banned"]:
        return await message.answer("❌ You are blocked from this lobby.")

    cmd = message.text.split(" ", 1)[0].lower()
    if cmd == "/mute":
        set_user_mute(user_id_str, True)
        await message.reply(
            "🔕 <b>Lobby Paused!</b>\nAb aap ko lobby messages nahi aayenge.\n"
            "Wapis shuru karne ke liye /unmute bhejein.",
            reply_markup=get_main_menu(is_muted=True)
        )
    else:
        set_user_mute(user_id_str, False)
        await message.reply(
            "🔔 <b>Lobby Resumed!</b>\nAb aap dobara lobby messages receive aur send kar sakte hain.",
            reply_markup=get_main_menu(is_muted=False)
        )

# ================== REPORT COMMAND (/report) ==================
@dp.message(Command("report"))
async def report_command(message: Message):
    if message.chat.type != "private":
        return

    user_id_str = str(message.from_user.id)
    reporter = ensure_user(
        user_id_str,
        message.from_user.full_name or "Anonymous",
        message.from_user.username
    )
    if reporter["banned"]:
        return await message.answer("❌ You are blocked from this lobby.")

    if not message.reply_to_message:
        return await message.reply(
            "⚠️ Kisi message ko report karne ke liye us message par <b>Reply</b> karein aur <code>/report</code> likhein."
        )

    now = time.time()
    last_rep = USER_LAST_REPORT.get(user_id_str, 0.0)
    if (now - last_rep) < REPORT_COOLDOWN and user_id_str != ADMIN_ID:
        wait_left = REPORT_COOLDOWN - (now - last_rep)
        return await message.reply(f"⏳ Please wait <b>{wait_left:.0f}s</b> before sending another report.")

    replied_id = message.reply_to_message.message_id
    sender_id = await get_message_sender(user_id_str, replied_id)
    if not sender_id:
        return await message.reply("⚠️ Is message ka sender record mein nahi mila (ya message purana hai).")

    if sender_id == user_id_str:
        return await message.reply("⚠️ Aap apne hi message ko report nahi kar sakte.")
    if sender_id == ADMIN_ID:
        return await message.reply("⚠️ Admin announcement ko report nahi kiya ja sakta.")

    USER_LAST_REPORT[user_id_str] = now

    reported_user = USERS_CACHE.get(sender_id)
    reported_name = (reported_user["tg_name"] or "Unknown") if reported_user else "Unknown"
    reported_alias = reported_user["alias"] if reported_user else "Unknown"

    parts = message.text.split(" ", 1)
    reason = html.escape(parts[1].strip()) if len(parts) > 1 and parts[1].strip() else "No reason provided"

    snippet_raw = message.reply_to_message.text or message.reply_to_message.caption or "[Media without caption]"
    snippet = html.escape(snippet_raw[:300])

    admin_alert = (
        f"🚨 <b>NEW USER REPORT</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"🎯 <b>Reported User:</b> {reported_name}\n"
        f"🎭 <b>Alias:</b> {reported_alias}\n"
        f"🆔 <b>Chat ID:</b> <code>{sender_id}</code>\n"
        f"──────────────\n"
        f"📣 <b>Reported By:</b> {reporter['tg_name']} (<code>{user_id_str}</code>)\n"
        f"📝 <b>Reason:</b> {reason}\n"
        f"💬 <b>Message:</b>\n<blockquote>{snippet}</blockquote>"
    )

    action_kb = InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🚫 Ban User", callback_data=f"admin_ban:{sender_id}"),
            InlineKeyboardButton(text="❌ Dismiss", callback_data="admin_dismiss")
        ]
    ])

    try:
        await bot.send_message(int(ADMIN_ID), admin_alert, reply_markup=action_kb)
        await message.reply("✅ Report admin ko bhej di gayi hai. Shukriya!")
    except Exception as e:
        logging.error(f"Failed to send report to admin: {e}")
        await message.reply("⚠️ Report bhejne mein masla aaya, baad mein try karein.")

# ================== ALIAS COMMAND (/alias) ==================
@dp.message(Command("alias"))
async def alias_command(message: Message):
    if message.chat.type != "private":
        return

    user_id_str = str(message.from_user.id)
    u_data = ensure_user(
        user_id_str,
        message.from_user.full_name or "Anonymous",
        message.from_user.username
    )

    if u_data["banned"]:
        return await message.answer("❌ You are blocked from this lobby.")

    parts = message.text.split(" ", 1)
    if len(parts) < 2 or not parts[1].strip():
        WAITING_ALIAS.add(user_id_str)
        cancel_kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="❌ Cancel", callback_data="cancel_alias")]
        ])
        return await message.reply(
            "✏️ <b>Choose Your Alias</b>\n\nSend the new alias name you want to use (max 25 characters):",
            reply_markup=cancel_kb
        )

    new_name = parts[1].strip()
    if len(new_name) > 25:
        return await message.reply("⚠️ Alias is too long! Please keep it under 25 characters.")
    if contains_blocked_link(new_name) and user_id_str != ADMIN_ID:
        return await message.reply("⚠️ Links or @usernames are not allowed in aliases.")

    WAITING_ALIAS.discard(user_id_str)
    saved = update_alias(user_id_str, new_name)
    await message.reply(f"✅ Your alias has been updated to: <b>{saved}</b>")

# ================== START COMMAND ==================
@dp.message(Command("start"))
async def start_info(message: Message):
    if message.chat.type != "private":
        return

    user_id_str = str(message.from_user.id)
    WAITING_ALIAS.discard(user_id_str)
    u_data = ensure_user(
        user_id_str,
        message.from_user.full_name or "Anonymous",
        message.from_user.username
    )

    if u_data["banned"]:
        return await message.answer("❌ You are blocked from this lobby.")

    vip_tag = " 👑" if u_data["vip"] else ""
    welcome_text = (
        f"👋 <b>Welcome to the Media Lobby, {u_data['alias']}{vip_tag}!</b>\n\n"
        f"Drop Text, Photo, or Video to chat with the lobby.\n"
        f"💬 Swipe/reply to any message to reply directly.\n\n"
        f"📜 <b>Rules:</b>\n"
        f"• No spam, links, or @usernames.\n"
        f"• Reply <code>/report</code> on any bad message to alert Admin.\n"
        f"• Use <b>Pause Lobby</b> (/mute) anytime to take a break."
    )
    try:
        await message.answer_photo(WELCOME_IMAGE, caption=welcome_text, reply_markup=get_main_menu(u_data["muted"]))
    except Exception:
        await message.answer(welcome_text, reply_markup=get_main_menu(u_data["muted"]))

# ================== INLINE BUTTONS ==================
@dp.callback_query()
async def button_handler(call: CallbackQuery):
    user_id_str = str(call.from_user.id)

    if call.data.startswith("admin_ban:"):
        if user_id_str != ADMIN_ID:
            return await call.answer("❌ Admin only.", show_alert=True)
        target_id = call.data.split(":", 1)[1]
        admin_action(target_id, "ban")
        try:
            await call.message.edit_text(
                call.message.html_text + f"\n\n✅ <b>Action Taken:</b> User <code>{target_id}</code> BANNED."
            )
        except Exception:
            pass
        return await call.answer(f"User {target_id} banned!", show_alert=True)

    if call.data == "admin_dismiss":
        if user_id_str != ADMIN_ID:
            return await call.answer("❌ Admin only.", show_alert=True)
        try:
            await call.message.edit_text(call.message.html_text + "\n\n☑️ <b>Report Dismissed.</b>")
        except Exception:
            pass
        return await call.answer("Dismissed")

    u_data = ensure_user(
        user_id_str,
        call.from_user.full_name or "Anonymous",
        call.from_user.username
    )
    if u_data["banned"]:
        return await call.answer("❌ You are blocked.", show_alert=True)

    back_kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 Back", callback_data="back_start")]])

    if call.data == "toggle_mute":
        new_state = not u_data["muted"]
        set_user_mute(user_id_str, new_state)
        status_msg = "🔕 Lobby Paused! Messages band kar diye gaye hain." if new_state else "🔔 Lobby Resumed! Messages dobara start ho gaye hain."
        try:
            await call.message.edit_reply_markup(reply_markup=get_main_menu(is_muted=new_state))
        except Exception:
            pass
        return await call.answer(status_msg, show_alert=True)

    elif call.data == "choose_alias":
        WAITING_ALIAS.add(user_id_str)
        cancel_kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="❌ Cancel", callback_data="cancel_alias")]
        ])
        await call.message.answer(
            f"✏️ <b>Choose Your Alias</b>\n\n"
            f"Current Alias: <b>{u_data['alias']}</b>\n"
            f"Send your new alias name now (max 25 characters, emojis allowed):",
            reply_markup=cancel_kb
        )
        return await call.answer()

    elif call.data == "cancel_alias":
        WAITING_ALIAS.discard(user_id_str)
        try:
            await call.message.edit_text("❌ Alias change cancelled.")
        except Exception:
            pass
        return await call.answer("Cancelled")

    elif call.data == "my_profile":
        profile_kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="✏️ Choose Alias", callback_data="choose_alias")],
            [InlineKeyboardButton(text="🔙 Back", callback_data="back_start")]
        ])
        status_label = "👑 VIP Member" if u_data["vip"] else "👤 Member"
        mute_label = "🔕 Paused" if u_data["muted"] else "🔔 Active"
        text = (
            f"👤 <b>Your Profile</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"<b>Alias:</b> {u_data['alias']}\n"
            f"<b>Status:</b> {status_label}\n"
            f"<b>Lobby:</b> {mute_label}\n"
            f"<b>Sent:</b> {u_data['media_count']}\n━━━━━━━━━━━━━━━━━━"
        )
        if call.message.photo:
            await call.message.edit_caption(caption=text, reply_markup=profile_kb)
        else:
            await call.message.edit_text(text, reply_markup=profile_kb)

    elif call.data == "lobby_stats":
        t, a, b, v, blk, m, live_now = get_stats()
        text = (
            f"🌐 <b>Live Lobby Stats</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"🟢 <b>Active Now:</b> {live_now}\n"
            f"👥 <b>Total Reachable:</b> {a}\n"
            f"👑 <b>VIP Members:</b> {v}\n━━━━━━━━━━━━━━━━━━"
        )
        if call.message.photo:
            await call.message.edit_caption(caption=text, reply_markup=back_kb)
        else:
            await call.message.edit_text(text, reply_markup=back_kb)

    elif call.data == "back_start":
        vip_tag = " 👑" if u_data["vip"] else ""
        text = f"👋 <b>Welcome back, {u_data['alias']}{vip_tag}!</b>\n\nChoose an option below."
        if call.message.photo:
            await call.message.edit_caption(caption=text, reply_markup=get_main_menu(u_data["muted"]))
        else:
            await call.message.edit_text(text, reply_markup=get_main_menu(u_data["muted"]))

    await call.answer()

# ================== MAIN LOBBY HANDLER ==================
@dp.message(F.content_type.in_({"text", "photo", "video", "animation"}))
async def handle_media(message: Message):
    if message.chat.type != "private":
        return
    if message.text and message.text.startswith('/'):
        return

    user_id_str = str(message.from_user.id)
    user = ensure_user(
        user_id_str,
        message.from_user.full_name or "Anonymous",
        message.from_user.username
    )
    if user["banned"]:
        return

    # --- HANDLE NEW ALIAS INPUT ---
    if user_id_str in WAITING_ALIAS:
        if not message.text:
            return await message.reply("⚠️ Please send a text name for your alias (or press Cancel).")
        new_name = message.text.strip()
        if len(new_name) < 1 or len(new_name) > 25:
            return await message.reply("⚠️ Alias must be between 1 and 25 characters. Try again:")
        if contains_blocked_link(new_name) and user_id_str != ADMIN_ID:
            return await message.reply("⚠️ Links or @usernames are not allowed in aliases. Try another name:")
        WAITING_ALIAS.discard(user_id_str)
        saved = update_alias(user_id_str, new_name)
        return await message.reply(f"✅ Your alias has been updated to: <b>{saved}</b>")

    # --- BLOCK SENDING WHILE MUTED ---
    if user["muted"]:
        unmute_kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🔔 Unmute Lobby", callback_data="toggle_mute")]
        ])
        return await message.reply(
            "🔕 Aap ne lobby pause ki hui hai. Message bhejne ke liye pehle <b>Unmute</b> karein (/unmute).",
            reply_markup=unmute_kb
        )

    # --- QUEUE OVERLOAD PROTECTION ---
    if LIVE_QUEUE.full() and user_id_str != ADMIN_ID:
        return await message.reply("⏳ Lobby abhi bohot busy hai, 5 second baad dobara bhejein.")

    # --- LINK & SPAM FILTER (NON-ADMIN) ---
    group_id = message.media_group_id
    now = time.time()

    if group_id and group_id in REJECTED_ALBUMS:
        return

    content_to_check = message.text or message.caption or ""
    if user_id_str != ADMIN_ID and contains_blocked_link(content_to_check):
        if group_id:
            REJECTED_ALBUMS[group_id] = now
        return await message.reply("🚫 Links aur @usernames lobby mein allowed nahi hain.")

    if message.text and is_duplicate_spam(user_id_str, message.text):
        return await message.reply("⚠️ Same message bar bar na bhejein (spam filter).")

    # --- PER-USER COOLDOWN CHECK (ALLOWS MULTI-ITEM ALBUMS) ---
    if not (group_id and group_id in ALBUMS):
        wait_sec = check_user_cooldown(user_id_str, user["vip"])
        if wait_sec > 0:
            if group_id:
                REJECTED_ALBUMS[group_id] = now
            return await message.reply(f"⏳ Slow down! Please wait <b>{wait_sec:.1f}s</b> before sending again.")

    # --- NORMAL LOBBY FLOW ---
    touch_user_activity(user_id_str, increment=1)
    public_header = format_header(user["alias"], user["vip"])
    admin_header = format_header(user["alias"], user["vip"], user_id_str)
    replied_msg_id = message.reply_to_message.message_id if message.reply_to_message else None

    # --- 1. TEXT ---
    if message.text:
        reply_map = await get_reply_map(user_id_str, replied_msg_id) if replied_msg_id else {}
        escaped_text = html.escape(message.text)
        public_text = f"{public_header}━━━━━━━━━━\n{escaped_text}"
        admin_text = f"{admin_header}━━━━━━━━━━\n{escaped_text}"
        await dispatch_broadcast(
            user_id_str,
            bot.send_message,
            origin_msg_ids=[message.message_id],
            reply_map=reply_map,
            token_cost=1.0,
            admin_kwargs={"text": admin_text},
            priority=1,
            text=public_text
        )
        return

    # --- 2. ANIMATION (SILENT MP4 / GIF) ---
    if message.animation:
        reply_map = await get_reply_map(user_id_str, replied_msg_id) if replied_msg_id else {}
        raw_caption = html.escape((message.caption or "")[:900])
        pub_caption = f"{public_header}\n{raw_caption}" if raw_caption else public_header
        adm_caption = f"{admin_header}\n{raw_caption}" if raw_caption else admin_header
        await dispatch_broadcast(
            user_id_str,
            bot.send_animation,
            origin_msg_ids=[message.message_id],
            reply_map=reply_map,
            token_cost=1.0,
            admin_kwargs={"animation": message.animation.file_id, "caption": adm_caption},
            priority=0,
            animation=message.animation.file_id,
            caption=pub_caption
        )
        return

    # --- 3. PHOTO / VIDEO / ALBUM (PRIORITY 0 - INSTANT) ---
    is_photo = message.photo is not None
    file_id = message.photo[-1].file_id if is_photo else message.video.file_id
    raw_caption = html.escape((message.caption or "")[:900])

    if not group_id:
        reply_map = await get_reply_map(user_id_str, replied_msg_id) if replied_msg_id else {}
        pub_caption = f"{public_header}\n{raw_caption}" if raw_caption else public_header
        adm_caption = f"{admin_header}\n{raw_caption}" if raw_caption else admin_header
        if is_photo:
            await dispatch_broadcast(
                user_id_str,
                bot.send_photo,
                origin_msg_ids=[message.message_id],
                reply_map=reply_map,
                token_cost=1.0,
                admin_kwargs={"photo": file_id, "caption": adm_caption},
                priority=0,
                photo=file_id,
                caption=pub_caption
            )
        else:
            await dispatch_broadcast(
                user_id_str,
                bot.send_video,
                origin_msg_ids=[message.message_id],
                reply_map=reply_map,
                token_cost=1.0,
                admin_kwargs={"video": file_id, "caption": adm_caption, "supports_streaming": True},
                priority=0,
                video=file_id,
                caption=pub_caption,
                supports_streaming=True
            )
    else:
        if group_id not in ALBUMS:
            ALBUMS[group_id] = []

        ALBUMS[group_id].append({
            "type": "photo" if is_photo else "video",
            "file_id": file_id,
            "caption": raw_caption,
            "message_id": message.message_id
        })

        # Reset timer on every new item so all videos in the album are collected
        old_task = ALBUM_TASKS.get(group_id)
        if old_task and not old_task.done():
            old_task.cancel()
        ALBUM_TASKS[group_id] = asyncio.create_task(
            broadcast_album(group_id, user_id_str, public_header, admin_header, replied_msg_id)
        )

# ================== MAIN STARTUP (RAILWAY POLLING) ==================
async def main():
    await init_db()
    bg_tasks = [
        *(asyncio.create_task(live_broadcast_worker(i + 1)) for i in range(NUM_LIVE_WORKERS)),
        asyncio.create_task(bg_broadcast_worker()),
        asyncio.create_task(db_map_writer_worker()),
        asyncio.create_task(maintenance_worker()),
    ]
    await bot.delete_webhook(drop_pending_updates=True)
    logging.info("🚀 Live-First 2-Wave Media Lobby Bot is LIVE on Railway!")
    try:
        await dp.start_polling(bot, allowed_updates=["message", "callback_query"])
    finally:
        for t in bg_tasks:
            t.cancel()
        await flush_dirty_activity()
        if DB is not None:
            await DB.close()
        await bot.session.close()

if __name__ == "__main__":
    asyncio.run(main())
