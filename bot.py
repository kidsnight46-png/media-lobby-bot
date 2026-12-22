import asyncio
from collections import defaultdict, deque
import html
import itertools
import logging
import os
import random
import time
import uuid
import aiosqlite
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.filters import Command
from aiogram.types import (
    Message, InlineKeyboardMarkup, InlineKeyboardButton,
    CallbackQuery, InputMediaPhoto, InputMediaVideo, ReplyParameters
)
from aiogram.exceptions import TelegramRetryAfter, TelegramForbiddenError, TelegramBadRequest

# Linux / Railway par C-based ultra-fast event loop (pip install uvloop)
try:
    import uvloop
    uvloop.install()
    UVLOOP_ENABLED = True
except ImportError:
    UVLOOP_ENABLED = False

# ================== LOGGING SETUP ==================
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# ================== CONFIGURATION ==================
BOT_TOKEN = "9238424736:AAEZgEjIjqt3ZTMdOCSUyBbPnaegiccx8bY"
DB_FILE = "/data/lobby.db"
ADMIN_ID = "8633391285"
WELCOME_IMAGE = "https://files.catbox.moe/z5a53h.jpg"
REQUIRED_VIDEOS = 10

# Absolute Max-Speed Tuning (Telegram hard ceiling ~30 msg/sec per bot)
BASE_RATE_PER_SEC = 29.0
MAX_RATE_PER_SEC = 29.5
MIN_RATE_PER_SEC = 18.0
BURST_CAPACITY = 25.0
WORKER_POOL_SIZE = 50
ALBUM_WAIT_SECONDS = 0.45
MAX_CACHED_BROADCASTS = 1000

NAME_EMOJIS = ["🦊", "🐯", "🐶", "🐼", "🦁", "🐰", "🦄", "🐉", "🦉", "🐙", "🦅", "🐺"]

# Tuned HTTP connection pool (Keep-Alive + DNS caching)
session = AiohttpSession(limit=100)
if hasattr(session, "_connector_init") and isinstance(session._connector_init, dict):
    session._connector_init["ttl_dns_cache"] = 300
    session._connector_init["keepalive_timeout"] = 60

bot = Bot(token=BOT_TOKEN, session=session, default=DefaultBotProperties(parse_mode="HTML"))
dp = Dispatcher()

ALBUMS = {}
USER_LOCKS = defaultdict(asyncio.Lock)
REVIEW_LOCKS = defaultdict(asyncio.Lock)
WAITING_ALIAS = set()
# {reviewer_id_str: {"target_id": str, "prompt_msg_id": int | None}}
WAITING_REJECT_REASON: dict[str, dict] = {}

# Persistent SQLite + Full RAM Caches
db_conn: aiosqlite.Connection = None
db_write_lock = asyncio.Lock()

# USER_CACHE[user_id_str] = {alias, media_count, banned, approved, vip, reviewer, unreachable, last_active}
USER_CACHE: dict[str, dict] = {}
ACTIVE_USERS: dict[str, float] = {}

# In-Memory Reply Mapping Cache (zero DB read for recent replies)
MSG_TO_BID: dict[tuple[str, int], str] = {}
BID_TO_MSGS: dict[str, dict[str, int]] = {}
BID_ORDER: deque[str] = deque()


# ================== ADAPTIVE BURST TOKEN BUCKET (AIMD) ==================
class AdaptiveTokenBucket:
    def __init__(self, rate=29.0, max_rate=29.5, min_rate=18.0, capacity=25.0):
        self.rate = rate
        self.max_rate = max_rate
        self.min_rate = min_rate
        self.capacity = capacity
        self._tokens = capacity
        self._last_refill = time.monotonic()
        self._pause_until = 0.0
        self._epoch = 0
        self._success_streak = 0
        self._lock = asyncio.Lock()

    async def acquire(self, cost: int = 1):
        cost = float(max(1, cost))
        while True:
            async with self._lock:
                now = time.monotonic()
                if now < self._pause_until:
                    wait = self._pause_until - now
                    my_epoch = self._epoch
                    sleep_only = True
                else:
                    elapsed = now - self._last_refill
                    self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
                    self._last_refill = now
                    self._tokens -= cost
                    my_epoch = self._epoch
                    if self._tokens >= 0.0:
                        return
                    wait = (-self._tokens) / self.rate
                    sleep_only = False

            if wait > 0:
                await asyncio.sleep(wait)

            if sleep_only:
                continue

            if self._epoch != my_epoch or time.monotonic() < self._pause_until:
                continue
            return

    async def on_success(self):
        self._success_streak += 1
        if self._success_streak >= 100 and self.rate < self.max_rate:
            async with self._lock:
                self._success_streak = 0
                self.rate = min(self.max_rate, self.rate + 0.5)

    async def on_retry_after(self, retry_after: float):
        async with self._lock:
            now = time.monotonic()
            target = now + retry_after + 0.15
            if target > self._pause_until:
                self._pause_until = target
            self._tokens = 0.0
            self._last_refill = self._pause_until
            self._epoch += 1
            self._success_streak = 0
            self.rate = max(self.min_rate, round(self.rate * 0.85, 2))
            logging.warning(f"FloodWait {retry_after}s -> pacing adjusted to {self.rate} msg/sec")


rate_limiter = AdaptiveTokenBucket(
    rate=BASE_RATE_PER_SEC,
    max_rate=MAX_RATE_PER_SEC,
    min_rate=MIN_RATE_PER_SEC,
    capacity=BURST_CAPACITY,
)


# ================== GLOBAL PRIORITY BROADCAST ENGINE ==================
class BroadcastJob:
    __slots__ = (
        "b_id", "func", "kwargs", "reply_map", "rate_cost",
        "now", "mapped_rows", "dead_users", "remaining", "track_replies"
    )

    def __init__(self, b_id, func, kwargs, reply_map, rate_cost, now, total_recipients, origin_rows, track_replies=True):
        self.b_id = b_id
        self.func = func
        self.kwargs = kwargs
        self.reply_map = reply_map
        self.rate_cost = rate_cost
        self.now = now
        self.mapped_rows = list(origin_rows)
        self.dead_users = []
        self.remaining = total_recipients
        self.track_replies = track_replies


class BroadcastEngine:
    def __init__(self, num_workers: int = 50):
        self.num_workers = num_workers
        self.queue: asyncio.PriorityQueue = asyncio.PriorityQueue()
        self.workers: list[asyncio.Task] = []
        self._job_counter = itertools.count()
        self._item_counter = itertools.count()

    def start(self):
        for _ in range(self.num_workers):
            self.workers.append(asyncio.create_task(self._worker()))
        logging.info(f"BroadcastEngine started with {self.num_workers} persistent workers.")

    async def stop(self):
        for w in self.workers:
            w.cancel()
        await asyncio.gather(*self.workers, return_exceptions=True)
        self.workers.clear()

    def enqueue(
        self,
        recipients: list[tuple[str, float]],
        func,
        kwargs: dict,
        sender_id_str: str = None,
        origin_msg_ids: list = None,
        reply_map: dict = None,
        rate_cost: int = 1,
        track_replies: bool = True,
    ):
        b_id = uuid.uuid4().hex
        now = time.time()
        origin_rows = []

        if track_replies and sender_id_str and origin_msg_ids:
            for m_id in origin_msg_ids:
                origin_rows.append((b_id, sender_id_str, m_id, now))
                cache_reply_entry(b_id, sender_id_str, m_id)

        if not recipients:
            if origin_rows:
                asyncio.create_task(save_message_mappings(origin_rows))
            return

        job = BroadcastJob(
            b_id=b_id,
            func=func,
            kwargs=kwargs,
            reply_map=reply_map or {},
            rate_cost=rate_cost,
            now=now,
            total_recipients=len(recipients),
            origin_rows=origin_rows,
            track_replies=track_replies,
        )

        job_seq = next(self._job_counter)
        for u_id_str, last_act in recipients:
            age = now - last_act
            if age <= 600:          # Tier 0: Last 10 min (online right now)
                tier = 0
            elif age <= 7200:       # Tier 1: Last 2 hours
                tier = 1
            elif age <= 86400:      # Tier 2: Last 24 hours
                tier = 2
            else:                   # Tier 3: Inactive
                tier = 3

            item_seq = next(self._item_counter)
            self.queue.put_nowait((tier, job_seq, item_seq, u_id_str, job))

    async def _worker(self):
        while True:
            _, _, _, u_id_str, job = await self.queue.get()
            try:
                target_reply_id = job.reply_map.get(u_id_str)
                chat_id_str, res, is_dead = await safe_send(
                    int(u_id_str),
                    job.func,
                    rate_cost=job.rate_cost,
                    reply_to_id=target_reply_id,
                    **job.kwargs
                )
                if is_dead:
                    job.dead_users.append(chat_id_str)
                elif res and job.track_replies:
                    if isinstance(res, list):
                        for msg in res:
                            job.mapped_rows.append((job.b_id, chat_id_str, msg.message_id, job.now))
                            cache_reply_entry(job.b_id, chat_id_str, msg.message_id)
                    elif hasattr(res, "message_id"):
                        job.mapped_rows.append((job.b_id, chat_id_str, res.message_id, job.now))
                        cache_reply_entry(job.b_id, chat_id_str, res.message_id)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logging.error(f"Worker error ({u_id_str}): {e}")
            finally:
                job.remaining -= 1
                if job.remaining <= 0:
                    if job.dead_users:
                        asyncio.create_task(mark_users_unreachable(job.dead_users))
                    if job.mapped_rows:
                        asyncio.create_task(save_message_mappings(job.mapped_rows))
                self.queue.task_done()


broadcast_engine = BroadcastEngine(num_workers=WORKER_POOL_SIZE)


# ================== REVIEWER / REJECTION HELPERS ==================
def can_review(user_id_str: str) -> bool:
    if user_id_str == ADMIN_ID:
        return True
    u = USER_CACHE.get(user_id_str)
    return bool(u and u["reviewer"] and not u["banned"])


def get_all_reviewers() -> list[str]:
    reviewers = [ADMIN_ID]
    for uid, u in USER_CACHE.items():
        if uid != ADMIN_ID and u["reviewer"] and not u["banned"] and not u["unreachable"]:
            reviewers.append(uid)
    return reviewers


def clear_pending_reject_prompts_for_target(target_id: str):
    stale_reviewers = [
        rev_id for rev_id, state in WAITING_REJECT_REASON.items()
        if state.get("target_id") == target_id
    ]
    for rev_id in stale_reviewers:
        WAITING_REJECT_REASON.pop(rev_id, None)


def build_review_card_text(alias: str, target_id: str, video_count: int) -> str:
    return (
        f"🆕 <b>NEW USER VERIFICATION</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"👤 <b>Alias:</b> {alias}\n"
        f"🆔 <b>User ID:</b> <code>{target_id}</code>\n"
        f"🎥 <b>Videos:</b> {video_count}/{REQUIRED_VIDEOS}\n━━━━━━━━━━━━━━━━━━"
    )


async def sync_review_cards(target_id: str, final_text: str):
    """Admin aur sab mods ke review messages par buttons hata kar final status update karta hai."""
    async with db_conn.execute(
        "SELECT reviewer_id, message_id FROM review_messages WHERE target_id=?",
        (target_id,)
    ) as c:
        cards = await c.fetchall()

    async with db_write_lock:
        await db_conn.execute("DELETE FROM review_messages WHERE target_id=?", (target_id,))
        await db_conn.commit()

    async def edit_one(rev_id: str, msg_id: int):
        try:
            await bot.edit_message_text(
                chat_id=int(rev_id),
                message_id=msg_id,
                text=final_text,
                reply_markup=None
            )
        except Exception:
            pass

    if cards:
        await asyncio.gather(*(edit_one(r_id, m_id) for r_id, m_id in cards))


async def execute_rejection(caller_id: str, target_id: str, reason: str = None) -> tuple[bool, str]:
    """User ko reject karta hai (optional reason ke sath) aur sab review cards sync karta hai."""
    async with REVIEW_LOCKS[target_id]:
        target = USER_CACHE.get(target_id)
        async with db_conn.execute(
            "SELECT COUNT(*) FROM pending_videos WHERE user_id=?",
            (target_id,)
        ) as c:
            video_count = (await c.fetchone())[0]

        if video_count == 0:
            clear_pending_reject_prompts_for_target(target_id)
            return False, "⚠️ Ye request pehle hi process ho chuki hai."

        if target:
            target["approved"] = False
        ACTIVE_USERS.pop(target_id, None)

        async with db_write_lock:
            await db_conn.execute("UPDATE users SET approved=0 WHERE user_id=?", (target_id,))
            await db_conn.execute("DELETE FROM pending_videos WHERE user_id=?", (target_id,))
            await db_conn.commit()

        clear_pending_reject_prompts_for_target(target_id)

        safe_reason = html.escape(reason.strip()) if (reason and reason.strip()) else None

        if safe_reason:
            user_msg = (
                "❌ <b>Verification Rejected!</b>\n\n"
                f"📝 <b>Reason:</b> {safe_reason}\n\n"
                "Please send <b>10 videos</b> again to get approved into the Lobby."
            )
        else:
            user_msg = (
                "❌ <b>Verification Rejected!</b>\n\n"
                "Please send <b>10 videos</b> to get approved into the Lobby."
            )

        try:
            await bot.send_message(int(target_id), user_msg)
        except Exception:
            pass

        caller_user = USER_CACHE.get(caller_id)
        actor_label = "Admin" if caller_id == ADMIN_ID else (
            f"{caller_user['alias']} (<code>{caller_id}</code>)" if caller_user else f"<code>{caller_id}</code>"
        )
        target_alias = target["alias"] if target else "User"
        base_card = build_review_card_text(target_alias, target_id, video_count)

        reason_line = f"\n📝 <b>Reason:</b> {safe_reason}" if safe_reason else ""
        final_card = f"{base_card}\n\n❌ <b>STATUS: REJECTED</b>\n👮 <b>By:</b> {actor_label}{reason_line}"
        asyncio.create_task(sync_review_cards(target_id, final_card))

        return True, "❌ User Rejected!"


# ================== IN-MEMORY REPLY CACHE HELPERS ==================
def cache_reply_entry(b_id: str, chat_id_str: str, message_id: int):
    if b_id not in BID_TO_MSGS:
        BID_TO_MSGS[b_id] = {}
        BID_ORDER.append(b_id)
        while len(BID_ORDER) > MAX_CACHED_BROADCASTS:
            old_bid = BID_ORDER.popleft()
            old_map = BID_TO_MSGS.pop(old_bid, None)
            if old_map:
                for c_id, m_id in old_map.items():
                    if MSG_TO_BID.get((c_id, m_id)) == old_bid:
                        MSG_TO_BID.pop((c_id, m_id), None)

    MSG_TO_BID[(chat_id_str, message_id)] = b_id
    if chat_id_str not in BID_TO_MSGS[b_id]:
        BID_TO_MSGS[b_id][chat_id_str] = message_id


async def get_reply_map(chat_id_str: str, replied_msg_id: int) -> dict:
    if not replied_msg_id:
        return {}

    b_id = MSG_TO_BID.get((chat_id_str, replied_msg_id))
    if b_id and b_id in BID_TO_MSGS:
        return dict(BID_TO_MSGS[b_id])

    async with db_conn.execute(
        "SELECT broadcast_id FROM message_map WHERE chat_id=? AND message_id=? ORDER BY id DESC LIMIT 1",
        (chat_id_str, replied_msg_id)
    ) as c:
        row = await c.fetchone()
    if not row:
        return {}
    b_id = row[0]
    async with db_conn.execute(
        "SELECT chat_id, message_id FROM message_map WHERE broadcast_id=? ORDER BY id ASC",
        (b_id,)
    ) as c:
        rows = await c.fetchall()

    reply_map = {}
    for c_id, m_id in rows:
        if c_id not in reply_map:
            reply_map[c_id] = m_id
    return reply_map


async def save_message_mappings(rows: list):
    if not rows:
        return
    async with db_write_lock:
        await db_conn.executemany(
            "INSERT INTO message_map (broadcast_id, chat_id, message_id, created_at) VALUES (?, ?, ?, ?)",
            rows
        )
        await db_conn.commit()


# ================== PERSISTENT ASYNC SQLITE + RAM CACHE ==================
async def reload_caches():
    USER_CACHE.clear()
    ACTIVE_USERS.clear()
    async with db_conn.execute(
        "SELECT user_id, alias, media_count, banned, approved, vip, reviewer, unreachable, COALESCE(last_active, 0) FROM users"
    ) as cursor:
        rows = await cursor.fetchall()

    for u_id, alias, m_count, banned, approved, vip, reviewer, unreachable, last_act in rows:
        u_id_str = str(u_id)
        data = {
            "alias": alias,
            "media_count": m_count or 0,
            "banned": bool(banned),
            "approved": bool(approved),
            "vip": bool(vip),
            "reviewer": bool(reviewer),
            "unreachable": bool(unreachable),
            "last_active": float(last_act or 0.0),
        }
        USER_CACHE[u_id_str] = data
        if not data["banned"] and data["approved"] and not data["unreachable"]:
            ACTIVE_USERS[u_id_str] = data["last_active"]

    logging.info(f"RAM Cache Loaded: {len(USER_CACHE)} total users, {len(ACTIVE_USERS)} active reachable users.")


async def init_db():
    global db_conn
    os.makedirs(os.path.dirname(DB_FILE), exist_ok=True)
    db_conn = await aiosqlite.connect(DB_FILE)
    async with db_write_lock:
        await db_conn.execute("PRAGMA journal_mode=WAL;")
        await db_conn.execute("PRAGMA synchronous=NORMAL;")
        await db_conn.execute("PRAGMA cache_size=-32000;")
        await db_conn.execute("PRAGMA temp_store=MEMORY;")
        await db_conn.execute('''CREATE TABLE IF NOT EXISTS users (
                            user_id TEXT PRIMARY KEY,
                            alias TEXT,
                            media_count INTEGER DEFAULT 0,
                            banned INTEGER DEFAULT 0,
                            last_active REAL,
                            approved INTEGER DEFAULT 0,
                            vip INTEGER DEFAULT 0,
                            reviewer INTEGER DEFAULT 0,
                            unreachable INTEGER DEFAULT 0
                        )''')
        for alter_sql in [
            "ALTER TABLE users ADD COLUMN approved INTEGER DEFAULT 1",
            "ALTER TABLE users ADD COLUMN vip INTEGER DEFAULT 0",
            "ALTER TABLE users ADD COLUMN reviewer INTEGER DEFAULT 0",
            "ALTER TABLE users ADD COLUMN unreachable INTEGER DEFAULT 0",
        ]:
            try:
                await db_conn.execute(alter_sql)
            except Exception:
                pass

        await db_conn.execute("UPDATE users SET approved=1, unreachable=0 WHERE user_id=?", (ADMIN_ID,))

        await db_conn.execute('''CREATE TABLE IF NOT EXISTS pending_videos (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            user_id TEXT,
                            file_id TEXT,
                            caption TEXT
                        )''')

        await db_conn.execute('''CREATE TABLE IF NOT EXISTS review_messages (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            target_id TEXT,
                            reviewer_id TEXT,
                            message_id INTEGER
                        )''')
        await db_conn.execute("CREATE INDEX IF NOT EXISTS idx_review_target ON review_messages(target_id)")

        await db_conn.execute('''CREATE TABLE IF NOT EXISTS message_map (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            broadcast_id TEXT,
                            chat_id TEXT,
                            message_id INTEGER,
                            created_at REAL
                        )''')
        await db_conn.execute("CREATE INDEX IF NOT EXISTS idx_map_chat_msg ON message_map(chat_id, message_id)")
        await db_conn.execute("CREATE INDEX IF NOT EXISTS idx_map_bid ON message_map(broadcast_id)")

        cutoff = time.time() - (7 * 86400)
        await db_conn.execute("DELETE FROM message_map WHERE created_at < ?", (cutoff,))
        await db_conn.commit()

    await reload_caches()
    logging.info(f"DB Ready (WAL Mode) | uvloop={UVLOOP_ENABLED}")


async def _db_mark_reachable(user_id_str: str, now: float):
    async with db_write_lock:
        await db_conn.execute(
            "UPDATE users SET unreachable=0, last_active=? WHERE user_id=?",
            (now, user_id_str)
        )
        await db_conn.commit()


async def ensure_user(user_id_str: str, first_name: str) -> dict:
    cached = USER_CACHE.get(user_id_str)
    if cached is not None:
        if cached["unreachable"]:
            now = time.time()
            cached["unreachable"] = False
            cached["last_active"] = now
            if cached["approved"] and not cached["banned"]:
                ACTIVE_USERS[user_id_str] = now
            asyncio.create_task(_db_mark_reachable(user_id_str, now))
        return cached

    safe_name = html.escape(first_name or "Anonymous")
    alias = f"{random.choice(NAME_EMOJIS)} {safe_name}"
    current_time = time.time()
    is_approved = 1 if user_id_str == ADMIN_ID else 0

    async with db_write_lock:
        await db_conn.execute(
            "INSERT OR IGNORE INTO users (user_id, alias, media_count, banned, last_active, approved, vip, reviewer, unreachable) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (user_id_str, alias, 0, 0, current_time, is_approved, 0, 0, 0)
        )
        await db_conn.commit()

    data = {
        "alias": alias,
        "media_count": 0,
        "banned": False,
        "approved": bool(is_approved),
        "vip": False,
        "reviewer": False,
        "unreachable": False,
        "last_active": current_time,
    }
    USER_CACHE[user_id_str] = data
    if is_approved:
        ACTIVE_USERS[user_id_str] = current_time
    logging.info(f"New User Registered: {alias} (Approved: {is_approved})")
    return data


def format_header(alias: str, is_vip: bool) -> str:
    if is_vip:
        return f"👑 <b>[VIP] {alias}</b>\n"
    return f"<b>{alias}</b>\n"


async def update_alias(user_id_str: str, new_alias: str):
    safe_alias = html.escape(new_alias.strip())
    if user_id_str in USER_CACHE:
        USER_CACHE[user_id_str]["alias"] = safe_alias
    async with db_write_lock:
        await db_conn.execute("UPDATE users SET alias=? WHERE user_id=?", (safe_alias, user_id_str))
        await db_conn.commit()
    return safe_alias


async def update_user_activity(user_id_str: str, increment: int = 1):
    now = time.time()
    if user_id_str in USER_CACHE:
        u = USER_CACHE[user_id_str]
        u["media_count"] += increment
        u["last_active"] = now
        u["unreachable"] = False
        if u["approved"] and not u["banned"]:
            ACTIVE_USERS[user_id_str] = now
    async with db_write_lock:
        await db_conn.execute(
            "UPDATE users SET media_count = COALESCE(media_count, 0) + ?, last_active=?, unreachable=0 WHERE user_id=?",
            (increment, now, user_id_str)
        )
        await db_conn.commit()


async def mark_users_unreachable(dead_ids: list[str]):
    if not dead_ids:
        return
    unique_dead = list(set(dead_ids))
    for u_id in unique_dead:
        ACTIVE_USERS.pop(u_id, None)
        if u_id in USER_CACHE:
            USER_CACHE[u_id]["unreachable"] = True
    async with db_write_lock:
        await db_conn.executemany(
            "UPDATE users SET unreachable=1 WHERE user_id=?",
            [(u_id,) for u_id in unique_dead]
        )
        await db_conn.commit()
    logging.info(f"Skipped & marked {len(unique_dead)} blocked/deleted users as unreachable.")


def get_stats():
    total = len(USER_CACHE)
    active = 0
    pending = 0
    banned = 0
    vips = 0
    mods = 0
    unreachable = 0
    for u in USER_CACHE.values():
        if u["vip"]:
            vips += 1
        if u["reviewer"] and not u["banned"]:
            mods += 1
        if u["banned"]:
            banned += 1
        elif not u["approved"]:
            pending += 1
        elif u["unreachable"]:
            unreachable += 1
        else:
            active += 1
    return total, active, pending, banned, vips, mods, unreachable


async def admin_action(user_id_str: str, action: str):
    now = time.time()
    async with db_write_lock:
        if action == "ban":
            await db_conn.execute("UPDATE users SET banned=1, reviewer=0 WHERE user_id=?", (user_id_str,))
            ACTIVE_USERS.pop(user_id_str, None)
            WAITING_REJECT_REASON.pop(user_id_str, None)
            if user_id_str in USER_CACHE:
                USER_CACHE[user_id_str]["banned"] = True
                USER_CACHE[user_id_str]["reviewer"] = False
        elif action == "unban":
            await db_conn.execute("UPDATE users SET banned=0, unreachable=0, last_active=? WHERE user_id=?", (now, user_id_str))
            if user_id_str in USER_CACHE:
                u = USER_CACHE[user_id_str]
                u["banned"] = False
                u["unreachable"] = False
                u["last_active"] = now
                if u["approved"]:
                    ACTIVE_USERS[user_id_str] = now
        elif action == "unbanall":
            await db_conn.execute("UPDATE users SET banned=0, last_active=?", (now,))
            for uid, u in USER_CACHE.items():
                if u["banned"]:
                    u["banned"] = False
                    u["last_active"] = now
                    if u["approved"] and not u["unreachable"]:
                        ACTIVE_USERS[uid] = now
        await db_conn.commit()


def get_main_menu():
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="📊 My Profile", callback_data="my_profile"),
            InlineKeyboardButton(text="🌐 Lobby Stats", callback_data="lobby_stats")
        ],
        [
            InlineKeyboardButton(text="✏️ Choose Alias", callback_data="choose_alias")
        ]
    ])


# ================== ULTRA-FAST SENDER ==================
async def safe_send(chat_id: int, func, rate_cost: int = 1, reply_to_id: int = None, **kwargs):
    """Returns (chat_id_str, result_or_None, is_dead_user)."""
    call_kwargs = dict(kwargs)
    if reply_to_id:
        call_kwargs["reply_parameters"] = ReplyParameters(
            message_id=reply_to_id,
            allow_sending_without_reply=True
        )
    chat_id_str = str(chat_id)
    for _ in range(3):
        await rate_limiter.acquire(cost=rate_cost)
        try:
            res = await func(chat_id=chat_id, **call_kwargs)
            await rate_limiter.on_success()
            return chat_id_str, res, False
        except TelegramRetryAfter as e:
            await rate_limiter.on_retry_after(e.retry_after)
        except TelegramForbiddenError:
            return chat_id_str, None, True
        except TelegramBadRequest as e:
            err = str(e).lower()
            if "chat not found" in err or "deactivated" in err or "blocked" in err:
                return chat_id_str, None, True
            return chat_id_str, None, False
        except Exception as e:
            logging.error(f"Send Error ({chat_id}): {e}")
            await asyncio.sleep(0.3)
    return chat_id_str, None, False


def broadcast_to_lobby(
    sender_id_str: str,
    func,
    origin_msg_ids: list = None,
    reply_map: dict = None,
    rate_cost: int = 1,
    **kwargs
):
    recipients = sorted(
        ((u_id, last_act) for u_id, last_act in ACTIVE_USERS.items() if u_id != sender_id_str),
        key=lambda item: item[1],
        reverse=True
    )
    broadcast_engine.enqueue(
        recipients=recipients,
        func=func,
        kwargs=kwargs,
        sender_id_str=sender_id_str,
        origin_msg_ids=origin_msg_ids,
        reply_map=reply_map,
        rate_cost=rate_cost,
        track_replies=True,
    )


async def broadcast_album(group_id: str, sender_id_str: str, header_text: str, reply_to_msg_id: int = None):
    await asyncio.sleep(ALBUM_WAIT_SECONDS)
    album_items = ALBUMS.pop(group_id, [])
    if not album_items:
        return

    media_group = []
    origin_ids = []
    for i, item in enumerate(album_items):
        origin_ids.append(item["message_id"])
        caption = f"{header_text}\n{item['caption']}" if (i == 0 and item["caption"]) else (header_text if i == 0 else "")
        if item["type"] == "photo":
            media_group.append(InputMediaPhoto(media=item["file_id"], caption=caption))
        else:
            media_group.append(InputMediaVideo(media=item["file_id"], caption=caption))

    reply_map = await get_reply_map(sender_id_str, reply_to_msg_id) if reply_to_msg_id else {}
    broadcast_to_lobby(
        sender_id_str,
        bot.send_media_group,
        origin_msg_ids=origin_ids,
        reply_map=reply_map,
        rate_cost=max(1, len(media_group)),
        media=media_group
    )


def notify_approved_users(user_ids: list):
    now = time.time()
    recipients = [(str(u_id), now) for u_id in user_ids]
    broadcast_engine.enqueue(
        recipients=recipients,
        func=bot.send_message,
        kwargs={
            "text": (
                "🎉 <b>Approved! Welcome to the Media Lobby!</b>\n\n"
                "You are now inside the Lobby. You can send and receive media freely."
            ),
            "reply_markup": get_main_menu(),
        },
        track_replies=False,
    )


# ================== ADMIN PANEL COMMANDS (MAIN ADMIN ONLY) ==================
@dp.message(Command(
    "users", "ban", "unban", "unbanall", "approveall",
    "vip", "unvip", "vips", "addmod", "removemod", "mods",
    "broadcast", "pin"
))
async def admin_controls(message: Message):
    if str(message.from_user.id) != ADMIN_ID:
        return

    parts = message.text.split(" ", 1)
    command = parts[0].lower()

    if command == "/users":
        t, a, p, b, v, m, u = get_stats()
        q_size = broadcast_engine.queue.qsize()
        text = (
            f"📊 <b>BOT STATISTICS</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"👥 Total Users: {t}\n✅ Active (Reachable): {a}\n"
            f"👑 VIP Users: {v}\n🛡️ Moderators (Approvers): {m}\n"
            f"⏳ Pending: {p}\n🔕 Blocked/Dead: {u}\n🚫 Banned: {b}\n"
            f"⚡ Speed: {rate_limiter.rate} msg/s | Queue: {q_size}\n━━━━━━━━━━━━━━━━━━"
        )
        return await message.reply(text)

    if command == "/mods":
        mod_rows = [(uid, u["alias"]) for uid, u in USER_CACHE.items() if u["reviewer"] and not u["banned"]]
        if not mod_rows:
            return await message.reply("🛡️ Abhi koi Moderator/Approver set nahi hai.\nAdd karne ke liye: <code>/addmod USER_ID</code>")
        lines = [f"• <b>{alias}</b> — <code>{u_id}</code>" for u_id, alias in mod_rows]
        return await message.reply(f"🛡️ <b>MODERATORS / APPROVERS ({len(mod_rows)})</b>\n━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines))

    if command in ["/addmod", "/removemod"]:
        if len(parts) < 2:
            return await message.reply(f"⚠️ Usage: <code>{command} USER_ID</code>")
        target_id = parts[1].strip()

        if target_id == ADMIN_ID:
            return await message.reply("ℹ️ Main Admin ke paas pehle se full permissions hain.")

        target = USER_CACHE.get(target_id)
        if not target:
            return await message.reply(f"⚠️ User <code>{target_id}</code> database mein nahi mila (pehle unse bot par /start karwayein).")

        if command == "/addmod":
            if target["banned"]:
                return await message.reply(f"⚠️ User <code>{target_id}</code> banned hai. Pehle <code>/unban {target_id}</code> karein.")
            now = time.time()
            target["reviewer"] = True
            target["approved"] = True
            target["unreachable"] = False
            target["last_active"] = now
            ACTIVE_USERS[target_id] = now

            async with db_write_lock:
                await db_conn.execute(
                    "UPDATE users SET reviewer=1, approved=1, unreachable=0, last_active=? WHERE user_id=?",
                    (now, target_id)
                )
                await db_conn.execute("DELETE FROM pending_videos WHERE user_id=?", (target_id,))
                await db_conn.commit()

            try:
                await bot.send_message(
                    int(target_id),
                    "🛡️ <b>Permission Granted!</b>\n\n"
                    "Admin ne aapko <b>Approve / Reject</b> karne ki permission de di hai.\n"
                    "Ab naye users ki verification requests aapko bhi aayengi.",
                    reply_markup=get_main_menu()
                )
            except Exception:
                pass
            return await message.reply(f"🛡️ User <b>{target['alias']}</b> (<code>{target_id}</code>) ko Approve/Reject permission de di gayi hai!")

        else:
            target["reviewer"] = False
            WAITING_REJECT_REASON.pop(target_id, None)
            async with db_write_lock:
                await db_conn.execute("UPDATE users SET reviewer=0 WHERE user_id=?", (target_id,))
                await db_conn.commit()
            try:
                await bot.send_message(
                    int(target_id),
                    "ℹ️ Admin ne aapse <b>Approve / Reject</b> permission wapas le li hai."
                )
            except Exception:
                pass
            return await message.reply(f"✅ User <b>{target['alias']}</b> (<code>{target_id}</code>) se Approve/Reject permission hata di gayi hai.")

    if command == "/vips":
        vip_rows = [(uid, u["alias"]) for uid, u in USER_CACHE.items() if u["vip"]]
        if not vip_rows:
            return await message.reply("👑 Abhi koi VIP user nahi hai.")
        lines = [f"• <b>{alias}</b> — <code>{u_id}</code>" for u_id, alias in vip_rows]
        return await message.reply(f"👑 <b>VIP USERS ({len(vip_rows)})</b>\n━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines))

    if command in ["/vip", "/unvip"]:
        if len(parts) < 2:
            return await message.reply(f"⚠️ Usage: {command} USER_ID")
        target_id = parts[1].strip()

        target = USER_CACHE.get(target_id)
        if not target:
            return await message.reply(f"⚠️ User <code>{target_id}</code> database mein nahi mila (unhone abhi bot start nahi kiya).")

        if command == "/vip":
            now = time.time()
            target["vip"] = True
            target["approved"] = True
            target["unreachable"] = False
            target["last_active"] = now
            if not target["banned"]:
                ACTIVE_USERS[target_id] = now

            async with db_write_lock:
                await db_conn.execute(
                    "UPDATE users SET vip=1, approved=1, unreachable=0, last_active=? WHERE user_id=?",
                    (now, target_id)
                )
                await db_conn.execute("DELETE FROM pending_videos WHERE user_id=?", (target_id,))
                await db_conn.execute("DELETE FROM review_messages WHERE target_id=?", (target_id,))
                await db_conn.commit()
            clear_pending_reject_prompts_for_target(target_id)
            try:
                await bot.send_message(
                    int(target_id),
                    "👑 <b>Congratulations! You are now a VIP Member!</b>\n\n"
                    "Aapke har message par ab 👑 <b>[VIP]</b> badge show hoga.",
                    reply_markup=get_main_menu()
                )
            except Exception:
                pass
            return await message.reply(f"👑 User <b>{target['alias']}</b> (<code>{target_id}</code>) ab VIP ban gaya hai!")
        else:
            target["vip"] = False
            async with db_write_lock:
                await db_conn.execute("UPDATE users SET vip=0 WHERE user_id=?", (target_id,))
                await db_conn.commit()
            return await message.reply(f"✅ User <b>{target['alias']}</b> (<code>{target_id}</code>) se VIP status hata diya gaya hai.")

    if command == "/approveall":
        now = time.time()
        pending_ids = [
            uid for uid, u in USER_CACHE.items()
            if not u["approved"] and not u["banned"]
        ]
        for uid in pending_ids:
            USER_CACHE[uid]["approved"] = True
            USER_CACHE[uid]["last_active"] = now
            if not USER_CACHE[uid]["unreachable"]:
                ACTIVE_USERS[uid] = now

        WAITING_REJECT_REASON.clear()
        async with db_write_lock:
            await db_conn.execute("UPDATE users SET approved=1, last_active=? WHERE approved=0 AND banned=0", (now,))
            await db_conn.execute("DELETE FROM pending_videos")
            await db_conn.execute("DELETE FROM review_messages")
            await db_conn.commit()

        if pending_ids:
            notify_approved_users(pending_ids)
        return await message.reply(f"✅ <b>{len(pending_ids)}</b> pending users have been approved and added to the Lobby!")

    if command == "/unbanall":
        await admin_action("", "unbanall")
        return await message.reply("✅ All banned users have been unbanned!")

    if command in ["/ban", "/unban"]:
        if len(parts) < 2:
            return await message.reply(f"⚠️ Usage: {command} USER_ID")
        target_id = parts[1].strip()

        if command == "/ban":
            await admin_action(target_id, "ban")
            await message.reply(f"🚫 User {target_id} Banned.")
        else:
            await admin_action(target_id, "unban")
            await message.reply(f"✅ User {target_id} Unbanned.")

    elif command == "/broadcast":
        if len(parts) < 2:
            return
        broadcast_to_lobby(
            ADMIN_ID, bot.send_message,
            origin_msg_ids=[message.message_id],
            text=f"📢 <b>ADMIN ANNOUNCEMENT</b>\n━━━━━━━━━━━━━━━━━━\n{html.escape(parts[1])}"
        )
        await message.reply("✅ Broadcast queued at max speed.")

    elif command == "/pin":
        if len(parts) < 2:
            return
        async def send_and_pin(chat_id: int, text: str, **kwargs):
            msg = await bot.send_message(chat_id, f"📌 <b>PINNED LINK</b>\n━━━━━━━━━━━━━━━━━━\n{html.escape(text)}")
            await bot.pin_chat_message(chat_id, msg.message_id)
            return msg

        broadcast_to_lobby(ADMIN_ID, send_and_pin, rate_cost=2, text=parts[1])
        await message.reply("✅ Pinning message across lobby.")


# ================== ALIAS COMMAND (/alias) ==================
@dp.message(Command("alias"))
async def alias_command(message: Message):
    if message.chat.type != "private":
        return

    user_id_str = str(message.from_user.id)
    WAITING_REJECT_REASON.pop(user_id_str, None)
    u_data = await ensure_user(user_id_str, message.from_user.first_name or "Anonymous")

    if u_data["banned"]:
        return await message.answer("❌ You are blocked from this lobby.")
    if not u_data["approved"]:
        return await message.answer("⏳ Complete 10 video verification first.")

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

    WAITING_ALIAS.discard(user_id_str)
    saved = await update_alias(user_id_str, new_name)
    await message.reply(f"✅ Your alias has been updated to: <b>{saved}</b>")


# ================== START COMMAND ==================
@dp.message(Command("start"))
async def start_info(message: Message):
    if message.chat.type != "private":
        return

    user_id_str = str(message.from_user.id)
    WAITING_ALIAS.discard(user_id_str)
    WAITING_REJECT_REASON.pop(user_id_str, None)
    u_data = await ensure_user(user_id_str, message.from_user.first_name or "Anonymous")

    if u_data["banned"]:
        return await message.answer("❌ You are blocked from this lobby.")

    if not u_data["approved"]:
        async with db_conn.execute("SELECT COUNT(*) FROM pending_videos WHERE user_id=?", (user_id_str,)) as c:
            count = (await c.fetchone())[0]

        remaining = max(0, REQUIRED_VIDEOS - count)
        if remaining == 0:
            welcome_text = (
                f"👋 <b>Welcome, {u_data['alias']}!</b>\n\n"
                f"⏳ Your <b>10 videos</b> have been sent for Admin review.\n"
                f"You will automatically enter the Lobby once approved."
            )
        else:
            welcome_text = (
                f"👋 <b>Welcome to the Media Lobby, {u_data['alias']}!</b>\n\n"
                f"🔐 <b>VERIFICATION REQUIRED</b>\n"
                f"To join the Lobby, please send <b>{remaining} videos</b>.\n\n"
                f"⚠️ <b>Note:</b> Only videos are accepted. Once Admin approves, you will be added to the Lobby!"
            )
        try:
            await message.answer_photo(WELCOME_IMAGE, caption=welcome_text)
        except Exception:
            await message.answer(welcome_text)
        return

    vip_tag = " 👑" if u_data["vip"] else ""
    welcome_text = (
        f"👋 <b>Welcome to the Media Lobby, {u_data['alias']}{vip_tag}!</b>\n\n"
        f"Drop Text, Photo, or Video to broadcast instantly.\n"
        f"💬 Tip: Swipe/select any message to reply directly!"
    )
    try:
        await message.answer_photo(WELCOME_IMAGE, caption=welcome_text, reply_markup=get_main_menu())
    except Exception:
        await message.answer(welcome_text, reply_markup=get_main_menu())


# ================== INLINE BUTTONS (ADMIN + MOD REVIEW + LOBBY) ==================
@dp.callback_query()
async def button_handler(call: CallbackQuery):
    caller_id = str(call.from_user.id)

    # --- REJECT WITHOUT REASON ---
    if call.data.startswith("rejectnow_"):
        if not can_review(caller_id):
            WAITING_REJECT_REASON.pop(caller_id, None)
            return await call.answer("❌ Only Admin or Authorized Moderators can do this.", show_alert=True)

        target_id = call.data.split("_", 1)[1]
        WAITING_REJECT_REASON.pop(caller_id, None)
        ok, status_msg = await execute_rejection(caller_id, target_id, reason=None)

        try:
            await call.message.edit_text(
                f"❌ User <code>{target_id}</code> rejected (without reason)." if ok else status_msg,
                reply_markup=None
            )
        except Exception:
            pass
        return await call.answer(status_msg, show_alert=True)

    # --- CANCEL REJECTION ---
    if call.data == "cancel_reject":
        WAITING_REJECT_REASON.pop(caller_id, None)
        try:
            await call.message.edit_text("↩️ Rejection cancelled.", reply_markup=None)
        except Exception:
            pass
        return await call.answer("Cancelled")

    # --- APPROVE / REJECT (STEP 1 FOR REJECT: ASK REASON) ---
    if call.data.startswith("approve_") or call.data.startswith("reject_"):
        if not can_review(caller_id):
            return await call.answer("❌ Only Admin or Authorized Moderators can do this.", show_alert=True)

        action, target_id = call.data.split("_", 1)

        if action == "reject":
            async with db_conn.execute(
                "SELECT COUNT(*) FROM pending_videos WHERE user_id=?",
                (target_id,)
            ) as c:
                video_count = (await c.fetchone())[0]

            if video_count == 0:
                try:
                    await call.message.edit_reply_markup(reply_markup=None)
                except Exception:
                    pass
                return await call.answer("⚠️ Ye request pehle hi process ho chuki hai.", show_alert=True)

            WAITING_ALIAS.discard(caller_id)
            target = USER_CACHE.get(target_id)
            target_alias = target["alias"] if target else target_id

            reject_kb = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="⚡ Reject Without Reason", callback_data=f"rejectnow_{target_id}")],
                [InlineKeyboardButton(text="❌ Cancel", callback_data="cancel_reject")]
            ])
            prompt_msg = await call.message.answer(
                f"📝 <b>Reject Reason likhein</b>\n\n"
                f"👤 <b>User:</b> {target_alias} (<code>{target_id}</code>)\n\n"
                f"Ab message mein reason type karke bhejein (ye seedha user ko chala jayega, lobby mein broadcast nahi hoga):",
                reply_markup=reject_kb
            )
            WAITING_REJECT_REASON[caller_id] = {
                "target_id": target_id,
                "prompt_msg_id": prompt_msg.message_id
            }
            return await call.answer("📝 Reason likh kar bhejein")

        # --- APPROVE ---
        async with REVIEW_LOCKS[target_id]:
            target = USER_CACHE.get(target_id)
            async with db_conn.execute(
                "SELECT file_id, caption FROM pending_videos WHERE user_id=? ORDER BY id ASC",
                (target_id,)
            ) as c:
                video_rows = await c.fetchall()

            if not video_rows:
                try:
                    await call.message.edit_reply_markup(reply_markup=None)
                except Exception:
                    pass
                return await call.answer("⚠️ Ye request pehle hi process ho chuki hai.", show_alert=True)

            caller_user = USER_CACHE.get(caller_id)
            actor_label = "Admin" if caller_id == ADMIN_ID else (
                f"{caller_user['alias']} (<code>{caller_id}</code>)" if caller_user else f"<code>{caller_id}</code>"
            )
            target_alias = target["alias"] if target else "User"
            base_card = build_review_card_text(target_alias, target_id, len(video_rows))

            now = time.time()
            if target:
                target["approved"] = True
                target["unreachable"] = False
                target["last_active"] = now
                if not target["banned"]:
                    ACTIVE_USERS[target_id] = now

            async with db_write_lock:
                await db_conn.execute(
                    "UPDATE users SET approved=1, unreachable=0, last_active=? WHERE user_id=?",
                    (now, target_id)
                )
                await db_conn.execute("DELETE FROM pending_videos WHERE user_id=?", (target_id,))
                await db_conn.commit()

            clear_pending_reject_prompts_for_target(target_id)

            if target:
                asyncio.create_task(update_user_activity(target_id, increment=len(video_rows)))
                header_text = format_header(target["alias"], target["vip"])

                media_group = []
                for i, (f_id, cap) in enumerate(video_rows[:10]):
                    caption = f"{header_text}\n{cap}" if (i == 0 and cap) else (header_text if i == 0 else "")
                    media_group.append(InputMediaVideo(media=f_id, caption=caption))

                broadcast_to_lobby(
                    target_id,
                    bot.send_media_group,
                    rate_cost=max(1, len(media_group)),
                    media=media_group
                )

            try:
                await bot.send_message(
                    int(target_id),
                    "🎉 <b>Approved! Welcome to the Media Lobby!</b>\n\n"
                    "You are now inside the Lobby. You can send and receive media freely.",
                    reply_markup=get_main_menu()
                )
            except Exception:
                pass

            final_card = f"{base_card}\n\n✅ <b>STATUS: APPROVED</b>\n👮 <b>By:</b> {actor_label}"
            asyncio.create_task(sync_review_cards(target_id, final_card))
            return await call.answer("✅ User Approved!", show_alert=True)

    # --- NORMAL USER BUTTONS ---
    user_id_str = caller_id
    u_data = await ensure_user(user_id_str, call.from_user.first_name or "Anonymous")
    if u_data["banned"]:
        return await call.answer("❌ You are blocked.", show_alert=True)
    if not u_data["approved"]:
        return await call.answer("⏳ Complete 10 video verification first.", show_alert=True)

    back_kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 Back", callback_data="back_start")]])

    if call.data == "choose_alias":
        WAITING_REJECT_REASON.pop(user_id_str, None)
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
        if user_id_str == ADMIN_ID:
            status_label = "⭐ Admin"
        elif u_data["reviewer"]:
            status_label = "🛡️ Moderator (Approver)"
        elif u_data["vip"]:
            status_label = "👑 VIP Member"
        else:
            status_label = "👤 Member"

        text = (
            f"👤 <b>Your Profile</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"<b>Alias:</b> {u_data['alias']}\n"
            f"<b>Status:</b> {status_label}\n"
            f"<b>Sent:</b> {u_data['media_count']}\n━━━━━━━━━━━━━━━━━━"
        )
        if call.message.photo:
            await call.message.edit_caption(caption=text, reply_markup=profile_kb)
        else:
            await call.message.edit_text(text, reply_markup=profile_kb)

    elif call.data == "lobby_stats":
        t, a, p, b, v, m, u = get_stats()
        text = (
            f"🌐 <b>Live Lobby Stats</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"👥 <b>Active Users:</b> {a}\n"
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
            await call.message.edit_caption(caption=text, reply_markup=get_main_menu())
        else:
            await call.message.edit_text(text, reply_markup=get_main_menu())

    await call.answer()


# ================== MAIN LOBBY HANDLER ==================
@dp.message(F.content_type.in_({"text", "photo", "video"}))
async def handle_media(message: Message):
    if message.chat.type != "private":
        return
    if message.text and message.text.startswith('/'):
        return

    user_id_str = str(message.from_user.id)
    first_name = message.from_user.first_name or "Anonymous"
    user = await ensure_user(user_id_str, first_name)
    if user["banned"]:
        return

    # --- HANDLE REJECTION REASON INPUT (ADMIN / MODERATOR) ---
    if user_id_str in WAITING_REJECT_REASON:
        if not can_review(user_id_str):
            WAITING_REJECT_REASON.pop(user_id_str, None)
            return await message.reply("❌ Aapke paas ab Approve/Reject ki permission nahi hai.")

        if not message.text or not message.text.strip():
            return await message.reply("⚠️ Please send a text reason (ya upar diye gaye Cancel / Reject Without Reason buttons use karein).")

        reason_text = message.text.strip()
        if len(reason_text) > 500:
            return await message.reply("⚠️ Reason bohot lamba hai (max 500 characters). Thoda short likh kar bhejein:")

        state = WAITING_REJECT_REASON.pop(user_id_str)
        target_id = state["target_id"]
        prompt_msg_id = state.get("prompt_msg_id")

        if prompt_msg_id:
            try:
                await bot.edit_message_reply_markup(
                    chat_id=int(user_id_str),
                    message_id=prompt_msg_id,
                    reply_markup=None
                )
            except Exception:
                pass

        ok, status_msg = await execute_rejection(user_id_str, target_id, reason=reason_text)
        if ok:
            return await message.reply(
                f"❌ User <code>{target_id}</code> rejected!\n"
                f"📝 <b>Reason sent:</b> {html.escape(reason_text)}"
            )
        return await message.reply(status_msg)

    # --- HANDLE NEW ALIAS INPUT ---
    if user_id_str in WAITING_ALIAS:
        if not message.text:
            return await message.reply("⚠️ Please send a text name for your alias (or press Cancel).")
        new_name = message.text.strip()
        if len(new_name) < 1 or len(new_name) > 25:
            return await message.reply("⚠️ Alias must be between 1 and 25 characters. Try again:")
        WAITING_ALIAS.discard(user_id_str)
        saved = await update_alias(user_id_str, new_name)
        return await message.reply(f"✅ Your alias has been updated to: <b>{saved}</b>")

    # --- UNAPPROVED NEW USER: 10 VIDEO VERIFICATION ---
    if not user["approved"]:
        async with USER_LOCKS[user_id_str]:
            async with db_conn.execute("SELECT COUNT(*) FROM pending_videos WHERE user_id=?", (user_id_str,)) as c:
                current_count = (await c.fetchone())[0]

            if current_count >= REQUIRED_VIDEOS:
                return await message.reply("⏳ Your 10 videos are already under Admin review. Please wait for approval.")

            if not message.video:
                rem = REQUIRED_VIDEOS - current_count
                return await message.reply(f"⚠️ Please send <b>ONLY videos</b> ({rem} videos remaining).")

            file_id = message.video.file_id
            raw_caption = html.escape(message.caption or "")

            async with db_write_lock:
                await db_conn.execute(
                    "INSERT INTO pending_videos (user_id, file_id, caption) VALUES (?, ?, ?)",
                    (user_id_str, file_id, raw_caption)
                )
                await db_conn.commit()
            new_count = current_count + 1

            if new_count < REQUIRED_VIDEOS:
                return await message.reply(
                    f"✅ <b>{new_count}/{REQUIRED_VIDEOS}</b> video received! "
                    f"Send <b>{REQUIRED_VIDEOS - new_count}</b> more."
                )

            async with db_conn.execute("SELECT file_id, caption FROM pending_videos WHERE user_id=? ORDER BY id ASC", (user_id_str,)) as c:
                all_videos = await c.fetchall()

            media_group = [
                InputMediaVideo(media=f_id, caption=cap if i == 0 else "")
                for i, (f_id, cap) in enumerate(all_videos[:10])
            ]

            review_kb = InlineKeyboardMarkup(inline_keyboard=[
                [
                    InlineKeyboardButton(text="✅ Approve", callback_data=f"approve_{user_id_str}"),
                    InlineKeyboardButton(text="❌ Reject", callback_data=f"reject_{user_id_str}")
                ]
            ])

            card_text = (
                f"{build_review_card_text(user['alias'], user_id_str, len(all_videos))}\n"
                f"Approve or Reject this user:"
            )

            reviewers = get_all_reviewers()
            sent_cards = []

            async def send_to_reviewer(rev_id: str):
                try:
                    await bot.send_media_group(chat_id=int(rev_id), media=media_group)
                    card_msg = await bot.send_message(
                        chat_id=int(rev_id),
                        text=card_text,
                        reply_markup=review_kb
                    )
                    sent_cards.append((user_id_str, rev_id, card_msg.message_id))
                except Exception as e:
                    logging.error(f"Reviewer Send Error ({rev_id}): {e}")

            await asyncio.gather(*(send_to_reviewer(r_id) for r_id in reviewers))

            if sent_cards:
                async with db_write_lock:
                    await db_conn.execute("DELETE FROM review_messages WHERE target_id=?", (user_id_str,))
                    await db_conn.executemany(
                        "INSERT INTO review_messages (target_id, reviewer_id, message_id) VALUES (?, ?, ?)",
                        sent_cards
                    )
                    await db_conn.commit()

                await message.reply(
                    "✅ <b>10/10 videos received!</b>\n"
                    "Your videos have been sent for review. Once approved, you will enter the Lobby."
                )
            else:
                await message.reply("⚠️ Error sending for review. Please try again later.")
        return

    # --- APPROVED USER NORMAL LOBBY FLOW ---
    asyncio.create_task(update_user_activity(user_id_str))
    header_text = format_header(user["alias"], user["vip"])

    replied_msg_id = message.reply_to_message.message_id if message.reply_to_message else None

    # --- 1. TEXT ---
    if message.text:
        reply_map = await get_reply_map(user_id_str, replied_msg_id) if replied_msg_id else {}
        full_text = f"{header_text}━━━━━━━━━━\n{html.escape(message.text)}"
        broadcast_to_lobby(
            user_id_str,
            bot.send_message,
            origin_msg_ids=[message.message_id],
            reply_map=reply_map,
            text=full_text
        )
        await message.reply("✅ <i>Broadcasted.</i>")
        return

    # --- 2. PHOTO / VIDEO / ALBUM ---
    is_photo = message.photo is not None
    file_id = message.photo[-1].file_id if is_photo else message.video.file_id
    raw_caption = html.escape(message.caption or "")
    group_id = message.media_group_id

    if not group_id:
        reply_map = await get_reply_map(user_id_str, replied_msg_id) if replied_msg_id else {}
        caption = f"{header_text}\n{raw_caption}" if raw_caption else header_text
        if is_photo:
            broadcast_to_lobby(
                user_id_str,
                bot.send_photo,
                origin_msg_ids=[message.message_id],
                reply_map=reply_map,
                photo=file_id,
                caption=caption
            )
        else:
            broadcast_to_lobby(
                user_id_str,
                bot.send_video,
                origin_msg_ids=[message.message_id],
                reply_map=reply_map,
                video=file_id,
                caption=caption
            )
        await message.reply("✅ <i>Broadcasted instantly.</i>")
    else:
        if group_id not in ALBUMS:
            ALBUMS[group_id] = []
            asyncio.create_task(broadcast_album(group_id, user_id_str, header_text, replied_msg_id))
            await message.reply("✅ <i>Album Broadcasted!</i>")

        ALBUMS[group_id].append({
            "type": "photo" if is_photo else "video",
            "file_id": file_id,
            "caption": raw_caption,
            "message_id": message.message_id
        })


# ================== MAIN STARTUP (RAILWAY POLLING) ==================
async def main():
    await init_db()
    broadcast_engine.start()
    await bot.delete_webhook(drop_pending_updates=True)
    logging.info("🚀 Max-Speed Media Lobby Bot is LIVE on Railway!")
    try:
        await dp.start_polling(bot)
    finally:
        await broadcast_engine.stop()
        await bot.session.close()
        if db_conn:
            await db_conn.close()


if __name__ == "__main__":
    asyncio.run(main())
