import asyncio
from collections import defaultdict
import html
import logging
import os
import random
import time
import uuid
import aiosqlite
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.filters import Command
from aiogram.types import (
    Message, InlineKeyboardMarkup, InlineKeyboardButton,
    CallbackQuery, InputMediaPhoto, InputMediaVideo, ReplyParameters
)
from aiogram.exceptions import TelegramRetryAfter, TelegramForbiddenError, TelegramBadRequest

# ================== LOGGING SETUP ==================
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# ================== CONFIGURATION ==================
BOT_TOKEN = "9205567853:AAHWFirEF9-i9kfBt4oY0ElN0DpEdJAqcJU"
DB_FILE = "/data/lobby.db"
ADMIN_ID = "8633391285"
WELCOME_IMAGE = "https://files.catbox.moe/z5a53h.jpg"
REQUIRED_VIDEOS = 10

# Speed tuning (Telegram global limit ~30 msg/sec)
RATE_LIMIT_PER_SEC = 28.0
MAX_CONCURRENT_SENDS = 40
ALBUM_WAIT_SECONDS = 0.6

NAME_EMOJIS = ["🦊", "🐯", "🐶", "🐼", "🦁", "🐰", "🦄", "🐉", "🦉", "🐙", "🦅", "🐺"]

bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode="HTML"))
dp = Dispatcher()

ALBUMS = {}
USER_LOCKS = defaultdict(asyncio.Lock)
WAITING_ALIAS = set()

# Persistent DB + In-Memory Active Users Cache {user_id_str: last_active_ts}
db_conn: aiosqlite.Connection = None
db_write_lock = asyncio.Lock()
ACTIVE_USERS: dict[str, float] = {}


# ================== GLOBAL PACED RATE LIMITER ==================
class GlobalRateLimiter:
    def __init__(self, rate_per_sec: float = 28.0):
        self.interval = 1.0 / rate_per_sec
        self._lock = asyncio.Lock()
        self._next_slot = 0.0
        self._pause_until = 0.0

    async def acquire(self, cost: int = 1):
        cost = max(1, cost)
        while True:
            async with self._lock:
                now = time.monotonic()
                if now < self._pause_until:
                    wait = self._pause_until - now
                    sleep_only = True
                else:
                    start = max(now, self._next_slot)
                    self._next_slot = start + (self.interval * cost)
                    wait = start - now
                    sleep_only = False
            if wait > 0:
                await asyncio.sleep(wait)
            if not sleep_only:
                return

    async def backoff(self, retry_after: float):
        async with self._lock:
            target = time.monotonic() + retry_after + 0.1
            if target > self._pause_until:
                self._pause_until = target
            if target > self._next_slot:
                self._next_slot = target


rate_limiter = GlobalRateLimiter(RATE_LIMIT_PER_SEC)


# ================== ULTRA-FAST PERSISTENT ASYNC SQLITE (WAL MODE) ==================
async def reload_active_users_cache():
    ACTIVE_USERS.clear()
    async with db_conn.execute(
        "SELECT user_id, COALESCE(last_active, 0) FROM users WHERE banned=0 AND approved=1 AND unreachable=0"
    ) as cursor:
        rows = await cursor.fetchall()
    for u_id, last_act in rows:
        ACTIVE_USERS[str(u_id)] = float(last_act or 0.0)
    logging.info(f"Loaded {len(ACTIVE_USERS)} active users into RAM cache.")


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
                            unreachable INTEGER DEFAULT 0
                        )''')
        # Purane users ke liye automatic migration
        for alter_sql in [
            "ALTER TABLE users ADD COLUMN approved INTEGER DEFAULT 1",
            "ALTER TABLE users ADD COLUMN vip INTEGER DEFAULT 0",
            "ALTER TABLE users ADD COLUMN unreachable INTEGER DEFAULT 0",
        ]:
            try:
                await db_conn.execute(alter_sql)
            except Exception:
                pass

        # Admin hamesha approved aur active rahega
        await db_conn.execute("UPDATE users SET approved=1, unreachable=0 WHERE user_id=?", (ADMIN_ID,))

        # New users ki 10 pending videos store karne ka table
        await db_conn.execute('''CREATE TABLE IF NOT EXISTS pending_videos (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            user_id TEXT,
                            file_id TEXT,
                            caption TEXT
                        )''')

        # Reply system ke liye message mapping table
        await db_conn.execute('''CREATE TABLE IF NOT EXISTS message_map (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            broadcast_id TEXT,
                            chat_id TEXT,
                            message_id INTEGER,
                            created_at REAL
                        )''')
        await db_conn.execute("CREATE INDEX IF NOT EXISTS idx_map_chat_msg ON message_map(chat_id, message_id)")
        await db_conn.execute("CREATE INDEX IF NOT EXISTS idx_map_bid ON message_map(broadcast_id)")

        # 7 din se purani reply mappings clean karein taake DB hamesha fast rahe
        cutoff = time.time() - (7 * 86400)
        await db_conn.execute("DELETE FROM message_map WHERE created_at < ?", (cutoff,))
        await db_conn.commit()

    await reload_active_users_cache()
    logging.info("Persistent Async SQLite Database (WAL Mode) Initialized.")


async def ensure_user(user_id_str: str, first_name: str):
    safe_name = html.escape(first_name or "Anonymous")
    async with db_conn.execute(
        "SELECT alias, media_count, banned, approved, vip, unreachable FROM users WHERE user_id=?",
        (user_id_str,)
    ) as cursor:
        user = await cursor.fetchone()

    if not user:
        alias = f"{random.choice(NAME_EMOJIS)} {safe_name}"
        current_time = time.time()
        is_approved = 1 if user_id_str == ADMIN_ID else 0
        async with db_write_lock:
            await db_conn.execute(
                "INSERT OR IGNORE INTO users (user_id, alias, media_count, banned, last_active, approved, vip, unreachable) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (user_id_str, alias, 0, 0, current_time, is_approved, 0, 0)
            )
            await db_conn.commit()
        if is_approved:
            ACTIVE_USERS[user_id_str] = current_time
        user = (alias, 0, 0, is_approved, 0, 0)
        logging.info(f"New User Registered: {alias} (Approved: {is_approved})")
    elif user[5]:  # User pehle unreachable tha, ab wapas aa gaya
        current_time = time.time()
        async with db_write_lock:
            await db_conn.execute(
                "UPDATE users SET unreachable=0, last_active=? WHERE user_id=?",
                (current_time, user_id_str)
            )
            await db_conn.commit()
        if not user[2] and user[3]:
            ACTIVE_USERS[user_id_str] = current_time

    return {
        "alias": user[0],
        "media_count": user[1] or 0,
        "banned": bool(user[2]),
        "approved": bool(user[3]),
        "vip": bool(user[4])
    }


def format_header(alias: str, is_vip: bool) -> str:
    if is_vip:
        return f"👑 <b>[VIP] {alias}</b>\n"
    return f"<b>{alias}</b>\n"


async def update_alias(user_id_str: str, new_alias: str):
    safe_alias = html.escape(new_alias.strip())
    async with db_write_lock:
        await db_conn.execute("UPDATE users SET alias=? WHERE user_id=?", (safe_alias, user_id_str))
        await db_conn.commit()
    return safe_alias


async def update_user_activity(user_id_str: str, increment: int = 1):
    now = time.time()
    if user_id_str in ACTIVE_USERS:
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
    for u_id in dead_ids:
        ACTIVE_USERS.pop(u_id, None)
    async with db_write_lock:
        await db_conn.executemany(
            "UPDATE users SET unreachable=1 WHERE user_id=?",
            [(u_id,) for u_id in dead_ids]
        )
        await db_conn.commit()
    logging.info(f"Marked {len(dead_ids)} blocked/deleted users as unreachable.")


async def get_stats():
    async with db_conn.execute("""
        SELECT
            COUNT(*),
            SUM(CASE WHEN banned=0 AND approved=1 AND unreachable=0 THEN 1 ELSE 0 END),
            SUM(CASE WHEN banned=0 AND approved=0 THEN 1 ELSE 0 END),
            SUM(CASE WHEN banned=1 THEN 1 ELSE 0 END),
            SUM(CASE WHEN vip=1 THEN 1 ELSE 0 END),
            SUM(CASE WHEN unreachable=1 AND banned=0 AND approved=1 THEN 1 ELSE 0 END)
        FROM users
    """) as c:
        row = await c.fetchone()
    return tuple(x or 0 for x in row)


async def admin_action(user_id_str: str, action: str):
    now = time.time()
    async with db_write_lock:
        if action == "ban":
            await db_conn.execute("UPDATE users SET banned=1 WHERE user_id=?", (user_id_str,))
            ACTIVE_USERS.pop(user_id_str, None)
        elif action == "unban":
            await db_conn.execute("UPDATE users SET banned=0, unreachable=0, last_active=? WHERE user_id=?", (now, user_id_str))
        elif action == "unbanall":
            await db_conn.execute("UPDATE users SET banned=0, last_active=?", (now,))
        await db_conn.commit()

    if action == "unban":
        async with db_conn.execute("SELECT approved FROM users WHERE user_id=?", (user_id_str,)) as c:
            r = await c.fetchone()
        if r and r[0]:
            ACTIVE_USERS[user_id_str] = now
    elif action == "unbanall":
        await reload_active_users_cache()


# ================== REPLY MAPPING HELPERS ==================
async def get_reply_map(chat_id_str: str, replied_msg_id: int) -> dict:
    """User ne jis message par reply kiya, uska har chat mein corresponding message_id nikalta hai."""
    if not replied_msg_id:
        return {}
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


# ================== ULTRA-FAST WORKER-POOL BROADCASTER ==================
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
            return chat_id_str, res, False
        except TelegramRetryAfter as e:
            await rate_limiter.backoff(e.retry_after)
            await asyncio.sleep(e.retry_after)
        except TelegramForbiddenError:
            return chat_id_str, None, True
        except TelegramBadRequest as e:
            err = str(e).lower()
            if "chat not found" in err or "deactivated" in err or "blocked" in err:
                return chat_id_str, None, True
            return chat_id_str, None, False
        except Exception as e:
            logging.error(f"Send Error ({chat_id}): {e}")
            await asyncio.sleep(0.5)
    return chat_id_str, None, False


async def broadcast_to_lobby(
    sender_id_str: str,
    func,
    origin_msg_ids: list = None,
    reply_map: dict = None,
    rate_cost: int = 1,
    **kwargs
):
    # Recently active users ko pehle deliver karein (zero DB read!)
    recipients = [
        u_id for u_id, _ in sorted(ACTIVE_USERS.items(), key=lambda item: item[1], reverse=True)
        if u_id != sender_id_str
    ]

    b_id = uuid.uuid4().hex
    now = time.time()
    mapped_rows = []
    dead_users = []

    # Sender ka apna message map karein taake koi us par reply kare toh sender ko bhi reply dikhe
    if origin_msg_ids:
        for m_id in origin_msg_ids:
            mapped_rows.append((b_id, sender_id_str, m_id, now))

    if not recipients:
        if mapped_rows:
            await save_message_mappings(mapped_rows)
        return

    queue = asyncio.Queue()
    for u_id_str in recipients:
        queue.put_nowait(u_id_str)

    async def worker():
        while True:
            try:
                u_id_str = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            try:
                target_reply_id = reply_map.get(u_id_str) if reply_map else None
                chat_id_str, res, is_dead = await safe_send(
                    int(u_id_str),
                    func,
                    rate_cost=rate_cost,
                    reply_to_id=target_reply_id,
                    **kwargs
                )
                if is_dead:
                    dead_users.append(chat_id_str)
                elif res:
                    if isinstance(res, list):
                        for msg in res:
                            mapped_rows.append((b_id, chat_id_str, msg.message_id, now))
                    elif hasattr(res, "message_id"):
                        mapped_rows.append((b_id, chat_id_str, res.message_id, now))
            finally:
                queue.task_done()

    num_workers = min(MAX_CONCURRENT_SENDS, len(recipients))
    await asyncio.gather(*(worker() for _ in range(num_workers)))

    if dead_users:
        asyncio.create_task(mark_users_unreachable(dead_users))
    if mapped_rows:
        asyncio.create_task(save_message_mappings(mapped_rows))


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
    album_cost = max(1, min(len(media_group), 5))
    await broadcast_to_lobby(
        sender_id_str,
        bot.send_media_group,
        origin_msg_ids=origin_ids,
        reply_map=reply_map,
        rate_cost=album_cost,
        media=media_group
    )


async def notify_approved_users(user_ids: list):
    if not user_ids:
        return
    queue = asyncio.Queue()
    for u_id in user_ids:
        queue.put_nowait(str(u_id))
    dead_users = []

    async def worker():
        while True:
            try:
                u_id_str = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            try:
                chat_id_str, _, is_dead = await safe_send(
                    int(u_id_str),
                    bot.send_message,
                    text=(
                        "🎉 <b>Approved! Welcome to the Media Lobby!</b>\n\n"
                        "You are now inside the Lobby. You can send and receive media freely."
                    ),
                    reply_markup=get_main_menu()
                )
                if is_dead:
                    dead_users.append(chat_id_str)
            finally:
                queue.task_done()

    num_workers = min(MAX_CONCURRENT_SENDS, len(user_ids))
    await asyncio.gather(*(worker() for _ in range(num_workers)))
    if dead_users:
        await mark_users_unreachable(dead_users)


# ================== ADMIN PANEL COMMANDS ==================
@dp.message(Command("users", "ban", "unban", "unbanall", "approveall", "vip", "unvip", "vips", "broadcast", "pin"))
async def admin_controls(message: Message):
    if str(message.from_user.id) != ADMIN_ID:
        return

    parts = message.text.split(" ", 1)
    command = parts[0].lower()

    if command == "/users":
        t, a, p, b, v, u = await get_stats()
        text = (
            f"📊 <b>BOT STATISTICS</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"👥 Total Users: {t}\n✅ Active (Reachable): {a}\n"
            f"👑 VIP Users: {v}\n⏳ Pending: {p}\n"
            f"🔕 Blocked/Dead: {u}\n🚫 Banned: {b}\n━━━━━━━━━━━━━━━━━━"
        )
        return await message.reply(text)

    if command == "/vips":
        async with db_conn.execute("SELECT user_id, alias FROM users WHERE vip=1") as c:
            vip_rows = await c.fetchall()
        if not vip_rows:
            return await message.reply("👑 Abhi koi VIP user nahi hai.")
        lines = [f"• <b>{alias}</b> — <code>{u_id}</code>" for u_id, alias in vip_rows]
        return await message.reply(f"👑 <b>VIP USERS ({len(vip_rows)})</b>\n━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines))

    if command in ["/vip", "/unvip"]:
        if len(parts) < 2:
            return await message.reply(f"⚠️ Usage: {command} USER_ID")
        target_id = parts[1].strip()

        async with db_conn.execute("SELECT alias, banned FROM users WHERE user_id=?", (target_id,)) as c:
            row = await c.fetchone()
        if not row:
            return await message.reply(f"⚠️ User <code>{target_id}</code> database mein nahi mila (unhone abhi bot start nahi kiya).")

        if command == "/vip":
            now = time.time()
            async with db_write_lock:
                await db_conn.execute(
                    "UPDATE users SET vip=1, approved=1, unreachable=0, last_active=? WHERE user_id=?",
                    (now, target_id)
                )
                await db_conn.execute("DELETE FROM pending_videos WHERE user_id=?", (target_id,))
                await db_conn.commit()
            if not row[1]:
                ACTIVE_USERS[target_id] = now
            try:
                await bot.send_message(
                    int(target_id),
                    "👑 <b>Congratulations! You are now a VIP Member!</b>\n\n"
                    "Aapke har message par ab 👑 <b>[VIP]</b> badge show hoga.",
                    reply_markup=get_main_menu()
                )
            except Exception:
                pass
            return await message.reply(f"👑 User <b>{row[0]}</b> (<code>{target_id}</code>) ab VIP ban gaya hai!")
        else:
            async with db_write_lock:
                await db_conn.execute("UPDATE users SET vip=0 WHERE user_id=?", (target_id,))
                await db_conn.commit()
            return await message.reply(f"✅ User <b>{row[0]}</b> (<code>{target_id}</code>) se VIP status hata diya gaya hai.")

    if command == "/approveall":
        now = time.time()
        async with db_write_lock:
            async with db_conn.execute("SELECT user_id FROM users WHERE approved=0 AND banned=0") as c:
                pending_rows = await c.fetchall()
            pending_ids = [str(row[0]) for row in pending_rows]

            await db_conn.execute("UPDATE users SET approved=1, last_active=? WHERE approved=0 AND banned=0", (now,))
            await db_conn.execute("DELETE FROM pending_videos")
            await db_conn.commit()

        for u_id in pending_ids:
            ACTIVE_USERS[u_id] = now

        if pending_ids:
            asyncio.create_task(notify_approved_users(pending_ids))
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
        asyncio.create_task(broadcast_to_lobby(
            ADMIN_ID, bot.send_message,
            origin_msg_ids=[message.message_id],
            text=f"📢 <b>ADMIN ANNOUNCEMENT</b>\n━━━━━━━━━━━━━━━━━━\n{html.escape(parts[1])}"
        ))
        await message.reply("✅ Broadcast started in background.")

    elif command == "/pin":
        if len(parts) < 2:
            return
        async def send_and_pin(chat_id: int, text: str, **kwargs):
            msg = await bot.send_message(chat_id, f"📌 <b>PINNED LINK</b>\n━━━━━━━━━━━━━━━━━━\n{html.escape(text)}")
            await bot.pin_chat_message(chat_id, msg.message_id)
            return msg

        asyncio.create_task(broadcast_to_lobby(ADMIN_ID, send_and_pin, rate_cost=2, text=parts[1]))
        await message.reply("✅ Pinning message across lobby.")


# ================== ALIAS COMMAND (/alias) ==================
@dp.message(Command("alias"))
async def alias_command(message: Message):
    if message.chat.type != "private":
        return

    user_id_str = str(message.from_user.id)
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
    u_data = await ensure_user(user_id_str, message.from_user.first_name or "Anonymous")

    if u_data["banned"]:
        return await message.answer("❌ You are blocked from this lobby.")

    # --- NEW USER VERIFICATION CHECK ---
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


# ================== INLINE BUTTONS (ADMIN REVIEW + LOBBY) ==================
@dp.callback_query()
async def button_handler(call: CallbackQuery):
    # --- MAIN BOT ADMIN APPROVE / REJECT ---
    if call.data.startswith("approve_") or call.data.startswith("reject_"):
        if str(call.from_user.id) != ADMIN_ID:
            return await call.answer("❌ Only Admin can do this.", show_alert=True)

        action, target_id = call.data.split("_", 1)

        async with db_conn.execute("SELECT alias, vip, banned FROM users WHERE user_id=?", (target_id,)) as c:
            user_row = await c.fetchone()
        async with db_conn.execute("SELECT file_id, caption FROM pending_videos WHERE user_id=? ORDER BY id ASC", (target_id,)) as c:
            video_rows = await c.fetchall()

        if action == "approve":
            now = time.time()
            async with db_write_lock:
                await db_conn.execute(
                    "UPDATE users SET approved=1, unreachable=0, last_active=? WHERE user_id=?",
                    (now, target_id)
                )
                await db_conn.execute("DELETE FROM pending_videos WHERE user_id=?", (target_id,))
                await db_conn.commit()

            if user_row and not user_row[2]:
                ACTIVE_USERS[target_id] = now

            # User ki 10 approved videos lobby mein broadcast karein
            if video_rows and user_row:
                alias, is_vip = user_row[0], bool(user_row[1])
                asyncio.create_task(update_user_activity(target_id, increment=len(video_rows)))
                header_text = format_header(alias, is_vip)

                media_group = []
                for i, (f_id, cap) in enumerate(video_rows[:10]):
                    caption = f"{header_text}\n{cap}" if (i == 0 and cap) else (header_text if i == 0 else "")
                    media_group.append(InputMediaVideo(media=f_id, caption=caption))

                album_cost = max(1, min(len(media_group), 5))
                asyncio.create_task(
                    broadcast_to_lobby(target_id, bot.send_media_group, rate_cost=album_cost, media=media_group)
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

            try:
                await call.message.edit_text(
                    f"{call.message.html_text}\n\n✅ <b>STATUS: APPROVED (Added to Lobby)</b>",
                    reply_markup=None
                )
            except Exception:
                pass
            return await call.answer("✅ User Approved!", show_alert=True)

        elif action == "reject":
            async with db_write_lock:
                await db_conn.execute("UPDATE users SET approved=0 WHERE user_id=?", (target_id,))
                await db_conn.execute("DELETE FROM pending_videos WHERE user_id=?", (target_id,))
                await db_conn.commit()
            ACTIVE_USERS.pop(target_id, None)

            try:
                await bot.send_message(
                    int(target_id),
                    "❌ <b>Verification Rejected!</b>\n\n"
                    "Please send <b>10 videos</b> to get approved into the Lobby."
                )
            except Exception:
                pass

            try:
                await call.message.edit_text(
                    f"{call.message.html_text}\n\n❌ <b>STATUS: REJECTED</b>",
                    reply_markup=None
                )
            except Exception:
                pass
            return await call.answer("❌ User Rejected!", show_alert=True)

    # --- NORMAL USER BUTTONS ---
    user_id_str = str(call.from_user.id)
    u_data = await ensure_user(user_id_str, call.from_user.first_name or "Anonymous")
    if u_data["banned"]:
        return await call.answer("❌ You are blocked.", show_alert=True)
    if not u_data["approved"]:
        return await call.answer("⏳ Complete 10 video verification first.", show_alert=True)

    back_kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 Back", callback_data="back_start")]])

    if call.data == "choose_alias":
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
        t, a, p, b, v, u = await get_stats()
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

            # Sirf Video allow hai (Text ya Photo nahi)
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

            # 10 videos complete -> Direct Admin ko Main Bot mein bhejein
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

            try:
                await bot.send_media_group(chat_id=int(ADMIN_ID), media=media_group)
                await bot.send_message(
                    chat_id=int(ADMIN_ID),
                    text=(
                        f"🆕 <b>NEW USER VERIFICATION</b>\n━━━━━━━━━━━━━━━━━━\n"
                        f"👤 <b>Alias:</b> {user['alias']}\n"
                        f"🆔 <b>User ID:</b> <code>{user_id_str}</code>\n"
                        f"🎥 <b>Videos:</b> {len(all_videos)}/{REQUIRED_VIDEOS}\n━━━━━━━━━━━━━━━━━━\n"
                        f"Approve or Reject this user:"
                    ),
                    reply_markup=review_kb
                )
                await message.reply(
                    "✅ <b>10/10 videos received!</b>\n"
                    "Your videos have been sent to Admin for review. Once approved, you will enter the Lobby."
                )
            except Exception as e:
                logging.error(f"Admin Send Error: {e}")
                await message.reply("⚠️ Error sending to Admin. Please try again later.")
        return

    # --- APPROVED USER NORMAL LOBBY FLOW ---
    asyncio.create_task(update_user_activity(user_id_str))
    header_text = format_header(user["alias"], user["vip"])

    replied_msg_id = message.reply_to_message.message_id if message.reply_to_message else None

    # --- 1. TEXT ---
    if message.text:
        reply_map = await get_reply_map(user_id_str, replied_msg_id) if replied_msg_id else {}
        full_text = f"{header_text}━━━━━━━━━━\n{html.escape(message.text)}"
        asyncio.create_task(broadcast_to_lobby(
            user_id_str,
            bot.send_message,
            origin_msg_ids=[message.message_id],
            reply_map=reply_map,
            text=full_text
        ))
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
            asyncio.create_task(broadcast_to_lobby(
                user_id_str,
                bot.send_photo,
                origin_msg_ids=[message.message_id],
                reply_map=reply_map,
                photo=file_id,
                caption=caption
            ))
        else:
            asyncio.create_task(broadcast_to_lobby(
                user_id_str,
                bot.send_video,
                origin_msg_ids=[message.message_id],
                reply_map=reply_map,
                video=file_id,
                caption=caption
            ))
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
    await bot.delete_webhook(drop_pending_updates=True)
    logging.info("🚀 Ultra-Fast Media Lobby Bot is LIVE on Railway!")
    try:
        await dp.start_polling(bot)
    finally:
        if db_conn:
            await db_conn.close()


if __name__ == "__main__":
    asyncio.run(main())
