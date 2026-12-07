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

NAME_EMOJIS = ["🦊", "🐯", "🐶", "🐼", "🦁", "🐰", "🦄", "🐉", "🦉", "🐙", "🦅", "🐺"]

bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode="HTML"))
dp = Dispatcher()

broadcast_semaphore = asyncio.Semaphore(25)
ALBUMS = {}
USER_LOCKS = defaultdict(asyncio.Lock)
WAITING_ALIAS = set()

# ================== ULTRA-FAST ASYNC SQLITE (WAL MODE) ==================
async def init_db():
    os.makedirs(os.path.dirname(DB_FILE), exist_ok=True)
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("PRAGMA journal_mode=WAL;")
        await db.execute("PRAGMA synchronous=NORMAL;")
        await db.execute('''CREATE TABLE IF NOT EXISTS users (
                            user_id TEXT PRIMARY KEY,
                            alias TEXT,
                            media_count INTEGER DEFAULT 0,
                            banned INTEGER DEFAULT 0,
                            last_active REAL,
                            approved INTEGER DEFAULT 0,
                            vip INTEGER DEFAULT 0
                        )''')
        # Purane users ke liye automatic migration
        try:
            await db.execute("ALTER TABLE users ADD COLUMN approved INTEGER DEFAULT 1")
        except Exception:
            pass
        try:
            await db.execute("ALTER TABLE users ADD COLUMN vip INTEGER DEFAULT 0")
        except Exception:
            pass

        # Admin hamesha approved rahega
        await db.execute("UPDATE users SET approved=1 WHERE user_id=?", (ADMIN_ID,))

        # New users ki 10 pending IPCam videos store karne ka table
        await db.execute('''CREATE TABLE IF NOT EXISTS pending_videos (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            user_id TEXT,
                            file_id TEXT,
                            caption TEXT
                        )''')

        # Reply system ke liye message mapping table
        await db.execute('''CREATE TABLE IF NOT EXISTS message_map (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            broadcast_id TEXT,
                            chat_id TEXT,
                            message_id INTEGER,
                            created_at REAL
                        )''')
        await db.execute("CREATE INDEX IF NOT EXISTS idx_map_chat_msg ON message_map(chat_id, message_id)")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_map_bid ON message_map(broadcast_id)")

        # 7 din se purani reply mappings clean karein taake DB hamesha fast rahe
        cutoff = time.time() - (7 * 86400)
        await db.execute("DELETE FROM message_map WHERE created_at < ?", (cutoff,))
        await db.commit()
    logging.info("Async SQLite Database (WAL Mode) Initialized.")

async def ensure_user(user_id_str: str, first_name: str):
    safe_name = html.escape(first_name or "Anonymous")
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute(
            "SELECT alias, media_count, banned, approved, vip FROM users WHERE user_id=?",
            (user_id_str,)
        ) as cursor:
            user = await cursor.fetchone()

        if not user:
            alias = f"{random.choice(NAME_EMOJIS)} {safe_name}"
            current_time = time.time()
            is_approved = 1 if user_id_str == ADMIN_ID else 0
            await db.execute(
                "INSERT INTO users (user_id, alias, media_count, banned, last_active, approved, vip) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (user_id_str, alias, 0, 0, current_time, is_approved, 0)
            )
            await db.commit()
            user = (alias, 0, 0, is_approved, 0)
            logging.info(f"New User Registered: {alias} (Approved: {is_approved})")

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
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("UPDATE users SET alias=? WHERE user_id=?", (safe_alias, user_id_str))
        await db.commit()
    return safe_alias

async def update_user_activity(user_id_str: str, increment: int = 1):
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute(
            "UPDATE users SET media_count = COALESCE(media_count, 0) + ?, last_active=? WHERE user_id=?",
            (increment, time.time(), user_id_str)
        )
        await db.commit()

async def get_stats():
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute("SELECT COUNT(*) FROM users") as c:
            total = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE banned=0 AND approved=1") as c:
            active = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE banned=0 AND approved=0") as c:
            pending = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE banned=1") as c:
            banned = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE vip=1") as c:
            vips = (await c.fetchone())[0]
    return total, active, pending, banned, vips

async def admin_action(user_id_str: str, action: str):
    async with aiosqlite.connect(DB_FILE) as db:
        if action == "ban":
            await db.execute("UPDATE users SET banned=1 WHERE user_id=?", (user_id_str,))
        elif action == "unban":
            await db.execute("UPDATE users SET banned=0, last_active=? WHERE user_id=?", (time.time(), user_id_str))
        elif action == "unbanall":
            await db.execute("UPDATE users SET banned=0, last_active=?", (time.time(),))
        await db.commit()

# ================== REPLY MAPPING HELPERS ==================
async def get_reply_map(chat_id_str: str, replied_msg_id: int) -> dict:
    """User ne jis message par reply kiya, uska har chat mein corresponding message_id nikalta hai."""
    if not replied_msg_id:
        return {}
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute(
            "SELECT broadcast_id FROM message_map WHERE chat_id=? AND message_id=? ORDER BY id DESC LIMIT 1",
            (chat_id_str, replied_msg_id)
        ) as c:
            row = await c.fetchone()
        if not row:
            return {}
        b_id = row[0]
        async with db.execute(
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
    async with aiosqlite.connect(DB_FILE) as db:
        await db.executemany(
            "INSERT INTO message_map (broadcast_id, chat_id, message_id, created_at) VALUES (?, ?, ?, ?)",
            rows
        )
        await db.commit()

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

# ================== ULTRA-FAST ASYNC BROADCASTER (WITH REPLY SUPPORT) ==================
async def safe_send(chat_id: int, func, reply_to_id: int = None, **kwargs):
    async with broadcast_semaphore:
        call_kwargs = dict(kwargs)
        if reply_to_id:
            call_kwargs["reply_parameters"] = ReplyParameters(
                message_id=reply_to_id,
                allow_sending_without_reply=True
            )
        for _ in range(3):
            try:
                res = await func(chat_id=chat_id, **call_kwargs)
                return str(chat_id), res
            except TelegramRetryAfter as e:
                await asyncio.sleep(e.retry_after)
            except (TelegramForbiddenError, TelegramBadRequest):
                return str(chat_id), None
            except Exception as e:
                logging.error(f"Send Error ({chat_id}): {e}")
                await asyncio.sleep(1)
        return str(chat_id), None

async def broadcast_to_lobby(
    sender_id_str: str,
    func,
    origin_msg_ids: list = None,
    reply_map: dict = None,
    **kwargs
):
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute("SELECT user_id FROM users WHERE banned=0 AND approved=1") as cursor:
            users_list = await cursor.fetchall()

    b_id = uuid.uuid4().hex
    now = time.time()
    mapped_rows = []

    # Sender ka apna message map karein taake koi us par reply kare toh sender ko bhi reply dikhe
    if origin_msg_ids:
        for m_id in origin_msg_ids:
            mapped_rows.append((b_id, sender_id_str, m_id, now))

    tasks = []
    results = []
    for (u_id,) in users_list:
        u_id_str = str(u_id)
        if u_id_str == sender_id_str:
            continue

        target_reply_id = reply_map.get(u_id_str) if reply_map else None
        tasks.append(safe_send(int(u_id), func, reply_to_id=target_reply_id, **kwargs))

        if len(tasks) >= 25:
            results.extend(await asyncio.gather(*tasks))
            tasks = []
            await asyncio.sleep(1)

    if tasks:
        results.extend(await asyncio.gather(*tasks))

    # Har recipient ko jo message gaya, uska message_id save karein
    for chat_id_str, res in results:
        if not res:
            continue
        if isinstance(res, list):
            for msg in res:
                mapped_rows.append((b_id, chat_id_str, msg.message_id, now))
        elif hasattr(res, "message_id"):
            mapped_rows.append((b_id, chat_id_str, res.message_id, now))

    if mapped_rows:
        await save_message_mappings(mapped_rows)

async def broadcast_album(group_id: str, sender_id_str: str, header_text: str, reply_to_msg_id: int = None):
    await asyncio.sleep(2.0)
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
    await broadcast_to_lobby(
        sender_id_str,
        bot.send_media_group,
        origin_msg_ids=origin_ids,
        reply_map=reply_map,
        media=media_group
    )

async def notify_approved_users(user_ids: list):
    tasks = []
    for u_id in user_ids:
        tasks.append(safe_send(
            int(u_id),
            bot.send_message,
            text=(
                "🎉 <b>Approved! Welcome to the Media Lobby!</b>\n\n"
                "You are now inside the Lobby. You can send and receive media freely."
            ),
            reply_markup=get_main_menu()
        ))
        if len(tasks) >= 25:
            await asyncio.gather(*tasks)
            tasks = []
            await asyncio.sleep(1)
    if tasks:
        await asyncio.gather(*tasks)

# ================== ADMIN PANEL COMMANDS ==================
@dp.message(Command("users", "ban", "unban", "unbanall", "approveall", "vip", "unvip", "vips", "broadcast", "pin"))
async def admin_controls(message: Message):
    if str(message.from_user.id) != ADMIN_ID:
        return

    parts = message.text.split(" ", 1)
    command = parts[0].lower()

    if command == "/users":
        t, a, p, b, v = await get_stats()
        text = (
            f"📊 <b>BOT STATISTICS</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"👥 Total Users: {t}\n✅ Active (Approved): {a}\n"
            f"👑 VIP Users: {v}\n⏳ Pending: {p}\n🚫 Banned: {b}\n━━━━━━━━━━━━━━━━━━"
        )
        return await message.reply(text)

    if command == "/vips":
        async with aiosqlite.connect(DB_FILE) as db:
            async with db.execute("SELECT user_id, alias FROM users WHERE vip=1") as c:
                vip_rows = await c.fetchall()
        if not vip_rows:
            return await message.reply("👑 Abhi koi VIP user nahi hai.")
        lines = [f"• <b>{alias}</b> — <code>{u_id}</code>" for u_id, alias in vip_rows]
        return await message.reply(f"👑 <b>VIP USERS ({len(vip_rows)})</b>\n━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines))

    if command in ["/vip", "/unvip"]:
        if len(parts) < 2:
            return await message.reply(f"⚠️ Usage: {command} USER_ID")
        target_id = parts[1].strip()

        async with aiosqlite.connect(DB_FILE) as db:
            async with db.execute("SELECT alias FROM users WHERE user_id=?", (target_id,)) as c:
                row = await c.fetchone()
            if not row:
                return await message.reply(f"⚠️ User <code>{target_id}</code> database mein nahi mila (unhone abhi bot start nahi kiya).")

            if command == "/vip":
                await db.execute("UPDATE users SET vip=1, approved=1, last_active=? WHERE user_id=?", (time.time(), target_id))
                await db.execute("DELETE FROM pending_videos WHERE user_id=?", (target_id,))
                await db.commit()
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
                await db.execute("UPDATE users SET vip=0 WHERE user_id=?", (target_id,))
                await db.commit()
                return await message.reply(f"✅ User <b>{row[0]}</b> (<code>{target_id}</code>) se VIP status hata diya gaya hai.")

    if command == "/approveall":
        async with aiosqlite.connect(DB_FILE) as db:
            async with db.execute("SELECT user_id FROM users WHERE approved=0 AND banned=0") as c:
                pending_rows = await c.fetchall()
            pending_ids = [row[0] for row in pending_rows]

            await db.execute("UPDATE users SET approved=1, last_active=? WHERE approved=0 AND banned=0", (time.time(),))
            await db.execute("DELETE FROM pending_videos")
            await db.commit()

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

        asyncio.create_task(broadcast_to_lobby(ADMIN_ID, send_and_pin, text=parts[1]))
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
        return await message.answer("⏳ Complete 10 IPCam video verification first.")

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
        async with aiosqlite.connect(DB_FILE) as db:
            async with db.execute("SELECT COUNT(*) FROM pending_videos WHERE user_id=?", (user_id_str,)) as c:
                count = (await c.fetchone())[0]

        remaining = max(0, REQUIRED_VIDEOS - count)
        if remaining == 0:
            welcome_text = (
                f"👋 <b>Welcome, {u_data['alias']}!</b>\n\n"
                f"⏳ Your <b>10 IPCam videos</b> have been sent for Admin review.\n"
                f"You will automatically enter the Lobby once approved."
            )
        else:
            welcome_text = (
                f"👋 <b>Welcome to the Media Lobby, {u_data['alias']}!</b>\n\n"
                f"🔐 <b>VERIFICATION REQUIRED — ONLY IPCAM</b>\n"
                f"To join the Lobby, please send <b>{remaining} videos (ONLY IPCam)</b>.\n\n"
                f"⚠️ <b>Note:</b> Only IPCam videos are accepted. Once Admin approves, you will be added to the Lobby!"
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

        async with aiosqlite.connect(DB_FILE) as db:
            async with db.execute("SELECT alias, vip FROM users WHERE user_id=?", (target_id,)) as c:
                user_row = await c.fetchone()
            async with db.execute("SELECT file_id, caption FROM pending_videos WHERE user_id=? ORDER BY id ASC", (target_id,)) as c:
                video_rows = await c.fetchall()

            if action == "approve":
                await db.execute("UPDATE users SET approved=1, last_active=? WHERE user_id=?", (time.time(), target_id))
                await db.execute("DELETE FROM pending_videos WHERE user_id=?", (target_id,))
                await db.commit()

                # User ki 10 approved videos lobby mein broadcast karein
                if video_rows and user_row:
                    alias, is_vip = user_row[0], bool(user_row[1])
                    await update_user_activity(target_id, increment=len(video_rows))
                    header_text = format_header(alias, is_vip)

                    media_group = []
                    for i, (f_id, cap) in enumerate(video_rows[:10]):
                        caption = f"{header_text}\n{cap}" if (i == 0 and cap) else (header_text if i == 0 else "")
                        media_group.append(InputMediaVideo(media=f_id, caption=caption))

                    asyncio.create_task(broadcast_to_lobby(target_id, bot.send_media_group, media=media_group))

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
                await db.execute("UPDATE users SET approved=0 WHERE user_id=?", (target_id,))
                await db.execute("DELETE FROM pending_videos WHERE user_id=?", (target_id,))
                await db.commit()

                try:
                    await bot.send_message(
                        int(target_id),
                        "❌ <b>Verification Rejected!</b>\n\n"
                        "Please send <b>only IPCam video</b> (10 videos) to get approved into the Lobby."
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
        return await call.answer("⏳ Complete 10 IPCam video verification first.", show_alert=True)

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
        t, a, p, b, v = await get_stats()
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

    # --- UNAPPROVED NEW USER: 10 IPCAM VIDEO VERIFICATION ---
    if not user["approved"]:
        async with USER_LOCKS[user_id_str]:
            async with aiosqlite.connect(DB_FILE) as db:
                async with db.execute("SELECT COUNT(*) FROM pending_videos WHERE user_id=?", (user_id_str,)) as c:
                    current_count = (await c.fetchone())[0]

                if current_count >= REQUIRED_VIDEOS:
                    return await message.reply("⏳ Your 10 IPCam videos are already under Admin review. Please wait for approval.")

                # Sirf Video allow hai (Text ya Photo nahi)
                if not message.video:
                    rem = REQUIRED_VIDEOS - current_count
                    return await message.reply(f"⚠️ Please send <b>ONLY IPCam videos</b> ({rem} videos remaining).")

                file_id = message.video.file_id
                raw_caption = html.escape(message.caption or "")

                await db.execute(
                    "INSERT INTO pending_videos (user_id, file_id, caption) VALUES (?, ?, ?)",
                    (user_id_str, file_id, raw_caption)
                )
                await db.commit()
                new_count = current_count + 1

                if new_count < REQUIRED_VIDEOS:
                    return await message.reply(
                        f"✅ <b>{new_count}/{REQUIRED_VIDEOS}</b> IPCam video received! "
                        f"Send <b>{REQUIRED_VIDEOS - new_count}</b> more (ONLY IPCam)."
                    )

                # 10 videos complete -> Direct Admin ko Main Bot mein bhejein
                async with db.execute("SELECT file_id, caption FROM pending_videos WHERE user_id=? ORDER BY id ASC", (user_id_str,)) as c:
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
                        f"🆕 <b>NEW USER VERIFICATION (ONLY IPCAM)</b>\n━━━━━━━━━━━━━━━━━━\n"
                        f"👤 <b>Alias:</b> {user['alias']}\n"
                        f"🆔 <b>User ID:</b> <code>{user_id_str}</code>\n"
                        f"🎥 <b>Videos:</b> {len(all_videos)}/{REQUIRED_VIDEOS}\n━━━━━━━━━━━━━━━━━━\n"
                        f"Approve or Reject this user:"
                    ),
                    reply_markup=review_kb
                )
                await message.reply(
                    "✅ <b>10/10 IPCam videos received!</b>\n"
                    "Your videos have been sent to Admin for review. Once approved, you will enter the Lobby."
                )
            except Exception as e:
                logging.error(f"Admin Send Error: {e}")
                await message.reply("⚠️ Error sending to Admin. Please try again later.")
        return

    # --- APPROVED USER NORMAL LOBBY FLOW ---
    await update_user_activity(user_id_str)
    header_text = format_header(user["alias"], user["vip"])

    replied_msg_id = message.reply_to_message.message_id if message.reply_to_message else None

    # --- 1. TEXT ---
    if message.text:
        reply_map = await get_reply_map(user_id_str, replied_msg_id) if replied_msg_id else {}
        await message.reply("✅ <i>Broadcasted.</i>")
        full_text = f"{header_text}━━━━━━━━━━\n{html.escape(message.text)}"
        asyncio.create_task(broadcast_to_lobby(
            user_id_str,
            bot.send_message,
            origin_msg_ids=[message.message_id],
            reply_map=reply_map,
            text=full_text
        ))
        return

    # --- 2. PHOTO / VIDEO / ALBUM ---
    is_photo = message.photo is not None
    file_id = message.photo[-1].file_id if is_photo else message.video.file_id
    raw_caption = html.escape(message.caption or "")
    group_id = message.media_group_id

    if not group_id:
        reply_map = await get_reply_map(user_id_str, replied_msg_id) if replied_msg_id else {}
        await message.reply("✅ <i>Broadcasted instantly.</i>")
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
    else:
        if group_id not in ALBUMS:
            ALBUMS[group_id] = []
            await message.reply("✅ <i>Album Broadcasted!</i>")
            asyncio.create_task(broadcast_album(group_id, user_id_str, header_text, replied_msg_id))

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
    await dp.start_polling(bot)

if __name__ == "__main__":
    asyncio.run(main())
