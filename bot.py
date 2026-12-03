import asyncio
from collections import defaultdict
import html
import logging
import os
import random
import time
import aiosqlite
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.filters import Command
from aiogram.types import (
    Message, InlineKeyboardMarkup, InlineKeyboardButton,
    CallbackQuery, InputMediaPhoto, InputMediaVideo
)
from aiogram.exceptions import TelegramRetryAfter, TelegramForbiddenError, TelegramBadRequest

# ================== LOGGING SETUP ==================
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# ================== CONFIGURATION ==================
BOT_TOKEN = "9012860785:AAHeSk1MKpN43OlhvHzHyiGYY1LxVl7pfVo"
DB_FILE = "/data/lobby.db"
ADMIN_ID = "8633391285"
ADMIN_CHANNEL_ID = -1006017369349  # <-- YAHAN APNE PRIVATE ADMIN CHANNEL KI ID LAGAYEIN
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
                            approved INTEGER DEFAULT 0
                        )''')
        # Purane users ke liye automatic migration (sab purane users approved rahenge)
        try:
            await db.execute("ALTER TABLE users ADD COLUMN approved INTEGER DEFAULT 1")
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
        await db.commit()
    logging.info("Async SQLite Database (WAL Mode) Initialized.")

async def ensure_user(user_id_str: str, first_name: str):
    safe_name = html.escape(first_name or "Anonymous")
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute(
            "SELECT alias, media_count, banned, approved FROM users WHERE user_id=?",
            (user_id_str,)
        ) as cursor:
            user = await cursor.fetchone()

        if not user:
            alias = f"{random.choice(NAME_EMOJIS)} {safe_name}"
            current_time = time.time()
            is_approved = 1 if user_id_str == ADMIN_ID else 0
            await db.execute(
                "INSERT INTO users (user_id, alias, media_count, banned, last_active, approved) VALUES (?, ?, ?, ?, ?, ?)",
                (user_id_str, alias, 0, 0, current_time, is_approved)
            )
            await db.commit()
            user = (alias, 0, 0, is_approved)
            logging.info(f"New User Registered: {alias} (Approved: {is_approved})")

    return {
        "alias": user[0],
        "media_count": user[1] or 0,
        "banned": bool(user[2]),
        "approved": bool(user[3])
    }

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
    return total, active, pending, banned

async def admin_action(user_id_str: str, action: str):
    async with aiosqlite.connect(DB_FILE) as db:
        if action == "ban":
            await db.execute("UPDATE users SET banned=1 WHERE user_id=?", (user_id_str,))
        elif action == "unban":
            await db.execute("UPDATE users SET banned=0, last_active=? WHERE user_id=?", (time.time(), user_id_str))
        elif action == "unbanall":
            await db.execute("UPDATE users SET banned=0, last_active=?", (time.time(),))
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

# ================== ULTRA-FAST ASYNC BROADCASTER (NO AUTO-BAN) ==================
async def safe_send(chat_id: int, func, **kwargs):
    async with broadcast_semaphore:
        for _ in range(3):
            try:
                await func(chat_id=chat_id, **kwargs)
                break
            except TelegramRetryAfter as e:
                await asyncio.sleep(e.retry_after)
            except (TelegramForbiddenError, TelegramBadRequest):
                break
            except Exception as e:
                logging.error(f"Send Error ({chat_id}): {e}")
                await asyncio.sleep(1)

async def broadcast_to_lobby(sender_id_str: str, func, **kwargs):
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute("SELECT user_id FROM users WHERE banned=0 AND approved=1") as cursor:
            users_list = await cursor.fetchall()

    tasks = []
    for (u_id,) in users_list:
        if str(u_id) == sender_id_str:
            continue

        tasks.append(safe_send(int(u_id), func, **kwargs))

        if len(tasks) >= 25:
            await asyncio.gather(*tasks)
            tasks = []
            await asyncio.sleep(1)

    if tasks:
        await asyncio.gather(*tasks)

async def broadcast_album(group_id: str, sender_id_str: str, header_text: str):
    await asyncio.sleep(2.0)
    album_items = ALBUMS.pop(group_id, [])
    if not album_items:
        return

    media_group = []
    for i, item in enumerate(album_items):
        caption = f"{header_text}\n{item['caption']}" if (i == 0 and item["caption"]) else (header_text if i == 0 else "")
        if item["type"] == "photo":
            media_group.append(InputMediaPhoto(media=item["file_id"], caption=caption))
        else:
            media_group.append(InputMediaVideo(media=item["file_id"], caption=caption))

    await broadcast_to_lobby(sender_id_str, bot.send_media_group, media=media_group)

# ================== ADMIN PANEL COMMANDS ==================
@dp.message(Command("users", "ban", "unban", "unbanall", "broadcast", "pin"))
async def admin_controls(message: Message):
    if str(message.from_user.id) != ADMIN_ID:
        return

    parts = message.text.split(" ", 1)
    command = parts[0].lower()

    if command == "/users":
        t, a, p, b = await get_stats()
        text = (
            f"📊 <b>BOT STATISTICS</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"👥 Total Users: {t}\n✅ Active (Approved): {a}\n⏳ Pending: {p}\n🚫 Banned: {b}\n━━━━━━━━━━━━━━━━━━"
        )
        return await message.reply(text)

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
            text=f"📢 <b>ADMIN ANNOUNCEMENT</b>\n━━━━━━━━━━━━━━━━━━\n{html.escape(parts[1])}"
        ))
        await message.reply("✅ Broadcast started in background.")

    elif command == "/pin":
        if len(parts) < 2:
            return
        async def send_and_pin(chat_id: int, text: str):
            msg = await bot.send_message(chat_id, f"📌 <b>PINNED LINK</b>\n━━━━━━━━━━━━━━━━━━\n{html.escape(text)}")
            await bot.pin_chat_message(chat_id, msg.message_id)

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

    welcome_text = (
        f"👋 <b>Welcome to the Media Lobby, {u_data['alias']}!</b>\n\n"
        f"Drop Text, Photo, or Video to broadcast instantly."
    )
    try:
        await message.answer_photo(WELCOME_IMAGE, caption=welcome_text, reply_markup=get_main_menu())
    except Exception:
        await message.answer(welcome_text, reply_markup=get_main_menu())

# ================== INLINE BUTTONS (ADMIN CHANNEL + LOBBY) ==================
@dp.callback_query()
async def button_handler(call: CallbackQuery):
    # --- ADMIN CHANNEL APPROVE / REJECT ---
    if call.data.startswith("approve_") or call.data.startswith("reject_"):
        action, target_id = call.data.split("_", 1)

        async with aiosqlite.connect(DB_FILE) as db:
            async with db.execute("SELECT alias FROM users WHERE user_id=?", (target_id,)) as c:
                user_row = await c.fetchone()
            async with db.execute("SELECT file_id, caption FROM pending_videos WHERE user_id=? ORDER BY id ASC", (target_id,)) as c:
                video_rows = await c.fetchall()

            if action == "approve":
                await db.execute("UPDATE users SET approved=1, last_active=? WHERE user_id=?", (time.time(), target_id))
                await db.execute("DELETE FROM pending_videos WHERE user_id=?", (target_id,))
                await db.commit()

                # User ki 10 approved videos lobby mein broadcast karein
                if video_rows and user_row:
                    alias = user_row[0]
                    await update_user_activity(target_id, increment=len(video_rows))
                    header_text = f"<b>{alias}</b>\n"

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
        text = (
            f"👤 <b>Your Profile</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"<b>Alias:</b> {u_data['alias']}\n"
            f"<b>Sent:</b> {u_data['media_count']}\n━━━━━━━━━━━━━━━━━━"
        )
        if call.message.photo:
            await call.message.edit_caption(caption=text, reply_markup=profile_kb)
        else:
            await call.message.edit_text(text, reply_markup=profile_kb)

    elif call.data == "lobby_stats":
        t, a, p, b = await get_stats()
        text = f"🌐 <b>Live Lobby Stats</b>\n━━━━━━━━━━━━━━━━━━\n👥 <b>Active Users:</b> {a}\n━━━━━━━━━━━━━━━━━━"
        if call.message.photo:
            await call.message.edit_caption(caption=text, reply_markup=back_kb)
        else:
            await call.message.edit_text(text, reply_markup=back_kb)

    elif call.data == "back_start":
        text = f"👋 <b>Welcome back, {u_data['alias']}!</b>\n\nChoose an option below."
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

                # 10 videos complete -> Private Admin Channel mein bhejein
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
                await bot.send_media_group(chat_id=ADMIN_CHANNEL_ID, media=media_group)
                await bot.send_message(
                    chat_id=ADMIN_CHANNEL_ID,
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
                logging.error(f"Admin Channel Send Error: {e}")
                await message.reply("⚠️ Error sending to Admin channel. Please contact Admin.")
        return

    # --- APPROVED USER NORMAL LOBBY FLOW ---
    await update_user_activity(user_id_str)
    header_text = f"<b>{user['alias']}</b>\n"

    # --- 1. TEXT ---
    if message.text:
        await message.reply("✅ <i>Broadcasted.</i>")
        full_text = f"{header_text}━━━━━━━━━━\n{html.escape(message.text)}"
        asyncio.create_task(broadcast_to_lobby(user_id_str, bot.send_message, text=full_text))
        return

    # --- 2. PHOTO / VIDEO / ALBUM ---
    is_photo = message.photo is not None
    file_id = message.photo[-1].file_id if is_photo else message.video.file_id
    raw_caption = html.escape(message.caption or "")
    group_id = message.media_group_id

    if not group_id:
        await message.reply("✅ <i>Broadcasted instantly.</i>")
        caption = f"{header_text}\n{raw_caption}" if raw_caption else header_text
        if is_photo:
            asyncio.create_task(broadcast_to_lobby(user_id_str, bot.send_photo, photo=file_id, caption=caption))
        else:
            asyncio.create_task(broadcast_to_lobby(user_id_str, bot.send_video, video=file_id, caption=caption))
    else:
        if group_id not in ALBUMS:
            ALBUMS[group_id] = []
            await message.reply("✅ <i>Album Broadcasted!</i>")
            asyncio.create_task(broadcast_album(group_id, user_id_str, header_text))

        ALBUMS[group_id].append({
            "type": "photo" if is_photo else "video",
            "file_id": file_id,
            "caption": raw_caption
        })

# ================== MAIN STARTUP (RAILWAY POLLING) ==================
async def main():
    await init_db()
    await bot.delete_webhook(drop_pending_updates=True)
    logging.info("🚀 Ultra-Fast Media Lobby Bot is LIVE on Railway!")
    await dp.start_polling(bot)

if __name__ == "__main__":
    asyncio.run(main())
