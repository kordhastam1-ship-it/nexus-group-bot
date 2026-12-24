# -*- coding: utf-8 -*-
"""
Nexus Group Bot - مدیریت و نگهبانی گروه روبیکا
نیازمندی‌ها: aiohttp, aiosqlite
اجرای Render: python main.py
متغیرهای محیطی:
  TOKEN یا BOT_TOKEN = توکن ربات
  OWNER_ID = اختیاری؛ مالک را می‌توان از داخل ربات با /setowner تعیین کرد.

تمام فرمان‌های مدیریتی فقط برای مالک یا مدیران واقعی گروه اجرا می‌شوند.
برای تعیین مالک: در پیوی ربات فرمان /setowner را بفرستید؛ فقط اولین بار ممکن است.
"""

import asyncio
import logging
import os
import re
import time
from collections import defaultdict, deque

import aiohttp
import aiosqlite

BASE_URL = "https://botapi.rubika.ir/v3/"
TOKEN = os.getenv("BOT_TOKEN") or os.getenv("TOKEN", "")
OWNER_ID = os.getenv("OWNER_ID", "").strip()
DB_PATH = "nexus_bot.db"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
log = logging.getLogger("NEXUS")

SESSION = None
OFFSET_ID = None
ADMIN_CACHE = {}
ADMIN_CACHE_TTL = 60
recent_messages = defaultdict(lambda: deque(maxlen=12))
user_message_times = defaultdict(lambda: deque(maxlen=20))

# کلمات رکیک رایج؛ فهرست را می‌توان از داخل فایل گسترش داد.
BAD_WORDS = {
    "کیر", "کون", "کس", "جنده", "حرومزاده", "حرامزاده",
    "گوه", "ریدی", "بی ناموس", "بیناموس", "کص", "کسکش",
    "لاشی", "پفیوز", "مادرجنده"
}

DEFAULT_SETTINGS = {
    "ant link": 0,
    "ant spam": 1,
    "ant repeat": 1,
    "lock photo": 0,
    "lock gif": 0,
    "lock bad": 0,
    "chat enabled": 1,
}


async def db_init():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                chat_id TEXT NOT NULL,
                key TEXT NOT NULL,
                value TEXT NOT NULL,
                PRIMARY KEY(chat_id, key)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS warnings (
                chat_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                count INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(chat_id, user_id)
            )
        """)
        await db.commit()


async def owner_get():
    # مالک داخل دیتابیس ذخیره می‌شود تا نیازی به OWNER_ID در Render نباشد.
    if OWNER_ID:
        return OWNER_ID
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT value FROM settings WHERE chat_id='*' AND key='owner'"
        )
        row = await cur.fetchone()
        return row[0] if row else ""


async def owner_set(user_id):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT INTO settings(chat_id,key,value) VALUES('*','owner',?)
               ON CONFLICT(chat_id,key) DO UPDATE SET value=excluded.value""",
            (str(user_id),)
        )
        await db.commit()


async def setting_get(chat_id, key):
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT value FROM settings WHERE chat_id=? AND key=?",
            (str(chat_id), key)
        )
        row = await cur.fetchone()
        if row:
            return row[0] == "1"
    return bool(DEFAULT_SETTINGS.get(key, 0))


async def setting_set(chat_id, key, enabled):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT INTO settings(chat_id,key,value) VALUES(?,?,?)
               ON CONFLICT(chat_id,key) DO UPDATE SET value=excluded.value""",
            (str(chat_id), key, "1" if enabled else "0")
        )
        await db.commit()


async def api(method, payload=None):
    if not TOKEN:
        raise RuntimeError("توکن ربات در متغیر TOKEN یا BOT_TOKEN تنظیم نشده است.")
    url = f"{BASE_URL}{TOKEN}/{method}"
    async with SESSION.post(url, json=payload or {}, timeout=aiohttp.ClientTimeout(total=35)) as res:
        data = await res.json(content_type=None)
        return data


def response_data(result):
    if not isinstance(result, dict):
        return {}
    return result.get("data") or {}


async def send(chat_id, text, reply_to=None):
    payload = {"chat_id": str(chat_id), "text": str(text)}
    if reply_to:
        payload["reply_to_message_id"] = str(reply_to)
    try:
        result = await api("sendMessage", payload)
        if result.get("status") not in (None, "OK"):
            log.warning("sendMessage: %s", result)
        return result
    except Exception:
        log.exception("ارسال پیام ناموفق بود")
        return None


async def delete_message(chat_id, message_id):
    if not message_id:
        return
    try:
        await api("deleteMessage", {
            "chat_id": str(chat_id),
            "message_id": str(message_id)
        })
    except Exception:
        log.exception("حذف پیام ناموفق بود")


def as_text(value):
    return str(value or "").strip()


def get_message(update):
    if not isinstance(update, dict):
        return {}
    return update.get("new_message") or update.get("message") or {}


def get_chat_id(update, message):
    return as_text(message.get("chat_id") or update.get("chat_id"))


def get_sender_id(message):
    sender = message.get("sender_id") or message.get("author_id")
    if isinstance(sender, dict):
        return as_text(sender.get("user_id") or sender.get("id"))
    return as_text(sender)


def get_message_id(message):
    return as_text(message.get("message_id") or message.get("id"))


def get_message_text(message):
    return as_text(message.get("text") or message.get("caption"))


def is_group(message, update):
    chat_type = as_text(message.get("chat_type") or update.get("chat_type")).lower()
    chat_id = get_chat_id(update, message)
    return chat_type in {"group", "supergroup"} or chat_id.startswith("g")


def extract_admin_ids(data):
    found = set()
    if isinstance(data, dict):
        candidates = (
            data.get("administrators") or data.get("admins") or
            data.get("members") or data.get("chat_members") or []
        )
    elif isinstance(data, list):
        candidates = data
    else:
        candidates = []
    for item in candidates:
        if not isinstance(item, dict):
            continue
        uid = item.get("user_id") or item.get("id") or item.get("member_id")
        status = as_text(item.get("status") or item.get("role") or item.get("type")).lower()
        is_admin = (
            "admin" in status or "owner" in status or "creator" in status or
            item.get("is_admin") is True or item.get("is_owner") is True
        )
        # پاسخ getChatAdministrators ممکن است فقط فهرست مدیران را برگرداند.
        if uid and (is_admin or not status):
            found.add(as_text(uid))
    return found


async def get_group_admins(chat_id):
    now = time.time()
    cached = ADMIN_CACHE.get(str(chat_id))
    if cached and now - cached[0] < ADMIN_CACHE_TTL:
        return cached[1]
    admins = set()
    for method in ("getChatAdministrators", "GetChatAdmins"):
        try:
            result = await api(method, {"chat_id": str(chat_id)})
            data = response_data(result)
            admins = extract_admin_ids(data)
            if admins:
                break
        except Exception as exc:
            log.info("دریافت مدیران با %s ناموفق: %s", method, exc)
    ADMIN_CACHE[str(chat_id)] = (now, admins)
    return admins


async def is_authorized(chat_id, user_id, group):
    if not user_id:
        return False
    owner_id = await owner_get()
    if owner_id and user_id == owner_id:
        return True
    if not group:
        # در پیوی فقط مالک اجازه فرمان‌های مدیریتی دارد.
        return bool(OWNER_ID and user_id == OWNER_ID)
    admins = await get_group_admins(chat_id)
    return user_id in admins or bool(owner_id and user_id == owner_id)


def normalize_command(text):
    text = as_text(text)
    if not text:
        return "", []
    parts = text.split()
    cmd = parts[0].lower()
    if cmd.startswith("/"):
        cmd = cmd[1:].split("@", 1)[0]
    aliases = {
        "راهنما": "help", "کمک": "help", "وضعیت": "status",
        "فعال": "activate", "فعال‌سازی": "activate",
        "غیرفعال": "deactivate", "خاموش": "deactivate",
        "ضدلینک": "link", "ضداسپم": "spam", "ضدتکرار": "repeat",
        "قفل_عکس": "photo", "قفل_گیف": "gif", "قفل_فحش": "bad",
        "عکس": "photo", "گیف": "gif", "فحش": "bad",
        "تنظیمات": "settings", "مالک": "owner",
        "قفل": "lock", "بازکردن": "unlock",
        "تنظیم_مالک": "setowner", "ثبت_مالک": "setowner",
    }
    cmd = aliases.get(cmd, cmd)
    return cmd, parts[1:]


HELP_TEXT = """🌟 راهنمای نکسوس

برای تعیین مالک اصلی، در پیوی ربات فقط یک‌بار بفرستید: /setowner
فرمان‌ها فقط برای مالک و مدیران گروه اجرا می‌شوند:
فعال
غیرفعال
تنظیمات
ضدلینک روشن | ضدلینک خاموش
ضداسپم روشن | ضداسپم خاموش
ضدتکرار روشن | ضدتکرار خاموش
عکس روشن | عکس خاموش
گیف روشن | گیف خاموش
فحش روشن | فحش خاموش
قفل لینک | بازکردن لینک
قفل عکس | بازکردن عکس
قفل گیف | بازکردن گیف
قفل فحش | بازکردن فحش
راهنما

نام فرمان انگلیسی نیز قابل استفاده است؛ مثل /link on"""


async def settings_text(chat_id):
    labels = [
        ("ant link", "ضد لینک"),
        ("ant spam", "ضد اسپم"),
        ("ant repeat", "ضد پیام تکراری"),
        ("lock photo", "قفل عکس"),
        ("lock gif", "قفل گیف"),
        ("lock bad", "قفل فحش"),
        ("chat enabled", "پاسخ‌گویی"),
    ]
    lines = ["⚙️ تنظیمات نکسوس"]
    for key, label in labels:
        lines.append(f"{label}: {'فعال ✅' if await setting_get(chat_id, key) else 'غیرفعال ❌'}")
    return "\n".join(lines)


async def warn_user(chat_id, user_id):
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT count FROM warnings WHERE chat_id=? AND user_id=?",
            (str(chat_id), str(user_id))
        )
        row = await cur.fetchone()
        count = (row[0] if row else 0) + 1
        await db.execute(
            """INSERT INTO warnings(chat_id,user_id,count) VALUES(?,?,?)
               ON CONFLICT(chat_id,user_id) DO UPDATE SET count=excluded.count""",
            (str(chat_id), str(user_id), count)
        )
        await db.commit()
    return count


async def moderation(update, message, chat_id, user_id, text):
    msg_id = get_message_id(message)
    lower = text.lower()

    # تشخیص عکس و گیف از ساختارهای متداول آپدیت روبیکا
    photo = bool(message.get("photo") or message.get("photo_file_id") or message.get("image"))
    gif = bool(message.get("gif") or message.get("animation") or message.get("gif_file_id"))
    media = message.get("media") or message.get("file") or {}
    if isinstance(media, dict):
        media_type = as_text(media.get("type") or media.get("mime_type")).lower()
        photo = photo or media_type.startswith("image/")
        gif = gif or "gif" in media_type or media_type == "animation"

    if photo and await setting_get(chat_id, "lock photo"):
        await delete_message(chat_id, msg_id)
        return True
    if gif and await setting_get(chat_id, "lock gif"):
        await delete_message(chat_id, msg_id)
        return True

    if await setting_get(chat_id, "ant link"):
        if re.search(r"(https?://|www\.|rubika\.ir/|t\.me/|telegram\.me/)", lower):
            await delete_message(chat_id, msg_id)
            return True

    if await setting_get(chat_id, "lock bad"):
        cleaned = re.sub(r"[\W_]+", " ", lower)
        if any(word in cleaned for word in BAD_WORDS):
            await delete_message(chat_id, msg_id)
            return True

    now = time.time()
    key = (str(chat_id), str(user_id))
    if text:
        if await setting_get(chat_id, "ant repeat"):
            history = recent_messages[key]
            if text.casefold() in history:
                await delete_message(chat_id, msg_id)
                return True
            history.append(text.casefold())

        if await setting_get(chat_id, "ant spam"):
            times = user_message_times[key]
            while times and now - times[0] > 6:
                times.popleft()
            times.append(now)
            if len(times) >= 6:
                await delete_message(chat_id, msg_id)
                return True
    return False


async def set_feature(chat_id, feature, enabled):
    await setting_set(chat_id, feature, enabled)
    return f"✅ {feature_fa(feature)} {'فعال' if enabled else 'غیرفعال'} شد."


def feature_fa(feature):
    return {
        "ant link": "ضد لینک",
        "ant spam": "ضد اسپم",
        "ant repeat": "ضد پیام تکراری",
        "lock photo": "قفل عکس",
        "lock gif": "قفل گیف",
        "lock bad": "قفل فحش",
        "chat enabled": "پاسخ‌گویی",
    }.get(feature, feature)


async def handle_command(chat_id, user_id, group, text, message):
    cmd, args = normalize_command(text)
    if not cmd:
        return False

    # تعیین مالک فقط در گفت‌وگوی خصوصی و فقط یک‌بار انجام می‌شود.
    # این فرمان را بلافاصله پس از راه‌اندازی، در PV خود ربات اجرا کنید.
    if cmd == "setowner" and not group:
        current_owner = await owner_get()
        if current_owner:
            if user_id == current_owner:
                await send(chat_id, "شما از قبل مالک اصلی نکسوس هستید.")
            else:
                await send(chat_id, "مالک نکسوس قبلاً تعیین شده و امکان تصاحب آن وجود ندارد.")
        else:
            await owner_set(user_id)
            await send(chat_id, "✅ مالک اصلی نکسوس با موفقیت تعیین شد. از این پس فقط شما و مدیران گروه می‌توانید دستورات مدیریتی را اجرا کنید.")
        return True

    # پیام‌های دستوری در گروه: فقط مالک یا مدیر واقعی.
    authorized = await is_authorized(chat_id, user_id, group)
    if not authorized:
        await send(chat_id, "یابو تو که مدیر نیستی")
        return True

    arg = (args[0].lower() if args else "")
    on = arg in {"on", "روشن", "فعال", "۱", "1"}
    off = arg in {"off", "خاموش", "غیرفعال", "۰", "0"}

    if cmd in {"start", "help"}:
        await send(chat_id, HELP_TEXT)
    elif cmd in {"activate", "فعال"} or text.strip() == "فعال":
        await setting_set(chat_id, "chat enabled", True)
        await send(chat_id, "آماده‌ام سرورم برای نگهبانی و انجام دستورات شما🤨")
    elif cmd in {"deactivate", "غیرفعال"}:
        await setting_set(chat_id, "chat enabled", False)
        await send(chat_id, "⛔️ حالت پاسخ‌گویی غیرفعال شد.")
    elif cmd == "settings":
        await send(chat_id, await settings_text(chat_id))
    elif cmd == "status":
        await send(chat_id, await settings_text(chat_id))
    elif cmd in {"link", "spam", "repeat", "photo", "gif", "bad"}:
        if not (on or off):
            await send(chat_id, "روش استفاده: فرمان روشن یا فرمان خاموش")
            return True
        feature = {
            "link": "ant link", "spam": "ant spam",
            "repeat": "ant repeat", "photo": "lock photo",
            "gif": "lock gif", "bad": "lock bad"
        }[cmd]
        await send(chat_id, await set_feature(chat_id, feature, on))
    elif cmd in {"lock", "unlock"}:
        if not args:
            await send(chat_id, "مثال: قفل لینک یا بازکردن لینک")
            return True
        name = args[0].lower()
        mapping = {
            "لینک": "ant link", "link": "ant link",
            "عکس": "lock photo", "photo": "lock photo",
            "گیف": "lock gif", "gif": "lock gif",
            "فحش": "lock bad", "بددهنی": "lock bad", "bad": "lock bad",
        }
        feature = mapping.get(name)
        if not feature:
            await send(chat_id, "این نوع قفل شناخته نشد.")
            return True
        enabled = cmd == "lock"
        await send(chat_id, await set_feature(chat_id, feature, enabled))
    elif cmd in {"مالک", "owner"}:
        await send(chat_id, f"شناسه مالک تنظیم‌شده: {await owner_get() or 'هنوز تعیین نشده'}")
    else:
        await send(chat_id, "این دستور شناخته نشد. برای راهنما بنویس: راهنما")
    return True


async def process_update(update):
    message = get_message(update)
    if not message:
        return
    chat_id = get_chat_id(update, message)
    user_id = get_sender_id(message)
    if not chat_id or not user_id:
        return
    text = get_message_text(message)
    group = is_group(message, update)

    # تمام فرمان‌ها ابتدا بررسی سطح دسترسی می‌شوند.
    if text.startswith("/") or text.split(" ", 1)[0] in {
        "فعال", "غیرفعال", "راهنما", "کمک", "تنظیمات", "ضدلینک",
        "ضداسپم", "ضدتکرار", "قفل_عکس", "قفل_گیف", "قفل_فحش",
        "قفل", "بازکردن", "عکس", "گیف", "فحش"
    }:
        await handle_command(chat_id, user_id, group, text, message)
        return

    if group:
        await moderation(update, message, chat_id, user_id, text)
        # پاسخ‌گویی خودکار به پیام‌های عادی اعضا انجام نمی‌شود.
        # فقط صدا زدن مستقیم ربات، پاسخ کوتاه می‌گیرد.
        if text and re.fullmatch(r"(سلام\s*)?(نکسوس|ربات)(\s*جان)?[!.؟]*", text.strip(), re.I):
            if await setting_get(chat_id, "chat enabled"):
                await send(chat_id, "جانم سرورم؟ 🤨", get_message_id(message))


async def discard_old_updates():
    """در شروع برنامه، آپدیت‌های مانده از اجرای قبلی را رد می‌کند."""
    global OFFSET_ID
    try:
        # چند صفحه از صف قبلی را تخلیه می‌کنیم؛ هیچ‌کدام پردازش یا پاسخ داده نمی‌شوند.
        for _ in range(30):
            result = await api("getUpdates", {"limit": 100})
            if result.get("status") != "OK":
                log.warning("تخلیه پیام‌های قبلی ناموفق بود: %s", result)
                return
            data = response_data(result)
            updates = data.get("updates", []) or []
            next_offset = data.get("next_offset_id")
            if next_offset is not None:
                OFFSET_ID = next_offset
            if not updates:
                break
            if next_offset is None:
                # بدون offset معتبر، برای جلوگیری از پاسخ به پیام‌های قدیمی
                # پردازش را آغاز نمی‌کنیم تا صف در اجرای بعدی هم دوباره مصرف نشود.
                log.warning("پاسخ getUpdates فاقد next_offset_id است؛ صف قدیمی تخلیه نشد.")
                break
        log.info("پیام‌های قبلی نادیده گرفته شدند؛ از اینجا فقط پیام‌های جدید پردازش می‌شوند.")
    except Exception:
        log.exception("خطا هنگام رد کردن پیام‌های قبلی")


async def poll():
    global OFFSET_ID
    while True:
        try:
            payload = {"limit": 100}
            if OFFSET_ID is not None:
                payload["offset_id"] = OFFSET_ID
            result = await api("getUpdates", payload)
            if result.get("status") != "OK":
                log.warning("getUpdates: %s", result)
                await asyncio.sleep(3)
                continue
            data = response_data(result)
            OFFSET_ID = data.get("next_offset_id", OFFSET_ID)
            for update in data.get("updates", []) or []:
                try:
                    await process_update(update)
                except Exception:
                    log.exception("خطا در پردازش یک آپدیت")
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("خطا در دریافت آپدیت‌ها")
            await asyncio.sleep(5)


async def main():
    if not TOKEN:
        raise SystemExit(
            "توکن تنظیم نشده است. در Render بخش Environment مقدار TOKEN را اضافه کنید."
        )
    await db_init()
    timeout = aiohttp.ClientTimeout(total=40)
    connector = aiohttp.TCPConnector(ssl=False, limit=30)
    global SESSION
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        SESSION = session
        log.info("Nexus bot is starting...")
        # پیام‌های مانده از قبل از راه‌اندازی نباید پاسخ داده شوند.
        await discard_old_updates()
        # اعتبارسنجی اولیه توکن
        try:
            me = await api("getMe", {})
            log.info("getMe response: %s", me)
        except Exception:
            log.exception("بررسی اولیه ربات ناموفق بود؛ polling ادامه پیدا می‌کند.")
        await poll()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
