# -*- coding: utf-8 -*-
"""
Nexus Group Bot - Rubika Bot API v3
Render Web Service edition
Requirements: aiohttp, aiosqlite
Set BOT_TOKEN in Render Environment Variables. Never put the token in this file.
"""
import asyncio
import logging
import os
import random
import re
import time
from collections import defaultdict, deque
from contextlib import suppress

import aiohttp
from aiohttp import web
import aiosqlite

# -------------------- Configuration --------------------
TOKEN = os.getenv("BOT_TOKEN", "").strip()
DB_PATH = os.getenv("DB_PATH", "nexus_bot.db")
MAX_WARNS = 3
FLOOD_COUNT, FLOOD_SECONDS = 6, 6
BASE = "https://botapi.rubika.ir/v3/"
TEAM = "@NexusTeam_Admin"
PORT = int(os.getenv("PORT", "10000"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("nexus")

SESSION = None
DB = None
START_TS = time.time()
MSG_CACHE = {}
MSG_ORDER = deque()
FLOOD = defaultdict(lambda: deque(maxlen=FLOOD_COUNT))
SEEN = deque(maxlen=3000)
SEEN_SET = set()
BOT_ID = None
STOP = asyncio.Event()

LINK_RE = re.compile(
    r"(https?://|www\.|t\.me/|rubika\.ir/|@[A-Za-z0-9_]{4,}|"
    r"\b[\w-]+\.(com|ir|org|net|me|xyz|info)\b)", re.I
)

# -------------------- Rubika API --------------------
async def api(method, **payload):
    if SESSION is None or not TOKEN:
        return None
    url = f"{BASE}{TOKEN}/{method}"
    for attempt in range(3):
        try:
            async with SESSION.post(
                url, json=payload, timeout=aiohttp.ClientTimeout(total=35)
            ) as response:
                data = await response.json(content_type=None)
            if isinstance(data, dict) and data.get("status") == "OK":
                return data.get("data") or {}
            log.warning("API %s -> %s", method, str(data)[:250])
            return None
        except (asyncio.TimeoutError, aiohttp.ClientError):
            await asyncio.sleep(1 + attempt)
        except Exception:
            log.exception("API error: %s", method)
            return None
    return None


def keypad(rows):
    return {"rows": [{"buttons": [
        {"id": button_id, "type": "Simple", "button_text": label}
        for button_id, label in row
    ]} for row in rows]}


def chat_keypad(rows):
    result = keypad(rows)
    result["resize_keyboard"] = True
    result["on_time_keyboard"] = False
    return result


async def send(chat_id, text, inline=None, kb=None, reply=None):
    payload = {"chat_id": chat_id, "text": str(text)}
    if inline:
        payload["inline_keypad"] = keypad(inline)
    if kb:
        payload["chat_keypad"] = chat_keypad(kb)
        payload["chat_keypad_type"] = "New"
    if reply:
        payload["reply_to_message_id"] = reply
    result = await api("sendMessage", **payload)
    return (result or {}).get("message_id")


async def show(chat_id, message_id, text, rows):
    edited_text = await api(
        "editMessageText", chat_id=chat_id, message_id=message_id, text=text
    )
    edited_keys = None
    if rows:
        edited_keys = await api(
            "editMessageKeypad", chat_id=chat_id, message_id=message_id,
            inline_keypad=keypad(rows)
        )
        if edited_keys is None:
            edited_keys = await api(
                "editInlineKeypad", chat_id=chat_id, message_id=message_id,
                inline_keypad=keypad(rows)
            )
    if edited_text is None and edited_keys is None:
        await send(chat_id, text, inline=rows or None)


async def delete(chat_id, message_id):
    return await api("deleteMessage", chat_id=chat_id, message_id=message_id)


# -------------------- Database --------------------
async def db_init():
    global DB
    DB = await aiosqlite.connect(DB_PATH)
    await DB.execute("PRAGMA journal_mode=WAL")
    await DB.executescript("""
    CREATE TABLE IF NOT EXISTS settings(chat_id TEXT, k TEXT, v TEXT, PRIMARY KEY(chat_id,k));
    CREATE TABLE IF NOT EXISTS warns(chat_id TEXT, user_id TEXT, n INTEGER, PRIMARY KEY(chat_id,user_id));
    CREATE TABLE IF NOT EXISTS admins(chat_id TEXT, user_id TEXT, PRIMARY KEY(chat_id,user_id));
    CREATE TABLE IF NOT EXISTS words(chat_id TEXT, w TEXT, PRIMARY KEY(chat_id,w));
    CREATE TABLE IF NOT EXISTS stats(chat_id TEXT, user_id TEXT, n INTEGER, PRIMARY KEY(chat_id,user_id));
    CREATE TABLE IF NOT EXISTS pv_users(user_id TEXT PRIMARY KEY);
    """)
    await DB.commit()


async def q_one(sql, args=()):
    async with DB.execute(sql, args) as cursor:
        return await cursor.fetchone()


async def q_all(sql, args=()):
    async with DB.execute(sql, args) as cursor:
        return await cursor.fetchall()


async def q_run(sql, args=()):
    await DB.execute(sql, args)
    await DB.commit()


async def get_set(chat, key, default=None):
    row = await q_one("SELECT v FROM settings WHERE chat_id=? AND k=?", (chat, key))
    return row[0] if row else default


async def put_set(chat, key, value):
    await q_run("INSERT OR REPLACE INTO settings VALUES(?,?,?)",
                (chat, key, str(value)))


async def get_owner():
    return await get_set("*", "owner")


async def is_admin(chat, user):
    if not user:
        return False
    if user == await get_owner():
        return True
    return bool(await q_one(
        "SELECT 1 FROM admins WHERE chat_id IN (?, '*') AND user_id=?",
        (chat, user)
    ))


async def get_warns(chat, user):
    row = await q_one(
        "SELECT n FROM warns WHERE chat_id=? AND user_id=?", (chat, user)
    )
    return row[0] if row else 0


async def max_warns(chat):
    try:
        return int(await get_set(chat, "max_warns", MAX_WARNS))
    except (TypeError, ValueError):
        return MAX_WARNS


# -------------------- Entertainment content --------------------
JOKES = [
    "به برنامه‌نویس گفتن نون بخر؛ اگر تخم‌مرغ داشت شش‌تا بخر. شش‌تا نون خرید! 🥖",
    "چرا برنامه‌نویس‌ها تاریکی دوست دارن؟ چون نور باگ‌ها رو جذب می‌کنه! 🐞",
    "گفتم ایده خوبی دارم؛ گفت بنویسش. گفتم نمی‌خوام ازش خسته بشم! 😅",
    "دوستم سه ماهه رژیمه؛ رژیم می‌گیره ولی اضافه‌وزنش رو نمی‌گیره! 🍕",
    "معلم: ده تا سیب داری، سه‌تا بدی چندتا می‌مونه؟ شاگرد: ده‌تا، برادرم ندارم! 🍎",
    "رمز وای‌فای رو گذاشتم «بروخودتبخر»؛ همسایه‌ها دو روزه صبر کردن! 📶",
    "کامپیوتر گفت کیبوردت رو پیدا نکردم، F1 رو بزن! 🖥️",
]
TRUTHS = [
    "آخرین باری که دروغ گفتی کی بود؟", "بزرگ‌ترین ترست چیه؟",
    "خجالت‌آورترین لحظه زندگیت چی بود؟", "اگه یه روز نامرئی بودی چیکار می‌کردی؟",
    "بدترین هدیه‌ای که گرفتی چی بود؟", "یه عادت عجیب خودت رو بگو.",
    "تا حالا چیزی رو قایمکی خوردی؟",
]
DARES = [
    "تو گروه یه جمله شعرگونه درباره ربات بنویس.",
    "با ایموجی فقط حال امروزت رو توصیف کن.", "یه جوک بگو که همه بخندن.",
    "تا سه پیام بعدی فقط با حروف بزرگ انگلیسی بنویس!",
    "اسم پنج حیوان رو تو ده ثانیه بنویس.",
    "یه چیز خوب درباره نفر قبلی گروه بگو.",
]
QUIZ = [
    ("پایتخت ایران کدام شهر است؟", "تهران", ["اصفهان", "شیراز", "تبریز"]),
    ("بزرگ‌ترین سیاره منظومه شمسی کدام است؟", "مشتری", ["زمین", "مریخ", "زهره"]),
    ("حاصل ۷ × ۸ چند می‌شود؟", "۵۶", ["۴۸", "۵۴", "۶۳"]),
    ("سریع‌ترین حیوان خشکی کدام است؟", "یوزپلنگ", ["شیر", "اسب", "گرگ"]),
    ("زبان پایتون را چه کسی ساخت؟", "گیدو فن روسوم",
     ["لینوس تروالدز", "ایلان ماسک", "بیل گیتس"]),
    ("بزرگ‌ترین اقیانوس جهان کدام است؟", "آرام", ["اطلس", "هند", "منجمد شمالی"]),
    ("چند قاره در جهان وجود دارد؟", "۷", ["۵", "۶", "۸"]),
    ("فرمول شیمیایی آب چیست؟", "H2O", ["CO2", "O2", "NaCl"]),
    ("نزدیک‌ترین سیاره به خورشید کدام است؟", "عطارد", ["زهره", "مریخ", "زحل"]),
    ("پایتخت ژاپن کدام شهر است؟", "توکیو", ["کیوتو", "اوساکا", "سئول"]),
    ("HTML مخفف چیست؟", "HyperText Markup Language",
     ["High Tech Modern Language", "Home Tool Markup Language",
      "Hyper Transfer Mode Link"]),
    ("حاصل ۱۵ + ۲۷ چند است؟", "۴۲", ["۳۹", "۴۱", "۴۵"]),
]
WORDS = ["برنامه", "کامپیوتر", "روبیکا", "گوشی", "کتابخانه",
         "هوش", "ربات", "اینترنت", "پایتون", "الگوریتم"]

TTT, NUM, QZ, RPS, SCR = {}, {}, {}, {}, {}
DIGITS = "۰۱۲۳۴۵۶۷۸۹"


def fa(number):
    return "".join(DIGITS[int(char)] if char.isdigit() else char
                   for char in str(number))


def games_menu():
    return [
        [("g:ttt:new", "❌⭕ دوز"), ("g:rps:new", "✊✋✌️ سنگ‌کاغذ‌قیچی")],
        [("g:num:new", "🔢 حدس عدد"), ("g:quiz:new", "🧠 مسابقه")],
        [("g:scr:new", "🔤 کلمه‌یاب"), ("g:td:menu", "🎭 جرأت یا حقیقت")],
        [("g:close", "❎ بستن منو")],
    ]


def back_row():
    return [("g:menu", "🏠 منوی بازی‌ها")]


# -------------------- Tic-tac-toe --------------------
LINES = [(0, 1, 2), (3, 4, 5), (6, 7, 8), (0, 3, 6),
         (1, 4, 7), (2, 5, 8), (0, 4, 8), (2, 4, 6)]


def ttt_winner(board):
    for a, b, c in LINES:
        if board[a] and board[a] == board[b] == board[c]:
            return board[a]
    return 0


def ttt_bot_move(board):
    empty = [i for i in range(9) if board[i] == 0]
    for player in (2, 1):
        for index in empty:
            board[index] = player
            won = ttt_winner(board)
            board[index] = 0
            if won == player:
                return index
    if 4 in empty:
        return 4
    corners = [i for i in (0, 2, 6, 8) if i in empty]
    return random.choice(corners or empty)


def ttt_rows(board):
    symbols = {0: "⬜", 1: "❌", 2: "⭕"}
    rows = []
    for row in range(3):
        rows.append([
            (f"g:ttt:{row * 3 + col}", symbols[board[row * 3 + col]])
            for col in range(3)
        ])
    rows.append([("g:ttt:new", "🔄 بازی جدید"), ("g:menu", "🏠 منو")])
    return rows


async def game_ttt(chat, user, mid, arg):
    key = (chat, user)
    if arg == "new":
        TTT[key] = [0] * 9
        return await show(chat, mid, "❌⭕ بازی دوز\nتو ❌ هستی، نوبت توئه!",
                          ttt_rows(TTT[key]))
    board = TTT.get(key)
    if board is None:
        return await show(chat, mid, "این بازی تموم شده. بازی جدید شروع کن 👇",
                          [[("g:ttt:new", "🔄 بازی جدید")], back_row()])
    try:
        index = int(arg)
    except ValueError:
        return
    if not 0 <= index <= 8 or board[index] != 0:
        return
    board[index] = 1
    end = None
    if ttt_winner(board) == 1:
        end = "🏆 تبریک! تو بردی!"
    elif 0 not in board:
        end = "🤝 مساوی شد!"
    else:
        board[ttt_bot_move(board)] = 2
        if ttt_winner(board) == 2:
            end = "🤖 ربات برد! دوباره تلاش کن."
        elif 0 not in board:
            end = "🤝 مساوی شد!"
    moves = fa(sum(1 for cell in board if cell))
    if end:
        TTT.pop(key, None)
        await show(chat, mid, f"❌⭕ دوز | {moves}\n{end}", ttt_rows(board))
    else:
        await show(chat, mid, f"❌⭕ دوز | حرکت {moves}\nنوبت توئه!",
                   ttt_rows(board))


# -------------------- Other games --------------------
async def game_rps(chat, user, mid, arg):
    key = (chat, user)
    score = RPS.setdefault(key, [0, 0])
    names = {"r": "✊ سنگ", "p": "✋ کاغذ", "s": "✌️ قیچی"}
    rows = [[("g:rps:r", "✊ سنگ"), ("g:rps:p", "✋ کاغذ"),
             ("g:rps:s", "✌️ قیچی")], back_row()]
    if arg == "new":
        RPS[key] = [0, 0]
        return await show(chat, mid, "✊✋✌️ انتخاب کن!\nامتیاز تو ۰ - ربات ۰", rows)
    if arg not in names:
        return
    bot = random.choice("rps")
    if arg == bot:
        result = "🤝 مساوی!"
    elif (arg, bot) in (("r", "s"), ("p", "r"), ("s", "p")):
        score[0] += 1
        result = "🏆 تو بردی!"
    else:
        score[1] += 1
        result = "🤖 ربات برد!"
    await show(chat, mid,
               f"تو: {names[arg]}\nربات: {names[bot]}\n{result}\n"
               f"امتیاز تو {fa(score[0])} - ربات {fa(score[1])}", rows)


async def game_num(chat, user, mid, arg):
    key = (chat, user)
    grid = [[(f"g:num:{r * 3 + c + 1}", fa(r * 3 + c + 1))
             for c in range(3)] for r in range(3)]
    grid.append(back_row())
    if arg == "new":
        NUM[key] = {"n": random.randint(1, 9), "t": 3}
        return await show(chat, mid,
                          "🔢 یه عدد بین ۱ تا ۹ فکر کردم.\nسه فرصت داری، حدس بزن!", grid)
    state = NUM.get(key)
    if not state:
        return await show(chat, mid, "بازی تموم شده 👇",
                          [[("g:num:new", "🔄 بازی جدید")], back_row()])
    try:
        guess = int(arg)
    except ValueError:
        return
    state["t"] -= 1
    if guess == state["n"]:
        NUM.pop(key, None)
        return await show(chat, mid, f"🎉 آفرین! عدد {fa(guess)} درست بود.",
                          [[("g:num:new", "🔄 دوباره")], back_row()])
    if state["t"] <= 0:
        NUM.pop(key, None)
        return await show(chat, mid, f"😅 باختی! عدد {fa(state['n'])} بود.",
                          [[("g:num:new", "🔄 دوباره")], back_row()])
    hint = "⬆️ بزرگ‌تره" if guess < state["n"] else "⬇️ کوچیک‌تره"
    await show(chat, mid, f"{hint}\nفرصت باقی‌مانده: {fa(state['t'])}", grid)


def quiz_next(key):
    question, right, wrong = random.choice(QUIZ)
    options = [right] + wrong
    random.shuffle(options)
    state = QZ.setdefault(key, {"score": 0, "total": 0})
    state["ans"] = options.index(right)
    state["opts"] = options
    rows = [[(f"g:quiz:{i}", option)] for i, option in enumerate(options)]
    rows.append(back_row())
    return f"🧠 {question}\nامتیاز: {fa(state['score'])} از {fa(state['total'])}", rows


async def game_quiz(chat, user, mid, arg):
    key = (chat, user)
    if arg == "new":
        QZ[key] = {"score": 0, "total": 0}
        text, rows = quiz_next(key)
        return await show(chat, mid, text, rows)
    state = QZ.get(key)
    if not state or "ans" not in state:
        return await show(chat, mid, "مسابقه شروع نشده 👇",
                          [[("g:quiz:new", "🧠 شروع مسابقه")], back_row()])
    if arg == "next":
        text, rows = quiz_next(key)
        return await show(chat, mid, text, rows)
    try:
        index = int(arg)
    except ValueError:
        return
    state["total"] += 1
    if index == state["ans"]:
        state["score"] += 1
        result = "✅ درسته!"
    else:
        result = f"❌ غلط! جواب درست: {state['opts'][state['ans']]}"
    state.pop("ans", None)
    await show(chat, mid,
               f"{result}\nامتیاز: {fa(state['score'])} از {fa(state['total'])}",
               [[("g:quiz:next", "➡️ سوال بعدی")], back_row()])


async def game_scr(chat, user, mid, arg):
    word = random.choice(WORDS)
    letters = list(word)
    for _ in range(10):
        random.shuffle(letters)
        if "".join(letters) != word:
            break
    SCR[(chat, user)] = word
    await send(chat, "🔤 کلمه‌ی درست رو بنویس:\n\n" +
               " ‌".join(letters) + "\n\n(برای انصراف: /skip)")


async def game_td(chat, user, mid, arg):
    rows = [[("g:td:truth", "🗣 حقیقت"), ("g:td:dare", "🔥 جرأت")],
            back_row()]
    if arg == "truth":
        return await show(chat, mid, "🗣 حقیقت:\n" + random.choice(TRUTHS), rows)
    if arg == "dare":
        return await show(chat, mid, "🔥 جرأت:\n" + random.choice(DARES), rows)
    await show(chat, mid, "🎭 جرأت یا حقیقت؟", rows)


GAME_HANDLERS = {
    "ttt": game_ttt, "rps": game_rps, "num": game_num,
    "quiz": game_quiz, "scr": game_scr, "td": game_td,
}


async def handle_inline(chat, user, button, mid):
    if not button or not str(button).startswith("g:"):
        return
    parts = str(button).split(":")
    if len(parts) == 2:
        if parts[1] == "menu":
            return await show(chat, mid, "🎮 یکی از بازی‌ها رو انتخاب کن:", games_menu())
        if parts[1] == "close":
            return await show(chat, mid, "منو بسته شد. هر وقت خواستی /games بزن 👋", [])
        return
    handler = GAME_HANDLERS.get(parts[1])
    if handler:
        await handler(chat, user, mid, parts[2])


async def do_dice(chat):
    first, second = random.randint(1, 6), random.randint(1, 6)
    result = "🏆 تو بردی!" if first > second else (
        "🤖 ربات برد!" if second > first else "🤝 مساوی!"
    )
    await send(chat, f"🎲 تاس تو: {fa(first)}\n🎲 تاس ربات: {fa(second)}\n{result}")


async def do_coin(chat):
    await send(chat, "🪙 " + random.choice(["شیر! 🦁", "خط! ✍️"]))


# -------------------- Group moderation --------------------
HELP_GROUP = (
    "🛡 راهنمای مدیریت گروه\n\n"
    "👤 همه:\n/id ، /rules ، /top ، /games ، /dice ، /coin ، /joke\n\n"
    "👮 مدیران:\n/settings — وضعیت قفل‌ها\n"
    "/lock link|fwd|flood|words — فعال‌سازی قفل\n"
    "/unlock link|fwd|flood|words — غیرفعال‌سازی قفل\n"
    "/warn — روی پیام کاربر ریپلای کنید\n/unwarn — پاک‌کردن اخطار (ریپلای)\n"
    "/warns — تعداد اخطار (ریپلای)\n/del — حذف پیام (ریپلای)\n"
    "/setrules متن — تنظیم قوانین\n/addword کلمه ، /delword کلمه\n"
    "/setmax عدد — حداکثر اخطار\n\n"
    "👑 مالک:\n/addadmin آیدی ، /deladmin آیدی ، /admins\n\n"
    "⚠️ ربات باید در گروه ادمین و دارای دسترسی حذف پیام باشد."
)
LOCKS = {
    "link": "قفل لینک", "fwd": "قفل فوروارد",
    "flood": "ضد اسپم", "words": "فیلتر کلمات"
}


async def add_warn(chat, user, reason):
    count = await get_warns(chat, user) + 1
    await q_run("INSERT OR REPLACE INTO warns VALUES(?,?,?)",
                (chat, user, count))
    maximum = await max_warns(chat)
    if count >= maximum:
        await send(chat, f"⛔ کاربر {user[:8]} به سقف اخطار "
                         f"({fa(count)}/{fa(maximum)}) رسید.\nدلیل: {reason}\n"
                         "پیام‌های این کاربر تا زمان رفع محدودیت توسط مدیر، "
                         "خودکار حذف می‌شوند.")
    else:
        await send(chat, f"⚠️ اخطار {fa(count)}/{fa(maximum)} برای کاربر "
                         f"{user[:8]}\nدلیل: {reason}")
    return count


async def moderate(chat, message, text, user, mid):
    maximum = await max_warns(chat)
    if await get_warns(chat, user) >= maximum:
        await delete(chat, mid)
        return True
    reason = None
    if await get_set(chat, "lock_flood", "0") == "1":
        queue = FLOOD[(chat, user)]
        now = time.time()
        queue.append(now)
        if len(queue) >= FLOOD_COUNT and now - queue[0] <= FLOOD_SECONDS:
            reason = "ارسال پیام پشت‌سرهم (اسپم)"
            queue.clear()
    if (not reason and await get_set(chat, "lock_fwd", "0") == "1"
            and (message.get("forwarded_from") or message.get("forwarded_no_link"))):
        reason = "ارسال فوروارد ممنوع است"
    if (not reason and text and await get_set(chat, "lock_link", "0") == "1"
            and LINK_RE.search(text)):
        reason = "ارسال لینک ممنوع است"
    if not reason and text and await get_set(chat, "lock_words", "0") == "1":
        lowered = text.lower()
        for (word,) in await q_all("SELECT w FROM words WHERE chat_id=?", (chat,)):
            if word in lowered:
                reason = "استفاده از کلمه ممنوعه"
                break
    if reason:
        await delete(chat, mid)
        await add_warn(chat, user, reason)
        return True
    return False


async def resolve_target(chat, message, arg):
    reply_id = message.get("reply_to_message_id")
    if reply_id and (chat, reply_id) in MSG_CACHE:
        return MSG_CACHE[(chat, reply_id)]
    arg = (arg or "").strip()
    if len(arg) >= 20 and arg.isalnum():
        return arg
    return None


async def group_command(chat, message, text, user, mid):
    parts = text.split(None, 1)
    command = parts[0].lower().split("@")[0]
    arg = parts[1].strip() if len(parts) > 1 else ""
    admin = await is_admin(chat, user)
    owner = user == await get_owner()
    reply_id = message.get("reply_to_message_id")

    if command in ("/id", "/myid"):
        return await send(chat, f"🆔 آیدی تو:\n{user}\n\n💬 آیدی گروه:\n{chat}", reply=mid)
    if command in ("/help", "/start"):
        return await send(chat, HELP_GROUP)
    if command == "/rules":
        return await send(chat, await get_set(chat, "rules", "📜 هنوز قانونی تنظیم نشده."))
    if command == "/games":
        return await send(chat, "🎮 یکی از بازی‌ها رو انتخاب کن:", inline=games_menu())
    if command == "/dice":
        return await do_dice(chat)
    if command == "/coin":
        return await do_coin(chat)
    if command == "/joke":
        return await send(chat, random.choice(JOKES))
    if command == "/top":
        rows = await q_all(
            "SELECT user_id,n FROM stats WHERE chat_id=? ORDER BY n DESC LIMIT 5",
            (chat,)
        )
        if not rows:
            return await send(chat, "هنوز آماری ثبت نشده.")
        medals = ["🥇", "🥈", "🥉", "4️⃣", "5️⃣"]
        listing = "\n".join(
            f"{medals[i]} {uid[:8]} — {fa(count)} پیام"
            for i, (uid, count) in enumerate(rows)
        )
        return await send(chat, "🏆 فعال‌ترین اعضا:\n" + listing)
    if command == "/skip":
        SCR.pop((chat, user), None)
        return

    if command in ("/addadmin", "/deladmin", "/admins"):
        if not owner:
            return await send(chat, "⛔ فقط مالک ربات می‌تواند.", reply=mid)
        if command == "/admins":
            rows = await q_all("SELECT user_id FROM admins WHERE chat_id=?", (chat,))
            return await send(chat, "👮 مدیران ربات:\n" +
                              ("\n".join(row[0] for row in rows) or "هیچ‌کس"))
        target = await resolve_target(chat, message, arg)
        if not target:
            return await send(chat, "روی پیام کاربر ریپلای کنید یا آیدی او را بنویسید.", reply=mid)
        if command == "/addadmin":
            await q_run("INSERT OR IGNORE INTO admins VALUES(?,?)", (chat, target))
            return await send(chat, "✅ مدیر اضافه شد.")
        await q_run("DELETE FROM admins WHERE chat_id=? AND user_id=?", (chat, target))
        return await send(chat, "✅ مدیر حذف شد.")

    managed = {
        "/settings", "/lock", "/unlock", "/warn", "/unwarn", "/warns",
        "/del", "/setrules", "/addword", "/delword", "/setmax"
    }
    if command not in managed:
        return
    if not admin:
        return await send(chat, "⛔ این دستور مخصوص مدیران است.", reply=mid)

    if command == "/settings":
        lines = []
        for key, name in LOCKS.items():
            enabled = await get_set(chat, "lock_" + key, "0") == "1"
            lines.append(f"{'🔒' if enabled else '🔓'} {name}")
        return await send(chat, "⚙️ تنظیمات گروه\n\n" + "\n".join(lines) +
                          f"\n\nحداکثر اخطار: {fa(await max_warns(chat))}")
    if command in ("/lock", "/unlock"):
        key = arg.lower()
        if key not in LOCKS:
            return await send(chat, f"نمونه: {command} link\nگزینه‌ها: link, fwd, flood, words", reply=mid)
        enabled = command == "/lock"
        await put_set(chat, "lock_" + key, "1" if enabled else "0")
        return await send(chat, f"{'🔒' if enabled else '🔓'} {LOCKS[key]} "
                          f"{'فعال' if enabled else 'غیرفعال'} شد.")
    if command == "/setrules":
        if not arg:
            return await send(chat, "متن قوانین را بعد از دستور بنویسید.", reply=mid)
        await put_set(chat, "rules", "📜 قوانین گروه:\n" + arg)
        return await send(chat, "✅ قوانین ذخیره شد.")
    if command in ("/addword", "/delword"):
        word = arg.lower()
        if not word:
            return await send(chat, "کلمه را بعد از دستور بنویسید.", reply=mid)
        if command == "/addword":
            await q_run("INSERT OR IGNORE INTO words VALUES(?,?)", (chat, word))
        else:
            await q_run("DELETE FROM words WHERE chat_id=? AND w=?", (chat, word))
        return await send(chat, "✅ انجام شد. (برای فعال‌سازی: /lock words)")
    if command == "/setmax":
        if not arg.isdigit() or not 1 <= int(arg) <= 20:
            return await send(chat, "یک عدد بین ۱ تا ۲۰ بنویسید.", reply=mid)
        await put_set(chat, "max_warns", int(arg))
        return await send(chat, f"✅ حداکثر اخطار: {fa(arg)}")
    if command == "/del":
        if reply_id:
            await delete(chat, reply_id)
        return await delete(chat, mid)

    target = await resolve_target(chat, message, arg)
    if not target:
        return await send(chat, "روی پیام کاربر ریپلای کنید (ربات فقط پیام‌های اخیر را به یاد دارد).", reply=mid)
    if await is_admin(chat, target):
        return await send(chat, "⛔ روی مدیران قابل اجرا نیست.", reply=mid)
    if command == "/warn":
        if reply_id:
            await delete(chat, reply_id)
        return await add_warn(chat, target, arg or "تصمیم مدیر")
    if command == "/unwarn":
        await q_run("DELETE FROM warns WHERE chat_id=? AND user_id=?", (chat, target))
        return await send(chat, f"✅ اخطارهای کاربر {target[:8]} پاک شد.")
    if command == "/warns":
        return await send(chat, f"⚠️ اخطار کاربر {target[:8]}: "
                          f"{fa(await get_warns(chat, target))} از {fa(await max_warns(chat))}")


async def handle_group(chat, message, text, user, mid):
    MSG_CACHE[(chat, mid)] = user
    MSG_ORDER.append((chat, mid))
    while len(MSG_ORDER) > 6000:
        old_key = MSG_ORDER.popleft()
        MSG_CACHE.pop(old_key, None)
    if not await is_admin(chat, user):
        if await moderate(chat, message, text, user, mid):
            return
    await q_run(
        "INSERT INTO stats VALUES(?,?,1) "
        "ON CONFLICT(chat_id,user_id) DO UPDATE SET n=n+1",
        (chat, user)
    )
    if text and text.startswith("/"):
        await group_command(chat, message, text, user, mid)
    elif text and (chat, user) in SCR:
        await check_scramble(chat, user, text)


# -------------------- Private chat --------------------
MENU_KB = [
    [("m_games", "🎮 سرگرمی‌ها"), ("m_dice", "🎲 تاس")],
    [("m_joke", "😂 جوک"), ("m_coin", "🪙 شیر یا خط")],
    [("m_guide", "🛡 راهنمای گروه"), ("m_id", "🆔 آیدی من")],
    [("m_about", "ℹ️ درباره ما")],
]
MENU_TEXT = {label: key for row in MENU_KB for key, label in row}


async def check_scramble(chat, user, text):
    word = SCR.get((chat, user))
    if not word:
        return
    if text.strip() == word:
        SCR.pop((chat, user), None)
        await send(chat, f"🎉 آفرین! کلمه «{word}» درست بود.",
                   inline=[[("g:scr:new", "🔤 کلمه بعد")], back_row()])
    else:
        await send(chat, "❌ نه! دوباره تلاش کن یا /skip بزن.")


async def menu_action(chat, user, action):
    if action == "m_games":
        await send(chat, "🎮 یکی از بازی‌ها رو انتخاب کن:", inline=games_menu())
    elif action == "m_dice":
        await do_dice(chat)
    elif action == "m_joke":
        await send(chat, random.choice(JOKES))
    elif action == "m_coin":
        await do_coin(chat)
    elif action == "m_guide":
        await send(chat, "برای استفاده در گروه:\n۱) ربات را به گروه اضافه کنید.\n"
                         "۲) آن را ادمین کنید (دسترسی حذف پیام).\n۳) در گروه /help بزنید.\n\n"
                         + HELP_GROUP, inline=[[("g:menu", "🎮 بازی‌ها")]])
    elif action == "m_id":
        await send(chat, f"🆔 آیدی شما:\n{user}")
    elif action == "m_about":
        await send(chat, f"🤖 Nexus Group Bot\nساخته‌شده توسط تیم نکسوس\n📢 {TEAM}")


async def handle_pv(chat, message, text, user, mid, button):
    await q_run("INSERT OR IGNORE INTO pv_users VALUES(?)", (user,))
    low = (text or "").strip()
    if low.startswith("/"):
        first = low.split()[0]
        command = first.lower().split("@")[0]
        arg = low[len(first):].strip()
        if command == "/start":
            return await send(chat, "سلام 👋\nبه ربات مدیریت گروه و سرگرمی نکسوس خوش اومدی!\n\n"
                              "از منوی پایین یکی رو انتخاب کن 👇", kb=MENU_KB)
        if command == "/help":
            return await menu_action(chat, user, "m_guide")
        if command == "/games":
            return await menu_action(chat, user, "m_games")
        if command in ("/id", "/myid"):
            return await menu_action(chat, user, "m_id")
        if command == "/skip":
            SCR.pop((chat, user), None)
            return await send(chat, "رد شد ✅")
        if command == "/setowner":
            if await get_owner():
                return await send(chat, "⛔ مالک قبلاً تنظیم شده است.")
            await put_set("*", "owner", user)
            return await send(chat, "👑 شما به‌عنوان مالک ربات ثبت شدید.")
        if command == "/broadcast":
            if user != await get_owner() or not arg:
                return await send(chat, "⛔ فقط مالک | نمونه: /broadcast متن")
            success = 0
            for (recipient,) in await q_all("SELECT user_id FROM pv_users"):
                if await send(recipient, "📢 " + arg):
                    success += 1
                await asyncio.sleep(0.4)
            return await send(chat, f"✅ برای {fa(success)} نفر ارسال شد.")
        if command == "/stats":
            if user != await get_owner():
                return
            count = (await q_one("SELECT COUNT(*) FROM pv_users"))[0]
            return await send(chat, f"📊 کاربران پیوی: {fa(count)}")
        return
    action = button if button in {key for row in MENU_KB for key, _ in row} else MENU_TEXT.get(low)
    if action:
        return await menu_action(chat, user, action)
    if (chat, user) in SCR and low:
        return await check_scramble(chat, user, low)
    await send(chat, "از منوی پایین استفاده کن 👇", kb=MENU_KB)


# -------------------- Update processing --------------------
async def is_group(chat):
    return str(chat).startswith("g")


async def process(update):
    try:
        inline_message = update.get("inline_message")
        if inline_message:
            return await handle_inline(
                inline_message.get("chat_id") or update.get("chat_id"),
                inline_message.get("sender_id"), inline_message.get("button_id"),
                inline_message.get("message_id")
            )
        update_type = update.get("type")
        chat = update.get("chat_id")
        if update_type == "StartedBot":
            await q_run("INSERT OR IGNORE INTO pv_users VALUES(?)", (chat,))
            return await send(chat, "سلام 👋\nبه ربات نکسوس خوش اومدی!\n"
                              "از منوی پایین انتخاب کن 👇", kb=MENU_KB)
        if update_type != "NewMessage":
            return
        message = update.get("new_message") or {}
        if message.get("sender_type") == "Bot":
            return
        mid = message.get("message_id")
        user = message.get("sender_id")
        text = message.get("text")
        if not mid or not user or not chat:
            return
        key = (chat, mid)
        if key in SEEN_SET:
            return
        if len(SEEN) == SEEN.maxlen:
            oldest = SEEN[0]
            SEEN_SET.discard(oldest)
        SEEN.append(key)
        SEEN_SET.add(key)
        try:
            if float(message.get("time", 0)) < START_TS - 60:
                return
        except (TypeError, ValueError):
            pass
        button = (message.get("aux_data") or {}).get("button_id")
        if button and str(button).startswith("g:"):
            return await handle_inline(chat, user, button, mid)
        if await is_group(chat):
            await handle_group(chat, message, text, user, mid)
        else:
            await handle_pv(chat, message, text, user, mid, button)
    except Exception:
        log.exception("process error")


# -------------------- Render health server --------------------
async def health(request):
    return web.json_response({
        "status": "ok",
        "service": "Nexus Group Bot",
        "bot": "running" if SESSION and not SESSION.closed else "starting"
    })


async def root(request):
    return web.Response(
        text="Nexus Group Bot is running. Health: /health",
        content_type="text/plain"
    )


async def start_http_server():
    app = web.Application()
    app.router.add_get("/", root)
    app.router.add_get("/health", health)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    log.info("HTTP health server listening on port %s", PORT)
    return runner


# -------------------- Polling lifecycle --------------------
async def polling_loop():
    offset = None
    while not STOP.is_set():
        try:
            payload = {"limit": 50}
            if offset:
                payload["offset_id"] = offset
            data = await api("getUpdates", **payload)
            if data is None:
                await asyncio.sleep(3)
                continue
            if data.get("next_offset_id"):
                offset = data["next_offset_id"]
            updates = data.get("updates") or []
            for update in updates:
                asyncio.create_task(process(update))
            await asyncio.sleep(0.3 if updates else 1)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Polling loop error")
            await asyncio.sleep(3)


async def startup(app):
    global SESSION
    if not TOKEN:
        raise RuntimeError(
            "BOT_TOKEN is missing. Add BOT_TOKEN in Render Environment Variables."
        )
    timeout = aiohttp.ClientTimeout(total=40, connect=15)
    connector = aiohttp.TCPConnector(limit=30, ttl_dns_cache=300)
    SESSION = aiohttp.ClientSession(timeout=timeout, connector=connector)
    await db_init()
    me = await api("getMe")
    if me is None:
        await SESSION.close()
        SESSION = None
        raise RuntimeError("Rubika getMe failed. Check BOT_TOKEN and outbound network.")
    log.info("Bot identity verified.")
    await api("setCommands", bot_commands=[
        {"command": "start", "description": "شروع و منوی اصلی"},
        {"command": "help", "description": "راهنما"},
        {"command": "games", "description": "بازی‌ها"},
        {"command": "id", "description": "آیدی من"},
        {"command": "rules", "description": "قوانین گروه"},
        {"command": "top", "description": "فعال‌ترین اعضا"},
    ])
    app["polling_task"] = asyncio.create_task(polling_loop())
    log.info("Nexus Group Bot started successfully.")


async def cleanup(app):
    STOP.set()
    task = app.get("polling_task")
    if task:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
    if SESSION and not SESSION.closed:
        await SESSION.close()
    if DB:
        await DB.close()
    log.info("Nexus Group Bot stopped.")


def create_app():
    app = web.Application()
    app.router.add_get("/", root)
    app.router.add_get("/health", health)
    app.on_startup.append(startup)
    app.on_cleanup.append(cleanup)
    return app


if __name__ == "__main__":
    web.run_app(create_app(), host="0.0.0.0", port=PORT)
