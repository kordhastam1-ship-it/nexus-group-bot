# -*- coding: utf-8 -*-
"""
Nexus Group Bot - نسخه ارتقایافته مدیریت گروه و گفت‌وگوی فارسی روبیکا
نیازمندی‌ها: pip install aiohttp aiosqlite
اجرا: python Nexus_Group_Bot_Final.py

نکته: گفت‌وگو قانون‌محور و آفلاین است؛ مدل هوش مصنوعی آنلاین نیست.
"""
import asyncio
import logging
import random
import re
import time
from collections import defaultdict, deque

import aiohttp
import aiosqlite

# ---------------- تنظیمات ----------------
TOKEN = "DDDIJD0LGDVLEGBEROWHKNTFBFMTXRYRAKCMGJQQTBKCRQIYKLDVVLKSSIMYGQCL"
DB_PATH = "nexus_bot.db"
MAX_WARNS = 3
FLOOD_COUNT, FLOOD_SECONDS = 6, 6
BASE = "https://botapi.rubika.ir/v3/"
TEAM = "@NexusTeam_Admin"

# گفت‌وگو: محدودیت برای جلوگیری از شلوغی گروه
CHAT_ENABLED_DEFAULT = "1"
USER_COOLDOWN = 3.0
GROUP_COOLDOWN = 1.15
MIN_CHAT_LENGTH = 2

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
CHAT_USER_LAST = {}
CHAT_GROUP_LAST = {}

LINK_RE = re.compile(r"(https?://|www\.|t\.me/|rubika\.ir/|@[A-Za-z0-9_]{4,}|\b[\w-]+\.(com|ir|org|net|me|xyz|info)\b)", re.I)

# ---------------- API ----------------
async def api(method, **payload):
    url = f"{BASE}{TOKEN}/{method}"
    for attempt in range(3):
        try:
            async with SESSION.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=35)) as r:
                js = await r.json(content_type=None)
            if isinstance(js, dict) and js.get("status") == "OK":
                return js.get("data") or {}
            log.warning("API %s -> %s", method, str(js)[:250])
            return None
        except (asyncio.TimeoutError, aiohttp.ClientError):
            await asyncio.sleep(1 + attempt)
        except Exception:
            log.exception("API error: %s", method)
            return None
    return None

def keypad(rows):
    return {"rows": [{"buttons": [{"id": i, "type": "Simple", "button_text": t} for i, t in row]} for row in rows]}

def chat_keypad(rows):
    k = keypad(rows)
    k["resize_keyboard"] = True
    k["on_time_keyboard"] = False
    return k

async def send(chat_id, text, inline=None, kb=None, reply=None):
    p = {"chat_id": chat_id, "text": str(text)[:4000]}
    if inline:
        p["inline_keypad"] = keypad(inline)
    if kb:
        p["chat_keypad"] = chat_keypad(kb)
        p["chat_keypad_type"] = "New"
    if reply:
        p["reply_to_message_id"] = reply
    d = await api("sendMessage", **p)
    return (d or {}).get("message_id")

async def show(chat_id, mid, text, rows):
    a = await api("editMessageText", chat_id=chat_id, message_id=mid, text=text)
    b = await api("editMessageKeypad", chat_id=chat_id, message_id=mid, inline_keypad=keypad(rows))
    if b is None:
        b = await api("editInlineKeypad", chat_id=chat_id, message_id=mid, inline_keypad=keypad(rows))
    if a is None and b is None:
        await send(chat_id, text, inline=rows)

async def delete(chat_id, mid):
    return await api("deleteMessage", chat_id=chat_id, message_id=mid)

# ---------------- دیتابیس ----------------
async def db_init():
    global DB
    DB = await aiosqlite.connect(DB_PATH)
    await DB.executescript("""
    CREATE TABLE IF NOT EXISTS settings(chat_id TEXT,k TEXT,v TEXT,PRIMARY KEY(chat_id,k));
    CREATE TABLE IF NOT EXISTS warns(chat_id TEXT,user_id TEXT,n INTEGER,PRIMARY KEY(chat_id,user_id));
    CREATE TABLE IF NOT EXISTS admins(chat_id TEXT,user_id TEXT,PRIMARY KEY(chat_id,user_id));
    CREATE TABLE IF NOT EXISTS words(chat_id TEXT,w TEXT,PRIMARY KEY(chat_id,w));
    CREATE TABLE IF NOT EXISTS stats(chat_id TEXT,user_id TEXT,n INTEGER,PRIMARY KEY(chat_id,user_id));
    CREATE TABLE IF NOT EXISTS pv_users(user_id TEXT PRIMARY KEY);
    """)
    await DB.commit()

async def q_one(sql, args=()):
    cur = await DB.execute(sql, args); row = await cur.fetchone(); await cur.close(); return row

async def q_all(sql, args=()):
    cur = await DB.execute(sql, args); rows = await cur.fetchall(); await cur.close(); return rows

async def q_run(sql, args=()):
    await DB.execute(sql, args); await DB.commit()

async def get_set(chat, k, default=None):
    r = await q_one("SELECT v FROM settings WHERE chat_id=? AND k=?", (chat, k))
    return r[0] if r else default

async def put_set(chat, k, v):
    await q_run("INSERT OR REPLACE INTO settings VALUES(?,?,?)", (chat, k, str(v)))

async def get_owner():
    return await get_set("*", "owner")

async def is_admin(chat, user):
    if not user: return False
    if user == await get_owner(): return True
    return bool(await q_one("SELECT 1 FROM admins WHERE chat_id IN (?, '*') AND user_id=?", (chat, user)))

async def get_warns(chat, user):
    r = await q_one("SELECT n FROM warns WHERE chat_id=? AND user_id=?", (chat, user))
    return r[0] if r else 0

async def max_warns(chat):
    try: return int(await get_set(chat, "max_warns", MAX_WARNS))
    except (ValueError, TypeError): return MAX_WARNS

def fa(n):
    return str(n).translate(str.maketrans("0123456789", "۰۱۲۳۴۵۶۷۸۹"))

# ---------------- گفت‌وگوی فارسی ----------------
def normalize(s):
    s = (s or "").strip().lower()
    s = s.replace("ي", "ی").replace("ك", "ک").replace("ۀ", "ه").replace("ة", "ه")
    s = s.replace("‌", " ").replace("ـ", "")
    s = re.sub(r"[!؟?.,،؛:…ـ*_#]+", " ", s)
    s = re.sub(r"\s+", " ", s)
    return s.strip()

DIALOG = {
    "greet": [
        "سلام به روی ماهت 😄 چه خبر؟", "سلام رفیق! خوش اومدی 🌹",
        "درود! اوضاع چطوره؟", "سلام سلام! چه عجب از این طرفا 😁",
        "به‌به، سلام! امروز چه خبرهای خوبی داری؟",
    ],
    "how": [
        "من خوبم، ممنون که پرسیدی 😊 تو چطوری؟",
        "خوبم رفیق، امیدوارم تو هم سرحال باشی 🌱",
        "همه‌چی روبه‌راهه؛ تو بگو حالت چطوره؟",
    ],
    "thanks": ["قربون محبتت ❤️", "خواهش می‌کنم، کاری نکردم 😊", "اختیار داری رفیق 🌹", "انجام وظیفه بود!"],
    "bye": ["فعلاً رفیق، مراقب خودت باش 👋", "به امید دیدار! زود برگرد 😊", "خدانگهدار، روزت قشنگ!"],
    "laugh": ["😂😂 خنده‌ات واگیرداره!", "این یکی خوب بود، قبول! 🤣", "بخند که دنیا به خنده‌هات قشنگه 😄"],
    "sad": ["چی شده رفیق؟ اگه دوست داری تعریف کن، گوش می‌دم ❤️", "امیدوارم زودتر حالت بهتر بشه. تنها نمونی 🌱", "گاهی حرف زدن سبک می‌کنه؛ چی ناراحتت کرده؟"],
    "happy": ["چه عالی! همین انرژی خوب رو نگه دار 😍", "به‌به! خوشحالیت پایدار رفیق 🌟", "این خبر خوب رو باید جشن گرفت 🎉"],
    "bored": ["بیا یه موضوع باحال پیدا کنیم؛ بازی دوست داری یا گپ؟ 😄", "حوصله‌ات سر رفته؟ من پایه‌ام! از چی حرف بزنیم؟", "یه جوک بگم یا یه سؤال جالب بپرسم؟"],
    "news": ["خبر خاصی نیست، منتظرم شماها گروه رو گرم کنید 😁", "همین که شما هستید خودش کلی خبره! تو چه خبر؟", "گروه چه خبر؟ اتفاق تازه‌ای افتاده؟"],
    "doing": ["دارم با اعضای گروه گپ می‌زنم 😎 تو مشغول چی هستی؟", "فعلاً اینجام که کمک کنم و خوش بگذرونیم! تو چی؟"],
    "identity": ["من نکسوسم؛ ربات مدیریت گروه و هم‌صحبت شما 🤖", "من دستیار گروه نکسوسم؛ هم برای مدیریت، هم سرگرمی!"],
    "love": ["محبت داری رفیق ❤️ منم از هم‌صحبتی باهات خوشحالم.", "قربون مهربونیت! ❤️"],
    "joke": ["یه روز به اینترنت گفتم چرا قطعی؟ گفت رابطه‌مون نیاز به فاصله داشت! 😂", "به کامپیوتر گفتم حالت چطوره؟ گفت هنگم، ولی دارم دوام میارم! 🤣"],
    "weather": ["من به وضعیت آب‌وهوا دسترسی زنده ندارم؛ اونجا هوا چطوره؟ 🌤️", "هوا هرطوری باشه امیدوارم دلت آفتابی باشه ☀️"],
    "name": ["نکسوس صدام کن 😁 تو رو چی صدا کنم؟", "من نکسوسم؛ اسم تو چیه رفیق؟"],
    "generic": [
        "جالبه! بیشتر برام تعریف می‌کنی؟ 😊",
        "آها، نظرت درباره‌ش چیه؟",
        "حرفت رو گرفتم رفیق 😄 بعدش چی شد؟",
        "خب خب! ادامه بده، دارم گوش می‌دم 👂",
        "از این زاویه بهش نگاه نکرده بودم! بیشتر توضیح بده.",
        "به نظرت بهترین راه‌حلش چیه؟",
        "این موضوع ارزش گپ زدن داره؛ تو شروع کن!",
        "راستی چرا این‌طور فکر می‌کنی؟",
        "چه جالب! تجربه خودت هم همین رو نشون داده؟",
        "من پایه‌ام درباره‌ش حرف بزنیم 😎",
        "خب رفیق، یه کم بیشتر بازش کن ببینم چی می‌گی.",
    ],
}
PATTERNS = [
    ("greet", r"^(سلام|درود|salam|hi|hello|صبح بخیر|عصر بخیر|شب بخیر)( ربات| نکسوس)?$"),
    ("how", r"(خوبی|چطوری|حالت چطوره|چه طوری|خوب هستی)"),
    ("thanks", r"(مرسی|ممنون|سپاس|دمت گرم|تشکر|دستت درد نکنه)"),
    ("bye", r"(خداحافظ|فعلا|فعلاً|بای|شب بخیر|می رم|میرم)"),
    ("laugh", r"(خخخ|هههه|😂|🤣|لول|lmao)"),
    ("sad", r"(ناراحتم|حالم بده|غمگین|دلم گرفته|افسرده|گریه|اعصابم)"),
    ("happy", r"(خوشحالم|عالیه|چه خوب|خبر خوب|هورا|😍|🥳)"),
    ("bored", r"(حوصلم سر رفت|حوصله م سر رفت|بی حوصله|کسل شدم|حوصله ندارم)"),
    ("news", r"(چه خبر|خبری هست|خبرها چطوره|چه خبرا)"),
    ("doing", r"(چیکار می کنی|چه کار می کنی|داری چیکار می کنی|مشغولی)"),
    ("identity", r"(تو کی هستی|اسمت چیه|چه رباتی|معرفی کن)"),
    ("love", r"(دوستت دارم|عاشقتم|عزیزی|قربونت)"),
    ("joke", r"(جوک بگو|یه جوک|بخندون|لطیفه)"),
    ("weather", r"(هوا چطوره|آب و هوا|هوا بارونیه)"),
    ("name", r"(اسم من|منو چی صدا|اسمت)"),
]

def conversation_reply(text, user):
    s = normalize(text)
    for category, pattern in PATTERNS:
        if re.search(pattern, s):
            return random.choice(DIALOG[category])
    # پاسخ عمومی متنوع؛ برای پیام‌های معمولی فارسی
    if len(s) <= 3:
        return None
    return random.choice(DIALOG["generic"])

async def conversational_reply(chat, user, text, mid):
    if await get_set(chat, "chat_enabled", CHAT_ENABLED_DEFAULT) != "1":
        return
    if not text or text.startswith("/") or LINK_RE.search(text):
        return
    clean = normalize(text)
    if len(clean) < MIN_CHAT_LENGTH:
        return
    now = time.monotonic()
    ukey = (chat, user)
    if now - CHAT_USER_LAST.get(ukey, 0) < USER_COOLDOWN:
        return
    if now - CHAT_GROUP_LAST.get(chat, 0) < GROUP_COOLDOWN:
        return
    answer = conversation_reply(text, user)
    if not answer:
        return
    CHAT_USER_LAST[ukey] = now
    CHAT_GROUP_LAST[chat] = now
    await send(chat, answer, reply=mid)

# ---------------- سرگرمی و بازی‌ها ----------------
JOKES = [
    "به برنامه‌نویس گفتن نون بخر؛ اگر تخم‌مرغ داشت شش‌تا بخر. شش‌تا نون خرید! 😂",
    "چرا برنامه‌نویس‌ها تاریکی دوست دارن؟ چون نور باگ‌ها رو جذب می‌کنه! 🐞",
    "رمز وای‌فای رو گذاشتم «بروخودتبخر»؛ همسایه‌ها دو روزه دارن فکر می‌کنن! 📶",
    "کامپیوترم گفت برای ادامه F1 بزن؛ زدم، رفت توی مسابقات فرمول یک! 😅",
]
TRUTHS = ["آخرین باری که دروغ گفتی کی بود؟", "بزرگ‌ترین ترست چیه؟", "خجالت‌آورترین خاطره‌ات چیه؟", "یه عادت عجیب خودت رو بگو."]
DARES = ["با سه ایموجی حالت رو توصیف کن.", "یه جوک تعریف کن.", "یه تعریف قشنگ از نفر قبلی بکن.", "اسم پنج حیوان رو سریع بنویس."]
QUIZ = [
    ("پایتخت ایران؟", "تهران", ["شیراز", "تبریز", "اصفهان"]),
    ("بزرگ‌ترین سیاره؟", "مشتری", ["زمین", "مریخ", "زهره"]),
    ("۷ × ۸؟", "۵۶", ["۴۸", "۵۴", "۶۳"]),
    ("فرمول آب؟", "H2O", ["CO2", "O2", "NaCl"]),
    ("پایتخت ژاپن؟", "توکیو", ["کیوتو", "سئول", "اوساکا"]),
]
WORDS = ["برنامه", "کامپیوتر", "روبیکا", "گوشی", "کتابخانه", "هوش", "ربات", "اینترنت", "پایتون"]
TTT, NUM, QZ, RPS, SCR = {}, {}, {}, {}, {}
LINES = [(0,1,2),(3,4,5),(6,7,8),(0,3,6),(1,4,7),(2,5,8),(0,4,8),(2,4,6)]

def games_menu():
    return [[("g:ttt:new","❌⭕ دوز"),("g:rps:new","✊ سنگ‌کاغذقیچی")],
            [("g:num:new","🔢 حدس عدد"),("g:quiz:new","🧠 مسابقه")],
            [("g:scr:new","🔤 کلمه‌یاب"),("g:td:menu","🎭 جرأت یا حقیقت")],
            [("g:close","❎ بستن")]]
def back_row(): return [("g:menu","🏠 منوی بازی‌ها")]

def winner(b):
    for a,c,d in LINES:
        if b[a] and b[a] == b[c] == b[d]: return b[a]
    return 0

def bot_move(b):
    empty=[i for i,x in enumerate(b) if not x]
    for who in (2,1):
        for i in empty:
            b[i]=who; w=winner(b); b[i]=0
            if w==who: return i
    if 4 in empty: return 4
    corners=[i for i in (0,2,6,8) if i in empty]
    return random.choice(corners or empty)

def ttt_rows(b):
    sy={0:"⬜",1:"❌",2:"⭕"}
    rows=[[("g:ttt:"+str(r*3+c),sy[b[r*3+c]]) for c in range(3)] for r in range(3)]
    rows.append([("g:ttt:new","🔄 جدید"),("g:menu","🏠 منو")])
    return rows

async def handle_inline(chat,user,btn,mid):
    if not btn or not btn.startswith("g:"): return
    p=btn.split(":")
    if len(p)==2:
        if p[1]=="menu": return await show(chat,mid,"🎮 یک بازی انتخاب کن:",games_menu())
        if p[1]=="close": return await show(chat,mid,"منو بسته شد. برای بازگشت /games بزن.",[])
        return
    game,arg=p[1],p[2]
    key=(chat,user)
    if game=="ttt":
        if arg=="new":
            TTT[key]=[0]*9
            return await show(chat,mid,"❌⭕ تو ❌ هستی؛ نوبت توست!",ttt_rows(TTT[key]))
        b=TTT.get(key)
        if b is None: return await show(chat,mid,"بازی فعال نیست.",[[("g:ttt:new","بازی جدید")],back_row()])
        try: i=int(arg)
        except ValueError: return
        if not 0<=i<9 or b[i]: return
        b[i]=1; result=None
        if winner(b)==1: result="🏆 تو بردی!"
        elif 0 not in b: result="🤝 مساوی!"
        else:
            b[bot_move(b)]=2
            if winner(b)==2: result="🤖 این بار من بردم!"
            elif 0 not in b: result="🤝 مساوی!"
        if result: TTT.pop(key,None)
        return await show(chat,mid,result or "نوبت توئه!",ttt_rows(b))
    if game=="rps":
        if arg=="new": RPS[key]=[0,0]
        if arg not in ("new","r","p","s"): return
        if arg=="new": return await show(chat,mid,"✊✋✌️ انتخاب کن!",[[("g:rps:r","✊ سنگ"),("g:rps:p","✋ کاغذ"),("g:rps:s","✌️ قیچی")],back_row()])
        sc=RPS.setdefault(key,[0,0]); bot=random.choice("rps")
        names={"r":"سنگ","p":"کاغذ","s":"قیچی"}
        if arg==bot: res="مساوی!"
        elif (arg,bot) in (("r","s"),("p","r"),("s","p")): sc[0]+=1; res="تو بردی!"
        else: sc[1]+=1; res="ربات برد!"
        return await show(chat,mid,f"تو: {names[arg]} | ربات: {names[bot]}\n{res}\nامتیاز {fa(sc[0])} - {fa(sc[1])}",
                          [[("g:rps:r","سنگ"),("g:rps:p","کاغذ"),("g:rps:s","قیچی")],back_row()])
    if game=="num":
        grid=[[("g:num:"+str(r*3+c+1),fa(r*3+c+1)) for c in range(3)] for r in range(3)]+[back_row()]
        if arg=="new":
            NUM[key]={"n":random.randint(1,9),"t":3}
            return await show(chat,mid,"عدد بین ۱ تا ۹ رو حدس بزن؛ سه فرصت داری.",grid)
        st=NUM.get(key)
        if not st: return await show(chat,mid,"بازی فعال نیست.",[[("g:num:new","شروع دوباره")],back_row()])
        try: g=int(arg)
        except ValueError: return
        st["t"]-=1
        if g==st["n"] or st["t"]<=0:
            NUM.pop(key,None)
            msg="🎉 درست حدس زدی!" if g==st["n"] else f"فرصت تموم شد؛ عدد {fa(st['n'])} بود."
            return await show(chat,mid,msg,[[("g:num:new","🔄 دوباره")],back_row()])
        return await show(chat,mid,("⬆️ بزرگ‌تره" if g<st["n"] else "⬇️ کوچک‌تره")+f"\nفرصت: {fa(st['t'])}",grid)
    if game=="quiz":
        if arg=="new": QZ[key]={"score":0,"total":0}
        st=QZ.setdefault(key,{"score":0,"total":0})
        if arg in ("new","next") or "opts" not in st:
            q,right,wrong=random.choice(QUIZ); opts=[right]+wrong; random.shuffle(opts)
            st.update({"ans":opts.index(right),"opts":opts})
            rows=[[("g:quiz:"+str(i),o)] for i,o in enumerate(opts)]+[back_row()]
            return await show(chat,mid,f"🧠 {q}\nامتیاز: {fa(st['score'])}/{fa(st['total'])}",rows)
        try: i=int(arg)
        except ValueError: return
        st["total"]+=1; good=i==st["ans"]
        if good: st["score"]+=1
        answer=st["opts"][st["ans"]]
        st.pop("opts",None); st.pop("ans",None)
        return await show(chat,mid,("✅ آفرین، درسته!" if good else f"❌ جواب درست: {answer}")+f"\nامتیاز: {fa(st['score'])}/{fa(st['total'])}",
                          [[("g:quiz:next","➡️ سؤال بعدی")],back_row()])
    if game=="scr":
        w=random.choice(WORDS); letters=list(w)
        for _ in range(12):
            random.shuffle(letters)
            if "".join(letters)!=w: break
        SCR[key]=w
        return await send(chat,"🔤 حروف را مرتب کن و کلمه را بنویس:\n"+" ‌".join(letters),reply=mid)
    if game=="td":
        rows=[[("g:td:truth","🗣 حقیقت"),("g:td:dare","🔥 جرأت")],back_row()]
        if arg=="truth": msg=random.choice(TRUTHS)
        elif arg=="dare": msg=random.choice(DARES)
        else: msg="🎭 جرأت یا حقیقت؟"
        return await show(chat,mid,msg,rows)

async def check_scramble(chat,user,text):
    w=SCR.get((chat,user))
    if not w: return False
    if normalize(text)==normalize(w):
        SCR.pop((chat,user),None)
        await send(chat,f"🎉 آفرین! جواب درست بود: {w}")
    else: await send(chat,"❌ هنوز نه؛ دوباره تلاش کن یا /skip بزن.")
    return True

async def do_dice(chat):
    a,b=random.randint(1,6),random.randint(1,6)
    await send(chat,f"🎲 تاس تو: {fa(a)}\n🎲 تاس من: {fa(b)}\n"+("🏆 تو بردی!" if a>b else "🤖 من بردم!" if b>a else "🤝 مساوی!"))
async def do_coin(chat):
    await send(chat,"🪙 "+random.choice(["شیر! 🦁","خط! ✍️"]))

# ---------------- مدیریت گروه ----------------
HELP_GROUP = """🛡 راهنمای نکسوس

همه:
 /id /rules /top /games /dice /coin /joke

مدیران:
 /settings
 /lock link|fwd|flood|words
 /unlock link|fwd|flood|words
 /warn (با ریپلای) /unwarn /warns /del
 /setrules متن
 /addword کلمه /delword کلمه
 /setmax عدد
 /chat on|off  (فعال/غیرفعال‌کردن گفت‌وگو)

مالک:
/addadmin آیدی /deladmin آیدی /admins

ربات برای حذف پیام باید در گروه دسترسی ادمین داشته باشد."""
LOCKS={"link":"لینک","fwd":"فوروارد","flood":"ضداسپم","words":"کلمات"}

async def add_warn(chat,user,reason):
    n=await get_warns(chat,user)+1
    await q_run("INSERT OR REPLACE INTO warns VALUES(?,?,?)",(chat,user,n))
    mx=await max_warns(chat)
    await send(chat,f"⚠️ اخطار {fa(n)}/{fa(mx)} برای {user[:8]}\nدلیل: {reason}")
    if n>=mx: await send(chat,"⛔ این کاربر به سقف اخطار رسید؛ پیام‌های بعدی او حذف می‌شود.")

async def moderate(chat,m,text,user,mid):
    if await get_warns(chat,user)>=await max_warns(chat):
        await delete(chat,mid); return True
    reason=None
    if await get_set(chat,"lock_flood","0")=="1":
        dq=FLOOD[(chat,user)]; now=time.time(); dq.append(now)
        if len(dq)>=FLOOD_COUNT and now-dq[0]<=FLOOD_SECONDS:
            reason="ارسال پیام پشت‌سرهم"; dq.clear()
    if not reason and await get_set(chat,"lock_fwd","0")=="1" and (m.get("forwarded_from") or m.get("forwarded_no_link")):
        reason="فوروارد ممنوع"
    if not reason and text and await get_set(chat,"lock_link","0")=="1" and LINK_RE.search(text):
        reason="ارسال لینک ممنوع"
    if not reason and text and await get_set(chat,"lock_words","0")=="1":
        for (w,) in await q_all("SELECT w FROM words WHERE chat_id=?",(chat,)):
            if w.lower() in text.lower(): reason="کلمه ممنوعه"; break
    if reason:
        await delete(chat,mid); await add_warn(chat,user,reason); return True
    return False

async def resolve_target(chat,m,arg):
    rid=m.get("reply_to_message_id")
    if rid and (chat,rid) in MSG_CACHE: return MSG_CACHE[(chat,rid)]
    arg=(arg or "").strip()
    return arg if len(arg)>=20 and arg.isalnum() else None

async def group_command(chat,m,text,user,mid):
    parts=text.split(None,1); cmd=parts[0].lower().split("@")[0]; arg=parts[1].strip() if len(parts)>1 else ""
    admin=await is_admin(chat,user); owner=user==await get_owner(); rid=m.get("reply_to_message_id")
    if cmd in ("/id","/myid"): return await send(chat,f"🆔 آیدی شما:\n{user}\nآیدی گروه:\n{chat}",reply=mid)
    if cmd in ("/help","/start"): return await send(chat,HELP_GROUP)
    if cmd=="/rules": return await send(chat,await get_set(chat,"rules","📜 هنوز قانونی تنظیم نشده."))
    if cmd=="/games": return await send(chat,"🎮 بازی انتخاب کن:",inline=games_menu())
    if cmd=="/dice": return await do_dice(chat)
    if cmd=="/coin": return await do_coin(chat)
    if cmd=="/joke": return await send(chat,random.choice(JOKES))
    if cmd=="/top":
        rows=await q_all("SELECT user_id,n FROM stats WHERE chat_id=? ORDER BY n DESC LIMIT 5",(chat,))
        return await send(chat,"🏆 فعال‌ترین اعضا:\n"+("\n".join(f"{i+1}. {u[:8]} — {fa(n)} پیام" for i,(u,n) in enumerate(rows)) if rows else "هنوز آماری ثبت نشده."))
    if cmd=="/skip": SCR.pop((chat,user),None); return
    if cmd in ("/addadmin","/deladmin","/admins"):
        if not owner: return await send(chat,"⛔ فقط مالک ربات مجاز است.",reply=mid)
        if cmd=="/admins":
            rows=await q_all("SELECT user_id FROM admins WHERE chat_id=?",(chat,))
            return await send(chat,"👮 مدیران:\n"+("\n".join(x[0] for x in rows) or "هیچ‌کس"))
        target=await resolve_target(chat,m,arg)
        if not target: return await send(chat,"آیدی بنویس یا روی پیام کاربر ریپلای کن.",reply=mid)
        if cmd=="/addadmin": await q_run("INSERT OR IGNORE INTO admins VALUES(?,?)",(chat,target))
        else: await q_run("DELETE FROM admins WHERE chat_id=? AND user_id=?",(chat,target))
        return await send(chat,"✅ انجام شد.")
    managed={"/settings","/lock","/unlock","/warn","/unwarn","/warns","/del","/setrules","/addword","/delword","/setmax","/chat"}
    if cmd not in managed: return
    if not admin: return await send(chat,"⛔ این دستور مخصوص مدیران است.",reply=mid)
    if cmd=="/settings":
        lines=[("🔒 " if await get_set(chat,"lock_"+k,"0")=="1" else "🔓 ")+v for k,v in LOCKS.items()]
        lines.append("💬 گفت‌وگو: "+("فعال" if await get_set(chat,"chat_enabled","1")=="1" else "غیرفعال"))
        return await send(chat,"⚙️ تنظیمات:\n"+"\n".join(lines)+f"\nحداکثر اخطار: {fa(await max_warns(chat))}")
    if cmd in ("/lock","/unlock"):
        if arg not in LOCKS: return await send(chat,"گزینه‌ها: link, fwd, flood, words")
        await put_set(chat,"lock_"+arg,"1" if cmd=="/lock" else "0")
        return await send(chat,"✅ تنظیم شد.")
    if cmd=="/chat":
        if arg not in ("on","off"): return await send(chat,"نمونه: /chat on یا /chat off")
        await put_set(chat,"chat_enabled","1" if arg=="on" else "0")
        return await send(chat,"💬 گفت‌وگو "+("فعال شد." if arg=="on" else "غیرفعال شد."))
    if cmd=="/setrules":
        if not arg: return await send(chat,"متن قوانین را بنویس.")
        await put_set(chat,"rules","📜 قوانین گروه:\n"+arg); return await send(chat,"✅ قوانین ذخیره شد.")
    if cmd in ("/addword","/delword"):
        if not arg: return await send(chat,"کلمه را بنویس.")
        if cmd=="/addword": await q_run("INSERT OR IGNORE INTO words VALUES(?,?)",(chat,arg.lower()))
        else: await q_run("DELETE FROM words WHERE chat_id=? AND w=?",(chat,arg.lower()))
        return await send(chat,"✅ انجام شد.")
    if cmd=="/setmax":
        if not arg.isdigit() or not 1<=int(arg)<=20: return await send(chat,"عدد بین ۱ تا ۲۰ بنویس.")
        await put_set(chat,"max_warns",arg); return await send(chat,"✅ سقف اخطار ذخیره شد.")
    if cmd=="/del":
        if rid: await delete(chat,rid)
        return await delete(chat,mid)
    target=await resolve_target(chat,m,arg)
    if not target: return await send(chat,"روی پیام کاربر ریپلای کن.",reply=mid)
    if await is_admin(chat,target): return await send(chat,"⛔ روی مدیر قابل اجرا نیست.")
    if cmd=="/warn":
        if rid: await delete(chat,rid)
        return await add_warn(chat,target,arg or "تصمیم مدیر")
    if cmd=="/unwarn":
        await q_run("DELETE FROM warns WHERE chat_id=? AND user_id=?",(chat,target))
        return await send(chat,"✅ اخطارها پاک شد.")
    if cmd=="/warns":
        return await send(chat,f"⚠️ اخطار: {fa(await get_warns(chat,target))}/{fa(await max_warns(chat))}")

async def handle_group(chat,m,text,user,mid):
    MSG_CACHE[(chat,mid)]=user; MSG_ORDER.append((chat,mid))
    while len(MSG_ORDER)>6000: MSG_CACHE.pop(MSG_ORDER.popleft(),None)
    if not await is_admin(chat,user) and await moderate(chat,m,text,user,mid): return
    await q_run("INSERT INTO stats VALUES(?,?,1) ON CONFLICT(chat_id,user_id) DO UPDATE SET n=n+1",(chat,user))
    if text and text.startswith("/"): return await group_command(chat,m,text,user,mid)
    if text and (chat,user) in SCR:
        if await check_scramble(chat,user,text): return
    # مکالمه روی پیام‌های معمولی؛ پاسخ‌ها ریپلای می‌شوند و محدودیت ضداسپم دارند
    await conversational_reply(chat,user,text,mid)

# ---------------- پیوی ----------------
MENU_KB=[[("m_games","🎮 سرگرمی‌ها"),("m_dice","🎲 تاس")],
         [("m_joke","😂 جوک"),("m_coin","🪙 شیر یا خط")],
         [("m_guide","🛡 راهنما"),("m_id","🆔 آیدی من")],
         [("m_about","ℹ️ درباره ما")]]
MENU_TEXT={t:i for row in MENU_KB for i,t in row}

async def menu_action(chat,user,action):
    if action=="m_games": return await send(chat,"🎮 یک بازی انتخاب کن:",inline=games_menu())
    if action=="m_dice": return await do_dice(chat)
    if action=="m_joke": return await send(chat,random.choice(JOKES))
    if action=="m_coin": return await do_coin(chat)
    if action=="m_guide": return await send(chat,HELP_GROUP)
    if action=="m_id": return await send(chat,f"🆔 آیدی شما:\n{user}")
    if action=="m_about": return await send(chat,f"🤖 Nexus Group Bot\nتیم نکسوس\n{TEAM}")

async def handle_pv(chat,m,text,user,mid,button):
    await q_run("INSERT OR IGNORE INTO pv_users VALUES(?)",(user,))
    low=(text or "").strip()
    if low.startswith("/"):
        parts=low.split(None,1); cmd=parts[0].lower().split("@")[0]; arg=parts[1] if len(parts)>1 else ""
        if cmd=="/start": return await send(chat,"سلام 👋 به نکسوس خوش اومدی!\nاز منوی پایین استفاده کن.",kb=MENU_KB)
        if cmd=="/help": return await menu_action(chat,user,"m_guide")
        if cmd=="/games": return await menu_action(chat,user,"m_games")
        if cmd in ("/id","/myid"): return await menu_action(chat,user,"m_id")
        if cmd=="/skip": SCR.pop((chat,user),None); return await send(chat,"رد شد ✅")
        if cmd=="/setowner":
            if await get_owner(): return await send(chat,"⛔ مالک قبلاً تعیین شده.")
            await put_set("*","owner",user); return await send(chat,"👑 شما مالک ربات شدید.")
        if cmd=="/stats":
            if user!=await get_owner(): return
            n=(await q_one("SELECT COUNT(*) FROM pv_users"))[0]
            return await send(chat,f"📊 کاربران پیوی: {fa(n)}")
        if cmd=="/broadcast":
            if user!=await get_owner() or not arg: return await send(chat,"⛔ فقط مالک؛ نمونه /broadcast متن")
            ok=0
            for (u,) in await q_all("SELECT user_id FROM pv_users"):
                if await send(u,"📢 "+arg): ok+=1
                await asyncio.sleep(0.4)
            return await send(chat,f"✅ ارسال موفق برای {fa(ok)} نفر.")
        return
    action=button if button in {k for row in MENU_KB for k,_ in row} else MENU_TEXT.get(low)
    if action: return await menu_action(chat,user,action)
    if (chat,user) in SCR and low:
        if await check_scramble(chat,user,low): return
    # در پیوی هم گفت‌وگو فعال است
    answer=conversation_reply(low,user) if low else None
    if answer: return await send(chat,answer,reply=mid)
    await send(chat,"پیامت رو دیدم 😊 بیشتر برام توضیح بده.",reply=mid)

# ---------------- پردازش آپدیت ----------------
async def is_group(chat):
    return str(chat or "").startswith("g")

async def process(u):
    try:
        im=u.get("inline_message")
        if im:
            return await handle_inline(im.get("chat_id") or u.get("chat_id"),im.get("sender_id"),im.get("button_id"),im.get("message_id"))
        typ=u.get("type"); chat=u.get("chat_id")
        if typ=="StartedBot":
            await q_run("INSERT OR IGNORE INTO pv_users VALUES(?)",(chat,))
            return await send(chat,"سلام 👋 به ربات نکسوس خوش اومدی!",kb=MENU_KB)
        if typ!="NewMessage": return
        m=u.get("new_message") or {}
        if m.get("sender_type")=="Bot": return
        mid,user,text=m.get("message_id"),m.get("sender_id"),m.get("text")
        if not mid or not user: return
        key=(chat,mid)
        if key in SEEN_SET: return
        SEEN.append(key); SEEN_SET.add(key)
        if len(SEEN_SET)>3500: SEEN_SET.intersection_update(SEEN)
        try:
            if float(m.get("time",0))<START_TS-60: return
        except (TypeError,ValueError): pass
        button=(m.get("aux_data") or {}).get("button_id")
        if button and str(button).startswith("g:"): return await handle_inline(chat,user,button,mid)
        if await is_group(chat): await handle_group(chat,m,text,user,mid)
        else: await handle_pv(chat,m,text,user,mid,button)
    except Exception:
        log.exception("process error")

# ---------------- اجرا ----------------
async def main():
    global SESSION
    if TOKEN.startswith("PUT_"):
        print("❌ ابتدا توکن ربات را در متغیر TOKEN قرار بده.")
        return
    SESSION=aiohttp.ClientSession()
    try:
        await db_init()
        me=await api("getMe")
        if me is None:
            print("❌ توکن نامعتبر است یا ارتباط با روبیکا برقرار نشد.")
            return
        await api("setCommands",bot_commands=[
            {"command":"start","description":"شروع"},
            {"command":"help","description":"راهنما"},
            {"command":"games","description":"بازی‌ها"},
            {"command":"id","description":"آیدی"},
            {"command":"rules","description":"قوانین"},
            {"command":"top","description":"فعال‌ترین اعضا"},
        ])
        print("✅ Nexus Group Bot روشن شد.")
        offset=None
        while True:
            try:
                payload={"limit":50}
                if offset: payload["offset_id"]=offset
                data=await api("getUpdates",**payload)
                if data is None:
                    await asyncio.sleep(3); continue
                if data.get("next_offset_id"): offset=data["next_offset_id"]
                updates=data.get("updates") or []
                for update in updates: asyncio.create_task(process(update))
                await asyncio.sleep(0.3 if updates else 1)
            except asyncio.CancelledError: raise
            except Exception:
                log.exception("polling error"); await asyncio.sleep(3)
    finally:
        if DB: await DB.close()
        if SESSION: await SESSION.close()

if __name__=="__main__":
    try: asyncio.run(main())
    except KeyboardInterrupt: print("\nربات متوقف شد.")
