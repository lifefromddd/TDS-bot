import asyncio
import html
import io
import aiohttp
import os
import sqlite3
import re
from datetime import date, datetime, timedelta, timezone

from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    ChatPermissions,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    ReplyKeyboardRemove,
)

TOKEN = os.getenv("BOT_TOKEN")
if not TOKEN:
    raise RuntimeError("Укажи токен бота в переменной окружения BOT_TOKEN.")
MAIN_ADMIN_ID = 5887489602

# False — проверка через ChatCrawler полностью выключена (ключ не используется).
# Когда ChatCrawler одобрит план, поставьте True.
ANTISCAM_ENABLED = False
CHATCRAWLER_API_KEY = (
    os.getenv("CHATCRAWLER_API_KEY") if ANTISCAM_ENABLED else None
)
CHATCRAWLER_URL = "https://chatcrawler.app/api/v2"
ANTISCAM_CACHE_DAYS = 30
# True — бот пишет в чат результат проверки каждого новичка (и когда всё чисто).
# False — только когда найден скам или фейк.
ANTISCAM_REPORT_ALL = True
LAST_ANTISCAM_ERROR = ""  # причина последней неудачной проверки

# Версия бота (показывается в статусных сообщениях).
BOT_VERSION = "1.1"
# Как часто бот пишет «я активен».
STATUS_INTERVAL_HOURS = 2
# True — новое статусное сообщение заменяет предыдущее (в чате не копится мусор).
STATUS_DELETE_PREVIOUS = True
START_TIME = datetime.now(timezone.utc)
REQUIRED_TABLES = (
    "warns", "ranks", "known_chats", "triggers", "trigger_chats",
    "usernames", "user_names", "user_stats", "daily_activity",
    "antiscam_checks", "status_messages",
)
# True — автоматически банить новичка, помеченного как скам.
# False — только предупредить чат (безопаснее).
ANTISCAM_AUTO_BAN = False

dp = Dispatcher()
DB = "goldbot.db"

# Часовой пояс для статистики активности (сейчас МСК, UTC+3).
LOCAL_TZ = timezone(timedelta(hours=3))

HELP_TEXT = (
    "📜 КОМАНДЫ TDS BOT\n\n"
    "⚠️ НАКАЗАНИЯ:\n"
    "варн — выдать предупреждение (ответом на сообщение)\n"
    "варны — посмотреть свои варны или варны участника (ответом)\n"
    "разварн — снять последний варн (ответом)\n"
    "мут 30 минут — ограничить отправку сообщений (ответом)\n"
    "размут — снять мут (ответом или «размут @username» / «размут ID»)\n"
    "бан — заблокировать участника (ответом)\n"
    "разбан — снять бан (ответом на сообщение или «разбан @username» / «разбан ID»)\n\n"
    "👑 УПРАВЛЕНИЕ РАНГАМИ:\n"
    "мой ранг — посмотреть свой ранг\n"
    "кто админ — список администрации\n"
    "кто я — карточка профиля (кто ты — ответом, кто @username — по нику)\n"
    "топ дня / топ недели / топ месяца / топ года / топ вся — рейтинг сообщений\n"
    "проверить — проверка участника на скам (ответом, «проверить @username» или «проверить ID»)\n"
    "статус — версия бота и проверка его работы\n"
    "выдать ранг [название] — выдать ранг (ответом)\n"
    "снять ранг — снять ранг (ответом)\n"
    "снять полномочия — снять свои полномочия (главный админ: «снять полномочия @username» или ответом — у другого)\n\n"
    "📋 СПРАВКА:\n"
    "команды — показать этот список\n"
    "триггеры — показать весь список триггеров и наказаний\n"
    "+триггер фраза\nбан/мут/варн — добавить триггер (вторая строка — наказание)\n"
    "-триггер фраза — удалить триггер"
)

DEFAULT_TRIGGERS = [
    ("коч братан", "бан"),
    ("сердцеед", "бан"),
    ("голдаа", "бан"),
    ("голдааа", "бан"),
    ("голдаааа", "бан"),
    ("голдааааа", "бан"),
    ("голдаааааа", "бан"),
    ("эль патрон", "бан"),
]


def normalize_trigger(value):
    return re.sub(r"[^а-яёa-z0-9]+", "", value.casefold())


def ensure_trigger_defaults(chat_id):
    with sqlite3.connect(DB) as con:
        cur = con.execute(
            "INSERT OR IGNORE INTO trigger_chats (chat_id) VALUES (?)",
            (chat_id,)
        )
        if cur.rowcount:
            con.executemany(
                "INSERT OR IGNORE INTO triggers (chat_id, phrase, punishment) "
                "VALUES (?, ?, ?)",
                [(chat_id, phrase, punishment)
                 for phrase, punishment in DEFAULT_TRIGGERS]
            )


def get_triggers(chat_id):
    with sqlite3.connect(DB) as con:
        return con.execute(
            "SELECT phrase, punishment FROM triggers "
            "WHERE chat_id=? ORDER BY phrase",
            (chat_id,)
        ).fetchall()


def clean_phrase(value):
    return " ".join(value.casefold().split())


ZERO_WIDTH = re.compile("[\u00ad\u200b-\u200f\u2060\ufeff]")
# «Мягкие» замены: эль = ель, ё = е, й = и и т.д.
CANON_MAP = str.maketrans(
    {"э": "е", "ё": "е", "й": "и", "ы": "и", "ь": "", "ъ": ""}
)
# Английские буквы, похожие на русские: «гoлдaa» с латинскими o и a
HOMOGLYPHS = str.maketrans(
    {"a": "а", "c": "с", "e": "е", "o": "о", "p": "р",
     "x": "х", "y": "у", "k": "к", "0": "о"}
)
TRANSLIT_DIGRAPHS = [
    ("shch", "щ"), ("sch", "щ"), ("zh", "ж"), ("kh", "х"), ("ts", "ц"),
    ("ch", "ч"), ("sh", "ш"), ("yo", "ё"), ("yu", "ю"), ("ya", "я"),
    ("ye", "е"), ("ph", "ф"),
]
TRANSLIT_SINGLE = {
    "a": "а", "b": "б", "c": "к", "d": "д", "e": "е", "f": "ф", "g": "г",
    "h": "х", "i": "и", "j": "й", "k": "к", "l": "л", "m": "м", "n": "н",
    "o": "о", "p": "п", "q": "к", "r": "р", "s": "с", "t": "т", "u": "у",
    "v": "в", "w": "в", "x": "кс", "y": "и", "z": "з",
    "0": "о", "4": "ч",
}


def canon(value):
    return ZERO_WIDTH.sub("", value.casefold()).translate(CANON_MAP)


def latin_to_cyrillic(value):
    """Транслит: «koch bratan» -> «коч братан»."""
    value = value.casefold()
    result = []
    i = 0
    while i < len(value):
        for lat, cyr in TRANSLIT_DIGRAPHS:
            if value.startswith(lat, i):
                result.append(cyr)
                i += len(lat)
                break
        else:
            ch = value[i]
            if ch == "c" and value[i + 1:i + 2] in ("e", "i", "y"):
                result.append("ц")
            else:
                result.append(TRANSLIT_SINGLE.get(ch, ch))
            i += 1
    return "".join(result)


def find_trigger(chat_id, message_text):
    text = ZERO_WIDTH.sub("", message_text.casefold())
    plain = canon(text)
    lookalike = canon(text.translate(HOMOGLYPHS))
    translit = canon(latin_to_cyrillic(text))
    for phrase, punishment in get_triggers(chat_id):
        words = re.findall(r"\w+", canon(phrase))
        if not words:
            continue
        # Слово должно стоять отдельно: «бан» не сработает на «банк».
        # Между словами фразы допускаются пробелы и знаки препинания.
        pattern = re.compile(
            r"(?<!\w)"
            + r"[\W_]*".join(re.escape(w) for w in words)
            + r"(?!\w)"
        )
        variants = [plain, lookalike]
        # Транслит — только для длинных фраз, чтобы английское «ban»
        # не срабатывало на русский триггер «бан».
        if sum(len(w) for w in words) >= 5:
            variants.append(translit)
        if any(pattern.search(v) for v in variants):
            return phrase, punishment
    return None


DEFAULT_WARN_DAYS = 7
MAX_WARNS = 4
MAX_DURATION = 366 * 86400  # больше Telegram всё равно считает «навсегда»

RANKS = {
    "главный админ": 1,
    "админ": 2,
    "модератор": 3,
    "младший модератор": 4
}

RANK_NAMES = {
    1: "Главный админ",
    2: "Админ",
    3: "Модератор",
    4: "Младший модератор",
    0: "Пользователь"
}

PERMISSIONS = {
    "варн": 4,
    "разварн": 4,
    "мут": 3,
    "размут": 3,
    "бан": 2,
    "разбан": 2
}


def init_db():
    with sqlite3.connect(DB) as con:
        con.execute("""
            CREATE TABLE IF NOT EXISTS warns (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER,
                user_id INTEGER,
                reason TEXT,
                created_at TEXT,
                expires_at TEXT,
                duration_text TEXT
            )
        """)
        columns = [
            row[1] for row in con.execute(
                "PRAGMA table_info(warns)"
            ).fetchall()
        ]
        if "duration_text" not in columns:
            con.execute(
                "ALTER TABLE warns ADD COLUMN duration_text TEXT"
            )
        con.execute("""
            UPDATE warns SET duration_text='7 дней'
            WHERE duration_text IS NULL
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS ranks (
                chat_id INTEGER,
                user_id INTEGER,
                rank INTEGER,
                PRIMARY KEY (chat_id, user_id)
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS known_chats (
                chat_id INTEGER PRIMARY KEY
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS antiscam_checks (
                user_id INTEGER PRIMARY KEY,
                known INTEGER,
                reg_year INTEGER,
                reg_month INTEGER,
                confidence INTEGER,
                is_scam INTEGER,
                is_fake INTEGER,
                checked_at TEXT
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS triggers (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                phrase TEXT NOT NULL,
                punishment TEXT NOT NULL,
                UNIQUE(chat_id, phrase)
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS trigger_chats (
                chat_id INTEGER PRIMARY KEY
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS usernames (
                username TEXT PRIMARY KEY,
                user_id INTEGER
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS user_names (
                user_id INTEGER PRIMARY KEY,
                name TEXT
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS status_messages (
                chat_id INTEGER PRIMARY KEY,
                message_id INTEGER
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS user_stats (
                chat_id INTEGER,
                user_id INTEGER,
                first_seen TEXT,
                last_seen TEXT,
                total INTEGER DEFAULT 0,
                PRIMARY KEY (chat_id, user_id)
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS daily_activity (
                chat_id INTEGER,
                user_id INTEGER,
                day TEXT,
                count INTEGER DEFAULT 0,
                PRIMARY KEY (chat_id, user_id, day)
            )
        """)
        # Старые триггеры приводим к нижнему регистру (SQLite NOCASE
        # не умеет в кириллицу), дубликаты удаляем.
        for trigger_id, phrase in con.execute(
            "SELECT id, phrase FROM triggers"
        ).fetchall():
            fixed = clean_phrase(phrase)
            if fixed != phrase:
                try:
                    con.execute(
                        "UPDATE triggers SET phrase=? WHERE id=?",
                        (fixed, trigger_id)
                    )
                except sqlite3.IntegrityError:
                    con.execute(
                        "DELETE FROM triggers WHERE id=?", (trigger_id,)
                    )


ANTISCAM_HEALTH = {"status": "unknown", "detail": ""}


def set_antiscam_health(status, detail=""):
    ANTISCAM_HEALTH["status"] = status
    ANTISCAM_HEALTH["detail"] = detail


async def check_chatcrawler(user_id):
    global LAST_ANTISCAM_ERROR
    if not CHATCRAWLER_API_KEY:
        return None
    LAST_ANTISCAM_ERROR = ""

    now = datetime.now(timezone.utc)

    with sqlite3.connect(DB) as con:
        row = con.execute("""
            SELECT known, reg_year, reg_month, confidence,
                   is_scam, is_fake, checked_at
            FROM antiscam_checks
            WHERE user_id=?
        """, (user_id,)).fetchone()

        if row:
            try:
                checked_at = datetime.fromisoformat(row[6])
                if now - checked_at < timedelta(days=ANTISCAM_CACHE_DAYS):
                    return {
                        "known": bool(row[0]),
                        "registered_estimate": {
                            "year": row[1],
                            "month": row[2],
                            "confidence": row[3]
                        },
                        "is_scam": bool(row[4]),
                        "is_fake": bool(row[5])
                    }
            except (ValueError, TypeError):
                pass

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                f"{CHATCRAWLER_URL}/authors/check",
                headers={"Authorization": f"Bearer {CHATCRAWLER_API_KEY}"},
                json={"ids": [user_id], "activity": False},
                timeout=aiohttp.ClientTimeout(total=15)
            ) as response:
                if response.status != 200:
                    body = (await response.text())[:300]
                    LAST_ANTISCAM_ERROR = f"код ответа {response.status}"
                    set_antiscam_health("fail", f"код {response.status}")
                    print(f"ChatCrawler: код {response.status}, ответ: {body}")
                    return None
                result = await response.json()

        accounts = result.get("data", {}).get("accounts", [])
        if not accounts:
            LAST_ANTISCAM_ERROR = "в ответе нет данных об аккаунте"
            set_antiscam_health("ok")  # сервис ответил, просто аккаунта нет
            print(f"ChatCrawler: пустой список аккаунтов, ответ: {str(result)[:300]}")
            return None

        account = accounts[0]
        estimate = account.get("registered_estimate") or {}

        with sqlite3.connect(DB) as con:
            con.execute("""
                INSERT OR REPLACE INTO antiscam_checks
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                user_id,
                int(bool(account.get("known"))),
                estimate.get("year"),
                estimate.get("month"),
                estimate.get("confidence"),
                int(bool(account.get("is_scam"))),
                int(bool(account.get("is_fake"))),
                now.isoformat()
            ))

        set_antiscam_health("ok")
        return account

    except Exception as e:
        LAST_ANTISCAM_ERROR = f"ошибка {type(e).__name__}"
        set_antiscam_health("fail", type(e).__name__)
        print(f"ChatCrawler error: {e!r}")
        return None

def get_rank(chat_id, user_id):
    if user_id == MAIN_ADMIN_ID and MAIN_ADMIN_ID != 0:
        return 1
    with sqlite3.connect(DB) as con:
        row = con.execute("""
            SELECT rank FROM ranks
            WHERE chat_id=? AND user_id=?
        """, (chat_id, user_id)).fetchone()
    return row[0] if row else 0


def set_rank(chat_id, user_id, rank):
    with sqlite3.connect(DB) as con:
        con.execute("""
            INSERT INTO ranks (chat_id, user_id, rank)
            VALUES (?, ?, ?)
            ON CONFLICT(chat_id, user_id)
            DO UPDATE SET rank=excluded.rank
        """, (chat_id, user_id, rank))


def remove_rank(chat_id, user_id):
    if user_id == MAIN_ADMIN_ID:
        return False
    with sqlite3.connect(DB) as con:
        con.execute("""
            DELETE FROM ranks
            WHERE chat_id=? AND user_id=?
        """, (chat_id, user_id))
    return True


def clear_all_ranks(chat_id):
    with sqlite3.connect(DB) as con:
        rows = con.execute(
            "SELECT user_id FROM ranks WHERE chat_id=?", (chat_id,)
        ).fetchall()
        con.execute("DELETE FROM ranks WHERE chat_id=?", (chat_id,))
    return [row[0] for row in rows]


def has_permission(chat_id, user_id, command):
    rank = get_rank(chat_id, user_id)
    if command in ("выдать ранг", "снять ранг"):
        return rank == 1
    if command == "снять полномочия":
        return rank in (1, 2, 3, 4)
    required = PERMISSIONS.get(command)
    if required is None:
        return False
    return rank != 0 and rank <= required


def display_user(user):
    return "@" + user.username if user.username else user.full_name


def parse_duration(text):
    match = re.match(
        r"^(\d+)\s*"
        r"(дней|день|дня|д|часов|часа|час|ч|"
        r"минут|минута|минуты|мин)"
        r"(?=\s|$)",
        text.lower()
    )
    if not match:
        return None, None, text
    amount = int(match.group(1))
    unit = match.group(2)
    if amount < 1:
        return None, None, text
    if unit in ("дней", "день", "дня", "д"):
        seconds = amount * 86400
    elif unit in ("часов", "часа", "час", "ч"):
        seconds = amount * 3600
    else:
        seconds = amount * 60
    if seconds > MAX_DURATION:
        return -1, None, text
    return seconds, match.group(0).strip(), text[match.end():].strip()


def add_warn(chat_id, user_id, reason, duration_seconds, duration_text):
    now = datetime.now(timezone.utc)
    expires = now + timedelta(seconds=duration_seconds)
    with sqlite3.connect(DB) as con:
        con.execute("""
            INSERT INTO warns
            (chat_id, user_id, reason, created_at, expires_at, duration_text)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (
            chat_id, user_id, reason, now.isoformat(),
            expires.isoformat(), duration_text
        ))
        count = con.execute("""
            SELECT COUNT(*) FROM warns
            WHERE chat_id=? AND user_id=? AND expires_at>?
        """, (chat_id, user_id, now.isoformat())).fetchone()[0]
    return count


def get_warns(chat_id, user_id):
    now = datetime.now(timezone.utc).isoformat()
    with sqlite3.connect(DB) as con:
        return con.execute("""
            SELECT reason, duration_text, created_at
            FROM warns
            WHERE chat_id=? AND user_id=? AND expires_at>?
            ORDER BY id
        """, (chat_id, user_id, now)).fetchall()


def remove_warn(chat_id, user_id):
    now = datetime.now(timezone.utc).isoformat()
    with sqlite3.connect(DB) as con:
        row = con.execute("""
            SELECT id FROM warns
            WHERE chat_id=? AND user_id=? AND expires_at>?
            ORDER BY id DESC LIMIT 1
        """, (chat_id, user_id, now)).fetchone()
        if row:
            con.execute("DELETE FROM warns WHERE id=?", (row[0],))
    return row is not None


def clear_warns(chat_id, user_id):
    with sqlite3.connect(DB) as con:
        con.execute(
            "DELETE FROM warns WHERE chat_id=? AND user_id=?",
            (chat_id, user_id)
        )


async def issue_warn(bot, chat_id, user_id, reason,
                     duration_seconds, duration_text, name="Пользователь"):
    """Выдаёт варн. Возвращает True, если из-за него участника забанили."""
    count = add_warn(
        chat_id, user_id, reason, duration_seconds, duration_text
    )
    if count >= MAX_WARNS:
        try:
            await bot.ban_chat_member(chat_id, user_id)
            clear_warns(chat_id, user_id)
            remove_rank(chat_id, user_id)  # забанили — ранг снимаем
            await bot.send_message(
                chat_id,
                f"⛔ {name} получил {MAX_WARNS} варна и был забанен.\n"
                "Господь, прими его грешную душу."
            )
            return True
        except Exception as e:
            print("Ошибка автоматического бана:", e)
            await bot.send_message(
                chat_id, f"Не удалось выполнить автоматический бан: {e}"
            )
            return False
    await bot.send_message(
        chat_id,
        f"⚠️ ВЫДАН ВАРН\n"
        f"Пользователь: {name}\n"
        f"Варны: {count}/{MAX_WARNS}\n"
        f"Причина: {reason}\n"
        f"Срок: {duration_text}"
    )
    return False


async def is_telegram_admin(message, user_id):
    member = await message.bot.get_chat_member(message.chat.id, user_id)
    return member.status in ("administrator", "creator")


async def get_target(message):
    if not message.reply_to_message:
        await message.answer("Ответь командой на сообщение пользователя.")
        return None
    user = message.reply_to_message.from_user
    if not user or user.is_bot:
        await message.answer("Не удалось определить пользователя.")
        return None
    return user


def find_user_id(arg):
    """ID по числу или по @username (если человек уже писал в чат)."""
    arg = arg.strip().lstrip("@")
    if not arg:
        return None
    if arg.isdigit():
        return int(arg)
    with sqlite3.connect(DB) as con:
        row = con.execute(
            "SELECT user_id FROM usernames WHERE username=?",
            (arg.lower(),)
        ).fetchone()
    return row[0] if row else None


async def strip_user(bot, chat_id, user_id):
    remove_rank(chat_id, user_id)
    try:
        member = await bot.get_chat_member(chat_id, user_id)
        if member.status == "administrator":
            await bot.promote_chat_member(
                chat_id=chat_id,
                user_id=user_id,
                can_manage_chat=False,
                can_delete_messages=False,
                can_manage_video_chats=False,
                can_restrict_members=False,
                can_promote_members=False,
                can_change_info=False,
                can_invite_users=False,
                can_pin_messages=False,
                can_post_messages=False,
                can_edit_messages=False,
                can_manage_topics=False,
                can_post_stories=False,
                can_edit_stories=False,
                can_delete_stories=False,
            )
    except Exception as e:
        print(f"Не удалось снять Telegram-админку у {user_id}: {e}")


async def apply_trigger(message, text):
    """Проверяет текст на триггеры. True — сообщение нарушило правило."""
    chat_id = message.chat.id
    user_id = message.from_user.id
    matched = find_trigger(chat_id, text)
    if not matched:
        return False
    # Администрация бота и админы Telegram под триггеры не попадают.
    if get_rank(chat_id, user_id) != 0:
        return False
    try:
        if await is_telegram_admin(message, user_id):
            return False
    except Exception as e:
        print("Не удалось проверить статус участника:", e)
        return False

    phrase, punishment = matched
    name = display_user(message.from_user)
    try:
        await message.delete()
    except Exception as e:
        print("Не удалось удалить сообщение:", e)

    try:
        result = None
        if punishment == "бан":
            await message.bot.ban_chat_member(chat_id, user_id)
            clear_warns(chat_id, user_id)
            result = f"⛔ {name} забанен за триггер «{phrase}»."
        elif punishment == "мут":
            until = datetime.now(timezone.utc) + timedelta(minutes=30)
            await message.bot.restrict_chat_member(
                chat_id, user_id,
                permissions=ChatPermissions(can_send_messages=False),
                until_date=until
            )
            result = f"🔇 {name} получил мут на 30 минут за триггер «{phrase}»."
        else:
            # issue_warn сам пишет в чат про варн или про автобан
            await issue_warn(
                message.bot, chat_id, user_id,
                f"Триггер: {phrase}",
                DEFAULT_WARN_DAYS * 86400,
                "7 дней",
                name
            )
        if result:
            await message.bot.send_message(chat_id, result)
    except Exception as e:
        print("Не удалось выполнить наказание за триггер:", e)
        await message.bot.send_message(
            chat_id, f"Не удалось выполнить наказание за триггер: {e}"
        )
    return True


async def rank_allows_target(message, target):
    issuer_rank = get_rank(message.chat.id, message.from_user.id)
    target_rank = get_rank(message.chat.id, target.id)
    if target_rank != 0 and target_rank <= issuer_rank:
        await message.answer(
            "⛔ Нельзя выдавать наказания участникам с равным или более высоким рангом."
        )
        return False
    return True


# ---------- Карточка профиля («кто я») ----------

def record_activity(chat_id, user_id, when=None):
    """Учитываем каждое сообщение участника для статистики активности."""
    when = (when or datetime.now(timezone.utc)).astimezone(timezone.utc)
    day = when.astimezone(LOCAL_TZ).date().isoformat()
    iso = when.isoformat()
    with sqlite3.connect(DB) as con:
        con.execute("""
            INSERT OR IGNORE INTO user_stats
            (chat_id, user_id, first_seen, last_seen, total)
            VALUES (?, ?, ?, ?, 0)
        """, (chat_id, user_id, iso, iso))
        con.execute("""
            UPDATE user_stats SET last_seen=?, total=total+1
            WHERE chat_id=? AND user_id=?
        """, (iso, chat_id, user_id))
        con.execute("""
            INSERT INTO daily_activity (chat_id, user_id, day, count)
            VALUES (?, ?, ?, 1)
            ON CONFLICT(chat_id, user_id, day) DO UPDATE SET count=count+1
        """, (chat_id, user_id, day))


SERVICE_TYPES = {
    "new_chat_members", "left_chat_member", "new_chat_title",
    "new_chat_photo", "delete_chat_photo", "group_chat_created",
    "supergroup_chat_created", "migrate_to_chat_id",
    "migrate_from_chat_id", "pinned_message", "forum_topic_created",
    "forum_topic_edited", "forum_topic_closed", "forum_topic_reopened",
    "general_forum_topic_hidden", "general_forum_topic_unhidden",
    "video_chat_started", "video_chat_ended", "video_chat_scheduled",
    "video_chat_participants_invited", "message_auto_delete_timer_changed",
    "write_access_allowed",
}


def is_service_message(message):
    ctype = getattr(message.content_type, "value", message.content_type)
    return str(ctype) in SERVICE_TYPES


def remember_user(user):
    with sqlite3.connect(DB) as con:
        con.execute(
            "INSERT OR REPLACE INTO user_names (user_id, name) VALUES (?, ?)",
            (user.id, user.full_name)
        )
        if user.username:
            con.execute(
                "INSERT OR REPLACE INTO usernames (username, user_id) "
                "VALUES (?, ?)",
                (user.username.lower(), user.id)
            )


def get_activity_top(chat_id, period):
    """Топ сообщений в чате. all_time намеренно не имеет нижней даты."""
    today = datetime.now(LOCAL_TZ).date()
    if period == "day":
        start = today.isoformat()
    elif period == "week":
        start = (today - timedelta(days=6)).isoformat()
    elif period == "month":
        start = (today - timedelta(days=29)).isoformat()
    elif period == "year":
        start = date(today.year, 1, 1).isoformat()
    else:
        start = None  # вся история, без временного ограничения

    with sqlite3.connect(DB) as con:
        if start is None:
            rows = con.execute(
                "SELECT user_id, SUM(count) AS total FROM daily_activity "
                "WHERE chat_id=? GROUP BY user_id ORDER BY total DESC, user_id ASC LIMIT 10",
                (chat_id,)
            ).fetchall()
        else:
            rows = con.execute(
                "SELECT user_id, SUM(count) AS total FROM daily_activity "
                "WHERE chat_id=? AND day>=? GROUP BY user_id "
                "ORDER BY total DESC, user_id ASC LIMIT 10",
                (chat_id, start)
            ).fetchall()
        usernames = dict(con.execute(
            "SELECT user_id, username FROM usernames WHERE user_id IN ("
            + (",".join("?" for _ in rows) if rows else "NULL") + ")",
            tuple(user_id for user_id, _ in rows)
        ).fetchall()) if rows else {}

    names = {}
    if rows:
        with sqlite3.connect(DB) as con:
            names = dict(con.execute(
                "SELECT user_id, name FROM user_names WHERE user_id IN ("
                + ",".join("?" for _ in rows) + ")",
                tuple(user_id for user_id, _ in rows)
            ).fetchall())

    def shown(user_id):
        # Имя без «@», чтобы топ не пинговал участников.
        return names.get(user_id) or usernames.get(user_id)

    return [(user_id, count, shown(user_id)) for user_id, count in rows]


def format_activity_top(chat_id, period):
    titles = {
        "day": "ЗА СЕГОДНЯ", "week": "ЗА ПОСЛЕДНИЕ 7 ДНЕЙ",
        "month": "ЗА ПОСЛЕДНИЕ 30 ДНЕЙ", "year": f"ЗА {datetime.now(LOCAL_TZ).year} ГОД",
        "all": "ЗА ВСЮ ИСТОРИЮ ЧАТА",
    }
    rows = get_activity_top(chat_id, period)
    if not rows:
        return f"🏆 ТОП {titles[period]}\n\nПока сообщений нет."
    medals = ["🥇", "🥈", "🥉"]
    lines = []
    for i, (user_id, count, username) in enumerate(rows, 1):
        name = username or f"ID {user_id}"
        medal = medals[i-1] if i <= 3 else f"{i}."
        lines.append(f"{medal} {name} — {count:,} сообщ.")
    return f"🏆 ТОП {titles[period]}\n\n" + "\n".join(lines)


def get_user_stats(chat_id, user_id):
    with sqlite3.connect(DB) as con:
        row = con.execute("""
            SELECT first_seen, last_seen, total FROM user_stats
            WHERE chat_id=? AND user_id=?
        """, (chat_id, user_id)).fetchone()
        if not row:
            return None
        daily = con.execute("""
            SELECT day, count FROM daily_activity
            WHERE chat_id=? AND user_id=?
        """, (chat_id, user_id)).fetchall()

    today = datetime.now(LOCAL_TZ).date()
    counts = {}
    for day, cnt in daily:
        try:
            counts[date.fromisoformat(day)] = cnt
        except ValueError:
            continue

    def last_days(n):
        return sum(
            c for d, c in counts.items()
            if 0 <= (today - d).days < n
        )

    return {
        "first_seen": datetime.fromisoformat(row[0]),
        "last_seen": datetime.fromisoformat(row[1]),
        "total": row[2],
        "day": last_days(1),
        "week": last_days(7),
        "month": last_days(30),
        "daily": counts,
    }


def fmt_count(n):
    if n >= 1000:
        return f"{n / 1000:.1f}".replace(".", ",") + "k"
    return str(n)


def ago_text(then):
    secs = int((datetime.now(timezone.utc) - then).total_seconds())
    if secs < 60:
        return "только что"
    if secs < 3600:
        return f"{secs // 60} мин. назад"
    if secs < 86400:
        return f"{secs // 3600} ч. назад"
    return f"{secs // 86400} дн. назад"


def citizen_text(then):
    days = (datetime.now(timezone.utc) - then).days
    if days < 1:
        return "меньше дня"
    months, rest = divmod(days, 30)
    if months:
        return f"{months} мес. {rest} дн."
    return f"{days} дн."


def make_activity_chart(daily, user_name="Пользователь", username=None, avatar_bytes=None):
    """Создаёт единую PNG-карточку профиля с графиком и сводкой за 365 дней."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        from matplotlib.patches import FancyBboxPatch
    except Exception:
        return None

    today = datetime.now(LOCAL_TZ).date()
    first_month = today.replace(day=1)
    months = []
    cursor = first_month
    for _ in range(12):
        months.append(cursor)
        cursor = (cursor - timedelta(days=1)).replace(day=1)
    months.reverse()

    month_names = ["Янв", "Фев", "Мар", "Апр", "Май", "Июн",
                   "Июл", "Авг", "Сен", "Окт", "Ноя", "Дек"]
    values = []
    for month_start in months:
        next_month = (month_start.replace(year=month_start.year + 1, month=1)
                      if month_start.month == 12
                      else month_start.replace(month=month_start.month + 1))
        values.append(sum(count for day, count in daily.items()
                          if month_start <= day < next_month
                          and 0 <= (today - day).days < 365))

    total_365 = sum(count for day, count in daily.items()
                    if 0 <= (today - day).days < 365)
    average = total_365 / 365
    busiest_index = max(range(12), key=lambda i: values[i])
    busiest = month_names[months[busiest_index].month - 1] if total_365 else "—"
    bg, panel, fg, muted, blue = "#0b111c", "#172337", "#e8eef8", "#9baec8", "#3196f5"

    fig = plt.figure(figsize=(11.7, 8.6), dpi=120, facecolor=bg)
    gs = fig.add_gridspec(2, 1, height_ratios=[0.78, 0.22], hspace=0.16,
                          left=0.085, right=0.97, top=0.88, bottom=0.08)
    ax = fig.add_subplot(gs[0])
    ax.set_facecolor(bg)
    ax.bar(range(12), values, width=0.72, color=blue, edgecolor="#55adff", linewidth=0.6)
    ax.set_xticks(range(12))
    ax.set_xticklabels([month_names[m.month - 1] for m in months], color=fg, fontsize=11)
    ax.tick_params(axis="y", colors=muted, labelsize=10)
    ax.set_ylabel("Сообщения", color=fg, fontsize=12, labelpad=12)
    ax.grid(axis="y", color="#29384c", linewidth=0.8)
    ax.set_axisbelow(True)
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.set_ylim(bottom=0, top=max(1, max(values) * 1.18))
    for i, value in enumerate(values):
        ax.text(i, value + max(0.04, max(values) * 0.025), str(value),
                ha="center", va="bottom", color=fg, fontsize=10)

    title = f"{user_name}"
    if username:
        title += f"  ·  @{username}"
    title_x = 0.085
    if avatar_bytes:
        try:
            from PIL import Image, ImageDraw
            avatar = Image.open(io.BytesIO(avatar_bytes)).convert("RGBA")
            side = min(avatar.size)
            left = (avatar.width - side) // 2
            top = (avatar.height - side) // 2
            avatar = avatar.crop((left, top, left + side, top + side)).resize((160, 160))
            mask = Image.new("L", (160, 160), 0)
            ImageDraw.Draw(mask).ellipse((0, 0, 159, 159), fill=255)
            avatar.putalpha(mask)
            avatar_ax = fig.add_axes([0.085, 0.91, 0.065, 0.07])
            avatar_ax.imshow(avatar)
            avatar_ax.axis("off")
            title_x = 0.165
        except Exception:
            pass
    fig.text(title_x, 0.955, title, color=fg, fontsize=19, fontweight="bold", ha="left")
    fig.text(title_x, 0.91, f"АКТИВНОСТЬ ЗА 365 ДНЕЙ  •  {total_365:,} СООБЩЕНИЙ".replace(",", " "),
             color=muted, fontsize=11, ha="left")

    cards = [
        ("СРЕДНЕЕ ЗА ДЕНЬ", f"{average:.2f}".replace(".", ","), "сообщений"),
        ("САМЫЙ АКТИВНЫЙ МЕСЯЦ", busiest, ""),
        ("ВСЕГО СООБЩЕНИЙ", f"{sum(daily.values()):,}".replace(",", " "), "за всё время"),
    ]
    ax_cards = fig.add_subplot(gs[1])
    ax_cards.set_axis_off()
    for i, (label, value, suffix) in enumerate(cards):
        x = i / 3 + 0.012
        width = 0.309
        rect = FancyBboxPatch((x, 0.04), width, 0.88,
                              boxstyle="round,pad=0.012,rounding_size=0.035",
                              transform=ax_cards.transAxes, facecolor=panel,
                              edgecolor="#1d2b40", linewidth=0.8)
        ax_cards.add_patch(rect)
        ax_cards.text(x + 0.025, 0.69, label, transform=ax_cards.transAxes,
                      color=muted, fontsize=9, va="center")
        ax_cards.text(x + 0.025, 0.36, value, transform=ax_cards.transAxes,
                      color=blue, fontsize=21, fontweight="bold", va="center")
        if suffix:
            ax_cards.text(x + 0.025, 0.13, suffix, transform=ax_cards.transAxes,
                          color=fg, fontsize=9, va="center")

    buf = io.BytesIO()
    fig.savefig(buf, format="png", facecolor=bg)
    plt.close(fig)
    return buf.getvalue()


def build_profile_text(chat_id, user, tg_status, stats):
    name = html.escape(user.full_name)
    lines = [f'👤 <b>Это пользователь</b> <a href="tg://user?id={user.id}">{name}</a>']
    if user.username:
        lines.append(f"🔗 @{html.escape(user.username)}")
    if tg_status == "creator":
        lines.append("👑 Владелец этого чата")
    elif tg_status == "administrator":
        lines.append("🛡 Телеграм-админ этого чата")
    lines.append("")
    lines.append(f"⭐ Ранг: {RANK_NAMES.get(get_rank(chat_id, user.id), 'Пользователь')}")
    lines.append(f"⚠️ Варны: {len(get_warns(chat_id, user.id))}")
    lines.append("")
    if stats:
        lines.append(f"🏠 Гражданин этого чата {citizen_text(stats['first_seen'])}")
        first = stats["first_seen"].astimezone(LOCAL_TZ).strftime("%d.%m.%Y")
        lines.append(f"Первое появление: {first}")
        lines.append(f"Последний актив: {ago_text(stats['last_seen'])}")
        lines.append(
            "Актив (д|н|м|весь): "
            f"{fmt_count(stats['day'])} | {fmt_count(stats['week'])} | "
            f"{fmt_count(stats['month'])} | {fmt_count(stats['total'])}"
        )
    else:
        lines.append("Активности пока нет: бот начал считать сообщения недавно.")
    return "\n".join(lines)


async def send_profile(message: Message, user):
    chat_id = message.chat.id
    try:
        member = await message.bot.get_chat_member(chat_id, user.id)
        tg_status = member.status
    except Exception:
        tg_status = None

    stats = get_user_stats(chat_id, user.id)
    text = build_profile_text(chat_id, user, tg_status, stats)

    # Текст профиля будет подписью к фотографии — одним сообщением.
    daily = stats["daily"] if stats else {}
    avatar_bytes = None
    try:
        photos = await message.bot.get_user_profile_photos(user.id, limit=1)
        if photos.total_count:
            photo = photos.photos[0][-1]
            photo_file = await message.bot.get_file(photo.file_id)
            avatar_buffer = io.BytesIO()
            await message.bot.download_file(
                photo_file.file_path, destination=avatar_buffer
            )
            avatar_bytes = avatar_buffer.getvalue()
    except Exception as e:
        print(f"Не удалось загрузить аватар пользователя {user.id}: {e}")

    png = await asyncio.to_thread(
        make_activity_chart, daily, user.full_name, user.username, avatar_bytes
    )
    if png:
        # Telegram ограничивает подпись к фото 1024 символами.
        if len(text) > 1024:
            text = text[:1021] + "..."
        await message.reply_photo(
            BufferedInputFile(png, filename="profile.png"),
            caption=text,
            parse_mode="HTML",
        )
    else:
        # Резервный вариант, если построить изображение не удалось.
        await message.reply(text, parse_mode="HTML")


# Необязательные ссылки: оставь "" — и кнопки не появятся.
GROUP_URL = ""      # например "https://t.me/твоя_группа"
CHANNEL_URL = ""    # например "https://t.me/твой_канал"
SUPPORT_URL = ""    # например "https://t.me/твой_username"

WELCOME_TEXT = (
    "👋 <b>Привет!</b>\n"
    "TDS Bot — бот, который поможет вам легко и безопасно "
    "<b>управлять вашими группами</b>!\n\n"
    "👉 Добавьте меня в супергруппу и сделайте <b>Администратором</b>, "
    "чтобы я сразу же начал действовать!\n\n"
    "📜 <b>КАКИЕ КОМАНДЫ?</b>\n"
    "Нажмите кнопку «Команды» или отправьте /help, чтобы увидеть все "
    "команды и то, как они работают."
)

SETTINGS_TEXT = (
    "⚙️ <b>Настройки группы</b>\n\n"
    "Все настройки делаются прямо в группе, где я админ:\n\n"
    "• <b>триггеры</b> — список слов и наказаний\n"
    "• <b>+триггер фраза</b> + строка «бан / мут / варн» — добавить триггер\n"
    "• <b>-триггер фраза</b> — удалить триггер\n"
    "• <b>выдать ранг</b> / <b>снять ранг</b> — управление администрацией "
    "(ответом на сообщение)\n"
    "• <b>кто админ</b> — список администрации\n\n"
    "Полный список — в разделе «Команды»."
)

INFO_TEXT = (
    "ℹ️ <b>Информация</b>\n\n"
    "TDS Bot — модератор для групп:\n"
    "• варны, муты и баны\n"
    "• автоматические триггеры на слова и фразы\n"
    "• система рангов для администрации\n\n"
    "Добавь меня в группу и выдай права администратора "
    "(удаление сообщений и блокировка участников)."
)


def main_menu_kb(bot_username):
    add_url = (
        f"https://t.me/{bot_username}?startgroup=true"
        "&admin=delete_messages+restrict_members+pin_messages+invite_users"
    )
    rows = [
        [InlineKeyboardButton(text="➕ Добавить меня в группу ➕", url=add_url)],
        [
            InlineKeyboardButton(text="📜 Команды", callback_data="menu:commands"),
            InlineKeyboardButton(text="⚙️ Настройки группы", callback_data="menu:settings"),
        ],
    ]
    links = []
    if GROUP_URL:
        links.append(InlineKeyboardButton(text="👥 Группа", url=GROUP_URL))
    if CHANNEL_URL:
        links.append(InlineKeyboardButton(text="📢 Канал", url=CHANNEL_URL))
    if links:
        rows.append(links)
    bottom = []
    if SUPPORT_URL:
        bottom.append(InlineKeyboardButton(text="🆘 Поддержка", url=SUPPORT_URL))
    bottom.append(InlineKeyboardButton(text="ℹ️ Информация", callback_data="menu:info"))
    rows.append(bottom)
    return InlineKeyboardMarkup(inline_keyboard=rows)


BACK_KB = InlineKeyboardMarkup(inline_keyboard=[
    [InlineKeyboardButton(text="⬅️ Назад", callback_data="menu:main")]
])


@dp.message(CommandStart(), F.chat.type == "private")
async def private_start(message: Message):
    me = await message.bot.me()
    # Убираем старую нижнюю клавиатуру («Профиль» и т.п.), если она осталась.
    try:
        tmp = await message.answer("⏳", reply_markup=ReplyKeyboardRemove())
        await tmp.delete()
    except Exception:
        pass
    await message.answer(
        WELCOME_TEXT,
        parse_mode="HTML",
        reply_markup=main_menu_kb(me.username),
    )


@dp.message(Command("help"), F.chat.type == "private")
async def private_help(message: Message):
    await message.answer(HELP_TEXT, reply_markup=BACK_KB)


@dp.callback_query(F.data.startswith("menu:"))
async def menu_callback(call: CallbackQuery):
    section = call.data.split(":", 1)[1]
    me = await call.bot.me()

    if section == "commands":
        text, parse_mode, kb = HELP_TEXT, None, BACK_KB
    elif section == "settings":
        text, parse_mode, kb = SETTINGS_TEXT, "HTML", BACK_KB
    elif section == "info":
        text, parse_mode, kb = INFO_TEXT, "HTML", BACK_KB
    else:
        text, parse_mode, kb = WELCOME_TEXT, "HTML", main_menu_kb(me.username)

    try:
        await call.message.edit_text(text, parse_mode=parse_mode, reply_markup=kb)
    except Exception:
        pass  # например, текст не изменился
    await call.answer()


def format_scam_report(user_id, result):
    estimate = result.get("registered_estimate") or {}
    lines = [f"🔎 Проверка аккаунта {user_id}"]
    lines.append("В базе: " + ("да" if result.get("known") else "нет"))
    if estimate.get("year"):
        try:
            month = f"{int(estimate['month']):02d}." if estimate.get("month") else ""
        except (TypeError, ValueError):
            month = ""
        lines.append(f"Примерная регистрация: {month}{estimate['year']}")
    lines.append("Скам: " + ("да ⚠️" if result.get("is_scam") else "нет"))
    lines.append("Фейк: " + ("да ⚠️" if result.get("is_fake") else "нет"))
    return "\n".join(lines)


# ---------- Проверка ника и имени на «Имя Фамилия» латиницей ----------
# True — проверять ник (@username) и имя новичка при входе в чат.
NAME_CHECK_ENABLED = True
# True — считать «подозрительными» только обычные английские имена из списка
# ниже (john_smith, Emily Brown). False — любые два латинских слова
# (в т.ч. транслит: ivan_petrov, Ivan Petrov).
NAME_CHECK_ENGLISH_ONLY = True

# True — ловить ники с русским именем/отчеством/фамилией латиницей
# (FillipAndreevich, SergeiIvanov, elena_petrova...).
NAME_CHECK_RUSSIAN_TRANSLIT = True

# True — отмечать новичков БЕЗ ника, у которых имя вида «Имя Фамилия»
# кириллицей (как «Лера Мельник»). Правило слабое: так выглядят и боты,
# и обычные люди, поэтому бот только предупреждает админов.
NAME_CHECK_NO_USERNAME = True

# True — бот сам наказывает подозрительных новичков:
#   • нет ника + имя «Имя Фамилия» -> мут без срока, тег главных админов;
#   • ник И имя оба похожи на «Имя Фамилия» -> бан, сообщение главному админу.
# False — только предупреждение в чат (без мута и бана).
NAME_CHECK_PUNISH = True

# True — для нормальных новичков тоже присылать карточку «проверка пройдена».
NAME_CHECK_REPORT_OK = True

# Частые английские имена (можно дополнять своими, строчными буквами).
ENGLISH_FIRST_NAMES = {
    "james", "john", "robert", "michael", "william", "david", "richard",
    "joseph", "thomas", "charles", "daniel", "matthew", "anthony", "mark",
    "donald", "steven", "paul", "andrew", "joshua", "kevin", "brian",
    "george", "edward", "ryan", "jacob", "gary", "nicholas", "eric",
    "jonathan", "justin", "scott", "brandon", "benjamin", "samuel", "frank",
    "gregory", "raymond", "patrick", "jack", "dennis", "jerry", "tyler",
    "aaron", "henry", "adam", "nathan", "peter", "zachary", "kyle", "alex",
    "mary", "patricia", "jennifer", "linda", "elizabeth", "barbara", "susan",
    "jessica", "sarah", "karen", "emily", "emma", "olivia", "sophia",
    "isabella", "mia", "amelia", "charlotte", "harper", "evelyn", "abigail",
    "ashley", "megan", "lauren", "hannah", "samantha", "rachel", "anna",
    "laura", "julia", "alice", "grace", "victoria", "natalie", "lily",
    "chloe", "kate", "katie", "nicole", "amanda", "stephanie", "melissa",
    "rebecca", "michelle", "kimberly", "lisa", "nancy", "sandra", "ashlee",
    "jane", "helen", "sophie", "ella", "lucy", "ruby", "zoe", "eva",
    "luke", "oliver", "liam", "noah", "ethan", "mason", "logan", "lucas",
    "harry", "jake", "dylan", "chris", "tom", "tim", "sam", "ben", "max",
}

# имя_фамилия, имя.фамилия, имя_фамилия123
_NAME_SEP_RE = re.compile(r"^([a-z]{2,})[._]([a-z]{2,})\d{0,6}$")
# имяфамилия слитно, с цифрами на конце: emilyjohnson, jamessmith99
_NAME_GLUED_RE = re.compile(r"^([a-z]{4,}?)([a-z]{4,})\d{0,6}$")
_LATIN_WORD_RE = re.compile(r"^[A-Za-z][A-Za-z'\-]{1,}$")


def username_looks_like_name(username):
    """True, если ник похож на «имя_фамилия» латиницей."""
    if not username:
        return False
    u = username.lower()
    match = _NAME_SEP_RE.match(u)
    if match:
        if not NAME_CHECK_ENGLISH_ONLY:
            return True
        return match.group(1) in ENGLISH_FIRST_NAMES
    # Слитное написание определяем только по списку имён (иначе слишком
    # много ложных срабатываний). Имя берём от 4 букв, фамилию — от 4 букв.
    for first in ENGLISH_FIRST_NAMES:
        if len(first) >= 4 and u.startswith(first):
            if re.fullmatch(r"[a-z]{4,}\d{0,6}", u[len(first):]):
                return True
    return False


_PATRONYMIC_RE = re.compile(r"[a-z]{3,}(ovich|evich|ovna|evna)\d{0,6}$")
_CAMEL_TWO_RE = re.compile(r"^([A-Z][a-z]{2,})([A-Z][a-z]{2,})\d{0,6}$")
_RU_SURNAME_END = (
    "ov", "ova", "ev", "eva", "sky", "skaya", "enko",
    "ovich", "evich", "ovna", "evna",
)


def username_looks_like_ru_name(username):
    """True, если ник — русское имя + отчество/фамилия латиницей."""
    if not username:
        return False
    lower = username.lower()
    # отчество на конце: FillipAndreevich, ivan_petrovich
    if _PATRONYMIC_RE.search(lower):
        return True
    # два слова с заглавными: SergeiIvanov, ElenaPetrova
    match = _CAMEL_TWO_RE.match(username)
    if match and len(match.group(2)) >= 5:
        return match.group(2).lower().endswith(_RU_SURNAME_END)
    # то же через _ или .: sergei_ivanov, elena.petrova
    match = _NAME_SEP_RE.match(lower)
    if match and len(match.group(2)) >= 5:
        return match.group(2).endswith(_RU_SURNAME_END)
    return False


_CYR_WORD_RE = re.compile(r"^[А-ЯЁ][а-яё]{2,}(-[А-ЯЁ][а-яё]{2,})?$")


def cyrillic_two_word_name(full_name):
    """True, если имя — ровно два слова кириллицей с заглавной: «Лера Мельник»."""
    parts = (full_name or "").split()
    return len(parts) == 2 and all(_CYR_WORD_RE.match(w) for w in parts)


def display_name_looks_like_name(full_name):
    """True, если имя в профиле — это два латинских слова: «John Smith»."""
    parts = (full_name or "").split()
    if len(parts) != 2:
        return False
    first, last = parts
    if not (_LATIN_WORD_RE.match(first) and _LATIN_WORD_RE.match(last)):
        return False
    if not (first[0].isupper() and last[0].isupper()):
        return False
    if NAME_CHECK_ENGLISH_ONLY:
        return first.lower() in ENGLISH_FIRST_NAMES
    return True


def name_check_reasons(user):
    """Список причин, по которым ник/имя новичка выглядят подозрительно."""
    reasons = []
    if username_looks_like_name(user.username):
        reasons.append(f"ник @{user.username} похож на «имя_фамилия» латиницей")
    elif NAME_CHECK_RUSSIAN_TRANSLIT and username_looks_like_ru_name(
        user.username
    ):
        reasons.append(
            f"ник @{user.username} похож на русские имя и отчество/фамилию, "
            "записанные латиницей"
        )
    if display_name_looks_like_name(user.full_name):
        reasons.append(
            f"имя «{user.full_name}» похоже на английские имя и фамилию"
        )
    if (
        NAME_CHECK_NO_USERNAME
        and not user.username
        and cyrillic_two_word_name(user.full_name)
    ):
        reasons.append(
            f"у аккаунта нет ника, а имя «{user.full_name}» записано "
            "как «Имя Фамилия»"
        )
    return reasons


def name_check_level(user):
    """None / 'warn' / 'mute' / 'ban' по правилам проверки ника и имени."""
    reasons = name_check_reasons(user)
    if not reasons:
        return None, reasons
    username_flag = bool(user.username) and (
        username_looks_like_name(user.username)
        or (
            NAME_CHECK_RUSSIAN_TRANSLIT
            and username_looks_like_ru_name(user.username)
        )
    )
    display_flag = (
        display_name_looks_like_name(user.full_name)
        or cyrillic_two_word_name(user.full_name)
    )
    if username_flag and display_flag:
        return "ban", reasons
    if not user.username and display_flag:
        return "mute", reasons
    return "warn", reasons


def main_admin_mentions(chat_id):
    """Теги главных админов: основной + все с рангом 1 в этом чате."""
    ids = []
    if MAIN_ADMIN_ID:
        ids.append(MAIN_ADMIN_ID)
    with sqlite3.connect(DB) as con:
        rows = con.execute(
            "SELECT user_id FROM ranks WHERE chat_id=? AND rank=1", (chat_id,)
        ).fetchall()
    for (uid,) in rows:
        if uid not in ids:
            ids.append(uid)
    return " ".join(
        f'<a href="tg://user?id={uid}">Главный админ</a>' for uid in ids
    )


def name_check_report(user):
    """Уровень, оценка 0–100 и список признаков для карточки со шкалой."""
    level, reasons = name_check_level(user)
    username_flag = bool(user.username) and (
        username_looks_like_name(user.username)
        or (
            NAME_CHECK_RUSSIAN_TRANSLIT
            and username_looks_like_ru_name(user.username)
        )
    )
    display_flag = (
        display_name_looks_like_name(user.full_name)
        or cyrillic_two_word_name(user.full_name)
    )
    signals = []
    if not user.username:
        signals.append(("bad", "нет ника"))
    elif username_flag:
        signals.append(("bad", "ник похож на имя и фамилию"))
    else:
        signals.append(("ok", "ник не похож на имя и фамилию"))
    if display_flag:
        signals.append(("bad", "имя похоже на «Имя Фамилия»"))
    else:
        signals.append(("ok", "имя не похоже на «Имя Фамилия»"))

    if level == "ban":
        score = 90
    elif level == "mute":
        score = 65
    elif level == "warn":
        score = 45 if username_flag else 35
    else:
        score = 15 if not user.username else 5
    return level, reasons, score, signals


_LEVEL_STYLE = {
    "ban": ("БАН", (226, 66, 66)),
    "mute": ("МУТ БЕЗ СРОКА", (240, 130, 50)),
    "warn": ("ПРЕДУПРЕЖДЕНИЕ", (235, 195, 50)),
    None: ("ПРОВЕРКА ПРОЙДЕНА", (70, 190, 110)),
}


def _card_font(size, bold=False):
    from PIL import ImageFont
    names = (
        ["arialbd.ttf", "segoeuib.ttf", "DejaVuSans-Bold.ttf",
         "/system/fonts/Roboto-Bold.ttf", "/system/fonts/DroidSans-Bold.ttf",
         "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"]
        if bold else
        ["arial.ttf", "segoeui.ttf", "DejaVuSans.ttf",
         "/system/fonts/Roboto-Regular.ttf", "/system/fonts/DroidSans.ttf",
         "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"]
    )
    try:
        import matplotlib
        base = os.path.join(matplotlib.get_data_path(), "fonts", "ttf")
        names.append(os.path.join(
            base, "DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf"
        ))
    except Exception:
        pass
    for name in names:
        try:
            return ImageFont.truetype(name, size)
        except OSError:
            continue
    raise RuntimeError("не найден шрифт с кириллицей")


def make_name_check_card(user, level, score, signals):
    """Картинка со шкалой подозрительности. Возвращает PNG-байты."""
    from PIL import Image, ImageDraw
    W, H = 900, 470
    bg, panel, text, dim = (24, 31, 44), (33, 43, 60), (235, 240, 248), (150, 162, 182)
    title, accent = _LEVEL_STYLE[level]

    img = Image.new("RGB", (W, H), bg)
    d = ImageDraw.Draw(img)
    d.rounded_rectangle((20, 20, W - 20, H - 20), 24, fill=panel)
    d.rounded_rectangle((20, 20, 34, H - 20), 6, fill=accent)

    f_title = _card_font(40, True)
    f_name = _card_font(30, True)
    f_small = _card_font(22)
    f_big = _card_font(64, True)

    d.text((62, 44), title, font=f_title, fill=accent)

    name = display_user(user)
    label = f"{name}   ·   ID {user.id}"
    while d.textlength(label, font=f_name) > W - 124 and len(name) > 6:
        name = name[:-2]
        label = f"{name}…   ·   ID {user.id}"
    d.text((62, 104), label, font=f_name, fill=text)

    d.text((62, 160), "Шкала подозрительности", font=f_small, fill=dim)
    pct = f"{score}%"
    d.text((W - 62 - d.textlength(pct, font=f_big), 140), pct,
           font=f_big, fill=accent)

    # градиент: зелёный -> жёлтый -> красный
    gx, gy, gw, gh = 62, 245, W - 124, 34
    grad = Image.new("RGB", (gw, gh))
    gd = ImageDraw.Draw(grad)
    stops = [(70, 190, 110), (235, 195, 50), (226, 66, 66)]
    for x in range(gw):
        t = x / (gw - 1) * 2
        k = min(int(t), 1)
        f = t - k
        c = tuple(int(stops[k][n] + (stops[k + 1][n] - stops[k][n]) * f)
                  for n in range(3))
        gd.line((x, 0, x, gh), fill=c)
    mask = Image.new("L", (gw, gh), 0)
    ImageDraw.Draw(mask).rounded_rectangle((0, 0, gw - 1, gh - 1), 17, fill=255)
    img.paste(grad, (gx, gy), mask)

    # маркер
    mx = gx + int(gw * score / 100)
    d.polygon([(mx - 12, gy - 18), (mx + 12, gy - 18), (mx, gy - 2)], fill=text)
    d.rounded_rectangle((mx - 3, gy - 4, mx + 3, gy + gh + 4), 3, fill=text)
    d.ellipse((mx - 11, gy + gh // 2 - 11, mx + 11, gy + gh // 2 + 11),
              fill=text, outline=bg, width=4)

    for txt, pos in (("низкая", 0.0), ("средняя", 0.5), ("высокая", 1.0)):
        w = d.textlength(txt, font=f_small)
        x = gx + gw * pos - (0 if pos == 0 else w if pos == 1 else w / 2)
        d.text((x, gy + gh + 10), txt, font=f_small, fill=dim)

    # признаки
    y = 345
    for kind, txt in signals:
        col = (226, 66, 66) if kind == "bad" else (70, 190, 110)
        d.ellipse((62, y + 8, 78, y + 24), fill=col)
        d.text((92, y), txt, font=f_small, fill=text)
        y += 36

    d.text((W - 62 - d.textlength("TDS BOT", font=f_small), H - 62),
           "TDS BOT", font=f_small, fill=dim)

    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


async def send_check_card(message, user, level, score, signals, caption):
    """Карточка со шкалой + текст. Если картинку сделать не вышло — только текст."""
    try:
        png = await asyncio.to_thread(
            make_name_check_card, user, level, score, signals
        )
        await message.answer_photo(
            BufferedInputFile(png, filename="check.png"),
            caption=caption, parse_mode="HTML"
        )
    except Exception as e:
        print("Не удалось отправить карточку проверки:", e)
        await message.answer(caption, parse_mode="HTML")


async def handle_name_check(message, user):
    chat_id = message.chat.id
    level, reasons, score, signals = name_check_report(user)
    name = html.escape(display_user(user))
    full = html.escape(user.full_name)

    if not level:
        if NAME_CHECK_REPORT_OK:
            await send_check_card(
                message, user, None, score, signals,
                f"✅ {name} (ID {user.id}): ник и имя в порядке — "
                "проверка пройдена."
            )
        return
    print(f"Проверка ника новичка {user.id}: {level}; {'; '.join(reasons)}")

    if NAME_CHECK_PUNISH and level in ("mute", "ban"):
        # Админов Telegram не наказываем.
        try:
            member = await message.bot.get_chat_member(chat_id, user.id)
            if member.status in ("administrator", "creator"):
                return
        except Exception as e:
            print("Не удалось проверить статус новичка:", e)
        remember_user(user)  # чтобы работали «разбан @ник» / «размут @ник»
        mentions = main_admin_mentions(chat_id)
        try:
            if level == "mute":
                # без until_date — мут навсегда, пока не снимут вручную
                await message.bot.restrict_chat_member(
                    chat_id, user.id,
                    permissions=ChatPermissions(can_send_messages=False)
                )
                caption = (
                    f"🔇 {name} (ID {user.id}) получил мут без срока: "
                    f"нет ника, а имя «{full}» похоже на «Имя Фамилия» — "
                    "возможный бот.\n"
                    f"{mentions}, проверьте аккаунт.\n\n"
                    f"💡 Если это живой человек, снять мут: размут {user.id}"
                )
            else:
                await message.bot.ban_chat_member(chat_id, user.id)
                caption = (
                    f"⛔ {name} (ID {user.id}) забанен: ник и имя «{full}» "
                    "оба похожи на «Имя Фамилия» — возможный бот.\n"
                    f"{mentions}, проверьте аккаунт.\n\n"
                    f"💡 Если это живой человек, вернуть: разбан {user.id} "
                    "(после разбана ему нужно зайти в чат заново по ссылке)."
                )
        except Exception as e:
            print("Не удалось применить наказание за ник/имя:", e)
            await message.answer(
                f"⚠️ {name}: не удалось применить ограничение "
                f"({html.escape(str(e))}). Проверьте, что у бота есть права "
                "администратора (блокировка участников).",
                parse_mode="HTML"
            )
            return
        await send_check_card(message, user, level, score, signals, caption)
        return

    caption = (
        f"⚠️ {name}: " + html.escape(" и ".join(reasons)) + ".\n"
        "Так часто выглядят фейковые аккаунты и боты, но это "
        "может быть и обычный человек — администраторам стоит "
        "присмотреться."
    )
    await send_check_card(message, user, level, score, signals, caption)


@dp.message(F.new_chat_members)
async def on_new_members(message: Message):
    """Проверяем новичков: ник/имя и скам. Дальше сообщение не обрабатывается."""
    if message.chat.type not in ("group", "supergroup"):
        return
    chat_id = message.chat.id
    for user in message.new_chat_members:
        name = display_user(user)
        if user.is_bot:
            continue
        if get_rank(chat_id, user.id) != 0:
            if CHATCRAWLER_API_KEY:
                print(f"Проверка новичка {user.id}: пропущен (есть ранг)")
                if ANTISCAM_REPORT_ALL:
                    await message.answer(
                        f"ℹ️ {name}: из администрации, проверка не нужна."
                    )
            continue

        # Проверка ника и имени (работает и без ключа ChatCrawler).
        if NAME_CHECK_ENABLED:
            await handle_name_check(message, user)

        if not CHATCRAWLER_API_KEY:
            continue

        result = await check_chatcrawler(user.id)
        if not result:
            reason = LAST_ANTISCAM_ERROR or "нет данных"
            print(f"Проверка новичка {user.id}: не удалось ({reason})")
            if ANTISCAM_REPORT_ALL:
                await message.answer(f"ℹ️ {name}: проверить не удалось ({reason}).")
            continue

        is_scam = bool(result.get("is_scam"))
        is_fake = bool(result.get("is_fake"))
        print(f"Проверка новичка {user.id}: скам={is_scam}, фейк={is_fake}")
        if not (is_scam or is_fake):
            if ANTISCAM_REPORT_ALL:
                await message.answer(f"✅ {name}: проверка на скам пройдена.")
            continue

        labels = " и ".join(
            label for label, flag in (("скам", is_scam), ("фейк", is_fake)) if flag
        )
        if is_scam and ANTISCAM_AUTO_BAN:
            try:
                await message.bot.ban_chat_member(chat_id, user.id)
                await message.answer(
                    f"🚨 {name} отмечен как {labels} и был забанен."
                )
                continue
            except Exception as e:
                print(f"Не удалось забанить скамера {user.id}: {e}")
        await message.answer(
            f"🚨 Внимание: {name} отмечен как {labels}. "
            "Администраторам стоит проверить аккаунт."
        )


@dp.edited_message()
async def edited_moderation(message: Message):
    if not message.from_user or message.from_user.is_bot:
        return
    if message.chat.type not in ("group", "supergroup"):
        return
    raw = message.text or message.caption
    if not raw:
        return
    ensure_trigger_defaults(message.chat.id)
    await apply_trigger(message, raw.strip())


@dp.message()
async def moderation(message: Message):
    if not message.from_user or message.from_user.is_bot:
        return
    if message.chat.type not in ("group", "supergroup"):
        return
    if not is_service_message(message):
        record_activity(message.chat.id, message.from_user.id, message.date)
        remember_user(message.from_user)
    raw = message.text or message.caption  # подпись к фото/видео тоже проверяем
    if not raw:
        return

    text = raw.strip()
    lower = text.lower()
    user_id = message.from_user.id
    chat_id = message.chat.id

    # Запоминаем группы, в которых бот уже видел сообщения,
    # чтобы сообщать о запуске и штатной остановке.
    with sqlite3.connect(DB) as con:
        con.execute(
            "INSERT OR IGNORE INTO known_chats (chat_id) VALUES (?)",
            (chat_id,)
        )
        if message.from_user.username:
            con.execute(
                "INSERT OR REPLACE INTO usernames (username, user_id) "
                "VALUES (?, ?)",
                (message.from_user.username.lower(), user_id)
            )

    # Триггеры проверяются ПЕРВЫМИ, до любых команд.
    ensure_trigger_defaults(chat_id)
    if await apply_trigger(message, text):
        return

    # Дальше работают только текстовые сообщения.
    if not message.text:
        return

    # Рейтинги активности доступны всем участникам чата.
    top_commands = {
        "топ дня": "day", "топ недели": "week", "топ месяца": "month",
        "топ года": "year", "топ вся": "all",
    }
    if lower in top_commands:
        await message.answer(format_activity_top(chat_id, top_commands[lower]))
        return

    # Карточка профиля доступна всем.
    if lower == "кто я":
        await send_profile(message, message.from_user)
        return
    if lower == "кто ты":
        replied = message.reply_to_message
        if not replied or not replied.from_user:
            await message.answer("Ответь командой на сообщение пользователя.")
        else:
            await send_profile(message, replied.from_user)
        return
    if lower.startswith("кто @") or re.fullmatch(r"кто \d+", lower):
        found_id = find_user_id(text.split(maxsplit=1)[1])
        member = None
        if found_id:
            try:
                member = await message.bot.get_chat_member(chat_id, found_id)
            except Exception:
                member = None
        if not member:
            await message.answer("Не нашёл такого пользователя в чате.")
        else:
            await send_profile(message, member.user)
        return

    # Статус бота — только для администрации.
    if lower == "статус":
        if get_rank(chat_id, user_id) == 0:
            return
        checks = await run_selfcheck(message.bot, probe_antiscam=False)
        await message.answer(build_status_text(False, checks, show_next=False))
        return

    # Ручная проверка на скам — только для администрации.
    is_check = (
        (lower == "проверить" and message.reply_to_message)
        or lower.startswith("проверить @")
        or re.fullmatch(r"проверить \d+", lower)
    )
    if is_check:
        if get_rank(chat_id, user_id) == 0:
            return
        if not CHATCRAWLER_API_KEY:
            await message.answer(
                "Проверка на скам сейчас не настроена."
            )
            return
        if message.reply_to_message and message.reply_to_message.from_user:
            target_id = message.reply_to_message.from_user.id
        else:
            target_id = find_user_id(text.split(maxsplit=1)[1])
        if not target_id:
            await message.answer("Не нашёл такого пользователя.")
            return
        result = await check_chatcrawler(target_id)
        if not result:
            reason = f" ({LAST_ANTISCAM_ERROR})" if LAST_ANTISCAM_ERROR else ""
            await message.answer(
                f"Не удалось получить данные{reason}. "
                "Возможно, аккаунта нет в базе."
            )
            return
        await message.answer(format_scam_report(target_id, result))
        return

    # Справка доступна главному админу и админу.
    if lower == "команды":
        if get_rank(chat_id, user_id) not in (1, 2):
            await message.answer(
                "⛔ Команда «команды» доступна главному админу и админу."
            )
            return
        await message.answer(HELP_TEXT)
        return

    if lower == "триггеры":
        rows = get_triggers(chat_id)
        if not rows:
            await message.answer("🚫 Список триггеров пуст.")
        else:
            result = "🚫 СПИСОК ТРИГГЕРОВ\n\n"
            result += "\n".join(
                f"• {phrase} — {punishment}" for phrase, punishment in rows
            )
            await message.answer(result)
        return

    if lower.startswith("+триггер"):
        if get_rank(chat_id, user_id) not in (1, 2):
            await message.answer("⛔ Добавлять триггеры может только главный админ или админ.")
            return

        lines = text.splitlines()
        first_parts = lines[0].split(maxsplit=1)
        phrase = first_parts[1].strip() if len(first_parts) > 1 else ""
        punishment = lines[1].strip().lower() if len(lines) > 1 else ""
        # Also accept the compact form: +триггер фраза бан
        if not punishment and phrase:
            bits = phrase.rsplit(maxsplit=1)
            if len(bits) == 2 and bits[1].lower() in ("бан", "мут", "варн"):
                phrase, punishment = bits[0], bits[1].lower()

        if not phrase or not punishment:
            await message.answer(
                "Формат:\n+триггер слово или фраза\nбан / мут / варн"
            )
            return
        if punishment not in ("бан", "мут", "варн"):
            await message.answer("Наказание должно быть: бан, мут или варн.")
            return
        if len(phrase) > 100 or not normalize_trigger(phrase):
            await message.answer("Укажи корректное слово или фразу (до 100 символов).")
            return
        phrase = clean_phrase(phrase)

        try:
            with sqlite3.connect(DB) as con:
                con.execute(
                    "INSERT INTO triggers (chat_id, phrase, punishment) VALUES (?, ?, ?)",
                    (chat_id, phrase, punishment)
                )
            await message.answer(f"✅ Триггер «{phrase}» добавлен. Наказание: {punishment}.")
        except sqlite3.IntegrityError:
            await message.answer("Такой триггер уже есть в списке.")
        return

    if lower.startswith("-триггер"):
        if get_rank(chat_id, user_id) not in (1, 2):
            await message.answer("⛔ Удалять триггеры может только главный админ или админ.")
            return
        phrase = clean_phrase(text[len("-триггер"):])
        if not phrase:
            await message.answer("Формат: -триггер слово или фраза")
            return
        with sqlite3.connect(DB) as con:
            cur = con.execute(
                "DELETE FROM triggers WHERE chat_id=? AND phrase=?",
                (chat_id, phrase)
            )
        if cur.rowcount:
            await message.answer(f"✅ Триггер «{phrase}» удалён.")
        else:
            await message.answer("Такого триггера нет в списке.")
        return

    # ---------- КОМАНДЫ РАНГОВ ----------
    if lower == "мой ранг":
        rank = get_rank(chat_id, user_id)
        await message.answer(f"Твой ранг: {RANK_NAMES[rank]}.")
        return

    if lower == "кто админ":
        with sqlite3.connect(DB) as con:
            rows = con.execute("""
                SELECT user_id, rank FROM ranks
                WHERE chat_id=?
                ORDER BY rank, user_id
            """, (chat_id,)).fetchall()

        members = {1: [], 2: [], 3: [], 4: []}
        if MAIN_ADMIN_ID != 0:
            members[1].append(str(MAIN_ADMIN_ID))
        for uid, rank in rows:
            if rank in members and uid != MAIN_ADMIN_ID:
                members[rank].append(str(uid))

        labels = {
            1: ("👑 Главный админ", "👑 Главные админы"),
            2: ("🛡 Админ", "🛡 Админы"),
            3: ("🔨 Модератор", "🔨 Модераторы"),
            4: ("🔰 Младший модератор", "🔰 Младшие модераторы")
        }
        result = "📋 АДМИНИСТРАЦИЯ\n\n"
        for rank in (1, 2, 3, 4):
            ids = members[rank]
            title = labels[rank][0] if len(ids) == 1 else labels[rank][1]
            names = []
            for uid in ids:
                try:
                    member = await message.bot.get_chat_member(chat_id, int(uid))
                    names.append(display_user(member.user))
                except Exception:
                    names.append(f"ID {uid}")
            result += title + " — "
            result += ", ".join(names) if names else "нет"
            result += "\n"
        await message.answer(result)
        return

    if lower.startswith("выдать ранг"):
        if get_rank(chat_id, user_id) != 1:
            await message.answer(
                "⛔ Только главный админ может выдавать ранги."
            )
            return
        rank_name = lower[len("выдать ранг"):].strip()
        if rank_name not in RANKS:
            await message.answer(
                "Укажи ранг:\nглавный админ\nадмин\nмодератор\n"
                "младший модератор"
            )
            return
        target = await get_target(message)
        if not target:
            return
        if target.id == MAIN_ADMIN_ID:
            await message.answer("Это основной главный админ.")
            return
        rank = RANKS[rank_name]
        set_rank(chat_id, target.id, rank)
        await message.answer(
            f"✅ {display_user(target)} получил ранг {RANK_NAMES[rank]}."
        )
        return

    if lower == "снять ранг":
        if get_rank(chat_id, user_id) != 1:
            await message.answer(
                "⛔ Только главный админ может снимать ранги."
            )
            return
        target = await get_target(message)
        if not target:
            return
        if not remove_rank(chat_id, target.id):
            await message.answer(
                "Нельзя снять основной ранг главного админа."
            )
            return
        await message.answer(f"✅ Ранг снят с {display_user(target)}.")
        return

    if lower.startswith("снять полномочия"):
        rank = get_rank(chat_id, user_id)
        if rank == 0:
            await message.answer(
                "Только участники администрации могут снимать полномочия."
            )
            return
        rest = text[len("снять полномочия"):].strip()

        if message.reply_to_message or rest:
            # У другого человека полномочия снимает только главный админ.
            if rank != 1:
                await message.answer(
                    "⛔ Снимать полномочия у других может только главный админ."
                )
                return
            if message.reply_to_message:
                replied = message.reply_to_message.from_user
                target_id = replied.id if replied else None
            else:
                target_id = find_user_id(rest.split()[0])
            if not target_id:
                await message.answer(
                    "Не нашёл такого пользователя. Ответь командой на его "
                    "сообщение или укажи ID."
                )
                return
        else:
            target_id = user_id  # без указания — снимаем с себя

        if target_id == MAIN_ADMIN_ID:
            await message.answer(
                "У основного главного админа полномочия снять нельзя."
            )
            return
        await strip_user(message.bot, chat_id, target_id)
        await message.answer("✅ Полномочия сняты.")
        return

    # ---------- ВАРНЫ ДОСТУПНЫ ВСЕМ ----------
    parts = text.split(maxsplit=1)
    command = parts[0].lower()
    args = parts[1] if len(parts) > 1 else ""

    if command == "варны":
        target = (
            await get_target(message)
            if message.reply_to_message else message.from_user
        )
        if not target:
            return
        warns = get_warns(chat_id, target.id)
        if not warns:
            await message.answer(
                f"У {display_user(target)} нет действующих варнов."
            )
            return
        result = f"📋 ВАРНЫ: {display_user(target)}\n\n"
        for i, warn in enumerate(warns, 1):
            reason, duration, created = warn
            date = datetime.fromisoformat(created).strftime("%d.%m.%y")
            result += f"{i}. {reason} — {duration}\n   Выдан: {date}\n\n"
        result += f"Всего: {len(warns)}/{MAX_WARNS}"
        await message.answer(result)
        return

    # ---------- КОМАНДЫ МОДЕРАЦИИ ----------
    moderation_commands = {
        "варн", "разварн", "мут", "размут", "бан", "разбан"
    }
    if command not in moderation_commands:
        return
    # Обычным участникам на слова «бан», «мут» и т.п. бот не отвечает.
    if get_rank(chat_id, user_id) == 0:
        return

    # ---------- ПРОВЕРКА ПРАВ ----------
    if not has_permission(chat_id, user_id, command):
        await message.answer(
            "⛔ У тебя недостаточно прав для этой команды."
        )
        return

    if command == "варн":
        target = await get_target(message)
        if not target:
            return
        if not await rank_allows_target(message, target):
            return
        seconds, duration_text, reason = parse_duration(args)
        if seconds == -1:
            await message.answer("⛔ Максимальный срок — 366 дней.")
            return
        if seconds is None:
            seconds = DEFAULT_WARN_DAYS * 86400
            duration_text = "7 дней"
            reason = args or "Нарушение правил"
        reason = reason or "Нарушение правил"
        await issue_warn(
            message.bot, chat_id, target.id,
            reason, seconds, duration_text, display_user(target)
        )

    elif command == "разварн":
        target = await get_target(message)
        if not target:
            return
        if remove_warn(chat_id, target.id):
            await message.answer("✅ Варн снят.")
        else:
            await message.answer(
                f"У {display_user(target)} нет действующих варнов."
            )

    elif command == "мут":
        target = await get_target(message)
        if not target:
            return
        if not await rank_allows_target(message, target):
            return
        seconds, duration_text, rest = parse_duration(args)
        if seconds == -1:
            await message.answer("⛔ Максимальный срок — 366 дней.")
            return
        if seconds is None:
            await message.answer(
                "Укажи срок: мут 30 минут, мут 2 часа или мут 3 дня."
            )
            return
        until = datetime.now(timezone.utc) + timedelta(seconds=seconds)
        try:
            await message.bot.restrict_chat_member(
                chat_id, target.id,
                permissions=ChatPermissions(can_send_messages=False),
                until_date=until
            )
            await message.answer(
                f"🔇 {display_user(target)} получил мут на {duration_text}."
            )
        except Exception as e:
            await message.answer(f"Ошибка: {e}")

    elif command == "размут":
        if message.reply_to_message:
            target = await get_target(message)
            if not target:
                return
            target_id = target.id
            label = display_user(target)
        else:
            target_id = find_user_id(args.split()[0]) if args else None
            label = None
            if not target_id:
                await message.answer(
                    "Ответь командой на сообщение пользователя или укажи "
                    "его ID / @username: размут 123456789"
                )
                return
        try:
            member = await message.bot.get_chat_member(chat_id, target_id)
            if not label:
                label = display_user(member.user)
            if member.status != "restricted" or getattr(
                member, "can_send_messages", True
            ):
                await message.answer(f"{label} не замучен.")
                return
            # Возвращаем права, которые в этой группе стоят по умолчанию.
            chat = await message.bot.get_chat(chat_id)
            permissions = chat.permissions
            if permissions is None or not permissions.can_send_messages:
                permissions = ChatPermissions(
                    can_send_messages=True,
                    can_send_audios=True,
                    can_send_documents=True,
                    can_send_photos=True,
                    can_send_videos=True,
                    can_send_video_notes=True,
                    can_send_voice_notes=True,
                    can_send_polls=True,
                    can_send_other_messages=True,
                    can_add_web_page_previews=True
                )
            await message.bot.restrict_chat_member(
                chat_id, target_id, permissions=permissions
            )
            await message.answer(f"🔊 Мут снят с {label}.")
        except Exception as e:
            await message.answer(f"Ошибка: {e}")

    elif command == "бан":
        target = await get_target(message)
        if not target:
            return
        if not await rank_allows_target(message, target):
            return
        try:
            await message.bot.ban_chat_member(chat_id, target.id)
            clear_warns(chat_id, target.id)
            remove_rank(chat_id, target.id)  # забанили — ранг снимаем
            await message.answer(
                f"⛔ {display_user(target)} забанен.\nТак ему и надо."
            )
        except Exception as e:
            await message.answer(f"Ошибка: {e}")

    elif command == "разбан":
        label = None
        if message.reply_to_message:
            replied = message.reply_to_message.from_user
            target_id = replied.id if replied else None
            if replied:
                label = display_user(replied)
        else:
            target_id = find_user_id(args.split()[0]) if args else None
            if args and args.split()[0].startswith("@"):
                label = args.split()[0]
        if not target_id:
            await message.answer(
                "Ответь командой на сообщение пользователя или укажи "
                "его ID / @username: разбан @username"
            )
            return
        try:
            # only_if_banned: не выкидывать из чата того, кто не в бане
            await message.bot.unban_chat_member(
                chat_id, target_id, only_if_banned=True
            )
            if not label:
                try:
                    member = await message.bot.get_chat_member(
                        chat_id, target_id
                    )
                    label = display_user(member.user)
                except Exception:
                    label = str(target_id)
            await message.answer(f"✅ {label} разбанен.")
        except Exception as e:
            await message.answer(f"Ошибка: {e}")


def hours_text(n):
    n = int(n)
    if n % 10 == 1 and n % 100 != 11:
        return f"{n} час"
    if n % 10 in (2, 3, 4) and n % 100 not in (12, 13, 14):
        return f"{n} часа"
    return f"{n} часов"


def uptime_text():
    secs = int((datetime.now(timezone.utc) - START_TIME).total_seconds())
    hours, rest = divmod(secs, 3600)
    minutes = rest // 60
    return f"{hours} ч {minutes} мин" if hours else f"{minutes} мин"


def check_database():
    try:
        with sqlite3.connect(DB) as con:
            have = {row[0] for row in con.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )}
        missing = [t for t in REQUIRED_TABLES if t not in have]
        return (not missing), ", ".join(missing)
    except Exception as e:
        return False, type(e).__name__


async def check_antiscam_health():
    """Лёгкая проверка ключа сервиса, без проверки конкретного человека."""
    if not CHATCRAWLER_API_KEY:
        set_antiscam_health("off")
        return
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{CHATCRAWLER_URL}/me",
                headers={"Authorization": f"Bearer {CHATCRAWLER_API_KEY}"},
                timeout=aiohttp.ClientTimeout(total=15)
            ) as response:
                if response.status == 200:
                    # Ключ принят, но это ещё не значит, что проверки людей разрешены.
                    if ANTISCAM_HEALTH["status"] != "ok":
                        set_antiscam_health("key_ok")
                else:
                    set_antiscam_health("fail", f"код {response.status}")
    except Exception as e:
        set_antiscam_health("fail", type(e).__name__)


async def run_selfcheck(bot, probe_antiscam=True):
    checks = {}
    try:
        await bot.get_me()
        checks["telegram"] = (True, "")
    except Exception as e:
        checks["telegram"] = (False, type(e).__name__)
    checks["db"] = check_database()
    if probe_antiscam:
        await check_antiscam_health()
    elif not CHATCRAWLER_API_KEY:
        set_antiscam_health("off")
    return checks


def antiscam_line():
    status, detail = ANTISCAM_HEALTH["status"], ANTISCAM_HEALTH["detail"]
    if status == "ok":
        return "Проверка на скам: работает ✅"
    if status == "key_ok":
        return "Проверка на скам: ключ принят ✅ (проверок пока не было)"
    if status == "fail":
        return f"Проверка на скам: не работает ⚠️ ({detail})"
    if status == "off":
        return "Проверка на скам: выключена"
    return "Проверка на скам: ещё не проверялась"


def build_status_text(startup, checks, show_next=True):
    tg_ok, tg_detail = checks["telegram"]
    db_ok, db_detail = checks["db"]
    title = (
        "🟢 TDS Bot активен!" if tg_ok and db_ok
        else "🟡 TDS Bot запущен, но есть ошибки"
    )
    lines = [title, f"Версия: {BOT_VERSION}"]
    if startup:
        lines += [
            "",
            "Проверка при запуске:",
            "• Telegram: " + ("ок ✅" if tg_ok else f"ошибка ⚠️ ({tg_detail})"),
            "• База данных: " + ("ок ✅" if db_ok else f"ошибка ⚠️ ({db_detail})"),
            "• " + antiscam_line(),
        ]
    else:
        lines.append(f"Работает: {uptime_text()}")
        lines.append(antiscam_line())
        if not db_ok:
            lines.append(f"База данных: ошибка ⚠️ ({db_detail})")
    if show_next:
        lines += [
            "",
            f"Следующее сообщение — через {hours_text(STATUS_INTERVAL_HOURS)}. "
            "Если его не будет, значит бот отключён.",
        ]
    return "\n".join(lines)


async def notify_known_chats(bot: Bot, text: str, replace_previous=False):
    with sqlite3.connect(DB) as con:
        chat_ids = [row[0] for row in con.execute(
            "SELECT chat_id FROM known_chats"
        ).fetchall()]
        old = dict(con.execute(
            "SELECT chat_id, message_id FROM status_messages"
        ).fetchall())

    for chat_id in chat_ids:
        if replace_previous and chat_id in old:
            try:
                await bot.delete_message(chat_id, old[chat_id])
            except Exception:
                pass  # сообщение могли удалить вручную или оно слишком старое
        try:
            sent = await bot.send_message(chat_id, text)
            if replace_previous:
                with sqlite3.connect(DB) as con:
                    con.execute(
                        "INSERT OR REPLACE INTO status_messages "
                        "(chat_id, message_id) VALUES (?, ?)",
                        (chat_id, sent.message_id)
                    )
        except Exception as e:
            print(f"Не удалось отправить статус в чат {chat_id}: {e}")


async def status_loop(bot: Bot):
    """Каждые N часов сообщает во все чаты, что бот жив."""
    while True:
        await asyncio.sleep(STATUS_INTERVAL_HOURS * 3600)
        try:
            checks = await run_selfcheck(bot, probe_antiscam=False)
            await notify_known_chats(
                bot, build_status_text(False, checks), STATUS_DELETE_PREVIOUS
            )
        except Exception as e:
            print(f"Ошибка периодического статуса: {e}")


async def main():
    if not TOKEN or TOKEN == "ВСТАВЬ_НОВЫЙ_ТОКЕН":
        raise RuntimeError("Сначала вставь новый токен Telegram.")
    if MAIN_ADMIN_ID == 0:
        raise RuntimeError("Сначала укажи свой Telegram ID в MAIN_ADMIN_ID.")
    init_db()
    bot = Bot(token=TOKEN)
    await bot.delete_webhook(drop_pending_updates=True)

    checks = await run_selfcheck(bot)
    print(f"TDS Bot {BOT_VERSION} запущен.")
    print("Telegram:", "ок" if checks["telegram"][0] else checks["telegram"][1])
    print("База данных:", "ок" if checks["db"][0] else checks["db"][1])
    print(antiscam_line())
    await notify_known_chats(
        bot, build_status_text(True, checks), STATUS_DELETE_PREVIOUS
    )

    status_task = asyncio.create_task(status_loop(bot))
    try:
        await dp.start_polling(
            bot,
            allowed_updates=dp.resolve_used_update_types()
        )
    finally:
        # Срабатывает при штатной остановке, например Ctrl+C.
        status_task.cancel()
        await notify_known_chats(
            bot, "🔴 TDS Bot неактивен!", STATUS_DELETE_PREVIOUS
        )
        await bot.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("TDS Bot остановлен.")
