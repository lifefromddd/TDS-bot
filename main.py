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
    ChatMemberUpdated,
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

CHATCRAWLER_API_KEY = os.getenv("CHATCRAWLER_API_KEY")
CHATCRAWLER_URL = "https://chatcrawler.app/api/v2"
ANTISCAM_CACHE_DAYS = 30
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
    "размут — снять мут (ответом)\n"
    "бан — заблокировать участника (ответом)\n"
    "разбан — снять бан (ответом на сообщение или «разбан @username» / «разбан ID»)\n\n"
    "👑 УПРАВЛЕНИЕ РАНГАМИ:\n"
    "мой ранг — посмотреть свой ранг\n"
    "кто админ — список администрации\n"
    "кто я — карточка профиля (кто ты — ответом, кто @username — по нику)\n"
    "топ дня / топ недели / топ месяца / топ года / топ вся — рейтинг сообщений\n"
    "проверить — проверка участника на скам (ответом, «проверить @username» или «проверить ID»)\n"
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


async def check_chatcrawler(user_id):
    if not CHATCRAWLER_API_KEY:
        return None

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
                    return None
                result = await response.json()

        accounts = result.get("data", {}).get("accounts", [])
        if not accounts:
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

        return account

    except Exception as e:
        print(f"ChatCrawler error: {e}")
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


@dp.message(F.new_chat_members)
async def on_new_members(message: Message):
    """Проверяем новичков на скам. Это сообщение дальше не обрабатывается."""
    if message.chat.type not in ("group", "supergroup"):
        return
    if not CHATCRAWLER_API_KEY:
        return
    chat_id = message.chat.id
    for user in message.new_chat_members:
        if user.is_bot or get_rank(chat_id, user.id) != 0:
            continue
        result = await check_chatcrawler(user.id)
        if not result:
            continue
        is_scam = bool(result.get("is_scam"))
        is_fake = bool(result.get("is_fake"))
        if not (is_scam or is_fake):
            continue
        name = display_user(user)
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
            await message.answer(
                "Не удалось получить данные: аккаунта нет в базе "
                "или сервис недоступен."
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
        target = await get_target(message)
        if not target:
            return
        try:
            member = await message.bot.get_chat_member(chat_id, target.id)
            if member.status != "restricted" or getattr(
                member, "can_send_messages", True
            ):
                await message.answer(f"{display_user(target)} не замучен.")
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
                chat_id, target.id, permissions=permissions
            )
            await message.answer(f"🔊 Мут снят с {display_user(target)}.")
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


async def notify_known_chats(bot: Bot, text: str):
    with sqlite3.connect(DB) as con:
        chat_ids = [row[0] for row in con.execute(
            "SELECT chat_id FROM known_chats"
        ).fetchall()]

    for chat_id in chat_ids:
        try:
            await bot.send_message(chat_id, text)
        except Exception as e:
            print(f"Не удалось отправить статус в чат {chat_id}: {e}")


async def main():
    if not TOKEN or TOKEN == "ВСТАВЬ_НОВЫЙ_ТОКЕН":
        raise RuntimeError("Сначала вставь новый токен Telegram.")
    if MAIN_ADMIN_ID == 0:
        raise RuntimeError("Сначала укажи свой Telegram ID в MAIN_ADMIN_ID.")
    init_db()
    bot = Bot(token=TOKEN)
    await bot.delete_webhook(drop_pending_updates=True)
    await notify_known_chats(bot, "🟢 TDS Bot активен!")
    print("TDS Bot запущен!")
    try:
        await dp.start_polling(
    bot,
    allowed_updates=dp.resolve_used_update_types()
)
    finally:
        # Срабатывает при штатной остановке, например Ctrl+C.
        await notify_known_chats(bot, "🔴 TDS Bot неактивен!")
        await bot.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("TDS Bot остановлен.")
