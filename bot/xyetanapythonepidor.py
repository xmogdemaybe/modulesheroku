# -*- coding: utf-8 -*-
# xyetanapythonepidor — Telegram-бот (Bot API, БЕЗ MTProto): Gemini / LM Studio / koboldcpp,
# ключ у каждого юзера свой.
#
# Каждый юзер привязывает СВОЙ Gemini API-ключ: при первом сообщении бот
# просит ключ, проверяет его реальным тест-запросом к Gemini и сохраняет в
# базу. Без ключа бот не отвечает — только просит его прислать.
#
# Первый запуск (никаких export не нужно):
#   pip install pyTelegramBotAPI requests
#   python xyetanapythonepidor.py
# Бот сам спросит токен в терминале (получить у @BotFather → /newbot) и
# сохранит его в config.json рядом со скриптом. Остановка — Ctrl+C (чистый
# выход без трейсбеков).
#
# config.json (создаётся автоматически, права 600):
#   {
#     "bot_token": "123456:ABC...",   # обязателен (спросится при запуске)
#     "proxy": "http://127.0.0.1:1080",  # если TG/Gemini блокируются (РФ)
#     "db_path": "/путь/gemini_bot.db",  # необязательно
#
#     # --- локальные бэкенды (LM Studio / koboldcpp), необязательно ---
#     "lmstudio_url": "http://localhost:1234/v1",   # OpenAI-совместимый сервер
#     "koboldcpp_url": "http://localhost:5001/v1",
#     "lmstudio_model": "qwen2.5-7b",   # необяз.: id модели + подпись в статусе
#     "local_for_all": true,   # true — локальные бэкенды доступны ВСЕМ юзерам
#     "owner_id": 123456789    # твой user_id: тебе локалка доступна всегда,
#                              # даже когда local_for_all=false (чтобы тестить)
#   }
#   Любое из этих полей также читается из env (LMSTUDIO_URL, LOCAL_FOR_ALL,
#   OWNER_ID и т.д.) — env используется, если поля нет в config.json.
#
# ВАЖНО про гео: с российских IP api.telegram.org и generativelanguage.googleapis.com
# могут не отвечать — тогда впиши "proxy" в config.json (VPN/прокси) или крути
# бота на зарубежном VPS.
#
# Команды:
#   /start, /help        справка
#   /key <ключ>          сменить свой Gemini API-ключ (проверяется тест-запросом)
#   /prompt <текст>      системный промпт (без аргумента — показать)
#   /save <имя> <текст>  именованный промпт
#   /prompts             список именованных промптов
#   /use <имя>|default   активный промпт
#   /del <имя>           удалить промпт
#   /model [имя]         модель (по умолчанию gemini-3.8-flash)
#   /think [уровень]     раздумья Gemini: minimal|low|medium|high (по умолч. medium);
#                        модели без поддержки уровней (gemma и пр.) — автоматически без него
#   /backend [имя]       gemini | lmstudio | koboldcpp (локалка без ключа Gemini)
#   /chat [on|off]       память диалога: у Gemini — на серверах Google, у локальных
#                        моделей — своё окно реплик в базе (бюджет по контексту модели)
#   /clear               сбросить память в этом чате (+ кэш фото из media_cache)
#   /compact             сжать историю локальной модели в короткий конспект
#
# Только владелец (owner_id) — управление моделями LM Studio:
#   /lmsmodels            список скачанных моделей (номера, в памяти / активная)
#   /lmsload <номер|id>   загрузить модель в память
#   /lmsunload <номер|id> выгрузить модель
#   /lmsuse <номер|id>    приоритетная модель (чат берёт ту, что загружена)
#   /debug on|off         дамп Gemini-запроса/ответа с таймингами к своим ответам
#
# Ответ бот пишет реплием на сообщение юзера, а текст запроса не повторяет —
# цитата в Telegram видна сама, в сообщении остаются только модель и ответ.
# Локальные бэкенды стримятся (stream=True), поэтому статус честно показывает
# стадии: «обрабатываю запрос» → «генерирует (N ток.)» по первому токену → ответ.
#
# База: SQLite (gemini_bot.db рядом со скриптом — имя не меняем, там ключи
# юзеров). Ключи, промпты, модель и
# память — свои на каждого юзера (user_id). История переписки при /chat on
# у Gemini живёт на серверах Google (previous_interaction_id, локально только id),
# а LM Studio/koboldcpp stateless — окно реплик крутим сами (таблица local_history).
# Размер окна считаем из длины контекста модели (LM Studio отдаёт loadedContextLength),
# а не жёстко: сколько влезет — держим. /compact суммаризирует окно в конспект
# (таблица local_summary) и инжектит его system-сообщением. Фото кладём в папку
# media_cache рядом со скриптом и подписываемся в истории именем файла, чтобы
# модель понимала, о КАКОМ именно фото речь.
# Логи — в терминал, в чат уходят только ответы и ошибки.

import base64
import contextlib
import hashlib
import html
import json
import logging
import os
import re
import signal
import sqlite3
import sys
import threading
import time

import requests
import telebot

logger = logging.getLogger("xyetanapythonepidor")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
# telebot любит спамить «Warning: this message appearance will be changed...»
# и служебным INFO — глушим, в консоли оставляем только своё и ошибки.
logging.getLogger("telebot").setLevel(logging.ERROR)

API_BASE = "https://generativelanguage.googleapis.com/v1beta"
DEFAULT_MODEL = "gemini-3.8-flash"
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "config.json")
DB_PATH = os.path.join(BASE_DIR, "gemini_bot.db")
MAX_FILE = 20 * 1024 * 1024   # лимит скачивания Bot API = лимит инлайн-данных Gemini
MAX_TEXT_DOC = 100_000        # символы для текстовых файлов
ANSWER_LIMIT = 3_800          # лимит сообщения TG 4096, с запасом на оформление
TG_MSG_LIMIT = 4096           # жёсткий потолок Telegram на длину сообщения
RICH_TEXT_LIMIT = 32_000      # лимит rich-сообщения 32768, с запасом
# rich-ответы доступны, только если pyTelegramBotAPI свежий (sendRichMessage
# появился в Bot API 10.1); на старом telebot молча остаётся HTML-путь
RICH_OK = (hasattr(telebot.TeleBot, "send_rich_message")
           and hasattr(telebot.types, "InputRichMessage"))
REQUEST_TIMEOUT = (15, 300)   # (connect, read): thinking-модели отвечают долго
POLL_TIMEOUT = 240
TEST_POLL_TIMEOUT = 60

# Уровень «раздумий» Gemini 3 (thinking_level). Без него модель думает на high —
# отсюда и задержки. medium — баланс; ниже = быстрее.
DEFAULT_THINK = "medium"
THINK_LEVELS = ("minimal", "low", "medium", "high")
# Модели, ответившие «Thinking level is not supported» (gemma и пр.) — им уровень
# не шлём вовсе. Кэш живёт до рестарта бота: цена промаха — один лишний запрос.
THINK_UNSUPPORTED = set()

# Локальные OpenAI-совместимые бэкенды. Адреса и доступ настраиваются в
# config.json / env: <backend>_url, <backend>_model, local_for_all, owner_id.
LOCAL_BACKENDS = {"lmstudio": "LM Studio", "koboldcpp": "koboldcpp"}
LOCAL_DEFAULT_URL = {
    "lmstudio": "http://localhost:1234/v1",
    "koboldcpp": "http://localhost:5001/v1",
}
LOCAL_TIMEOUT = (10, 600)     # локальная генерация бывает очень долгой

# Память диалога для локальных серверов. Gemini помнит сам (previous_interaction_id),
# LM Studio/koboldcpp stateless — окно реплик крутим сами и держим его коротким:
# контекст у локальных моделей маленький, а автосжатие старых реплик — это лишний код.
LOCAL_CTX_TURNS = 12          # максимум сообщений в окне (~6 пар вопрос-ответ)
LOCAL_CTX_CHARS = 8_000       # потолок по символам на всю историю (когда контекст неизвестен)
LOCAL_CTX_ANSWER = 2_000      # длиннее ответ не пишем: он забивает окно целиком
LOCAL_CTX_IMAGES = 2          # сколько самых свежих фото реально пересылаем из кэша
# Динамический бюджет истории: если знаем длину контекста модели (LM Studio отдаёт
# loadedContextLength), держим историю в доле от него, а не в жёстких 8k знаков.
CTX_HISTORY_FRACTION = 0.4    # какую долю контекста отводим под прошлые реплики
CHARS_PER_TOKEN = 3           # грубо 1 токен ≈ 3 символа (кириллица токенизируется хуже)
LOCAL_CTX_CHARS_MAX = 60_000  # абсолютный потолок бюджета истории (защита от 128k+)
LOCAL_CTX_TURNS_MAX = 60      # и потолок по числу реплик, когда контекст огромный
LOCAL_STREAM_INTERVAL = 2.0   # как часто правим статус-счётчик токенов (лимиты Телеги)
MEDIA_CACHE_DIR = os.path.join(BASE_DIR, "media_cache")

CONFIG = {}                   # заполняется в main() из config.json (+ env-фолбэк)

# Момент запуска процесса. Апдейты, отправленные РАНЬШЕ него, пришли пока бот был
# выключен — мы их не обрабатываем (иначе на старте в Gemini улетел бы весь накопившийся
# флуд), а лишь один раз на чат пишем «перезапустился, пришли запрос ещё раз».
START_TIME = time.time()

# «3.7» / «3.8-flash» → «gemini-3.7-flash» и т.п. Полные имена не трогаем.
_MODEL_BARE = re.compile(r"^\d+(?:\.\d+)?(?:-[a-z0-9]+)?$", re.I)

# 503 «high demand» и 429 «quota» значат, что авторизация ПРОШЛА и ключ валиден,
# просто модель перегружена/лимит. Это не «плохой ключ».
TRANSIENT_WORDS = (
    "high demand", "quota", "rate limit", "rate-limit", "too many requests",
    "overloaded", "unavailable", "try again later", "capacity", "temporarily",
    "resource_exhausted", "resource exhausted",
)
TRANSIENT_HINT = (
    "модель перегружена или исчерпан лимит запросов (high demand / quota). "
    "Это временно и НЕ значит, что ключ плохой"
)

NO_KEY_TEXT = (
    "🔑 <b>Сначала привяжи свой Gemini API-ключ</b> — просто отправь его следующим "
    "сообщением (выглядит как <code>AIza...</code>).\n\n"
    "Где взять: зайди с VPN на <code>aistudio.google.com</code> → <b>Get API key</b> → "
    "<b>Create API key</b> и скопируй его сюда.\n\n"
    "Ключ проверю тест-запросом и сохраню в базу — он твой личный, у каждого своя связка."
)

# Шлётся ОДИН раз на чат за пропущенные оффлайн-сообщения (см. START_TIME).
RESTART_NOTICE = (
    "🔄 <b>Я перезапустился</b> и не видел твои сообщения, пока был выключен — они "
    "не обработаны.\nПришли запрос ещё раз, пожалуйста."
)

IMAGE_MIMES = {
    "image/png", "image/jpeg", "image/webp", "image/heic", "image/heif",
    "image/gif", "image/bmp", "image/tiff",
}
AUDIO_MIMES = {
    "audio/wav", "audio/mp3", "audio/aiff", "audio/aac", "audio/ogg",
    "audio/flac", "audio/mpeg", "audio/m4a", "audio/l16", "audio/opus",
    "audio/alaw", "audio/mulaw", "audio/webm",
}
VIDEO_MIMES = {
    "video/mp4", "video/mpeg", "video/mpg", "video/mov", "video/avi",
    "video/x-flv", "video/webm", "video/wmv", "video/3gpp",
}
DOC_MIMES = {"application/pdf", "text/csv"}
TEXT_DOC_EXTS = {
    ".txt", ".md", ".py", ".js", ".ts", ".json", ".html", ".css", ".log",
    ".cfg", ".ini", ".yml", ".yaml", ".xml", ".sh", ".c", ".cpp", ".h",
    ".java", ".cs", ".go", ".rs", ".php", ".rb",
}

DEFAULT_QUERY = {
    "photo": "Что изображено на этом фото? Опиши кратко.",
    "video": "Опиши это видео кратко.",
    "audio": "Расшифруй это аудиосообщение дословно.",
    "document": "Что это за файл и о чём он?",
}


class GeminiError(Exception):
    pass


def esc(text) -> str:
    return html.escape(str(text), quote=False)


# ---------- markdown/latex → telegram html ----------
# Telegram БЕСПЛАТНО рендерит HTML-разметку (<b>,<i>,<code>,<pre>,<a>,<s>) у ботов.
# Gemini же отвечает Markdown'ом и LaTeX ($\text{CaO}$) — превращаем их в HTML и
# юникод, чтобы юзер видел формулы и жирный текст, а не сырьё со звёздочками.

_SUB = str.maketrans("0123456789+-()=", "₀₁₂₃₄₅₆₇₈₉₊₋₍₎₌")
_SUP = str.maketrans("0123456789+-()=ni", "⁰¹²³⁴⁵⁶⁷⁸⁹⁺⁻⁽⁾⁼ⁿⁱ")
_LATEX = {
    "\\rightarrow": "→", "\\to": "→", "\\leftarrow": "←", "\\leftrightarrow": "↔",
    "\\Rightarrow": "⇒", "\\cdot": "·", "\\times": "×", "\\div": "÷", "\\pm": "±",
    "\\approx": "≈", "\\neq": "≠", "\\leq": "≤", "\\geq": "≥", "\\infty": "∞",
    "\\degree": "°", "\\alpha": "α", "\\beta": "β", "\\gamma": "γ", "\\delta": "δ",
    "\\Delta": "Δ", "\\mu": "μ", "\\lambda": "λ", "\\pi": "π", "\\sigma": "σ",
    "\\omega": "ω", "\\theta": "θ", "\\rho": "ρ", "\\phi": "φ", "\\sum": "Σ",
    "\\quad": " ", "\\qquad": "  ", "\\,": " ", "\\;": " ", "\\!": "", "\\ ": " ",
}


def latex_to_text(s: str) -> str:
    """Простой LaTeX ($...$) → читаемый юникод: \\text{}, индексы, стрелки."""
    s = re.sub(r"\\(?:text|mathrm|mathbf|mathit|mathsf|mbox|operatorname)\s*\{([^{}]*)\}",
               r"\1", s)
    for k, v in _LATEX.items():
        s = s.replace(k, v)
    s = re.sub(r"_\{([^{}]*)\}", lambda m: m.group(1).translate(_SUB), s)
    s = re.sub(r"\^\{([^{}]*)\}", lambda m: m.group(1).translate(_SUP), s)
    s = re.sub(r"_(\S)", lambda m: m.group(1).translate(_SUB), s)
    s = re.sub(r"\^(\S)", lambda m: m.group(1).translate(_SUP), s)
    s = s.replace("\\left", "").replace("\\right", "")
    s = re.sub(r"\\[a-zA-Z]+", "", s)   # неизвестные команды — убираем
    return s.replace("{", "").replace("}", "").replace("\\", "").strip()


_TABLE_SEP = re.compile(r"^\s*\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)+\|?\s*$")


def _split_row(line: str) -> list:
    line = line.strip()
    if line.startswith("|"):
        line = line[1:]
    if line.endswith("|"):
        line = line[:-1]
    return [c.strip() for c in line.split("|")]


def _clean_cell(c: str) -> str:
    c = re.sub(r"\*\*(.+?)\*\*", r"\1", c)
    c = re.sub(r"(?<!\*)\*(?!\*)(.+?)(?<!\*)\*(?!\*)", r"\1", c)
    c = re.sub(r"~~(.+?)~~", r"\1", c)
    return c.replace("`", "").strip()


def _row_aligns(sep_cells: list) -> list:
    aligns = []
    for s in sep_cells:
        s = s.strip()
        left, right = s.startswith(":"), s.endswith(":")
        aligns.append("^" if left and right else ">" if right else "<")
    return aligns


def _render_table(header: list, aligns: list, rows: list) -> str:
    """Строки таблицы → выровненный по колонкам моноширинный текст."""
    ncol = len(header)
    aligns = (aligns + ["<"] * ncol)[:ncol]
    header = [_clean_cell(c) for c in header]
    rows = [[_clean_cell(c) for c in (r + [""] * ncol)[:ncol]] for r in rows]
    widths = [len(h) for h in header]
    for r in rows:
        for i, cell in enumerate(r):
            widths[i] = max(widths[i], len(cell))

    def fmt(cells):
        parts = []
        for i, cell in enumerate(cells):
            a, w = aligns[i], widths[i]
            parts.append(cell.rjust(w) if a == ">" else cell.center(w) if a == "^" else cell.ljust(w))
        return " | ".join(parts)

    out = [fmt(header), "-+-".join("-" * w for w in widths)]
    out += [fmt(r) for r in rows]
    return "\n".join(out)


def _extract_tables(text: str, blocks: list) -> str:
    """Markdown-таблицы → placeholder блока (в конце станет <pre>). Telegram
    не рендерит | --- |, поэтому ровняем таблицу сами моноширинным текстом."""
    lines = text.split("\n")
    out, i, n = [], 0, len(lines)
    while i < n:
        if "|" in lines[i] and i + 1 < n and _TABLE_SEP.match(lines[i + 1]):
            header = _split_row(lines[i])
            if len(header) >= 2:
                aligns = _row_aligns(_split_row(lines[i + 1]))
                rows, j = [], i + 2
                while j < n and lines[j].strip() and "|" in lines[j]:
                    rows.append(_split_row(lines[j]))
                    j += 1
                blocks.append(_render_table(header, aligns, rows))
                out.append(f"\x00B{len(blocks)-1}\x00")
                i = j
                continue
        out.append(lines[i])
        i += 1
    return "\n".join(out)


def md_to_tg_html(text: str) -> str:
    """Markdown+LaTeX от Gemini → Telegram-HTML. Нераспознанное экранируется."""
    if not text:
        return text
    blocks, inlines = [], []
    text = re.sub(r"```[^\n]*\n?(.*?)```",
                  lambda m: (blocks.append(m.group(1)), f"\x00B{len(blocks)-1}\x00")[1],
                  text, flags=re.S)
    text = _extract_tables(text, blocks)
    text = re.sub(r"`([^`\n]+)`",
                  lambda m: (inlines.append(m.group(1)), f"\x00I{len(inlines)-1}\x00")[1],
                  text)
    text = re.sub(r"\$\$(.+?)\$\$", lambda m: latex_to_text(m.group(1)), text, flags=re.S)
    text = re.sub(r"\$([^$\n]+?)\$", lambda m: latex_to_text(m.group(1)), text)
    text = html.escape(text, quote=False)
    text = re.sub(
        r"\[([^\]]+)\]\((https?://[^\s)]+)\)",
        lambda m: f'<a href="{m.group(2).replace(chr(34), "&quot;")}">{m.group(1)}</a>',
        text,
    )
    text = re.sub(r"(?m)^[ \t]{0,3}#{1,6}[ \t]+(.+?)[ \t#]*$", r"<b>\1</b>", text)
    text = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", text, flags=re.S)
    text = re.sub(r"__(.+?)__", r"<b>\1</b>", text, flags=re.S)
    text = re.sub(r"(?<!\*)\*(?!\*)(.+?)(?<!\*)\*(?!\*)", r"<i>\1</i>", text)
    text = re.sub(r"(?<![\w_])_(?!_)(.+?)(?<![\w_])_(?![\w_])", r"<i>\1</i>", text)
    text = re.sub(r"~~(.+?)~~", r"<s>\1</s>", text, flags=re.S)
    text = re.sub(r"(?m)^([ \t]*)[*+\-][ \t]+", r"\1• ", text)   # маркеры списка → •
    text = re.sub(r"\x00I(\d+)\x00",
                  lambda m: "<code>" + html.escape(inlines[int(m.group(1))], quote=False) + "</code>",
                  text)
    text = re.sub(r"\x00B(\d+)\x00",
                  lambda m: "<pre><code>" + html.escape(blocks[int(m.group(1))], quote=False) + "</code></pre>",
                  text)
    return text


# ---------- конфиг ----------

def load_config() -> dict:
    if not os.path.exists(CONFIG_PATH):
        return {}
    try:
        with open(CONFIG_PATH, encoding="utf-8") as f:
            cfg = json.load(f)
        return cfg if isinstance(cfg, dict) else {}
    except (ValueError, OSError):
        logger.warning("config.json повреждён — начинаю с пустого")
        return {}


def save_config(cfg: dict):
    with open(CONFIG_PATH, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=2, ensure_ascii=False)
    try:
        os.chmod(CONFIG_PATH, 0o600)  # внутри токен — не для чужих глаз
    except OSError:
        pass


def ensure_token(cfg: dict) -> str:
    token = (cfg.get("bot_token") or "").strip()
    if token:
        return token
    print("Токен бота не найден в config.json.")
    print("Получи его у @BotFather: /newbot → имя → username → токен.")
    token = input("Вставь токен сюда и нажми Enter: ").strip()
    if not token:
        raise SystemExit("Без токена запускать нечего — пока.")
    cfg["bot_token"] = token
    save_config(cfg)
    print(f"Токен сохранён в {CONFIG_PATH} (больше спрашивать не буду).")
    return token


def apply_proxy(cfg: dict):
    proxy = (cfg.get("proxy") or "").strip()
    if not proxy:
        return
    # requests (запросы к Gemini) берёт прокси из env, telebot — из apihelper
    os.environ["HTTPS_PROXY"] = proxy
    os.environ["HTTP_PROXY"] = proxy
    # локальные бэкенды (LM Studio / koboldcpp) не должны уходить во внешний прокси
    existing = os.environ.get("NO_PROXY") or os.environ.get("no_proxy") or ""
    items = [s.strip() for s in existing.split(",") if s.strip()]
    for host in ("localhost", "127.0.0.1", "::1"):
        if host not in items:
            items.append(host)
    no_proxy = ",".join(items)
    os.environ["NO_PROXY"] = no_proxy
    os.environ["no_proxy"] = no_proxy
    telebot.apihelper.proxy = {"https": proxy, "http": proxy}
    logger.info("proxy: %s", proxy)


# ---------- база ----------
# Соединение на каждую операцию: хендлеры telebot работают в разных потоках,
# а sqlite-коннекцию между потоками таскать нельзя (check_same_thread).

@contextlib.contextmanager
def db():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def db_init():
    with db() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users(
                user_id INTEGER PRIMARY KEY,
                api_key TEXT DEFAULT '',
                prompt TEXT DEFAULT '',
                model TEXT DEFAULT '',
                active_prompt TEXT DEFAULT '',
                ctx INTEGER DEFAULT 0,
                think TEXT DEFAULT '',
                debug INTEGER DEFAULT 0,
                backend TEXT DEFAULT 'gemini'
            );
            CREATE TABLE IF NOT EXISTS prompts(
                user_id INTEGER, name TEXT, text TEXT,
                PRIMARY KEY(user_id, name)
            );
            CREATE TABLE IF NOT EXISTS contexts(
                chat_id INTEGER, user_id INTEGER, interaction_id TEXT,
                model TEXT DEFAULT '',
                PRIMARY KEY(chat_id, user_id)
            );
            CREATE TABLE IF NOT EXISTS local_history(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER, user_id INTEGER,
                role TEXT, text TEXT, media TEXT, created REAL
            );
            CREATE TABLE IF NOT EXISTS local_summary(
                chat_id INTEGER, user_id INTEGER, summary TEXT, updated REAL,
                PRIMARY KEY(chat_id, user_id)
            );
            """
        )
        # миграция старой базы: докидываем недостающие колонки
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(users)").fetchall()}
        if "think" not in cols:
            conn.execute("ALTER TABLE users ADD COLUMN think TEXT DEFAULT ''")
        if "backend" not in cols:
            conn.execute("ALTER TABLE users ADD COLUMN backend TEXT DEFAULT 'gemini'")
        if "debug" not in cols:
            conn.execute("ALTER TABLE users ADD COLUMN debug INTEGER DEFAULT 0")
        ctx_cols = {r["name"] for r in conn.execute("PRAGMA table_info(contexts)").fetchall()}
        if "model" not in ctx_cols:
            # цепочка interaction_id принадлежит конкретной модели; у старых строк
            # model='' — они просто не подхватятся (начнётся новая цепочка)
            conn.execute("ALTER TABLE contexts ADD COLUMN model TEXT DEFAULT ''")


def get_user(user_id: int) -> dict:
    with db() as conn:
        conn.execute("INSERT OR IGNORE INTO users(user_id) VALUES(?)", (user_id,))
        row = conn.execute("SELECT * FROM users WHERE user_id=?", (user_id,)).fetchone()
    return dict(row)


def set_user(user_id: int, field: str, value):
    assert field in ("api_key", "prompt", "model", "active_prompt", "ctx", "think",
                     "debug", "backend")
    with db() as conn:
        conn.execute("INSERT OR IGNORE INTO users(user_id) VALUES(?)", (user_id,))
        conn.execute(f"UPDATE users SET {field}=? WHERE user_id=?", (value, user_id))


def list_prompts(user_id: int) -> dict:
    with db() as conn:
        rows = conn.execute("SELECT name, text FROM prompts WHERE user_id=?", (user_id,)).fetchall()
    return {r["name"]: r["text"] for r in rows}


def save_prompt(user_id: int, name: str, text: str):
    with db() as conn:
        conn.execute(
            "INSERT INTO prompts(user_id,name,text) VALUES(?,?,?) "
            "ON CONFLICT(user_id,name) DO UPDATE SET text=excluded.text",
            (user_id, name, text),
        )


def del_prompt(user_id: int, name: str) -> bool:
    with db() as conn:
        cur = conn.execute("DELETE FROM prompts WHERE user_id=? AND name=?", (user_id, name))
        deleted = bool(cur.rowcount)
        if deleted:
            conn.execute(
                "UPDATE users SET active_prompt='' WHERE user_id=? AND active_prompt=?",
                (user_id, name),
            )
    return deleted


def get_ctx(chat_id: int, user_id: int, model: str) -> str:
    """interaction_id последней цепочки ЭТОЙ модели: чужие цепочки несовместимы
    (Google отвечает «Request contains an invalid argument»)."""
    with db() as conn:
        row = conn.execute(
            "SELECT interaction_id FROM contexts WHERE chat_id=? AND user_id=? AND model=?",
            (chat_id, user_id, model),
        ).fetchone()
    return row["interaction_id"] if row else ""


def set_ctx(chat_id: int, user_id: int, iid: str, model: str):
    with db() as conn:
        conn.execute(
            "INSERT INTO contexts(chat_id,user_id,interaction_id,model) VALUES(?,?,?,?) "
            "ON CONFLICT(chat_id,user_id) DO UPDATE SET "
            "interaction_id=excluded.interaction_id, model=excluded.model",
            (chat_id, user_id, iid, model),
        )


def clear_ctx(chat_id: int, user_id: int):
    """Сброс памяти в чате: и цепочка Gemini, и локальное окно реплик (+ кэш фото)."""
    with db() as conn:
        conn.execute("DELETE FROM contexts WHERE chat_id=? AND user_id=?", (chat_id, user_id))
        conn.execute("DELETE FROM local_history WHERE chat_id=? AND user_id=?",
                     (chat_id, user_id))
        conn.execute("DELETE FROM local_summary WHERE chat_id=? AND user_id=?",
                     (chat_id, user_id))
        _hist_prune_media(conn, chat_id, user_id)


def local_summary_get(chat_id: int, user_id: int) -> str:
    """Конспект прошлой беседы после /compact (пусто, если не сжимали)."""
    with db() as conn:
        row = conn.execute("SELECT summary FROM local_summary WHERE chat_id=? AND user_id=?",
                           (chat_id, user_id)).fetchone()
    return (row["summary"] or "").strip() if row else ""


def local_summary_set(chat_id: int, user_id: int, summary: str):
    with db() as conn:
        conn.execute(
            "INSERT INTO local_summary(chat_id,user_id,summary,updated) VALUES(?,?,?,?) "
            "ON CONFLICT(chat_id,user_id) DO UPDATE SET summary=excluded.summary, "
            "updated=excluded.updated",
            (chat_id, user_id, (summary or "").strip(), time.time()))


COMPACT_PROMPT = (
    "Сожми этот диалог в короткий структурированный конспект на русском: ключевые факты, "
    "имена, числа, принятые решения, незакрытые вопросы. Не отвечай на вопросы из диалога "
    "— только конспект, без пояснений.\n\nДиалог:\n"
)


def compact_history(chat_id: int, user: dict, user_id: int) -> tuple:
    """/compact: суммаризировать окно истории в конспект и очистить окно.

    Возвращает (ok, text). Конспект потом инжектится system-сообщением в ask_local,
    так что модель помнит суть, но окно реплик снова короткое. Только для локалок:
    память Gemini живёт на серверах Google, бот её переписать не может.
    """
    be = backend_for(user)
    if be not in LOCAL_BACKENDS:
        return False, ("память Gemini хранится у Google — бот её не сжимает. "
                       "Сброс: /clear")
    rows = local_history_get(chat_id, user_id)
    prev_summary = (local_summary_get(chat_id, user_id) or "").strip()
    lines = [
        f"{'Юзер' if role == 'user' else 'Бот'}: {text}"
        for role, text, _ in rows if (text or "").strip()
    ]
    if not lines:
        return False, "история пуста — сжимать нечего"
    parts_tr = []
    if prev_summary:
        parts_tr.append(f"Предыдущий конспект:\n{prev_summary}\n")
    parts_tr.extend(lines)
    transcript = "\n".join(parts_tr)
    # саммаризация тем же бэкендом, но с ctx=0: иначе конспект попал бы сам в себя
    summary, _ = ask_local(be, [{"type": "text",
                                 "text": COMPACT_PROMPT + transcript[:24_000]}],
                           dict(user, ctx=0), chat_id)
    summary = (summary or "").strip()
    if not summary:
        return False, "модель вернула пустой конспект — история не тронута"
    local_summary_set(chat_id, user_id, summary)
    with db() as conn:
        conn.execute("DELETE FROM local_history WHERE chat_id=? AND user_id=?",
                     (chat_id, user_id))
        _hist_prune_media(conn, chat_id, user_id)
    return True, (f"История сжата в конспект ({len(summary)} зн., было {len(rows)} реплик). "
                  "Дальше модель опирается на него; /clear — сбросить и конспект.")


# ---------- память диалога для локальных бэкендов (LM Studio / koboldcpp) ----------

def _hist_prune_media(conn, chat_id: int, user_id: int):
    """Удаляет из кэша файлы, на которые больше ни одна строка истории не ссылается."""
    keep = {os.path.basename(r["media"]) for r in conn.execute(
        "SELECT media FROM local_history WHERE chat_id=? AND user_id=?",
        (chat_id, user_id)).fetchall() if r["media"]}
    prefix = f"{chat_id}-{user_id}-"
    try:
        names = os.listdir(MEDIA_CACHE_DIR)
    except OSError:
        return
    for name in names:
        if name.startswith(prefix) and name not in keep:
            try:
                os.remove(os.path.join(MEDIA_CACHE_DIR, name))
            except OSError:
                logger.debug("cache remove failed: %s", name, exc_info=True)


def local_history_add(chat_id: int, user_id: int, role: str, text: str, media: str = "",
                      max_chars: int = None, max_turns: int = None):
    """Пишет реплику в окно и тут же режет его: последние max_turns и не больше
    max_chars символов (по умолчанию LOCAL_CTX_*). Отрезанное чистим и на диске,
    чтобы кэш не рос вечно."""
    text = (text or "").strip()
    if not text and not media:
        return
    max_chars = LOCAL_CTX_CHARS if max_chars is None else max_chars
    max_turns = LOCAL_CTX_TURNS if max_turns is None else max_turns
    with db() as conn:
        conn.execute(
            "INSERT INTO local_history(chat_id,user_id,role,text,media,created) "
            "VALUES(?,?,?,?,?,?)",
            (chat_id, user_id, role, text, media, time.time()),
        )
        rows = conn.execute(
            "SELECT id, length(text) AS n FROM local_history "
            "WHERE chat_id=? AND user_id=? ORDER BY id DESC", (chat_id, user_id)).fetchall()
        keep, total = set(), 0
        for r in rows[:max_turns]:
            keep.add(r["id"])
            total += r["n"] or 0
            if total > max_chars:
                break
        drop = [r["id"] for r in rows if r["id"] not in keep]
        if drop:
            conn.executemany("DELETE FROM local_history WHERE id=?", [(i,) for i in drop])
            _hist_prune_media(conn, chat_id, user_id)


def local_history_get(chat_id: int, user_id: int) -> list:
    """Окно истории от старых реплик к свежим: [(role, text, media_path)]."""
    with db() as conn:
        rows = conn.execute(
            "SELECT role, text, media FROM local_history WHERE chat_id=? AND user_id=? "
            "ORDER BY id", (chat_id, user_id)).fetchall()
    return [(r["role"], r["text"], r["media"] or "") for r in rows]


def cache_image(chat_id: int, user_id: int, raw: bytes, mime: str) -> str:
    """Кладёт байты фото в media_cache и отдаёт путь — ссылка на КОНКРЕТНОЕ фото.

    Имя по sha1: та же картинка второй раз не пишется, а «что за фото было в том
    сообщении» модель (и юзер) определяют по имени файла.
    """
    sub = (mime or "image/jpeg").split("/")[-1].lower().replace("jpeg", "jpg")
    name = f"{chat_id}-{user_id}-{hashlib.sha1(raw).hexdigest()[:10]}.{sub}"
    path = os.path.join(MEDIA_CACHE_DIR, name)
    if not os.path.exists(path):
        os.makedirs(MEDIA_CACHE_DIR, exist_ok=True)
        with open(path, "wb") as f:
            f.write(raw)
    return path


def media_data_uri(path: str) -> str:
    sub = "jpeg" if path.endswith(".jpg") else path.rsplit(".", 1)[-1].lower()
    with open(path, "rb") as f:
        return f"data:image/{sub};base64,{base64.b64encode(f.read()).decode()}"


def local_turn_media(chat_id: int, user_id: int, parts: list) -> tuple:
    """Готовит реплику к записи в окно: (текст для истории, путь к первому фото).

    Фото текущего запроса сохраняем в кэш, а в тексте оставляем имя файла — так
    в истории видно, какое именно фото имели в виду, без пересылки base64.
    """
    texts, first = [], ""
    for p in parts:
        if p.get("type") == "text":
            texts.append(p.get("text", ""))
        elif p.get("type") == "image":
            try:
                path = cache_image(chat_id, user_id, base64.b64decode(p.get("data", "")),
                                   p.get("mime_type", "image/jpeg"))
            except Exception as exc:
                logger.warning("media cache failed: %r", exc)
                texts.append("[фото]")
                continue
            texts.append(f"[фото: {os.path.basename(path)}]")
            first = first or path
    return "\n".join(t for t in texts if t), first


# ---------- gemini ----------

def api_key_for(user: dict) -> str:
    # Ключ строго свой у каждого юзера (из базы), общих ключей из env больше нет.
    return (user.get("api_key") or "").strip()


def system_instruction_for(user: dict) -> str:
    active = (user.get("active_prompt") or "").strip()
    if active:
        prompts = list_prompts(user["user_id"])
        if active in prompts:
            return prompts[active]
    return (user.get("prompt") or "").strip()


def normalize_model(name: str) -> str:
    """«3.7» → «gemini-3.7-flash», «3.8-flash» → «gemini-3.8-flash»; полные имена как есть."""
    n = (name or "").strip()
    if not n or n.lower().startswith("gemini") or n.startswith("models/"):
        return n
    if _MODEL_BARE.match(n):
        if "-" not in n:
            n += "-flash"
        return "gemini-" + n
    return n


def is_transient_msg(msg: str) -> bool:
    blob = (msg or "").lower()
    return any(w in blob for w in TRANSIENT_WORDS)


def model_for(user: dict) -> str:
    return normalize_model(user.get("model") or "") or DEFAULT_MODEL


def think_for(user: dict) -> str:
    lvl = (user.get("think") or "").strip().lower()
    return lvl if lvl in THINK_LEVELS else DEFAULT_THINK


def cfg_get(key: str, default=None):
    """Значение из config.json, иначе из env (KEY в верхнем регистре), иначе default."""
    if key in CONFIG and CONFIG[key] not in (None, ""):
        return CONFIG[key]
    env = os.environ.get(key.upper())
    return env if env not in (None, "") else default


def owner_id():
    v = cfg_get("owner_id")
    try:
        return int(v) if v not in (None, "") else None
    except (TypeError, ValueError):
        return None


def local_for_all() -> bool:
    return str(cfg_get("local_for_all", "")).lower() in ("1", "true", "yes", "on")


def backend_for(user: dict) -> str:
    be = (user.get("backend") or "gemini").strip().lower()
    return be if (be in LOCAL_BACKENDS or be == "gemini") else "gemini"


def backend_allowed(uid: int, be: str) -> bool:
    if be == "gemini":
        return True
    if be not in LOCAL_BACKENDS:
        return False
    own = owner_id()
    return local_for_all() or (own is not None and uid == own)


def local_url(backend: str) -> str:
    return (cfg_get(f"{backend}_url") or LOCAL_DEFAULT_URL.get(backend, "")).rstrip("/")


def local_model_id(backend: str) -> str:
    return cfg_get(f"{backend}_model") or "local-model"


def status_label(user: dict) -> str:
    """Что показываем в статусе «…думает»: имя модели Gemini или локальный бэкенд."""
    be = backend_for(user)
    if be == "gemini":
        return model_for(user)
    if be == "lmstudio":
        # конкретную модель знает только сервер (что сейчас загружено) — в статусе
        # пишем нейтрально, точное имя придёт в строке ответа из data['model']
        return LOCAL_BACKENDS["lmstudio"]
    return cfg_get(f"{be}_model") or LOCAL_BACKENDS[be]


def extract_text(data: dict) -> str:
    chunks = []
    for step in data.get("steps", []) or []:
        if step.get("type") != "model_output":
            continue
        for block in step.get("content", []) or []:
            if block.get("type") == "text" and block.get("text"):
                chunks.append(block["text"])
    return "\n".join(chunks).strip()


def _as_dict(data) -> dict:
    """Google изредка отдаёт JSON-массив вместо объекта — .get на нём валит бота."""
    return data if isinstance(data, dict) else {}


def _poll_interaction(key: str, iid: str, status: str, data: dict, timeout: int) -> dict:
    waited = 0
    while status in ("in_progress", "queued") and iid and waited < timeout:
        time.sleep(3 if timeout > 60 else 2)
        waited += 3 if timeout > 60 else 2
        r = requests.get(f"{API_BASE}/interactions/{iid}",
                         headers={"x-goog-api-key": key}, timeout=REQUEST_TIMEOUT)
        try:
            body = _as_dict(r.json())
        except ValueError:
            body = {}
        if r.status_code != 200:
            kind, msg = classify_error(r.status_code, body)
            if kind == "transient":
                msg += "\n\n⚠️ Модель перегружена/лимит — попробуй позже или смени: /model <имя>."
            err = GeminiError(msg)
            err.kind = kind
            raise err
        if not body:
            continue
        data = body
        status = data.get("status", status)
    return data


def classify_error(status_code: int, data: dict) -> tuple:
    """(kind, message): kind = 'invalid_key' | 'transient' | 'other'.

    'transient' (429/500/503/504, high demand, quota) = авторизация прошла, ключ
    валиден, просто модель перегружена/лимит. 'invalid_key' — ключ реально плохой.
    """
    err = _as_dict(_as_dict(data).get("error"))
    message = err.get("message") or f"HTTP {status_code}"
    status = str(err.get("status") or "").upper()
    blob = f"{message} {status}".lower()
    if (status_code in (401, 403)
            or "api key not valid" in blob or "api_key_invalid" in blob
            or "invalid api key" in blob or "key not valid" in blob
            or "permission_denied" in blob):
        return "invalid_key", message
    if status_code in (429, 500, 503, 504) or is_transient_msg(blob):
        return "transient", message
    return "other", message


def _check_status(data: dict) -> str:
    """Возвращает текст ответа или кидает GeminiError по статусу interaction."""
    data = _as_dict(data)
    status = data.get("status", "")
    if status == "failed":
        errors = data.get("errors") or []
        msg = (errors[0].get("message") if errors and isinstance(errors[0], dict) else "") \
            or "запрос не удался"
        if is_transient_msg(msg):
            msg += "\n\n⚠️ Модель перегружена/лимит — попробуй позже или смени: /model <имя>."
        raise GeminiError(msg)
    text = extract_text(data)
    if not text:
        raise GeminiError("Gemini вернул пустой ответ (возможно, сработал фильтр)")
    return text


def test_key(key: str, model: str = "") -> tuple:
    """Мини-запрос для проверки ключа. Возвращает (kind, detail):
    'ok' (detail — ответ модели) | 'transient' | 'invalid_key' | 'other' | 'network'.
    Один запрос — не жжёт квоту ретраями.
    """
    model = normalize_model(model) or DEFAULT_MODEL
    body = {
        "model": model,
        "input": "Ответь одним словом: OK",
        "store": False,
        "generation_config": {"max_output_tokens": 8},
    }
    try:
        resp = requests.post(f"{API_BASE}/interactions", json=body,
                             headers={"x-goog-api-key": key, "Content-Type": "application/json"},
                             timeout=REQUEST_TIMEOUT)
    except requests.RequestException as exc:
        return "network", f"{type(exc).__name__}: {exc}"
    try:
        data = resp.json()
    except ValueError:
        data = {}
    data = _as_dict(data)
    if resp.status_code != 200:
        return classify_error(resp.status_code, data)
    try:
        data = _poll_interaction(key, data.get("id", ""), data.get("status", ""), data, TEST_POLL_TIMEOUT)
    except requests.RequestException as exc:
        return "network", f"{type(exc).__name__}: {exc}"
    except GeminiError as exc:
        msg = str(exc)
        kind = getattr(exc, "kind", "") or ("transient" if is_transient_msg(msg) else "other")
        return kind, msg
    if data.get("status", "") == "failed":
        errors = data.get("errors") or []
        msg = (errors[0].get("message") if errors and isinstance(errors[0], dict) else "") \
            or "запрос не удался"
        return ("transient" if is_transient_msg(msg) else "other"), msg
    return "ok", (extract_text(data) or "(ключ сработал, но ответ пустой)")


def looks_like_key(text: str) -> bool:
    t = (text or "").strip()
    return 15 <= len(t) <= 200 and not any(c.isspace() for c in t)


def _think_rejected(msg: str) -> bool:
    return "thinking level is not supported" in (msg or "").lower()


def _gemini_request(key: str, headers: dict, body: dict, model: str,
                    ctx_on: bool, chat_id: int, user_id: int, dbg: dict = None) -> str:
    """Один полный цикл: POST /interactions (ретрай на перегруз) + опрос + контекст.
    dbg (если передан) наполняется таймингами и фактами для /debug."""
    t0 = time.monotonic()
    data = None
    resp = None
    for attempt in (1, 2):
        resp = requests.post(f"{API_BASE}/interactions", json=body, headers=headers,
                             timeout=REQUEST_TIMEOUT)
        try:
            data = resp.json()
        except ValueError:
            data = {}
        data = _as_dict(data)
        if resp.status_code in (429, 500, 503, 504) and attempt == 1:
            try:
                wait = min(max(int(resp.headers.get("Retry-After", "5")), 1), 30)
            except ValueError:
                wait = 5
            logger.warning("%s, retry in %ss", resp.status_code, wait)
            time.sleep(wait)
            continue
        break
    t_post = time.monotonic() - t0

    if resp is None or resp.status_code != 200:
        code = resp.status_code if resp is not None else 0
        kind, err = classify_error(code, data or {})
        if kind == "invalid_key":
            err += (f"\n\n🔑 Gemini отклонил API-ключ (HTTP {code}): невалиден или истёк. "
                    f"Замени: пришли новый сообщением или /key <ключ>.")
        if dbg is not None:
            # тело пишем, только когда JSON не распарсился: иначе и так видно err
            snip = f" | тело: {resp.text[:200]}" if (resp is not None and not data) else ""
            dbg["attempts"].append(f"HTTP {code} за {t_post:.1f}с → {err[:200]}{snip}")
        if resp is not None and not data:
            logger.warning("gemini HTTP %s, тело не JSON: %.200s", code, resp.text)
        if kind == "transient":
            err += "\n\n⚠️ Модель перегружена/лимит — попробуй позже или смени: /model <имя>."
        raise GeminiError(err)

    iid = data.get("id", "")
    status0 = data.get("status", "")
    try:
        data = _poll_interaction(key, iid, status0, data, POLL_TIMEOUT)
    except requests.RequestException as exc:
        raise GeminiError(f"сетевая ошибка при опросе Gemini: {type(exc).__name__}: {exc}")
    text = _check_status(data)
    if dbg is not None:
        usage = data.get("usage") or data.get("usage_metadata") or {}
        dbg["attempts"].append(
            f"HTTP 200 за {t_post:.1f}с (id={iid or '-'}, статус сразу: {status0 or '-'})\n"
            f"опрос до «{data.get('status', '?')}»: {time.monotonic() - t0 - t_post:.1f}с\n"
            f"ответ: {len(text)} симв"
            + (f", токены: {json.dumps(usage, ensure_ascii=False)}" if usage else ""))
    if ctx_on and iid:
        set_ctx(chat_id, user_id, iid, model)
    return text


def _describe_body(body: dict) -> str:
    """Человеческий дамп запроса для /debug: без ключей, текст обрезан."""
    inp = []
    for p in body.get("input") or []:
        t = p.get("type")
        if t == "text":
            s = p.get("text", "")
            inp.append(f"text[{len(s)}]:{s[:80]!r}")
        else:
            inp.append(f"{t}[{len(p.get('data', '')) // 1024}КБ base64]")
    gen = body.get("generation_config") or {}
    return (f"model={body.get('model')} thinking={gen.get('thinking_level', 'НЕТ')}\n"
            f"store={body.get('store')} prev={body.get('previous_interaction_id') or 'НЕТ'} "
            f"sys_instr={len(body.get('system_instruction') or '')} симв\n"
            f"input: {'; '.join(inp) or 'пусто'}")


def ask_gemini(parts: list, user: dict, chat_id: int) -> str:
    key = api_key_for(user)
    if not key:
        raise GeminiError("API-ключ не задан: пришли его сообщением или /key <ключ>")

    headers = {"x-goog-api-key": key, "Content-Type": "application/json"}
    model = model_for(user)
    body = {"model": model, "input": parts}
    # thinking_level понимают только Gemini 3; gemma и компания отвечают ошибкой —
    # для известных неподдерживающих моделей уровень не шлём сразу
    if model.lower() not in THINK_UNSUPPORTED:
        body["generation_config"] = {"thinking_level": think_for(user)}
    si = system_instruction_for(user)
    if si:
        body["system_instruction"] = si
    ctx_on = bool(user.get("ctx"))
    body["store"] = ctx_on  # без контекста запрос не сохраняется у Google
    if ctx_on:
        prev = get_ctx(chat_id, user["user_id"], model)
        if prev:
            body["previous_interaction_id"] = prev

    dbg = {"req": _describe_body(body), "attempts": []} if user.get("debug") else None
    t0 = time.monotonic()
    while True:
        try:
            text = _gemini_request(key, headers, body, model, ctx_on,
                                   chat_id, user["user_id"], dbg)
            break
        except GeminiError as exc:
            msg = str(exc).lower()
            # каждый ретрай чем-то жертвует и больше не повторится: уровни и чужой
            # interaction_id удаляются из body, поэтому цикл конечен
            if _think_rejected(msg) and "generation_config" in body:
                THINK_UNSUPPORTED.add(model.lower())
                del body["generation_config"]
                logger.warning("%s: thinking_level не поддерживается — повторяю без него", model)
                continue
            if "invalid argument" in msg and "previous_interaction_id" in body:
                # цепочка от другой модели или истекла — начинаем заново
                body.pop("previous_interaction_id")
                logger.warning("%s: previous_interaction_id отброшен (invalid argument)", model)
                continue
            if dbg is not None:
                dbg["attempts"].append(f"ИТОГ: ошибка через {time.monotonic() - t0:.1f}с")
                text = _render_debug(dbg)
                raise GeminiError(f"{exc}\n\n{text}")
            raise
    if dbg is not None:
        dbg["attempts"].append(f"ИТОГ: {time.monotonic() - t0:.1f}с")
        block = _render_debug(dbg)
        # сначала урезаем ответ, чтобы дамп гарантированно влез в сообщение
        text = fit(text, max(500, ANSWER_LIMIT - len(block) - 100)) + "\n\n" + block
    return text


def _render_debug(dbg: dict) -> str:
    lines = ["🐞 debug (gemini)", "─ запрос ─", dbg["req"], "─ попытки ─"]
    lines += [f"• {a}" for a in dbg["attempts"]]
    return "\n".join(lines)


# ---------- локальные бэкенды (LM Studio / koboldcpp, OpenAI-совместимые) ----------

def gemini_parts_to_openai(parts: list) -> tuple:
    """Gemini content-блоки → OpenAI 'content'. Возвращает (content, error).

    Локальные серверы понимают текст и (LM Studio с vision-моделью) картинки как
    data-URI. Аудио/видео/документы не поддерживаются — возвращаем понятную ошибку.
    """
    content = []
    for p in parts:
        t = p.get("type")
        if t == "text":
            content.append({"type": "text", "text": p.get("text", "")})
        elif t == "image":
            mime = p.get("mime_type", "image/jpeg")
            content.append({"type": "image_url",
                            "image_url": {"url": f"data:{mime};base64,{p.get('data', '')}"}})
        else:
            return None, f"локальный бэкенд не поддерживает тип «{t}» (только текст и фото)"
    return content, None


def _local_chat_blocking(backend: str, resp) -> tuple:
    """Разбор обычного (не-стрим) ответа /chat/completions → (text, model_label)."""
    try:
        data = resp.json()
    except ValueError:
        raise GeminiError(f"{backend}: ответ не JSON")
    choices = data.get("choices") or []
    text = ""
    if choices:
        text = ((choices[0].get("message") or {}).get("content") or "").strip()
    if not text:
        raise GeminiError(f"{backend} вернул пустой ответ")
    return text, data.get("model")


def _local_chat_stream(backend: str, resp, on_stage) -> tuple:
    """Разбор SSE-стрима → (text, model_label).

    Первый содержательный кусок = модель начала генерацию (префилл/обработка промпта
    позади) — сигнал on_stage("generating", 0). Дальше счётчик каждые несколько кусков.
    Если сервер проигнорировал stream и отдал единый JSON — подбираем его из строк
    без префикса «data:» как фолбэк.
    """
    pieces, raw_fallback = [], []
    model_label, n, started = "", 0, False
    for line in resp.iter_lines():
        if not line:
            continue
        if isinstance(line, bytes):
            line = line.decode("utf-8", "replace")
        line = line.strip()
        if not line.startswith("data:"):
            raw_fallback.append(line)
            continue
        payload = line[5:].strip()
        if payload == "[DONE]":
            break
        try:
            chunk = json.loads(payload)
        except ValueError:
            continue
        if not model_label and chunk.get("model"):
            model_label = chunk["model"]
        choices = chunk.get("choices") or []
        if not choices:
            continue
        piece = (choices[0].get("delta") or {}).get("content")
        if piece:
            if not started:
                started = True
                if on_stage:
                    on_stage("generating", 0)
            pieces.append(piece)
            n += 1
            if on_stage and n % 8 == 0:
                on_stage("generating", n)
    text = "".join(pieces).strip()
    if not text and raw_fallback:
        try:
            data = json.loads("".join(raw_fallback))
        except ValueError:
            data = {}
        choices = data.get("choices") or []
        if choices:
            text = ((choices[0].get("message") or {}).get("content") or "").strip()
        model_label = model_label or data.get("model")
    if not text:
        raise GeminiError(f"{backend} вернул пустой ответ")
    return text, model_label


def ask_local(backend: str, parts: list, user: dict, chat_id: int, on_stage=None) -> tuple:
    """Запрос к LM Studio / koboldcpp. Возвращает (text, label).

    on_stage(stage, tokens) — необязательный колбэк статусов: сейчас единственная
    стадия "generating" (первый токен + счётчик). Стримим по умолчанию, чтобы её
    вообще было видно; отключается local_stream=false в config.json.
    """
    url = local_url(backend)
    if not url:
        raise GeminiError(f"не задан адрес {backend} (поле {backend}_url в config.json)")
    content, err = gemini_parts_to_openai(parts)
    if err:
        raise GeminiError(err)
    model_meta = None
    if backend == "lmstudio":
        # целимся в реально загруженную модель, иначе LM Studio авто-загрузит
        # дефолтную из конфига и словит OOM
        model_id, model_meta, merr = lmstudio_chat_model(cfg_get("lmstudio_model") or "")
        if merr:
            raise GeminiError(merr)
    else:
        model_id = local_model_id(backend)
    messages = []
    si = system_instruction_for(user)
    if si:
        messages.append({"role": "system", "content": si})
    ctx_on = bool(user.get("ctx"))
    uid = user.get("user_id") or 0
    turn_text, turn_media = ("", "")
    budget = (LOCAL_CTX_CHARS, LOCAL_CTX_TURNS)
    if ctx_on:
        summary = local_summary_get(chat_id, uid)
        if summary:
            # конспект от /compact идёт вторым system — до скользящего окна реплик
            messages.append({"role": "system",
                             "content": f"Конспект предыдущей беседы:\n{summary}"})
        turn_text, turn_media = local_turn_media(chat_id, uid, parts)
        rows = local_history_get(chat_id, uid)
        # фото пересылаем только у самых СВЕЖИХ реплик: base64 съедает маленькое
        # локальное окно, а не-vision модель на картинке вообще падает
        pics = [i for i, (role, _, path) in enumerate(rows)
                if role == "user" and path and os.path.exists(path)]
        keep = set(pics[-LOCAL_CTX_IMAGES:])
        for i, (role, prev_text, prev_media) in enumerate(rows):
            entry = {"role": role, "content": prev_text}
            if i in keep:
                entry["content"] = [
                    {"type": "image_url", "image_url": {"url": media_data_uri(prev_media)}},
                    {"type": "text", "text": prev_text},
                ]
            messages.append(entry)
        budget = history_budget(backend, model_id, model_meta=model_meta)
    messages.append({"role": "user", "content": content})

    stream = cfg_get("local_stream")
    stream = True if stream is None else bool(stream)
    body = {"model": model_id, "messages": messages, "stream": stream}
    try:
        resp = requests.post(f"{url}/chat/completions", json=body,
                             timeout=LOCAL_TIMEOUT, stream=stream)
    except requests.RequestException as exc:
        raise GeminiError(
            f"не достучаться до {LOCAL_BACKENDS.get(backend, backend)} ({url}): "
            f"{type(exc).__name__}: {exc}\nСервер запущен и адрес верный?")
    with resp:
        if resp.status_code != 200:
            raise GeminiError(f"{backend} вернул HTTP {resp.status_code}: {(resp.text or '')[:300]}")
        if stream:
            text, used = _local_chat_stream(backend, resp, on_stage)
        else:
            text, used = _local_chat_blocking(backend, resp)
    if ctx_on:
        local_history_add(chat_id, uid, "user", turn_text, turn_media, budget[0], budget[1])
        local_history_add(chat_id, uid, "assistant", text[:LOCAL_CTX_ANSWER], "",
                          budget[0], budget[1])
    return text, (used or status_label(user))


def dispatch_ask(parts: list, user: dict, chat_id: int, on_stage=None) -> tuple:
    """Единая точка: (answer_text, model_label). Выбирает Gemini или локальный бэкенд."""
    be = backend_for(user)
    if be in LOCAL_BACKENDS:
        return ask_local(be, parts, user, chat_id, on_stage=on_stage)
    return ask_gemini(parts, user, chat_id), model_for(user)


# ---------- управление моделями LM Studio (только владелец бота) ----------
# Чат идёт по OpenAI-совместимому адресу {host}/v1, а управление — по корню хоста
# в /api/v0/* и /api/v1/*. Поэтому host root = local_url('lmstudio') без «/v1».

LMS_LIST_TIMEOUT = (10, 30)   # listing быстрый; load/unload — LOCAL_TIMEOUT


def is_owner(uid) -> bool:
    own = owner_id()
    return own is not None and uid == own


def lms_mgmt_base() -> str:
    """Корень хоста LM Studio для management-API (chat base без хвоста «/v1»)."""
    base = local_url("lmstudio")
    if base.endswith("/v1"):
        base = base[:-3]
    return base.rstrip("/")


def set_cfg(key: str, value):
    """Меняет значение в памяти (CONFIG) и сохраняет в config.json."""
    CONFIG[key] = value
    try:
        cfg = load_config()
        cfg[key] = value
        save_config(cfg)
    except Exception:
        logger.exception("failed to persist config key %s", key)


def lms_list_models() -> list:
    """GET /api/v0/models → [{id,type,state,...}]. Кидает GeminiError при сбое."""
    base = lms_mgmt_base()
    if not base:
        raise GeminiError("не задан адрес lmstudio (поле lmstudio_url в config.json)")
    try:
        resp = requests.get(f"{base}/api/v0/models", timeout=LMS_LIST_TIMEOUT)
    except requests.RequestException as exc:
        raise GeminiError(
            f"не достучаться до LM Studio ({base}): {type(exc).__name__}: {exc}\n"
            f"Сервер запущен и адрес верный?")
    if resp.status_code != 200:
        raise GeminiError(f"LM Studio вернул HTTP {resp.status_code}: {(resp.text or '')[:200]}")
    try:
        data = resp.json()
    except ValueError:
        raise GeminiError("LM Studio: ответ не JSON")
    return data.get("data") or []


def lms_ref_to_key(ref: str) -> str:
    """«3» → id ТРЕТЬЕЙ модели из списка /lmsmodels — длинные id руками не пишутся.

    Порядок берём ровно как его отдаёт LM Studio (тот же список, что и в /lmsmodels),
    иначе номера разъедутся. Полный id проходит как есть, поэтому старые команды
    не ломаются.
    """
    ref = (ref or "").strip()
    if not ref.isdigit():
        return ref
    models = lms_list_models()
    idx = int(ref)
    if not 1 <= idx <= len(models):
        raise GeminiError(f"в списке всего {len(models)} — под №{ref} никого нет, "
                          f"свежий список: /lmsmodels")
    key = models[idx - 1].get("id") or ""
    if not key:
        raise GeminiError(f"у модели №{ref} нет id — пришли полный id вручную")
    return key


def _lms_instance_id(key: str) -> str:
    """instance_id загруженной модели из /api/v1/models; при неудаче — сам ключ.

    У «дефолтных» инстансов instance_id совпадает с ключом модели, но если модель
    грузили с кастомным конфигом — id отличается, поэтому сначала пробуем уточнить.
    """
    base = lms_mgmt_base()
    try:
        resp = requests.get(f"{base}/api/v1/models", timeout=LMS_LIST_TIMEOUT)
        if resp.status_code == 200:
            for m in (resp.json() or {}).get("models") or []:
                if m.get("key") == key:
                    insts = m.get("loaded_instances") or []
                    if insts and insts[0].get("id"):
                        return insts[0]["id"]
    except Exception:
        logger.debug("instance_id lookup failed for %s", key, exc_info=True)
    return key


def lms_load(key: str) -> tuple:
    """POST /api/v1/models/load {model:key}. Возвращает (ok, message)."""
    base = lms_mgmt_base()
    if not base:
        return False, "не задан адрес lmstudio (поле lmstudio_url в config.json)"
    try:
        resp = requests.post(f"{base}/api/v1/models/load", json={"model": key},
                             timeout=LOCAL_TIMEOUT)
    except requests.RequestException as exc:
        return False, f"не достучаться до LM Studio ({base}): {type(exc).__name__}: {exc}"
    if resp.status_code != 200:
        return False, f"HTTP {resp.status_code}: {(resp.text or '')[:200]}"
    return True, "загружена в память"


def lms_unload(key: str) -> tuple:
    """POST /api/v1/models/unload {instance_id}. Возвращает (ok, message)."""
    base = lms_mgmt_base()
    if not base:
        return False, "не задан адрес lmstudio (поле lmstudio_url в config.json)"
    iid = _lms_instance_id(key)
    try:
        resp = requests.post(f"{base}/api/v1/models/unload", json={"instance_id": iid},
                             timeout=LOCAL_TIMEOUT)
    except requests.RequestException as exc:
        return False, f"не достучаться до LM Studio ({base}): {type(exc).__name__}: {exc}"
    if resp.status_code != 200:
        return False, f"HTTP {resp.status_code}: {(resp.text or '')[:200]}"
    return True, "выгружена из памяти"


def lmstudio_chat_model(prefer: str = "") -> tuple:
    """Какая модель СЕЙЧАС загружена в LM Studio и пригодна для чата.

    Возвращает (model_key, model_meta, error). LM Studio АВТОМАТИЧЕСКИ грузит модель, если в
    /v1/chat/completions попросить незагруженную, — отсюда OOM, когда бот слал дефолт
    из конфига вместо реально загруженной модели. Поэтому всегда целимся в уже
    загруженную (llm/vlm, не embeddings); если ничего не загружено — ошибка, а не
    молчаливая автозагрузка.
    """
    try:
        models = lms_list_models()
    except GeminiError:
        # не смогли спросить состояние — падаем на конфиг (прежнее поведение)
        return (prefer or local_model_id("lmstudio")), {}, None
    loaded = [m for m in models
              if m.get("state") == "loaded" and m.get("type") in ("llm", "vlm") and m.get("id")]
    if prefer:
        for m in loaded:
            if m.get("id") == prefer:
                return prefer, m, None
    if loaded:
        return loaded[0].get("id"), loaded[0], None
    return None, None, ("в LM Studio сейчас не загружено ни одной чат-модели — а автозагрузка "
                        "может съесть всю память. Загрузи сам: <code>/lmsload &lt;номер&gt;</code> "
                        "(список: <code>/lmsmodels</code>) или кнопкой в LM Studio.")


def context_length_for(backend: str, model_id: str, model_meta: dict = None):
    """Длина контекста модели в токенах или None, если узнать не удалось.

    Приоритет: явный оверрайд в config.json ({backend}_context) → у LM Studio
    loadedContextLength реально загруженного инстанса (то, что юзер выставил в UI,
    например 32k), иначе maxContextLength. У koboldcpp без оверрайда — None.
    """
    override = cfg_get(f"{backend}_context")
    if override:
        try:
            return max(0, int(override))
        except (TypeError, ValueError):
            logger.warning("bad %s_context override: %r", backend, override)
    if backend == "lmstudio":
        if model_meta is not None:
            ctx = model_meta.get("loadedContextLength") or model_meta.get("maxContextLength")
            try:
                return int(ctx) if ctx else None
            except (ValueError, TypeError):
                return None
        try:
            for m in lms_list_models():
                if m.get("id") == model_id and m.get("state") == "loaded":
                    ctx = m.get("loadedContextLength") or m.get("maxContextLength")
                    if ctx:
                        return int(ctx)
        except (GeminiError, ValueError, TypeError):
            return None
    return None


def history_budget(backend: str, model_id: str, model_meta: dict = None) -> tuple:
    """(max_chars, max_turns) для окна истории под текущую модель.

    Если контекст неизвестен — прежние жёсткие LOCAL_CTX_*. Если известен, держим
    под историю CTX_HISTORY_FRACTION контекста (остальное — system, текущий запрос,
    ответ и запас), в символах через грубую оценку CHARS_PER_TOKEN.
    """
    ctx = context_length_for(backend, model_id, model_meta=model_meta)
    if not ctx:
        return LOCAL_CTX_CHARS, LOCAL_CTX_TURNS
    tokens = max(512, int(ctx * CTX_HISTORY_FRACTION))
    chars = min(LOCAL_CTX_CHARS_MAX, tokens * CHARS_PER_TOKEN)
    return chars, LOCAL_CTX_TURNS_MAX


# ---------- медиа ----------

def media_kind(msg) -> str:
    """Контент-тип сообщения в порядке специфики (photo раньше document и т.д.)."""
    if msg is None:
        return ""
    for attr, kind in (
        ("photo", "photo"), ("sticker", "sticker"), ("voice", "voice"),
        ("audio", "audio"), ("video_note", "video"), ("animation", "video"),
        ("video", "video"), ("document", "document"),
    ):
        if getattr(msg, attr, None):
            return kind
    return ""


def _file_meta(msg, kind: str) -> tuple:
    """(file_id, mime, name, size) по типу медиа."""
    if kind == "photo":
        p = msg.photo[-1]  # наибольший размер
        return p.file_id, "image/jpeg", "photo.jpg", getattr(p, "file_size", 0)
    if kind == "voice":
        v = msg.voice
        return v.file_id, "audio/ogg", "voice.ogg", getattr(v, "file_size", 0)
    if kind == "audio":
        a = msg.audio
        return a.file_id, a.mime_type or "audio/mpeg", a.file_name or "audio", getattr(a, "file_size", 0)
    if kind == "sticker":
        s = msg.sticker
        return s.file_id, s.mime_type or "image/webp", "sticker", getattr(s, "file_size", 0)
    if kind == "video":
        src = msg.video_note or msg.animation or msg.video
        mime = getattr(src, "mime_type", None) or "video/mp4"
        return src.file_id, mime, getattr(src, "file_name", None) or "video", getattr(src, "file_size", 0)
    d = msg.document
    return d.file_id, d.mime_type or "", d.file_name or "file", getattr(d, "file_size", 0)


def _download(bot, file_id) -> bytes:
    """Скачивает файл и всегда отдаёт bytes.

    pyTelegramBotAPI download_file возвращает bytes (не файл-объект), но в разных
    версиях бывает BytesIO — поэтому .read() только если он реально есть.
    """
    raw = bot.download_file(bot.get_file(file_id).file_path)
    return raw.read() if hasattr(raw, "read") else raw


def build_media_parts(bot, msg) -> tuple:
    """(parts, error). Скачивает медиа и собирает контент-блоки для input."""
    kind = media_kind(msg)
    if not kind:
        return [], None

    file_id, mime, name, size = _file_meta(msg, kind)
    if size and size > MAX_FILE:
        return [], "файл больше 20 МБ — не влезает ни в Bot API, ни в Gemini"

    if kind == "document":
        if mime in DOC_MIMES:
            pass  # pdf/csv уходят document-блоком
        elif mime in IMAGE_MIMES:
            kind = "photo"
        elif mime in AUDIO_MIMES:
            kind = "audio"
        elif mime in VIDEO_MIMES:
            kind = "video"
        else:
            ext = ("." + name.rsplit(".", 1)[1].lower()) if "." in name else ""
            if mime.startswith("text/") or ext in TEXT_DOC_EXTS:
                try:
                    raw = _download(bot, file_id)
                except Exception as exc:
                    logger.error("download failed: %r", exc)
                    return [], "не смог скачать файл"
                text = raw[: MAX_TEXT_DOC * 2].decode("utf-8", errors="replace")
                cut = "\n…(обрезано)" if len(text) > MAX_TEXT_DOC else ""
                return [{"type": "text",
                         "text": f"Содержимое файла {name}:\n{text[:MAX_TEXT_DOC]}{cut}"}], None
            return [], f"тип файла не поддерживается ({mime or 'неизвестно'})"

    if kind == "sticker" and mime not in IMAGE_MIMES:
        return [], "анимированные/видео-стикеры не поддерживаются (только статичные)"
    if kind == "photo" and mime not in IMAGE_MIMES:
        mime = "image/jpeg"
    if kind == "audio" and mime not in AUDIO_MIMES:
        mime = "audio/mpeg"
    if kind == "video" and mime not in VIDEO_MIMES:
        return [], "формат видео не поддерживается Gemini"

    try:
        data = _download(bot, file_id)
    except Exception as exc:
        logger.error("download failed: %r", exc)
        return [], "не смог скачать медиа (файл больше 20 МБ или недоступен)"
    if not data:
        return [], "медиа пустое"
    if len(data) > MAX_FILE:
        return [], "файл больше 20 МБ — Gemini такое инлайн не принимает"

    block_type = {"photo": "image", "sticker": "image", "voice": "audio",
                  "audio": "audio", "video": "video", "document": "document"}[kind]
    return [{"type": block_type, "data": base64.b64encode(data).decode(),
             "mime_type": mime}], None


def fit(text: str, limit: int = ANSWER_LIMIT) -> str:
    if len(text) <= limit:
        return text
    suffix = f"\n…(обрезано, всего {len(text)} симв.)"
    if limit <= len(suffix):
        return text[:max(0, limit)]
    return text[:limit - len(suffix)] + suffix


def split_answer(answer: str, limit: int) -> list:
    """Длинный ответ → список готовых HTML-кусков, каждый ≤ limit (Telegram не
    даёт отправить/отредактировать сообщение длиннее 4096). Режем сырой текст по
    границам абзацев/строк/слов и рендерим каждый кусок md_to_tg_html отдельно,
    поэтому вместо «…(обрезано)» юзер получает продолжение следующим сообщением."""
    rendered = md_to_tg_html(answer)
    if len(rendered) <= limit or len(answer) <= 1:
        return [rendered]
    mid = len(answer) // 2
    cut = max(answer.rfind("\n\n", 0, mid), answer.rfind("\n", 0, mid),
              answer.rfind(" ", 0, mid))
    if cut < 1:
        cut = mid
    return split_answer(answer[:cut], limit) + split_answer(answer[cut:].lstrip(), limit)


# ---------- бот ----------

def parse_command(text: str) -> tuple:
    """/cmd@BotName args -> ('cmd', 'args'); для не-команд ('', text)."""
    text = (text or "").strip()
    if not text.startswith("/"):
        return "", text
    parts = text.split(None, 1)
    head = parts[0]
    rest = parts[1] if len(parts) > 1 else ""
    cmd = head[1:].split("@")[0].lower()
    return cmd, rest.strip()


def is_stale(message) -> bool:
    """True, если сообщение прислали ДО запуска бота (оно накопилось оффлайн)."""
    d = getattr(message, "date", None)
    return bool(d) and d < START_TIME


def reply_kwargs(message) -> dict:
    """Ответ вешаем РЕПЛИЕМ на сообщение юзера — тогда цитата видна в TG и повторять
    запрос текстом в ответе не нужно.

    message_thread_id нужен в группах-форумах: ответ в тему без него не отправить,
    а обычная отправка (как было раньше) всё равно падала бы в «General».
    """
    mid = getattr(message, "message_id", None)
    if mid is None:
        return {}
    kw = {"reply_parameters": telebot.types.ReplyParameters(message_id=mid)}
    thread = getattr(message, "message_thread_id", None)
    if thread:
        kw["message_thread_id"] = thread
    return kw


HELP_TEXT = (
    "🤖 <b>Gemini Bot</b>\n\n"
    "Просто напиши текст, либо кинь фото/войс/видео/документ (можно с подписью-"
    "вопросом, можно отвечать сообщением на медиа).\n\n"
    "<b>Команды:</b>\n"
    "/key &lt;ключ&gt; — сменить свой Gemini API-ключ\n"
    "/prompt &lt;текст&gt; — системный промпт\n"
    "/save &lt;имя&gt; &lt;текст&gt; — именованный промпт\n"
    "/prompts — список промптов\n"
    "/use &lt;имя&gt;|default — активный промпт\n"
    "/del &lt;имя&gt; — удалить промпт\n"
    "/model [имя] — модель (сейчас по умолчанию <code>" + DEFAULT_MODEL + "</code>)\n"
    "/think [minimal|low|medium|high] — уровень раздумий (ниже = быстрее)\n"
    "/backend [gemini|lmstudio|koboldcpp] — облако Gemini или локальный сервер\n"
    "/chat [on|off] — память диалога\n"
    "/clear — сбросить память в этом чате\n"
    "/compact — сжать историю локальной модели в короткий конспект"
)

# Только для владельца бота (owner_id) — управление моделями LM Studio.
OWNER_HELP = (
    "\n\n<b>Управление LM Studio (только ты):</b>\n"
    "/lmsmodels — список скачанных моделей (какая в памяти / активная)\n"
    "/lmsload &lt;номер|id&gt; — загрузить модель в память\n"
    "/lmsunload &lt;номер|id&gt; — выгрузить модель\n"
    "/lmsuse &lt;номер|id&gt; — приоритетная модель (чат берёт ту, что ЗАГРУЖЕНА)\n"
    "Вместо длинного id можно просто номер из /lmsmodels.\n\n"
    "<b>Отладка (только ты):</b>\n"
    "/debug on|off — к ответам Gemini прикладывать дамп запроса и тайминги "
    "(что уходит в API, что приходит, сколько заняло)"
)


def ctx_note(user: dict) -> str:
    """Как именно у текущего бэкенда устроена память диалога (для /chat)."""
    if backend_for(user) in LOCAL_BACKENDS:
        return ("локальная модель stateless, поэтому окно реплик крутим сами: бюджет "
                "считаем из длины контекста модели (сколько влезет — держим), фото — из "
                f"папки media_cache, пересылаем только {LOCAL_CTX_IMAGES} самых свежих. "
                "Сжать историю в конспект: /compact, сброс: /clear")
    return ("Gemini помнит прошлые реплики сам (история хранится у Google). "
            "Сброс: /clear")


def create_bot(token: str) -> telebot.TeleBot:
    bot = telebot.TeleBot(token, threaded=True, parse_mode="HTML")

    def answer_error(message, text):
        try:
            bot.reply_to(message, f"❌ {esc(text)}")
        except Exception:
            logger.exception("failed to send error")

    # Пропущенные оффлайн-апдейты: одно уведомление на чат, без обработки запросов.
    restart_notified = set()
    restart_lock = threading.Lock()

    def notify_restart(message):
        chat_id = message.chat.id
        with restart_lock:
            if chat_id in restart_notified:
                return
            restart_notified.add(chat_id)
        try:
            bot.reply_to(message, RESTART_NOTICE)
        except Exception:
            logger.exception("failed to send restart notice")

    def try_save_key(message, key: str):
        """Валидирует ключ тест-запросом к Gemini и сохраняет на юзера.

        Ключ СОХРАНЯЕТСЯ даже если модель перегружена (503/429): это значит, что
        авторизация прошла и ключ валиден. Отклоняем только реально невалидный ключ
        (401/403/API key not valid) и когда до Gemini вовсе не достучаться (гео/прокси).
        """
        if not message.from_user:
            return
        uid = message.from_user.id
        model = model_for(get_user(uid))
        status = bot.reply_to(message, f"🔑 Проверяю ключ тест-запросом к Gemini (<code>{esc(model)}</code>)…")
        kind, detail = test_key(key, model)

        if kind == "invalid_key":
            logger.warning("invalid key for %s: %s", uid, detail)
            bot.edit_message_text(
                f"❌ <b>Ключ не принят:</b> {esc(detail)}\n\nПришли другой ключ "
                f"сообщением или через /key &lt;ключ&gt;.",
                message.chat.id, status.message_id)
            return

        if kind == "network":
            logger.warning("key check network error for %s: %s", uid, detail)
            bot.edit_message_text(
                f"❌ <b>Не достучаться до Gemini:</b> {esc(detail)}\n"
                f"Это проблема доступа, а не ключа. Включи VPN/прокси "
                f"(поле <code>proxy</code> в config.json) и пришли ключ ещё раз.",
                message.chat.id, status.message_id)
            return

        # ok / transient / other → авторизация прошла, ключ сохраняем
        set_user(uid, "api_key", key)
        if kind == "ok":
            bot.edit_message_text(
                f"✅ <b>Ключ сохранён и проверен!</b>\n"
                f"Тест-ответ Gemini: <i>{esc(str(detail)[:200])}</i>\n\n"
                f"Теперь просто напиши вопрос или кинь фото/войс. /help — команды.",
                message.chat.id, status.message_id)
        elif kind == "transient":
            bot.edit_message_text(
                f"✅ <b>Ключ сохранён</b> (авторизация прошла).\n"
                f"⚠️ Тест-ответ не получен: {esc(TRANSIENT_HINT)}.\n\n"
                f"Попробуй через минуту или смени модель: <code>/model 3.7</code>.\n"
                f"Детали: <i>{esc(str(detail)[:200])}</i>",
                message.chat.id, status.message_id)
        else:  # other
            bot.edit_message_text(
                f"✅ <b>Ключ сохранён</b> (авторизация прошла).\n"
                f"⚠️ Тест-запрос вернул: <i>{esc(str(detail)[:200])}</i>\n"
                f"Если модель задана криво — поправь: <code>/model &lt;имя&gt;</code>.",
                message.chat.id, status.message_id)

    def handle_lms(message, cmd, args):
        """Управление моделями LM Studio (только владелец). list/load/unload/use."""
        if cmd == "lmsmodels":
            try:
                models = lms_list_models()
            except GeminiError as exc:
                bot.reply_to(message, f"❌ {esc(exc)}")
                return
            if not models:
                bot.reply_to(message, "ℹ️ В LM Studio нет скачанных моделей.")
                return
            active = cfg_get("lmstudio_model") or ""
            lines = []
            for i, m in enumerate(models, 1):
                mid = m.get("id") or "?"
                typ = m.get("type") or ""
                loaded = (m.get("state") or "") == "loaded"
                mark = "➤" if mid == active else ("✅" if loaded else "•")
                tail = " — в памяти" if loaded else ""
                lines.append(f"{i}. {mark} <code>{esc(mid)}</code>"
                             + (f" <i>({esc(typ)})</i>" if typ else "") + tail)
            body = fit("\n".join(lines))
            bot.reply_to(
                message,
                "<b>Модели LM Studio:</b> (➤ активная, ✅ в памяти)\n" + body
                + "\n\nДальше можно просто номером — бот подставит полное имя сам: "
                  "<code>/lmsload 2</code>, <code>/lmsunload 2</code>, "
                  "<code>/lmsuse 2</code>.")
            return

        if cmd == "lmsuse":
            key = args.strip()
            if not key:
                cur = cfg_get("lmstudio_model") or "(не задана — используется local-model)"
                bot.reply_to(message, f"ℹ️ Активная модель LM Studio: <code>{esc(cur)}</code>\n"
                             "Сменить: /lmsuse &lt;номер или id&gt; (список: /lmsmodels)")
                return
            try:
                key = lms_ref_to_key(key)
            except GeminiError as exc:
                bot.reply_to(message, f"❌ {esc(exc)}")
                return
            set_cfg("lmstudio_model", key)
            bot.reply_to(message, f"✅ Приоритетная модель LM Studio: <code>{esc(key)}</code>.\n"
                         "Чат всегда использует ту модель, что сейчас ЗАГРУЖЕНА в LM Studio "
                         "(чтобы не авто-грузить лишнее и не словить OOM); эта — приоритет, "
                         "когда загружено несколько.\n"
                         "Загрузить: <code>/lmsload " + esc(key) + "</code>, "
                         "бэкенд: <code>/backend lmstudio</code>.")
            return

        # load / unload
        key = args.strip()
        if not key:
            bot.reply_to(message, f"ℹ️ /{cmd} &lt;номер или id модели&gt; (список: /lmsmodels)")
            return
        try:
            key = lms_ref_to_key(key)
        except GeminiError as exc:
            bot.reply_to(message, f"❌ {esc(exc)}")
            return
        verb_load = cmd == "lmsload"
        status = bot.reply_to(message,
                              f"⏳ <i>{'Загружаю' if verb_load else 'Выгружаю'} "
                              f"<code>{esc(key)}</code>…</i>")
        ok, detail = (lms_load(key) if verb_load else lms_unload(key))
        icon = "✅" if ok else "❌"
        bot.edit_message_text(f"{icon} <code>{esc(key)}</code>: {esc(detail)}",
                              message.chat.id, status.message_id)

    def handle_command(message, cmd, args):
        if not message.from_user:
            return
        uid = message.from_user.id
        user = get_user(uid)

        if cmd in ("start", "help"):
            help_text = HELP_TEXT + (OWNER_HELP if is_owner(uid) else "")
            if not api_key_for(user):
                bot.reply_to(message, help_text + "\n\n" + NO_KEY_TEXT)
            else:
                bot.reply_to(message, help_text)

        elif cmd == "key":
            if args and looks_like_key(args):
                try_save_key(message, args.strip())
            elif args:
                bot.reply_to(message, "❌ Это не похоже на ключ (без пробелов, 15+ символов).")
            else:
                has = bool(api_key_for(user))
                bot.reply_to(
                    message,
                    f"🔑 Свой ключ: {'привязан ✅' if has else 'НЕ привязан ❌'}\n"
                    f"Задать/сменить: /key &lt;ключ&gt; или просто отправь ключ сообщением.")

        elif cmd == "prompt":
            if args:
                set_user(uid, "prompt", args)
                set_user(uid, "active_prompt", "")
                bot.reply_to(message, "✅ Системный промпт сохранён и активирован.")
            else:
                cur = (user.get("prompt") or "").strip()
                bot.reply_to(message, f"ℹ️ Промпт:\n{esc(cur)}" if cur
                             else "ℹ️ Промпт пуст: /prompt &lt;текст&gt;")

        elif cmd == "save":
            parts = args.split(maxsplit=1)
            if len(parts) < 2 or not parts[1].strip():
                bot.reply_to(message, "ℹ️ /save &lt;имя&gt; &lt;текст&gt;")
                return
            name = parts[0].lower()
            save_prompt(uid, name, parts[1].strip())
            bot.reply_to(message, f"✅ Промпт <code>{esc(name)}</code> сохранён.")

        elif cmd == "prompts":
            prompts = list_prompts(uid)
            if not prompts:
                bot.reply_to(message, "ℹ️ Промптов нет. Добавить: /save &lt;имя&gt; &lt;текст&gt;")
                return
            active = (user.get("active_prompt") or "").strip()
            lines = [f"{'➤ ' if n == active else '• '}<code>{esc(n)}</code>" for n in sorted(prompts)]
            bot.reply_to(message, "<b>Промпты:</b>\n" + "\n".join(lines)
                         + "\n\n/use &lt;имя&gt; — активировать, /use default — глобальный.")

        elif cmd == "use":
            name = args.lower()
            if not name:
                active = (user.get("active_prompt") or "").strip()
                bot.reply_to(message, f"ℹ️ Активен: <code>{esc(active or 'default (глобальный)')}</code>")
            elif name in ("default", "global"):
                set_user(uid, "active_prompt", "")
                bot.reply_to(message, "✅ Активен глобальный промпт.")
            elif name in list_prompts(uid):
                set_user(uid, "active_prompt", name)
                bot.reply_to(message, f"✅ Активен промпт <code>{esc(name)}</code>.")
            else:
                bot.reply_to(message, f"❌ Промпта <code>{esc(name)}</code> нет: /prompts")

        elif cmd == "del":
            name = args.lower()
            if name and del_prompt(uid, name):
                bot.reply_to(message, f"🗑 Промпт <code>{esc(name)}</code> удалён.")
            else:
                bot.reply_to(message, "❌ Такого промпта нет: /prompts")

        elif cmd == "model":
            if args:
                norm = normalize_model(args)
                set_user(uid, "model", norm)
                bot.reply_to(message, f"✅ Модель: <code>{esc(norm)}</code>")
            else:
                bot.reply_to(message, f"ℹ️ Модель: <code>{esc(model_for(user))}</code>\n"
                             "Сменить: /model gemini-3.7-flash (или просто /model 3.7)")

        elif cmd == "think":
            lvl = args.lower()
            if not lvl:
                bot.reply_to(message, f"🧠 Уровень раздумий: <b>{think_for(user)}</b>\n"
                             "Сменить: /think minimal|low|medium|high\n"
                             "Чем ниже — тем быстрее ответ (high — максимум рассуждений, "
                             "по умолчанию у Gemini 3).\n"
                             "Модели без поддержки уровней (gemma и пр.) думают как хотят — "
                             "настройка на них просто не отправляется.")
            elif lvl not in THINK_LEVELS:
                bot.reply_to(message, "❌ Доступно: <code>minimal</code>, <code>low</code>, "
                             "<code>medium</code>, <code>high</code>.")
            else:
                set_user(uid, "think", lvl)
                bot.reply_to(message, f"🧠 Уровень раздумий: <b>{lvl}</b>.")

        elif cmd == "debug":
            if not is_owner(uid):
                bot.reply_to(message, "❌ Только владелец бота.")
                return
            arg = args.lower()
            if arg in ("on", "1", "вкл"):
                set_user(uid, "debug", 1)
                bot.reply_to(message, "🐞 Дебаг включён: к ответам Gemini буду прикладывать "
                             "дамп запроса и тайминги. Выключить: /debug off")
            elif arg in ("off", "0", "выкл"):
                set_user(uid, "debug", 0)
                bot.reply_to(message, "🐞 Дебаг выключен.")
            else:
                on = bool(user.get("debug"))
                bot.reply_to(message, f"🐞 Дебаг: <b>{'включён' if on else 'выключен'}</b>\n"
                             "Вкл/выкл: /debug on|off (только владелец). "
                             "Показывает, что уходит в Gemini API и что приходит обратно, "
                             "с таймингами.")

        elif cmd == "backend":
            cur = backend_for(user)
            be = args.lower()
            if not be:
                avail = ["gemini"] + [b for b in LOCAL_BACKENDS if backend_allowed(uid, b)]
                bot.reply_to(message, f"ℹ️ Бэкенд: <b>{esc(cur)}</b>\n"
                             f"Доступны тебе: {', '.join('<code>'+esc(a)+'</code>' for a in avail)}\n"
                             "Сменить: /backend gemini|lmstudio|koboldcpp")
            elif be not in LOCAL_BACKENDS and be != "gemini":
                bot.reply_to(message, "❌ Не знаю такого бэкенда. Есть: "
                             "<code>gemini</code>, <code>lmstudio</code>, <code>koboldcpp</code>.")
            elif not backend_allowed(uid, be):
                bot.reply_to(message, "❌ Локальные бэкенды сейчас отключены для всех "
                             "(владелец бота не включил <code>local_for_all</code>).")
            else:
                set_user(uid, "backend", be)
                if be == "gemini":
                    bot.reply_to(message, "✅ Бэкенд: <b>Gemini</b> (облако, нужен свой API-ключ).")
                else:
                    bot.reply_to(message, f"✅ Бэкенд: <b>{esc(LOCAL_BACKENDS[be])}</b> "
                                 f"(<code>{esc(local_url(be))}</code>). API-ключ Gemini не нужен.")

        elif cmd == "chat":
            state = args.lower()
            if state in ("on", "1", "enable"):
                set_user(uid, "ctx", 1)
                bot.reply_to(message, "🟢 Память диалога включена: " + ctx_note(user))
            elif state in ("off", "0", "disable"):
                set_user(uid, "ctx", 0)
                bot.reply_to(message, "🔴 Память выключена, каждый вопрос с чистого листа.")
            else:
                on = bool(user.get("ctx"))
                bot.reply_to(message, f"ℹ️ Память диалога: <b>{'вкл' if on else 'выкл'}</b>\n"
                             + (ctx_note(user) if on else "Каждый вопрос с чистого листа.")
                             + "\n/chat on|off, сброс — /clear")

        elif cmd == "clear":
            clear_ctx(message.chat.id, uid)
            bot.reply_to(message, "🧹 Память в этом чате сброшена.")

        elif cmd == "compact":
            if backend_for(user) not in LOCAL_BACKENDS:
                bot.reply_to(message, "ℹ️ Память Gemini живёт у Google — бот её не сжимает. "
                             "Сброс: /clear")
                return
            if not local_history_get(message.chat.id, uid):
                bot.reply_to(message, "ℹ️ История пуста — сжимать нечего.")
                return
            status = bot.reply_to(message, f"🗜️ Сжимаю историю ({esc(status_label(user))})…")
            try:
                ok, text = compact_history(message.chat.id, user, uid)
            except GeminiError as exc:
                ok, text = False, f"не удалось сжать: {exc}"
            bot.edit_message_text(f"{'✅' if ok else 'ℹ️'} {esc(text)}",
                                  message.chat.id, status.message_id)

        elif cmd in ("lmsmodels", "lmsload", "lmsunload", "lmsuse"):
            if not is_owner(uid):
                bot.reply_to(message, "❌ Управление моделями LM Studio — только для владельца бота.")
                return
            handle_lms(message, cmd, args)

        else:
            bot.reply_to(message, "Не знаю такой команды. /help")

    # --- альбомы (media_group): все фото вместе, ОДИН запрос вместо N ---
    albums = {}          # media_group_id -> [messages]
    album_timers = {}    # media_group_id -> threading.Timer
    recent_albums = {}   # media_group_id -> (timestamp, [media msgs]) для ответов на альбом
    album_lock = threading.Lock()
    ALBUM_WAIT = 1.2     # сколько ждём остальные фото альбома
    ALBUM_TTL = 180      # сколько храним альбом для возможных ответов на него

    def _cache_album(mgid, media_msgs):
        now = time.time()
        with album_lock:
            recent_albums[mgid] = (now, media_msgs)
            for k in [k for k, (ts, _) in recent_albums.items() if now - ts > ALBUM_TTL]:
                recent_albums.pop(k, None)
            if len(recent_albums) > 30:
                for k in sorted(recent_albums, key=lambda x: recent_albums[x][0])[:-30]:
                    recent_albums.pop(k, None)

    def _cached_album(mgid):
        if not mgid:
            return None
        with album_lock:
            item = recent_albums.get(mgid)
            if not item:
                return None
            ts, msgs = item
            if time.time() - ts > ALBUM_TTL:
                recent_albums.pop(mgid, None)
                return None
            return list(msgs)

    def default_group_query(media_msgs):
        kinds = [media_kind(m) for m in media_msgs]
        if len(media_msgs) > 1:
            if all(k in ("photo", "sticker") for k in kinds):
                return "Что изображено на этих фото? Опиши кратко."
            return "Опиши эти медиа кратко."
        k = kinds[0] if kinds else ""
        if k in ("photo", "sticker"):
            return DEFAULT_QUERY["photo"]
        if k == "video":
            return DEFAULT_QUERY["video"]
        if k in ("voice", "audio"):
            return DEFAULT_QUERY["audio"]
        if k == "document":
            return DEFAULT_QUERY["document"]
        return "Опиши это."

    def ask_and_reply(trigger, chat_id, media_msgs, query, reply_text, user, initial_status):
        """Статус реплаем на запрос юзера → качаем медиа → ОДИН вопрос → правим в ответ."""
        label = status_label(user)
        status_msg = bot.send_message(chat_id, initial_status, **reply_kwargs(trigger))
        shown = initial_status

        def set_status(text, **kw):
            nonlocal shown
            # на «такой же текст» Telegram отвечает 400 message is not modified,
            # а на чисто текстовом запросе стартовый статус и есть «обрабатываю запрос…»
            if text == shown:
                return
            bot.edit_message_text(text, chat_id, status_msg.message_id, **kw)
            shown = text

        parts = []
        for m in media_msgs:
            media_parts, err = build_media_parts(bot, m)
            if err:
                set_status(f"❌ {esc(err)}")
                return
            parts.extend(media_parts)
        if reply_text:
            parts.append({"type": "text", "text": f"Сообщение, на которое я отвечаю:\n{reply_text}"})
        parts.append({"type": "text", "text": query})
        # медиа закачано, запрос уходит в модель. На чисто текстовом запросе этот
        # статус уже показан стартовым сообщением — set_status его не продублирует.
        set_status(f"⏳ <i>{esc(label)}: обрабатываю запрос…</i>")

        last_edit = [0.0]

        def on_stage(stage, tokens=0):
            if stage != "generating":
                return
            now = time.time()
            # первый токен = модель начала отвечать (обработка промпта позади) —
            # показываем сразу; дальше счётчик не чаще раза в LOCAL_STREAM_INTERVAL,
            # иначе Телега порежет частые правки одного сообщения
            if tokens and now - last_edit[0] < LOCAL_STREAM_INTERVAL:
                return
            last_edit[0] = now
            suffix = f" ({tokens} ток.)" if tokens else "…"
            try:
                set_status(f"✍️ <i>{esc(label)} генерирует{suffix}</i>")
            except Exception:
                logger.debug("on_stage set_status failed", exc_info=True)

        try:
            answer, used = dispatch_ask(parts, user, chat_id, on_stage=on_stage)
        except GeminiError as exc:
            logger.error("api error: %s", exc)
            set_status(f"❌ {esc(exc)}")
            return
        except Exception as exc:
            logger.exception("unexpected error")
            set_status(f"❌ {esc(type(exc).__name__)} (см. логи)")
            return
        # Rich messages (Bot API 10.1+): сырой маркдаун модели → нативные таблицы,
        # заголовки, списки и формулы. Любой сбой → старый путь HTML + <pre>.
        if (RICH_OK and cfg_get("rich_answers", True)
                and len(answer) <= RICH_TEXT_LIMIT):
            md = f"🤖 **{used}**\n\n{answer}"
            try:
                sent = bot.send_rich_message(
                    chat_id,
                    telebot.types.InputRichMessage(markdown=md),
                    **reply_kwargs(trigger))
            except Exception as exc:
                logger.warning("rich-ответ не отправлен, фолбэк HTML: %s", exc)
            else:
                try:
                    bot.delete_message(chat_id, status_msg.message_id)
                except Exception:
                    pass
                return
        def _is_html_err(exc) -> bool:
            s = str(exc).lower()
            return ("can't parse" in s or "parse entities" in s
                    or "unsupported start tag" in s or "unexpected end tag" in s)

        header = f"🤖 <b>{esc(used)}</b>\n"
        pieces = split_answer(answer, TG_MSG_LIMIT - len(header) - 60)
        plain_mode = False
        try:
            set_status(header + pieces[0])
        except Exception as exc:
            if not _is_html_err(exc):
                raise
            logger.warning("HTML parse error, фолбэк plain-text: %s", exc)
            plain_header = f"🤖 {used}\n"
            chunk_lim = TG_MSG_LIMIT - len(plain_header) - 60
            pieces = [answer[i:i + chunk_lim] for i in range(0, len(answer), chunk_lim)] or [""]
            set_status(plain_header + pieces[0], parse_mode="")
            plain_mode = True
        # длинный ответ не режем, а досылаем продолжением цепочкой реплаев
        prev_id = status_msg.message_id
        thread = getattr(trigger, "message_thread_id", None)
        total = len(pieces)
        for i, extra in enumerate(pieces[1:], start=2):
            time.sleep(0.6)   # Телега режет слишком частые сообщения в один чат
            kw = {"reply_parameters": telebot.types.ReplyParameters(message_id=prev_id)}
            if thread:
                kw["message_thread_id"] = thread
            if plain_mode:
                sent = bot.send_message(
                    chat_id, f"↪️ продолжение {i}/{total}\n{extra}", parse_mode="", **kw)
            else:
                try:
                    sent = bot.send_message(
                        chat_id, f"↪️ <i>продолжение {i}/{total}</i>\n{extra}", **kw)
                except Exception as exc:
                    if not _is_html_err(exc):
                        raise
                    logger.warning("HTML parse error на части %s/%s, фолбэк plain-text: %s",
                                   i, total, exc)
                    sent = bot.send_message(
                        chat_id,
                        f"↪️ продолжение {i}/{total}\n{html.unescape(re.sub(r'<[^>]+>', '', extra))}",
                        parse_mode="", **kw)
            prev_id = sent.message_id

    def handle_group(msgs):
        first = msgs[0]
        chat_id = first.chat.id
        uid = first.from_user.id if first.from_user else 0
        user = get_user(uid)
        if backend_for(user) == "gemini" and not api_key_for(user):
            bot.reply_to(first, NO_KEY_TEXT)
            return
        media_msgs = [m for m in msgs if media_kind(m)]
        query = ""
        trigger = first
        for m in msgs:
            cap = (getattr(m, "caption", "") or "").strip()
            if cap:
                query = cap
                trigger = m      # реплику вешаем на сообщение с подписью-вопросом
                break
        if not media_msgs and not query:
            return
        if not query:
            query = default_group_query(media_msgs)
        ask_and_reply(trigger, chat_id, media_msgs, query, "", user,
                      f"📷 Альбом получен: {len(media_msgs)} медиа — загружаю…")

    def flush_album(mgid):
        with album_lock:
            msgs = albums.pop(mgid, [])
            album_timers.pop(mgid, None)
        if not msgs:
            return
        _cache_album(mgid, [m for m in msgs if media_kind(m)])
        try:
            handle_group(msgs)
        except Exception:
            logger.exception("album error")

    def schedule_album(mgid, message):
        with album_lock:
            albums.setdefault(mgid, []).append(message)
            old = album_timers.get(mgid)
            if old:
                old.cancel()
            timer = threading.Timer(ALBUM_WAIT, flush_album, args=(mgid,))
            timer.daemon = True
            album_timers[mgid] = timer
            timer.start()

    def handle_content(message):
        """Одиночное сообщение (не альбом): текст/медиа/ответ на медиа → Gemini."""
        uid = message.from_user.id if message.from_user else 0
        user = get_user(uid)
        chat_id = message.chat.id

        # нет ключа — любое текстовое сообщение считается попыткой его ввести
        # (для локальных бэкендов ключ Gemini не нужен)
        if backend_for(user) == "gemini" and not api_key_for(user):
            text = (message.text or "").strip()
            if text and looks_like_key(text):
                try_save_key(message, text)
            else:
                bot.reply_to(message, NO_KEY_TEXT)
            return

        media_msgs = []
        reply_text = ""
        if media_kind(message):
            media_msgs = [message]
            query = (message.caption or "").strip()
        elif getattr(message, "reply_to_message", None):
            reply = message.reply_to_message
            cached = _cached_album(getattr(reply, "media_group_id", None))
            if cached:
                media_msgs = cached            # ответ на альбом → берём все его фото
            elif media_kind(reply):
                media_msgs = [reply]
            elif (reply.text or reply.caption or "").strip():
                reply_text = (reply.text or reply.caption or "").strip()[:8_000]
            query = (message.text or "").strip()
        else:
            query = (message.text or "").strip()

        if not media_msgs and not query and not reply_text:
            return  # пустое сообщение — игнор
        if media_msgs and not query:
            query = default_group_query(media_msgs)
        if not query and reply_text:
            query = "Ответь на это сообщение."

        n = len(media_msgs)
        if n > 1:
            initial = f"📷 Альбом: {n} медиа — загружаю…"
        elif n == 1:
            initial = "📥 Медиа получено — загружаю…"
        else:
            initial = f"⏳ <i>{esc(status_label(user))}: обрабатываю запрос…</i>"
        ask_and_reply(message, chat_id, media_msgs, query, reply_text, user, initial)

    @bot.message_handler(commands=[
        "start", "help", "key", "prompt", "prompts", "save", "use", "del",
        "model", "think", "debug", "backend", "chat", "clear", "compact",
        "lmsmodels", "lmsload", "lmsunload", "lmsuse",
    ])
    def on_command(message):
        if is_stale(message):
            notify_restart(message)   # накопилось оффлайн — не выполняем, зовём повторить
            return
        cmd, args = parse_command(message.text)
        try:
            handle_command(message, cmd, args)
        except Exception:
            logger.exception("command error")
            answer_error(message, "внутренняя ошибка (см. логи)")

    @bot.message_handler(content_types=[
        "text", "photo", "voice", "audio", "video", "video_note",
        "document", "sticker", "animation",
    ])
    def on_content(message):
        # команды в группах могут прилетать как текст «/cmd@BotName» — фильтруем
        cmd, _ = parse_command(message.text or "")
        if cmd:
            return
        if is_stale(message):
            notify_restart(message)   # пропущенные оффлайн-запросы — один раз зовём повторить
            return
        try:
            mgid = getattr(message, "media_group_id", None)
            if mgid:
                schedule_album(mgid, message)   # соберём альбом и спросим один раз
                return
            handle_content(message)
        except Exception:
            logger.exception("content error")
            try:
                answer_error(message, "внутренняя ошибка (см. логи)")
            except Exception:
                pass

    @bot.inline_handler(lambda q: True)
    def gemini_inline(q):
        """@бот <запрос> — ответ прямо в инлайн-выдаче.

        Инлайн-результаты Телега рендерит обычным текстом с parse_mode: нативных
        таблиц и rich-блоков там не бывает (ограничение API), поэтому ответ даём
        markdown-текстом, а при кривых символах — простым.
        """
        query = (q.query or "").strip()
        if not query:
            bot.answer_inline_query(q.id, [], cache_time=1)
            return
        # чата у инлайна нет — контекст диалога отключаем, ключ/модель юзера те же
        user = dict(get_user(q.from_user.id), ctx=False)
        try:
            text = ask_gemini([{"type": "text", "text": query}], user, q.from_user.id)
        except GeminiError as exc:
            text = f"❌ {exc}"
        except Exception as exc:
            logger.exception("inline error")
            text = f"❌ {type(exc).__name__} (см. логи)"
        text = fit(text, 4096)
        article = telebot.types.InlineQueryResultArticle(
            id="gemini",
            title=query[:60] + ("…" if len(query) > 60 else ""),
            description=text[:200].replace("\n", " "),
            input_message_content=telebot.types.InputTextMessageContent(
                message_text=text, parse_mode="Markdown"))
        try:
            bot.answer_inline_query(q.id, [article], cache_time=1, is_personal=True)
        except Exception:
            # несбалансированные * _ ` ломают Markdown — отдаём простым текстом
            article.input_message_content.parse_mode = None
            bot.answer_inline_query(q.id, [article], cache_time=1, is_personal=True)

    return bot


def main():
    cfg = load_config()
    global DB_PATH, CONFIG
    CONFIG = cfg
    if cfg.get("db_path"):
        DB_PATH = cfg["db_path"]

    token = ensure_token(cfg)
    apply_proxy(cfg)
    db_init()

    bot = create_bot(token)
    logger.info("бот запущен (db: %s, модель по умолчанию: %s)", DB_PATH, DEFAULT_MODEL)
    logger.info("локальные бэкенды: local_for_all=%s, owner_id=%s; lmstudio=%s, koboldcpp=%s",
                local_for_all(), owner_id(), local_url("lmstudio"), local_url("koboldcpp"))
    print("Бот работает. Остановка — Ctrl+C.")

    # SIGTERM (docker/kill) → тот же чистый выход, что и Ctrl+C
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

    try:
        # Пропущенные оффлайн-апдейты забираем (skip_pending=False), но не обрабатываем:
        # is_stale() отсечёт их и один раз на чат попросит повторить запрос.
        bot.infinity_polling(timeout=30, long_polling_timeout=25,
                             skip_pending=False, logger_level=logging.ERROR)
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        try:
            bot.stop_bot()  # остановить polling + закрыть пул воркеров
        except Exception:
            pass
        print("\n✅ Бот остановлен. Пока!")
        sys.exit(0)


if __name__ == "__main__":
    main()
