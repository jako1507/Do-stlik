# -*- coding: utf-8 -*-
"""
"Meni qanchalik yaxshi bilasan?" - Telegram Mini App + Bot
Stack: aiogram 3.x (webhook) + aiohttp (Web App + API) + asyncpg (Neon PostgreSQL)

Environment variables:
    BOT_TOKEN     - BotFather bergan token
    DATABASE_URL  - Neon connection string
    WEBAPP_URL    - Render sayt havolasi (https://xxx.onrender.com)
                    (berilmasa, Render'ning RENDER_EXTERNAL_URL qiymati ishlatiladi)
"""
import asyncio
import hashlib
import hmac
import html
import json
import logging
import os
import time
from pathlib import Path
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

import asyncpg
from aiohttp import web
from aiogram import Bot, Dispatcher, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import CommandObject, CommandStart
from aiogram.types import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    MenuButtonWebApp,
    Message,
    WebAppInfo,
)
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
log = logging.getLogger("quizbot")

# --------------------------------------------------------------------------- #
#  Sozlamalar
# --------------------------------------------------------------------------- #
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
WEBAPP_URL = (
    os.environ.get("WEBAPP_URL") or os.environ.get("RENDER_EXTERNAL_URL") or ""
).strip().rstrip("/")
PORT = int(os.environ.get("PORT", "10000"))

if not BOT_TOKEN:
    raise SystemExit("BOT_TOKEN environment variable topilmadi")
if not DATABASE_URL:
    raise SystemExit("DATABASE_URL environment variable topilmadi")
if not WEBAPP_URL.startswith("https://"):
    raise SystemExit("WEBAPP_URL https:// bilan boshlanishi kerak (Render sayt havolasi)")

BASE_DIR = Path(__file__).resolve().parent
INDEX_PATH = BASE_DIR / "index.html"
WEBHOOK_PATH = "/webhook"
WEBHOOK_SECRET = hashlib.sha256(BOT_TOKEN.encode()).hexdigest()[:48]

POOL: asyncpg.Pool | None = None
BOT_USERNAME = ""

bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
router = Router()
dp.include_router(router)

# --------------------------------------------------------------------------- #
#  Ma'lumotlar bazasi
# --------------------------------------------------------------------------- #
SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    id          BIGINT PRIMARY KEY,
    first_name  TEXT NOT NULL DEFAULT '',
    username    TEXT,
    photo_url   TEXT,
    theme       TEXT NOT NULL DEFAULT 'tree',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS quizzes (
    id          SERIAL PRIMARY KEY,
    owner_id    BIGINT NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS questions (
    id            SERIAL PRIMARY KEY,
    quiz_id       INT NOT NULL REFERENCES quizzes(id) ON DELETE CASCADE,
    position      INT NOT NULL DEFAULT 0,
    text          TEXT NOT NULL,
    options       JSONB NOT NULL,
    correct_index INT NOT NULL
);
CREATE TABLE IF NOT EXISTS results (
    id          SERIAL PRIMARY KEY,
    quiz_id     INT NOT NULL REFERENCES quizzes(id) ON DELETE CASCADE,
    user_id     BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    score       INT NOT NULL,
    total       INT NOT NULL,
    percent     INT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (quiz_id, user_id)
);
CREATE INDEX IF NOT EXISTS idx_questions_quiz ON questions(quiz_id);
CREATE INDEX IF NOT EXISTS idx_results_quiz ON results(quiz_id, percent DESC);
"""


def clean_dsn(dsn: str) -> str:
    """Neon DSN'idagi asyncpg tushunmaydigan parametrlarni olib tashlaydi."""
    parts = urlsplit(dsn)
    query = [
        (k, v)
        for k, v in parse_qsl(parts.query)
        if k not in ("sslmode", "channel_binding", "ssl")
    ]
    return urlunsplit(
        (parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment)
    )


async def init_pool() -> asyncpg.Pool:
    last_error = None
    for attempt in range(1, 7):
        try:
            return await asyncpg.create_pool(
                dsn=clean_dsn(DATABASE_URL),
                ssl="require",
                min_size=0,  # Neon uxlab qolganda eskirgan ulanishlar bo'lmasin
                max_size=5,
                statement_cache_size=0,  # Neon pooler (pgbouncer) bilan mos
                command_timeout=30,
                max_inactive_connection_lifetime=60,
            )
        except Exception as e:  # Neon "uyg'onishi" uchun biroz vaqt kerak bo'lishi mumkin
            last_error = e
            log.warning("DB ulanish xatosi (%s/6): %s", attempt, e)
            await asyncio.sleep(2 * attempt)
    raise last_error  # type: ignore[misc]


async def upsert_user(conn: asyncpg.Connection, u: dict) -> None:
    await conn.execute(
        """
        INSERT INTO users (id, first_name, username, photo_url)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (id) DO UPDATE SET
            first_name = EXCLUDED.first_name,
            username   = EXCLUDED.username,
            photo_url  = COALESCE(EXCLUDED.photo_url, users.photo_url)
        """,
        u["id"],
        (u.get("first_name") or "Foydalanuvchi")[:100],
        u.get("username"),
        u.get("photo_url"),
    )


async def ensure_quiz(conn: asyncpg.Connection, owner_id: int) -> int:
    await conn.execute(
        "INSERT INTO quizzes (owner_id) VALUES ($1) ON CONFLICT (owner_id) DO NOTHING",
        owner_id,
    )
    return await conn.fetchval("SELECT id FROM quizzes WHERE owner_id = $1", owner_id)


def _opts(value) -> list:
    return json.loads(value) if isinstance(value, str) else list(value)


async def fetch_questions(conn, quiz_id: int, with_answers: bool) -> list[dict]:
    rows = await conn.fetch(
        "SELECT id, text, options, correct_index FROM questions "
        "WHERE quiz_id = $1 ORDER BY position, id",
        quiz_id,
    )
    out = []
    for r in rows:
        item = {"id": r["id"], "text": r["text"], "options": _opts(r["options"])}
        if with_answers:
            item["correct"] = r["correct_index"]
        out.append(item)
    return out


async def fetch_board(conn, quiz_id: int) -> list[dict]:
    rows = await conn.fetch(
        """
        SELECT r.user_id, u.first_name, u.photo_url, r.percent
        FROM results r JOIN users u ON u.id = r.user_id
        WHERE r.quiz_id = $1
        ORDER BY r.percent DESC, r.created_at ASC
        LIMIT 200
        """,
        quiz_id,
    )
    return [
        {
            "user_id": r["user_id"],
            "first_name": r["first_name"],
            "photo_url": r["photo_url"],
            "percent": r["percent"],
        }
        for r in rows
    ]


def share_link(quiz_id: int) -> str:
    return f"https://t.me/{BOT_USERNAME}?start=quiz_{quiz_id}"


# --------------------------------------------------------------------------- #
#  Telegram initData tekshiruvi
# --------------------------------------------------------------------------- #
def validate_init_data(init_data: str, max_age: int = 7 * 86400) -> dict | None:
    if not init_data:
        return None
    try:
        parsed = dict(parse_qsl(init_data, keep_blank_values=True))
        received_hash = parsed.pop("hash", None)
        if not received_hash:
            return None
        check_string = "\n".join(f"{k}={v}" for k, v in sorted(parsed.items()))
        secret = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
        calc = hmac.new(secret, check_string.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(calc, received_hash):
            return None
        if time.time() - int(parsed.get("auth_date", "0")) > max_age:
            return None
        user = json.loads(parsed["user"])
        if "id" not in user:
            return None
        return {
            "id": int(user["id"]),
            "first_name": user.get("first_name") or "Foydalanuvchi",
            "username": user.get("username"),
            "photo_url": user.get("photo_url"),
        }
    except Exception:
        return None


class ApiError(Exception):
    def __init__(self, status: int, message: str):
        self.status = status
        self.message = message


async def auth(request: web.Request) -> dict:
    user = validate_init_data(request.headers.get("X-Init-Data", ""))
    if not user:
        raise ApiError(401, "Telegram orqali kiring (avtorizatsiya xatosi)")
    return user


async def read_json(request: web.Request) -> dict:
    try:
        data = await request.json()
    except Exception:
        raise ApiError(400, "Noto'g'ri so'rov")
    if not isinstance(data, dict):
        raise ApiError(400, "Noto'g'ri so'rov")
    return data


def quiz_id_param(request: web.Request) -> int:
    try:
        return int(request.match_info["quiz_id"])
    except (KeyError, ValueError):
        raise ApiError(404, "Test topilmadi")


def user_public(row_or_dict) -> dict:
    return {
        "id": row_or_dict["id"],
        "first_name": row_or_dict["first_name"],
        "photo_url": row_or_dict["photo_url"],
    }


# --------------------------------------------------------------------------- #
#  API
# --------------------------------------------------------------------------- #
@web.middleware
async def error_middleware(request: web.Request, handler):
    try:
        return await handler(request)
    except ApiError as e:
        return web.json_response({"error": e.message}, status=e.status)
    except web.HTTPException:
        raise
    except Exception:
        log.exception("Kutilmagan xato: %s %s", request.method, request.path)
        if request.path.startswith("/api/"):
            return web.json_response({"error": "Server xatosi, qayta urinib ko'ring"}, status=500)
        raise


async def api_me(request: web.Request) -> web.Response:
    user = await auth(request)
    async with POOL.acquire() as conn:
        await upsert_user(conn, user)
        quiz_id = await ensure_quiz(conn, user["id"])
        theme = await conn.fetchval("SELECT theme FROM users WHERE id = $1", user["id"])
        questions = await fetch_questions(conn, quiz_id, with_answers=True)
        board = await fetch_board(conn, quiz_id)
        me = await conn.fetchrow(
            "SELECT id, first_name, photo_url FROM users WHERE id = $1", user["id"]
        )
    return web.json_response(
        {
            "user": user_public(me),
            "quiz_id": quiz_id,
            "theme": theme or "tree",
            "questions": questions,
            "board": board,
            "link": share_link(quiz_id),
        }
    )


async def api_theme(request: web.Request) -> web.Response:
    user = await auth(request)
    body = await read_json(request)
    theme = body.get("theme")
    if theme not in ("tree", "mars"):
        raise ApiError(400, "Noto'g'ri mavzu")
    async with POOL.acquire() as conn:
        await upsert_user(conn, user)
        await conn.execute("UPDATE users SET theme = $1 WHERE id = $2", theme, user["id"])
    return web.json_response({"ok": True})


async def api_save_questions(request: web.Request) -> web.Response:
    user = await auth(request)
    body = await read_json(request)
    raw = body.get("questions")
    if not isinstance(raw, list) or len(raw) > 30:
        raise ApiError(400, "Savollar soni 30 tadan oshmasligi kerak")

    clean = []
    for i, q in enumerate(raw, start=1):
        if not isinstance(q, dict):
            raise ApiError(400, f"{i}-savol noto'g'ri")
        text = str(q.get("text", "")).strip()
        options = q.get("options")
        correct = q.get("correct")
        if not text or len(text) > 300:
            raise ApiError(400, f"{i}-savol matni bo'sh yoki juda uzun")
        if not isinstance(options, list) or not 2 <= len(options) <= 4:
            raise ApiError(400, f"{i}-savolda 2 tadan 4 tagacha variant bo'lishi kerak")
        options = [str(o).strip() for o in options]
        if any(not o or len(o) > 120 for o in options):
            raise ApiError(400, f"{i}-savolda bo'sh yoki juda uzun variant bor")
        if isinstance(correct, bool) or not isinstance(correct, int) or not 0 <= correct < len(options):
            raise ApiError(400, f"{i}-savolda to'g'ri javob belgilanmagan")
        clean.append((text, json.dumps(options, ensure_ascii=False), correct))

    async with POOL.acquire() as conn:
        await upsert_user(conn, user)
        quiz_id = await ensure_quiz(conn, user["id"])
        async with conn.transaction():
            await conn.execute("DELETE FROM questions WHERE quiz_id = $1", quiz_id)
            for pos, (text, options, correct) in enumerate(clean):
                await conn.execute(
                    "INSERT INTO questions (quiz_id, position, text, options, correct_index) "
                    "VALUES ($1, $2, $3, $4::jsonb, $5)",
                    quiz_id, pos, text, options, correct,
                )
    return web.json_response({"ok": True, "count": len(clean)})


async def api_quiz(request: web.Request) -> web.Response:
    user = await auth(request)
    quiz_id = quiz_id_param(request)
    async with POOL.acquire() as conn:
        await upsert_user(conn, user)
        quiz = await conn.fetchrow(
            "SELECT q.id, q.owner_id, u.id AS uid, u.first_name, u.photo_url, u.theme "
            "FROM quizzes q JOIN users u ON u.id = q.owner_id WHERE q.id = $1",
            quiz_id,
        )
        if not quiz:
            raise ApiError(404, "Test topilmadi")
        is_owner = quiz["owner_id"] == user["id"]
        questions = [] if is_owner else await fetch_questions(conn, quiz_id, with_answers=False)
        board = await fetch_board(conn, quiz_id)
        my_percent = await conn.fetchval(
            "SELECT percent FROM results WHERE quiz_id = $1 AND user_id = $2",
            quiz_id, user["id"],
        )
    return web.json_response(
        {
            "quiz_id": quiz_id,
            "is_owner": is_owner,
            "owner": {"id": quiz["uid"], "first_name": quiz["first_name"], "photo_url": quiz["photo_url"]},
            "theme": quiz["theme"] or "tree",
            "questions": questions,
            "board": board,
            "my_percent": my_percent,
        }
    )


async def api_submit(request: web.Request) -> web.Response:
    user = await auth(request)
    quiz_id = quiz_id_param(request)
    body = await read_json(request)
    answers = body.get("answers")
    if not isinstance(answers, list) or len(answers) > 100:
        raise ApiError(400, "Javoblar noto'g'ri")

    async with POOL.acquire() as conn:
        await upsert_user(conn, user)
        quiz = await conn.fetchrow(
            "SELECT q.owner_id, u.first_name, u.photo_url, u.theme "
            "FROM quizzes q JOIN users u ON u.id = q.owner_id WHERE q.id = $1",
            quiz_id,
        )
        if not quiz:
            raise ApiError(404, "Test topilmadi")
        if quiz["owner_id"] == user["id"]:
            raise ApiError(403, "O'z testingizni yecha olmaysiz")
        rows = await conn.fetch(
            "SELECT correct_index FROM questions WHERE quiz_id = $1 ORDER BY position, id",
            quiz_id,
        )
        total = len(rows)
        if total == 0:
            raise ApiError(400, "Bu testda hali savollar yo'q")
        score = 0
        for i, r in enumerate(rows):
            a = answers[i] if i < len(answers) else None
            if isinstance(a, int) and not isinstance(a, bool) and a == r["correct_index"]:
                score += 1
        percent = int(score * 100 / total + 0.5)
        await conn.execute(
            """
            INSERT INTO results (quiz_id, user_id, score, total, percent)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (quiz_id, user_id) DO UPDATE SET
                score = EXCLUDED.score, total = EXCLUDED.total,
                percent = EXCLUDED.percent, created_at = now()
            """,
            quiz_id, user["id"], score, total, percent,
        )
        board = await fetch_board(conn, quiz_id)

    # Jonli bildirishnoma - test egasiga
    theme_name = "Mars" if quiz["theme"] == "mars" else "Daraxt"
    try:
        await bot.send_message(
            quiz["owner_id"],
            f"🎉 Do'stingiz <b>{html.escape(user['first_name'])}</b> "
            f"<b>{percent}%</b> natija bilan {theme_name} reytingiga qo'shildi!",
        )
    except Exception as e:
        log.warning("Bildirishnoma yuborilmadi: %s", e)

    return web.json_response(
        {
            "score": score,
            "total": total,
            "percent": percent,
            "board": board,
            "theme": quiz["theme"] or "tree",
            "owner": {"id": quiz["owner_id"], "first_name": quiz["first_name"], "photo_url": quiz["photo_url"]},
        }
    )


async def api_check(request: web.Request) -> web.Response:
    """Bitta javobni tekshiradi va to'g'ri variant indeksini qaytaradi (rangli ko'rsatish uchun)."""
    await auth(request)
    quiz_id = quiz_id_param(request)
    body = await read_json(request)
    index = body.get("index")
    answer = body.get("answer")
    if isinstance(index, bool) or not isinstance(index, int) or index < 0:
        raise ApiError(400, "Noto'g'ri savol raqami")
    async with POOL.acquire() as conn:
        rows = await conn.fetch(
            "SELECT correct_index FROM questions WHERE quiz_id = $1 ORDER BY position, id",
            quiz_id,
        )
    if index >= len(rows):
        raise ApiError(404, "Savol topilmadi")
    correct = rows[index]["correct_index"]
    return web.json_response({"correct": correct, "is_correct": answer == correct})


async def index(request: web.Request) -> web.StreamResponse:
    return web.FileResponse(INDEX_PATH, headers={"Cache-Control": "no-store"})


async def health(request: web.Request) -> web.Response:
    return web.Response(text="ok")


# --------------------------------------------------------------------------- #
#  Telegram bot handlers
# --------------------------------------------------------------------------- #
def tg_user_dict(u) -> dict:
    return {
        "id": u.id,
        "first_name": u.first_name,
        "username": u.username,
        "photo_url": None,
    }


@router.message(CommandStart())
async def cmd_start(message: Message, command: CommandObject) -> None:
    user = message.from_user
    if user is None:
        return

    payload = (command.args or "").strip()

    # --- Do'st havola orqali kirdi: /start quiz_12345 ---
    if payload.startswith("quiz_") and payload[5:].isdigit():
        quiz_id = int(payload[5:])
        async with POOL.acquire() as conn:
            await upsert_user(conn, tg_user_dict(user))
            row = await conn.fetchrow(
                "SELECT q.owner_id, u.first_name FROM quizzes q "
                "JOIN users u ON u.id = q.owner_id WHERE q.id = $1",
                quiz_id,
            )
        if row and row["owner_id"] != user.id:
            kb = InlineKeyboardMarkup(
                inline_keyboard=[
                    [
                        InlineKeyboardButton(
                            text="🚀 Testni boshlash",
                            web_app=WebAppInfo(url=f"{WEBAPP_URL}/?quiz_id={quiz_id}"),
                        )
                    ]
                ]
            )
            await message.answer(
                f"👋 Salom! <b>{html.escape(row['first_name'])}</b> sizga o'zi haqida "
                f"bir nechta savol tayyorladi.\n\n"
                f"Uni qanchalik yaxshi bilishingizni sinab ko'ring — to'g'ri javoblar "
                f"sizni daraxt cho'qqisiga yoki Marsga yaqinlashtiradi! 🌲🚀",
                reply_markup=kb,
            )
            return
        # test topilmadi yoki egasi o'zi - oddiy /start ko'rsatiladi

    # --- Oddiy /start ---
    async with POOL.acquire() as conn:
        await upsert_user(conn, tg_user_dict(user))
        quiz_id = await ensure_quiz(conn, user.id)

    share_text = "Meni qanchalik yaxshi bilasan? Testni yech va Daraxt yoki Mars reytingida o'z o'rningni ko'r! 🌲🚀"
    share_url = f"https://t.me/share/url?url={quote(share_link(quiz_id))}&text={quote(share_text)}"
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="🌲 Mening Daraxtim / Test tuzish",
                    web_app=WebAppInfo(url=f"{WEBAPP_URL}/"),
                )
            ],
            [InlineKeyboardButton(text="📤 Do'stlarga ulashish", url=share_url)],
        ]
    )
    await message.answer(
        "✨ <b>Meni qanchalik yaxshi bilasan?</b>\n\n"
        "O'zingiz haqingizda savollar tuzing, do'stlaringizga ulashing va ular sizni "
        "qanchalik yaxshi bilishini Daraxt yoki Mars cho'qqisida ko'ring!",
        reply_markup=kb,
    )


# --------------------------------------------------------------------------- #
#  Ishga tushirish
# --------------------------------------------------------------------------- #
async def on_startup(app: web.Application) -> None:
    global POOL, BOT_USERNAME

    POOL = await init_pool()
    async with POOL.acquire() as conn:
        await conn.execute(SCHEMA)
    log.info("Baza jadvallari tayyor")

    me = await bot.get_me()
    BOT_USERNAME = me.username or ""
    log.info("Bot: @%s", BOT_USERNAME)

    await bot.set_webhook(
        url=f"{WEBAPP_URL}{WEBHOOK_PATH}",
        secret_token=WEBHOOK_SECRET,
        allowed_updates=dp.resolve_used_update_types(),
    )
    log.info("Webhook o'rnatildi: %s%s", WEBAPP_URL, WEBHOOK_PATH)

    # Xabar yozish qatori chap pastki burchagidagi doimiy "Open" tugmasi
    try:
        await bot.set_chat_menu_button(
            menu_button=MenuButtonWebApp(text="Open", web_app=WebAppInfo(url=f"{WEBAPP_URL}/"))
        )
    except Exception as e:
        log.warning("Menu tugmasini o'rnatib bo'lmadi: %s", e)


async def on_cleanup(app: web.Application) -> None:
    try:
        await bot.session.close()
    except Exception:
        pass
    if POOL is not None:
        await POOL.close()


def create_app() -> web.Application:
    app = web.Application(middlewares=[error_middleware])
    app.router.add_get("/", index)
    app.router.add_get("/health", health)
    app.router.add_get("/api/me", api_me)
    app.router.add_post("/api/theme", api_theme)
    app.router.add_put("/api/questions", api_save_questions)
    app.router.add_get("/api/quiz/{quiz_id}", api_quiz)
    app.router.add_post("/api/quiz/{quiz_id}/submit", api_submit)
    app.router.add_post("/api/quiz/{quiz_id}/check", api_check)

    SimpleRequestHandler(dispatcher=dp, bot=bot, secret_token=WEBHOOK_SECRET).register(
        app, path=WEBHOOK_PATH
    )
    setup_application(app, dp, bot=bot)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


if __name__ == "__main__":
    web.run_app(create_app(), host="0.0.0.0", port=PORT)
