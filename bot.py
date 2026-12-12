import asyncio
import base64
import json
import logging
import os
import re
import shutil
import socket
import tempfile
import time
import uuid
import ipaddress
import sqlite3
from datetime import datetime, timezone, timedelta
from aiogram import BaseMiddleware
from aiogram.dispatcher.event.bases import SkipHandler
from pathlib import Path
from urllib.parse import urlparse

import aiohttp
from aiogram import Bot, Dispatcher, F
from aiogram.enums import ParseMode
from aiogram.filters import CommandStart
from aiogram.types import (
    Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton,
    FSInputFile, Update
)
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.exceptions import TelegramNetworkError
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from aiohttp import web
from groq import Groq
import yt_dlp

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("short-video-maker")

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
GROQ_API_KEY = os.getenv("GROQ_API_KEY", "").strip()
GROQ_TEXT_MODEL = os.getenv("GROQ_TEXT_MODEL", "openai/gpt-oss-20b")
GROQ_VISION_MODEL = os.getenv("GROQ_VISION_MODEL", "qwen/qwen3.8-27b")
GROQ_STT_MODEL = os.getenv("GROQ_STT_MODEL", "whisper-large-v3-turbo")
WEBHOOK_URL = os.getenv("WEBHOOK_URL", "").rstrip("/")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "")
PORT = int(os.getenv("PORT", "10000"))
MAX_DOWNLOAD_MB = int(os.getenv("MAX_DOWNLOAD_MB", "250"))
MAX_TWITCH_DOWNLOAD_MB = int(os.getenv("MAX_TWITCH_DOWNLOAD_MB", "1024"))
MAX_VIDEO_MINUTES = int(os.getenv("MAX_VIDEO_MINUTES", "360"))
ADMIN_USER_ID = int(os.getenv("ADMIN_USER_ID", "0"))
DATA_DIR = Path(os.getenv("DATA_DIR", "/tmp/short-video-maker"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
STATS_DB_PATH = Path(os.getenv("STATS_DB_PATH", str(DATA_DIR / "users.sqlite3")))
MAX_CLIPS = 10
MIN_CLIP_SECONDS = 60
MAX_CLIP_SECONDS = 120
TELEGRAM_UPLOAD_LIMIT_BYTES = 48 * 1024 * 1024  # margin below Telegram's 50 MB Bot API limit
SAMPLE_INTERVAL = 8

if not BOT_TOKEN or not GROQ_API_KEY:
    raise RuntimeError("Set BOT_TOKEN and GROQ_API_KEY environment variables.")

class UserTrackingMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        user = getattr(event, "from_user", None)
        if user:
            await asyncio.to_thread(track_user, user)
            if await asyncio.to_thread(is_banned, user.id) and not is_admin(user):
                if isinstance(event, CallbackQuery):
                    await event.answer("Доступ к боту ограничен.", show_alert=True)
                elif hasattr(event, "answer"):
                    await event.answer("⛔ Тебе ограничен доступ к этому боту.")
                return None
        return await handler(event, data)


class RetryingAiohttpSession(AiohttpSession):
    """Retry temporary Telegram API connection failures with exponential backoff."""

    async def make_request(self, bot, method, timeout=None):
        delays = (1, 2, 4, 8, 12)
        for attempt, delay in enumerate(delays, start=1):
            try:
                return await super().make_request(bot, method, timeout=timeout)
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                if attempt == len(delays):
                    log.error("Telegram API request failed after %s attempts: %s", attempt, exc)
                    raise
                log.warning("Temporary Telegram connection error (%s/%s): %s; retry in %ss",
                            attempt, len(delays), exc, delay)
                await asyncio.sleep(delay)
            except TelegramNetworkError as exc:
                # aiogram wraps transport-level connection errors in TelegramNetworkError.
                message = str(exc).lower()
                transient = any(token in message for token in (
                    "clientconnectorerror", "connection reset", "serverdisconnectederror",
                    "temporarily unavailable", "timeout", "cannot connect to host"
                ))
                if not transient or attempt == len(delays):
                    raise
                log.warning("Temporary Telegram API error (%s/%s): %s; retry in %ss",
                            attempt, len(delays), exc, delay)
                await asyncio.sleep(delay)


telegram_session = RetryingAiohttpSession()
bot = Bot(BOT_TOKEN, session=telegram_session,
          default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
dp.message.outer_middleware(UserTrackingMiddleware())
dp.callback_query.outer_middleware(UserTrackingMiddleware())
groq = Groq(api_key=GROQ_API_KEY, timeout=120.0, max_retries=2)

# Settings are kept in memory. On a Render restart defaults are restored.
# A persistent database can be added later if settings need to survive restarts.
user_settings = {}
active_users = set()
pending_twitch_downloads = {}
awaiting_twitch_link = set()
pending_media_upload = {}


def db_connect():
    STATS_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(STATS_DB_PATH, timeout=20)
    conn.row_factory = sqlite3.Row
    return conn


def init_stats_db():
    with db_connect() as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT,
            first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
            videos_processed INTEGER NOT NULL DEFAULT 0,
            clips_made INTEGER NOT NULL DEFAULT 0,
            banned INTEGER NOT NULL DEFAULT 0
        )""")


def track_user(user):
    now = datetime.now(timezone.utc).isoformat()
    with db_connect() as conn:
        conn.execute("""INSERT INTO users(user_id, username, first_name, first_seen, last_seen)
            VALUES(?, ?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET username=excluded.username,
            first_name=excluded.first_name, last_seen=excluded.last_seen""",
            (user.id, user.username or "", user.first_name or "", now, now))


def record_completed_video(user_id, clips_count):
    with db_connect() as conn:
        conn.execute("UPDATE users SET videos_processed=videos_processed+1, clips_made=clips_made+? WHERE user_id=?",
                     (int(clips_count), user_id))


def is_admin(user):
    return bool(user and ADMIN_USER_ID > 0 and user.id == ADMIN_USER_ID)


def is_banned(user_id):
    with db_connect() as conn:
        row = conn.execute("SELECT banned FROM users WHERE user_id=?", (user_id,)).fetchone()
    return bool(row and row["banned"])


def admin_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="👥 Пользователи", callback_data="admin_users_0")],
        [InlineKeyboardButton(text="📊 Статистика", callback_data="admin_stats")],
        [InlineKeyboardButton(text="🔄 Обновить", callback_data="admin_panel")]
    ])


def settings_for(user_id: int):
    return user_settings.setdefault(user_id, {"subtitles": True, "count": 3})


def user_media_dir(user_id: int) -> Path:
    path = DATA_DIR / "user_media" / str(user_id)
    path.mkdir(parents=True, exist_ok=True)
    return path


def settings_keyboard(user_id: int):
    s = settings_for(user_id); media = user_media_dir(user_id)
    sub = "✅ С субтитрами" if s["subtitles"] else "⬜ Без субтитров"
    banner = "✅ Баннер добавлен" if (media/"banner.mp4").exists() else "➕ Добавить баннер"
    bg = "✅ Нижний фон добавлен" if (media/"background.mp4").exists() else "➕ Добавить фон снизу"
    rows = [[InlineKeyboardButton(text=sub, callback_data="toggle_sub")]]
    rows.append([InlineKeyboardButton(text=("✅ " if s["count"] == n else "") + str(n), callback_data=f"count_{n}") for n in (1,3,5,10)])
    rows += [[InlineKeyboardButton(text=banner, callback_data="media_banner")],
             [InlineKeyboardButton(text=bg, callback_data="media_background")],
             [InlineKeyboardButton(text="Готово", callback_data="settings_done")]]
    return InlineKeyboardMarkup(inline_keyboard=rows)


def start_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✂️ Нарезка", callback_data="start_cut")],
        [InlineKeyboardButton(text="⚙️ Настройки", callback_data="settings")],
        [InlineKeyboardButton(text="ℹ️ Как пользоваться", callback_data="help")]
    ])


def twitch_download_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⏮ Первый час", callback_data="twitch_first")],
        [InlineKeyboardButton(text="⏺ Средний час", callback_data="twitch_middle")],
        [InlineKeyboardButton(text="🎞 Весь стрим", callback_data="twitch_full")],
        [InlineKeyboardButton(text="Отмена", callback_data="twitch_cancel")]
    ])


def is_twitch_stream_url(url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    path = (parsed.path or "").lower()
    return (
        host == "twitch.tv" or host.endswith(".twitch.tv")
    ) and "/clip/" not in path and "/clips/" not in path


def safe_url(url: str) -> str:
    parsed = urlparse(url.strip())
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError("Пришли обычную публичную ссылку, начинающуюся с https://")
    host = parsed.hostname.lower()
    if host in ("localhost",) or host.endswith((".local", ".internal")):
        raise ValueError("Локальные и внутренние адреса не поддерживаются.")
    try:
        ip = ipaddress.ip_address(host)
        if not ip.is_global:
            raise ValueError("Частные и локальные IP-адреса не поддерживаются.")
    except ValueError as e:
        if "не поддерживаются" in str(e):
            raise
        # Resolve hostnames too; reject domains resolving to private/internal addresses.
        try:
            addresses = {item[4][0] for item in socket.getaddrinfo(host, parsed.port or (443 if parsed.scheme == "https" else 80))}
            if not addresses or any(not ipaddress.ip_address(addr).is_global for addr in addresses):
                raise ValueError("Ссылка ведёт на локальный или непубличный адрес.")
        except socket.gaierror:
            raise ValueError("Не удалось определить адрес сайта.")
    except Exception:
        raise
    # Reject credentials embedded in URLs.
    if parsed.username or parsed.password:
        raise ValueError("Ссылки с логином или паролем не поддерживаются.")
    return url.strip()


def run_ffmpeg(args, timeout=900, progress_callback=None, total_duration=None):
    import subprocess
    import selectors
    import tempfile
    import time

    command = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y"]
    track_progress = bool(progress_callback and total_duration and total_duration > 0)
    if track_progress:
        command += ["-progress", "pipe:1", "-nostats"]

    # Drain FFmpeg output while it runs. Previously stderr was not read until
    # stdout closed; a full stderr pipe could block FFmpeg and freeze progress.
    with tempfile.TemporaryFile(mode="w+t", encoding="utf-8") as error_log:
        process = subprocess.Popen(
            command + args,
            stdout=subprocess.PIPE if track_progress else subprocess.DEVNULL,
            stderr=error_log,
            text=True,
            bufsize=1 if track_progress else -1,
        )
        try:
            if track_progress:
                selector = selectors.DefaultSelector()
                selector.register(process.stdout, selectors.EVENT_READ)
                deadline = time.monotonic() + timeout
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise subprocess.TimeoutExpired(command + args, timeout)
                    events = selector.select(timeout=min(1.0, remaining))
                    if not events:
                        if process.poll() is not None:
                            break
                        continue
                    line = process.stdout.readline()
                    if not line:
                        if process.poll() is not None:
                            break
                        continue
                    if line.startswith("out_time_ms="):
                        try:
                            seconds = int(line.split("=", 1)[1].strip()) / 1_000_000
                            progress_callback(max(0.0, min(1.0, seconds / total_duration)))
                        except (ValueError, TypeError):
                            pass
                    elif line.startswith("progress=end"):
                        progress_callback(1.0)
                selector.close()
            return_code = process.wait(timeout=max(1, timeout))
        except Exception:
            process.kill()
            process.wait()
            raise
        finally:
            if process.stdout:
                process.stdout.close()

        error_log.seek(0)
        stderr = error_log.read()
        if return_code != 0:
            raise RuntimeError((stderr or "FFmpeg error")[-1800:])
        return subprocess.CompletedProcess(command + args, return_code, "", stderr)

def probe_video(path: Path):
    import subprocess

    # Twitch HLS downloads can be valid media files while the container-level
    # duration is missing (N/A). Ask ffprobe for both format and stream duration.
    p = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries",
         "format=duration:stream=codec_type,width,height,duration,duration_ts,time_base",
         "-of", "json", str(path)],
        capture_output=True, text=True, timeout=60
    )
    if p.returncode != 0:
        raise RuntimeError(
            "Не удалось прочитать загруженное видео. Файл может быть повреждён "
            "или иметь неподдерживаемый формат."
        )

    try:
        data = json.loads(p.stdout or "{}")
    except json.JSONDecodeError:
        data = {}

    streams = data.get("streams", []) or []
    duration = 0.0

    # Prefer the container duration, then the longest known stream duration.
    raw_duration = (data.get("format") or {}).get("duration")
    try:
        duration = float(raw_duration) if raw_duration not in (None, "N/A") else 0.0
    except (TypeError, ValueError):
        duration = 0.0

    if duration <= 0:
        for stream in streams:
            try:
                stream_duration = stream.get("duration")
                candidate = float(stream_duration) if stream_duration not in (None, "N/A") else 0.0
                if candidate <= 0 and stream.get("duration_ts") not in (None, "N/A"):
                    numerator, denominator = str(stream.get("time_base", "0/1")).split("/", 1)
                    candidate = float(stream["duration_ts"]) * float(numerator) / float(denominator)
                duration = max(duration, candidate)
            except (TypeError, ValueError, ZeroDivisionError):
                continue

    # Some transport-stream/HLS files expose duration only in FFmpeg's
    # human-readable stream probe. This is a lightweight fallback.
    if duration <= 0:
        fallback = subprocess.run(
            ["ffmpeg", "-hide_banner", "-i", str(path)],
            capture_output=True, text=True, timeout=60
        )
        diagnostic = (fallback.stderr or "") + "\n" + (fallback.stdout or "")
        match = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", diagnostic)
        if match:
            hours, minutes, seconds = match.groups()
            duration = int(hours) * 3600 + int(minutes) * 60 + float(seconds)

    if duration <= 0:
        raise RuntimeError(
            "Видео скачалось, но Twitch/FFmpeg не передал его длительность. "
            "Попробуй скачать запись VOD ещё раз или выбрать более короткий фрагмент. "
            "Если ошибка повторится, пришли ссылку на публичную запись."
        )
    if duration > MAX_VIDEO_MINUTES * 60:
        raise RuntimeError(f"Видео слишком длинное. Максимум сейчас: {MAX_VIDEO_MINUTES} минут.")

    has_audio = any(x.get("codec_type") == "audio" for x in streams)
    return duration, has_audio


def download_url(url: str, output_dir: Path) -> Path:
    url = safe_url(url)
    template = str(output_dir / "source.%(ext)s")
    opts = {
        "outtmpl": template,
        "format": "bestvideo*+bestaudio/best",
        "merge_output_format": "mp4",
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "retries": 2,
        "socket_timeout": 30,
        "max_filesize": MAX_DOWNLOAD_MB * 1024 * 1024,
        "restrictfilenames": True,
    }
    with yt_dlp.YoutubeDL(opts) as ydl:
        ydl.download([url])
    files = [p for p in output_dir.glob("source.*") if p.is_file() and p.suffix.lower() not in (".part", ".ytdl")]
    if not files:
        raise RuntimeError("Не удалось скачать видео по этой ссылке. Попробуй отправить сам файл.")
    path = max(files, key=lambda p: p.stat().st_size)
    if path.stat().st_size > MAX_DOWNLOAD_MB * 1024 * 1024:
        raise RuntimeError(f"Файл превышает лимит {MAX_DOWNLOAD_MB} МБ.")
    return path


def download_twitch_url(url: str, output_dir: Path, mode: str) -> Path:
    """
    Download an authorized Twitch broadcast/VOD range.
    'first' and 'middle' are limited to one hour. 'full' downloads the whole VOD
    and can take a long time, especially while the broadcast is still live.
    """
    url = safe_url(url)
    if mode not in ("first", "middle", "full"):
        raise ValueError("Неизвестный вариант загрузки Twitch.")

    # Read metadata first so the middle-hour range can be calculated.
    meta_opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "skip_download": True,
        "socket_timeout": 30,
        "retries": 2,
    }
    with yt_dlp.YoutubeDL(meta_opts) as ydl:
        info = ydl.extract_info(url, download=False)

    if not isinstance(info, dict):
        raise RuntimeError("Twitch не вернул информацию о трансляции.")

    # Twitch does not always expose earlier HLS segments for an ongoing
    # broadcast. In that case --live-from-start causes the exact error users
    # saw. Only the full/current-live mode can be downloaded from the live edge.
    is_live = bool(info.get("is_live")) or info.get("live_status") == "is_live"
    if is_live and mode in ("first", "middle"):
        raise RuntimeError(
            "Эта трансляция ещё идёт. Twitch сейчас не предоставляет предыдущие часы "
            "для скачивания с начала или из середины. Выбери «Весь стрим»: загрузка "
            "начнётся с текущего момента и продолжится до завершения эфира. "
            "Чтобы выбрать первый или средний час, дождись окончания эфира и появления VOD."
        )

    duration = info.get("duration")
    try:
        duration = float(duration) if duration is not None else 0
    except (TypeError, ValueError):
        duration = 0

    # For an ongoing stream, Twitch/yt-dlp may expose elapsed duration only
    # after resolving the live VOD. Use its start timestamp as a fallback.
    if duration <= 0:
        started = info.get("release_timestamp") or info.get("timestamp")
        try:
            if started:
                duration = max(0, time.time() - float(started))
        except (TypeError, ValueError):
            duration = 0

    section = None
    if mode == "first":
        section_end = min(3600, duration) if duration > 0 else 3600
        if section_end < MIN_CLIP_SECONDS:
            raise RuntimeError("У трансляции пока недостаточно доступного материала.")
        section = f"*0-{int(section_end)}"
    elif mode == "middle":
        if duration < 60:
            raise RuntimeError(
                "Не удалось определить длительность записи Twitch, поэтому нельзя надёжно выбрать середину. "
                "Попробуй первый час или пришли ссылку на запись VOD."
            )
        section_start = max(0, duration / 2 - 1800)
        section_end = min(duration, section_start + 3600)
        if section_end - section_start < MIN_CLIP_SECONDS:
            raise RuntimeError("В доступной записи пока недостаточно материала для среднего часа.")
        section = f"*{int(section_start)}-{int(section_end)}"

    template = str(output_dir / "source.%(ext)s")
    opts = {
        "outtmpl": template,
        "format": "bestvideo[height<=480]+bestaudio/best[height<=480]",
        "merge_output_format": "mp4",
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "retries": 3,
        "socket_timeout": 60,
        "max_filesize": MAX_TWITCH_DOWNLOAD_MB * 1024 * 1024,
        "restrictfilenames": True,
        # Do not request unavailable earlier live segments. For active streams,
        # yt-dlp starts at the currently available live edge.
        "live_from_start": False,
    }
    if section:
        # yt-dlp's Python API expects a callable in "download_ranges",
        # not the CLI-only "download_sections" option.
        start_text, end_text = section[1:].split("-", 1)
        opts["download_ranges"] = yt_dlp.utils.download_range_func(
            None, [(float(start_text), float(end_text))]
        )

    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            ydl.download([url])
    except Exception as e:
        error_text = str(e).lower()
        if (
            "subscriber-only" in error_text
            or "must be logged into an account that has access" in error_text
            or "subscribers-only" in error_text
        ):
            raise RuntimeError(
                "Эта запись Twitch доступна только подписчикам канала. "
                "Бот не может скачать её без авторизованного доступа. "
                "Отправь публичную запись или видеофайл, который ты имеешь право обрабатывать, "
                "либо попроси владельца канала предоставить доступную для скачивания копию."
            ) from None
        raise

    files = [
        p for p in output_dir.glob("source.*")
        if p.is_file() and p.suffix.lower() not in (".part", ".ytdl")
    ]
    if not files:
        raise RuntimeError(
            "Не удалось получить видео Twitch. Возможно, автор отключил сохранение трансляций "
            "или Twitch пока не предоставляет запись для скачивания."
        )
    path = max(files, key=lambda p: p.stat().st_size)
    if path.stat().st_size > MAX_TWITCH_DOWNLOAD_MB * 1024 * 1024:
        raise RuntimeError(
            f"Файл превышает лимит Twitch {MAX_TWITCH_DOWNLOAD_MB} МБ. "
            "Можно попробовать более короткий фрагмент."
        )
    return path


def extract_frames(video: Path, out_dir: Path, duration: float):
    frames_dir = out_dir / "frames"
    frames_dir.mkdir(exist_ok=True)
    # Evenly sample the whole timeline; cap API calls and processing time.
    count = min(180, max(1, int(duration // SAMPLE_INTERVAL) + 1))
    interval = max(SAMPLE_INTERVAL, duration / count)
    timestamps = [max(0.0, min(duration - 0.2, i * interval)) for i in range(count)]
    paths = []
    for idx, ts in enumerate(timestamps):
        target = frames_dir / f"frame_{idx:04d}.jpg"
        run_ffmpeg(["-ss", f"{ts:.2f}", "-i", str(video), "-frames:v", "1",
                    "-vf", "scale='min(640,iw)':-2", "-q:v", "6", str(target)], timeout=45)
        if target.exists() and target.stat().st_size:
            paths.append((ts, target))
    return paths


def image_data(path: Path) -> str:
    encoded = base64.b64encode(path.read_bytes()).decode("ascii")
    return "data:image/jpeg;base64," + encoded


def analyze_frame_batch(batch):
    content = [{
        "type": "text",
        "text": (
            "Ты анализируешь кадры видео для поиска потенциально интересных коротких клипов. "
            "Кадры идут по времени. Для каждого кадра кратко опиши видимое действие, эмоции, "
            "резкую смену ситуации или визуально необычное событие. Не выдумывай звук и речь. "
            "Верни JSON-массив объектов с полями time и observation. time — время кадра в секундах."
        )
    }]
    for ts, path in batch:
        content.append({"type": "text", "text": f"Кадр около {ts:.1f} секунды:"})
        content.append({"type": "image_url", "image_url": {"url": image_data(path)}})
    result = groq.chat.completions.create(
        model=GROQ_VISION_MODEL,
        messages=[{"role": "user", "content": content}],
        temperature=0.2,
        max_completion_tokens=1200,
    )
    raw = result.choices[0].message.content or "[]"
    match = re.search(r"\[[\s\S]*\]", raw)
    if not match:
        return []
    try:
        items = json.loads(match.group(0))
        return items if isinstance(items, list) else []
    except json.JSONDecodeError:
        return []


def transcribe_audio(video: Path, out_dir: Path):
    audio = out_dir / "audio.mp3"
    # Low-bitrate mono audio keeps each chunk below Groq's 25 MB Free Tier upload limit.
    run_ffmpeg(["-i", str(video), "-vn", "-ac", "1", "-ar", "16000",
                "-b:a", "48k", str(audio)], timeout=600)
    if not audio.exists() or audio.stat().st_size == 0:
        return []
    chunk_seconds = 7 * 60
    duration = probe_audio_duration(audio)
    segments = []
    for start in range(0, int(duration) + 1, chunk_seconds):
        chunk = out_dir / f"audio_{start}.mp3"
        run_ffmpeg(["-ss", str(start), "-i", str(audio), "-t", str(chunk_seconds),
                    "-c", "copy", str(chunk)], timeout=120)
        if not chunk.exists() or chunk.stat().st_size == 0:
            continue
        try:
            with chunk.open("rb") as f:
                tr = groq.audio.transcriptions.create(
                    file=(chunk.name, f.read()),
                    model=GROQ_STT_MODEL,
                    response_format="verbose_json",
                    timestamp_granularities=["segment"],
                )
            for seg in getattr(tr, "segments", []) or []:
                item = dict(seg) if isinstance(seg, dict) else {
                    "start": getattr(seg, "start", 0),
                    "end": getattr(seg, "end", 0),
                    "text": getattr(seg, "text", ""),
                }
                item["start"] = float(item.get("start", 0)) + start
                item["end"] = float(item.get("end", 0)) + start
                if item.get("text"):
                    segments.append(item)
        except Exception as e:
            log.warning("Transcription chunk at %s failed: %s", start, e)
            # Continue with the visual analysis even if one audio chunk fails.
        finally:
            chunk.unlink(missing_ok=True)
    audio.unlink(missing_ok=True)
    return segments


def probe_audio_duration(path: Path):
    import subprocess
    p = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries", "format=duration",
         "-of", "default=noprint_wrappers=1:nokey=1", str(path)],
        capture_output=True, text=True, timeout=30
    )
    return float(p.stdout.strip() or 0)


def fallback_choose_clips(duration: float, transcript, observations, count: int):
    """Build reasonable non-overlapping clips if Groq returns no usable choices."""
    if duration < MIN_CLIP_SECONDS:
        return []

    window_len = min(MAX_CLIP_SECONDS, max(float(MIN_CLIP_SECONDS), 90.0))
    window_len = min(window_len, duration)
    anchors = []

    speech_items = []
    for seg in transcript or []:
        try:
            start = max(0.0, float(seg.get("start", 0)))
            end = min(duration, float(seg.get("end", start)))
            if end <= start:
                continue
            text = re.sub(r"\s+", " ", str(seg.get("text", ""))).strip()
            speech_items.append({"start": start, "end": end, "text": text})
        except (TypeError, ValueError):
            continue

    visual_items = []
    for item in observations or []:
        try:
            ts = max(0.0, min(duration, float(item.get("time", 0))))
            description = str(item.get("observation", "")).strip()
            if description:
                visual_items.append({"time": ts, "text": description})
        except (TypeError, ValueError):
            continue

    def add_anchor(center, score, title, reason):
        start = max(0.0, min(duration - window_len, center - window_len / 2))
        end = min(duration, start + window_len)
        if end - start >= MIN_CLIP_SECONDS:
            anchors.append({
                "start": start,
                "end": end,
                "score": max(1, min(100, int(score))),
                "title": title,
                "reason": reason,
            })

    exciting = re.compile(
        r"смех|сме[её]т|шут|смеш|неожидан|удив|вау|побед|ошиб|реакц|"
        r"эмоц|крич|спор|важн|резк|laugh|funny|wow|surpris|reaction|win|fail",
        re.IGNORECASE,
    )

    for seg in speech_items:
        center = (seg["start"] + seg["end"]) / 2
        left, right = center - window_len / 2, center + window_len / 2
        nearby = [x for x in speech_items if x["end"] >= left and x["start"] <= right]
        word_count = sum(len(x["text"].split()) for x in nearby)
        combined = " ".join(x["text"] for x in nearby)
        score = 44 + min(22, word_count // 8) + (12 if exciting.search(combined) else 0)
        add_anchor(
            center, score, "Момент с активной речью",
            "Резервный выбор по активности и содержанию речи; оценка приблизительная."
        )

    for item in visual_items:
        center = item["time"]
        nearby = [x for x in visual_items if abs(x["time"] - center) <= window_len / 2]
        combined = " ".join(x["text"] for x in nearby)
        score = 48 + min(18, len(nearby) * 3) + (12 if exciting.search(combined) else 0)
        add_anchor(
            center, score, "Заметный визуальный момент",
            "Резервный выбор по описаниям кадров; оценка приблизительная."
        )

    # If several anchors point to the same section, keep only its strongest candidate.
    anchors.sort(key=lambda x: x["score"], reverse=True)
    selected = []
    for item in anchors:
        if all(item["end"] <= old["start"] or item["start"] >= old["end"] for old in selected):
            selected.append(item)
        if len(selected) >= count:
            break
    selected.sort(key=lambda x: x["start"])
    return selected


def choose_clips(duration: float, transcript, observations, count: int):
    # Groq's TPM limit counts the maximum completion budget as well as input.
    # Sample across the whole timeline and keep every field short so a long
    # stream cannot create an oversized single request.
    def evenly_sample(items, limit):
        items = list(items or [])
        if len(items) <= limit:
            return items
        if limit <= 1:
            return [items[0]]
        indexes = [round(i * (len(items) - 1) / (limit - 1)) for i in range(limit)]
        return [items[i] for i in indexes]

    speech = [
        {"start": round(float(x.get("start", 0)), 1),
         "end": round(float(x.get("end", 0)), 1),
         "text": re.sub(r"\\s+", " ", str(x.get("text", ""))).strip()[:120]}
        for x in evenly_sample(transcript, 100)
    ]
    visual = [
        {"time": round(float(x.get("time", 0)), 1),
         "observation": re.sub(r"\\s+", " ", str(x.get("observation", ""))).strip()[:100]}
        for x in evenly_sample(observations, 50)
    ]
    prompt = f"""
Ты помогаешь выбрать интересные моменты из видео длительностью {duration:.1f} секунд.
Нужно выбрать до {count} клипов. Не будь чрезмерно строгим: если есть связная речь,
действие или заметное событие, выбери подходящий фрагмент. Не возвращай пустой список,
если в данных есть хотя бы один пригодный момент.
Данные ниже — подсказки с таймкодами, а не полный видеоряд.
Речь: {json.dumps(speech, ensure_ascii=False)}
Кадры: {json.dumps(visual, ensure_ascii=False)}
Верни только JSON-объект с ключом clips. Каждый элемент должен иметь:
start (секунды), end (секунды), score (целое 1..100), reason (краткая причина),
title (короткое название).
Правила:
- Длительность каждого клипа строго от 60 до 120 секунд (1–2 минуты); если источник позволяет, предпочитай 90–110 секунд.
- Все таймкоды должны находиться внутри видео.
- Выбирай наиболее содержательные фрагменты, но не требуй, чтобы момент был сенсационным.
- Не перекрывай клипы. Если видео короткое, верни один лучший фрагмент.
- Если данных мало, выбери наиболее осмысленный фрагмент, а не пустой список.
"""
    prompt += (
        "\n\nФормат ответа: "
        '{"clips":[{"start":0,"end":90,"score":70,"reason":"Краткая причина","title":"Название"}]}. '
        'Если видео короче 60 секунд, верни {"clips":[]}.'
    )

    result = None
    raw = ""
    try:
        # Keep the completion reservation small: the previous 6,000/8,000
        # token budgets alone pushed requests over the 8,000 TPM ceiling.
        result = groq.chat.completions.create(
            model=GROQ_TEXT_MODEL,
            messages=[{"role": "user", "content": prompt}],
            temperature=0.1,
            reasoning_effort="low",
            reasoning_format="hidden",
            response_format={"type": "json_object"},
            max_completion_tokens=1200,
        )
        choice = result.choices[0]
        raw = (choice.message.content or "").strip()
        if not raw:
            log.warning(
                "Groq returned empty clip-selection output: finish_reason=%s usage=%s",
                choice.finish_reason, getattr(result, "usage", None)
            )
    except Exception as e:
        # A rate-limit or temporary API error should not stop local clip
        # selection; use transcript/frame heuristics instead.
        log.warning("Groq clip selection failed; using local fallback: %s", e)
        return fallback_choose_clips(duration, transcript, observations, count)

    if not raw:
        log.warning("Groq gave no clip-selection content; using local fallback.")
        return fallback_choose_clips(duration, transcript, observations, count)

    raw = re.sub(r"^\s*\x60{3}(?:json)?\s*|\s*\x60{3}\s*$", "", raw, flags=re.IGNORECASE)
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        match = re.search(r"\{[\s\S]*\}", raw)
        if not match:
            log.warning("Groq response did not contain a JSON object; using local fallback.")
            return fallback_choose_clips(duration, transcript, observations, count)
        try:
            data = json.loads(match.group(0))
        except json.JSONDecodeError:
            log.warning("Groq returned malformed JSON; using local fallback.")
            return fallback_choose_clips(duration, transcript, observations, count)

    clips = data.get("clips", []) if isinstance(data, dict) else data
    if not isinstance(clips, list):
        log.warning("Groq JSON did not contain a clips list; using local fallback.")
        return fallback_choose_clips(duration, transcript, observations, count)

    cleaned = []
    for item in clips:
        try:
            start = max(0.0, min(duration, float(item["start"])))
            end = max(start, min(duration, float(item["end"])))
            if duration < MIN_CLIP_SECONDS:
                continue
            # Prefer a lively 90-second excerpt when the source permits it.
            # Hard limits remain 60–120 seconds for compatibility with the bot.
            desired_min = 90.0 if duration >= 90.0 else float(MIN_CLIP_SECONDS)
            if end - start < desired_min:
                center = (start + end) / 2.0
                start = max(0.0, center - desired_min / 2.0)
                end = min(duration, start + desired_min)
                start = max(0.0, end - desired_min)
            if end - start > MAX_CLIP_SECONDS:
                center = (start + end) / 2.0
                start = max(0.0, center - MAX_CLIP_SECONDS / 2.0)
                end = min(duration, start + MAX_CLIP_SECONDS)
                start = max(0.0, end - MAX_CLIP_SECONDS)
            if MIN_CLIP_SECONDS <= end - start <= MAX_CLIP_SECONDS:
                cleaned.append({
                    "start": start, "end": end,
                    "score": max(1, min(100, int(item.get("score", 50)))),
                    "reason": str(item.get("reason", "Интересный момент"))[:240],
                    "title": str(item.get("title", "Лучший момент"))[:80],
                })
        except (KeyError, TypeError, ValueError):
            continue

    cleaned.sort(key=lambda x: x["score"], reverse=True)
    selected = []
    for item in cleaned:
        if all(item["end"] <= old["start"] or item["start"] >= old["end"] for old in selected):
            selected.append(item)
        if len(selected) >= count:
            break

    if not selected:
        log.warning("Groq returned no valid clip timestamps; using local fallback.")
        return fallback_choose_clips(duration, transcript, observations, count)

    return sorted(selected, key=lambda x: x["start"])


def make_srt(transcript, start: float, end: float, path: Path):
    """Write ASS subtitles positioned in the lower panel, with important words in red."""
    def stamp(seconds):
        cs = int(max(0, seconds) * 100)
        h, rem = divmod(cs, 360000)
        m, rem = divmod(rem, 6000)
        s, centi = divmod(rem, 100)
        return f"{h}:{m:02}:{s:02}.{centi:02}"

    important = {"ВАЖНО", "СРОЧНО", "НИКОГДА", "ВСЕГДА", "СЕКРЕТ",
                 "ОШИБКА", "БЕСПЛАТНО", "ПОЧЕМУ", "ТОП"}
    rows = [
        "[Script Info]", "ScriptType: v4.00+", "PlayResX: 1080", "PlayResY: 1920",
        "WrapStyle: 2", "ScaledBorderAndShadow: yes", "",
        "[V4+ Styles]",
        "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding",
        "Style: Default,DejaVu Sans,58,&H00FFFFFF,&H000000FF,&H00101010,&H80000000,-1,0,0,0,100,100,0,0,1,4,1,5,50,50,0,1",
        "", "[Events]",
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text"
    ]
    for seg in transcript or []:
        try:
            a, b = float(seg["start"]), float(seg["end"])
        except (KeyError, TypeError, ValueError):
            continue
        if b <= start or a >= end:
            continue
        text = re.sub(r"\s+", " ", str(seg.get("text", ""))).strip()
        if not text:
            continue
        words = []
        for word in text.split():
            clean = re.sub(r"[^А-ЯЁA-Z]", "", word.upper())
            escaped = word.replace("{", "\\{").replace("}", "\\}")
            if clean in important:
                words.append("{\\c&H000000FF&}" + escaped + "{\\c&H00FFFFFF&}")
            else:
                words.append(escaped)
        # Keep each subtitle cue compact; ASS wraps naturally at two lines.
        caption = " ".join(words)
        if len(caption) > 110:
            caption = caption[:107].rsplit(" ", 1)[0] + "…"
        cue_start = max(0.0, a - start)
        cue_end = max(cue_start + 0.05, min(end - start, b - start))
        rows.append(f"Dialogue: 0,{stamp(cue_start)},{stamp(cue_end)},Default,,0,0,0,,{{\\pos(540,1440)}}{caption}")

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(rows) + "\n", encoding="utf-8")


def render_clip(video: Path, clip: dict, transcript, out_dir: Path, index: int, subtitles: bool, banner: Path = None, lower_bg: Path = None, progress_callback=None):
    target = out_dir / f"clip_{index:02}.mp4"
    start, end = float(clip["start"]), float(clip["end"]); duration = end-start
    # Keep input options attached to their inputs; -t is an OUTPUT limit and
    # must be placed after every -i. This is especially important with a
    # looped lower-background video, otherwise FFmpeg may keep rendering too long.
    args = ["-ss", f"{start:.3f}", "-i", str(video)]
    has_bg = bool(lower_bg and lower_bg.exists()); has_banner = bool(banner and banner.exists())
    if has_bg: args += ["-stream_loop", "-1", "-i", str(lower_bg)]
    banner_input = 2 if has_bg else 1
    if has_banner: args += ["-i", str(banner)]
    # Render in vertical 1080×1920 at 30 fps as requested.
    graph = "[0:v]fps=30,scale=1080:960:flags=fast_bilinear:force_original_aspect_ratio=increase,crop=1080:960[top];"
    if has_bg:
        graph += f"[1:v]fps=30,scale=1080:960:flags=fast_bilinear:force_original_aspect_ratio=increase,crop=1080:960,trim=duration={duration:.3f},setpts=PTS-STARTPTS[bottom];"
    else:
        # Use a solid black lower panel instead of generating a blurred copy.
        # This avoids an extra video scaling/blur branch and reduces CPU load.
        graph += "color=c=black:s=1080x960:r=30:d=3600[bottom];"
    graph += "[top][bottom]vstack=inputs=2[base];"
    if subtitles:
        srt=out_dir/f"clip_{index:02}.ass"; make_srt(transcript,start,end,srt)
        if srt.stat().st_size:
            escaped = str(srt.resolve()).replace("\\", "\\\\").replace(":", "\\:").replace("'", "\\'")
            # Place captions around the vertical center of the LOWER panel (y=960..1920),
            # leaving the main footage in the upper panel unobstructed.
            graph += f"[base]subtitles=filename='{escaped}':force_style='FontSize=58,Outline=4,Shadow=1,Alignment=5,MarginV=0'[captioned];"
        else: graph += "[base]null[captioned];"
    else: graph += "[base]null[captioned];"
    if has_banner:
        # The source Twitch VOD can be hours long, while each exported highlight
        # is short. Schedule the banner relative to THIS clip, not the VOD timeline.
        # It appears halfway through the resulting clip and stays visible to its end.
        # Play the uploaded green-screen banner once, starting 30 seconds before
        # the end: a 60s clip starts it at 0:30, a 120s clip at 1:30.
        banner_start = max(0.0, duration - 30.0)
        graph += f"[{banner_input}:v]fps=30,setpts=PTS-STARTPTS+{banner_start:.3f}/TB,scale=1080:1920:flags=fast_bilinear:force_original_aspect_ratio=decrease,format=rgba,colorkey=0x00FF00:0.22:0.12[key];[captioned][key]overlay=(W-w)/2:(H-h)/2:enable='gte(t,{banner_start:.3f})':eof_action=pass[vout]"
    else: graph += "[captioned]null[vout]"
    args += ["-t", f"{duration:.3f}", "-filter_complex",graph,"-map","[vout]","-map","0:a?","-c:v","libx264","-preset","veryfast","-b:v","1800k","-maxrate","2000k","-bufsize","4000k","-threads","2","-filter_complex_threads","2","-pix_fmt","yuv420p","-r","30","-c:a","aac","-b:a","96k","-ac","2","-max_muxing_queue_size","2048","-movflags","+faststart",str(target)]
    run_ffmpeg(args, timeout=1200, progress_callback=progress_callback, total_duration=duration)
    source_has_audio=probe_video(video)[1]; output_has_audio=probe_video(target)[1]
    qc_video_output(target, duration, source_has_audio, banner=has_banner)
    if source_has_audio and not output_has_audio:
        target.unlink(missing_ok=True); raise RuntimeError("Не удалось сохранить звуковую дорожку в клипе.")
    return target


def make_telegram_upload_safe(path: Path):
    """Compress clips if needed to fit Telegram's cloud Bot API upload limit."""
    if not path.exists() or path.stat().st_size == 0:
        raise RuntimeError("Готовый клип пустой — отправлять нечего.")
    if path.stat().st_size <= TELEGRAM_UPLOAD_LIMIT_BYTES:
        return path
    compact = path.with_name(path.stem + "_telegram.mp4")
    try:
        run_ffmpeg([
            "-i", str(path), "-map", "0:v:0", "-map", "0:a?",
            "-c:v", "libx264", "-preset", "veryfast",
            "-b:v", "1300k", "-maxrate", "1500k", "-bufsize", "3000k",
            "-threads", "2", "-pix_fmt", "yuv420p", "-r", "30",
            "-c:a", "aac", "-b:a", "80k", "-ac", "2",
            "-movflags", "+faststart", str(compact)
        ], timeout=900)
        if not compact.exists() or compact.stat().st_size == 0:
            raise RuntimeError("FFmpeg не создал сжатую копию клипа.")
        if compact.stat().st_size > TELEGRAM_UPLOAD_LIMIT_BYTES:
            raise RuntimeError(
                f"Клип всё ещё слишком большой для Telegram: {compact.stat().st_size / 1024 / 1024:.1f} МБ."
            )
        compact.replace(path)
        return path
    finally:
        compact.unlink(missing_ok=True)


def qc_video_output(path: Path, expected_duration: float, source_has_audio: bool, banner: bool = False):
    """Lightweight post-render QC: dimensions, duration, frame rate and audio presence."""
    import subprocess
    probe = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries",
         "format=duration:stream=codec_type,width,height,avg_frame_rate",
         "-of", "json", str(path)],
        capture_output=True, text=True, timeout=60
    )
    if probe.returncode != 0:
        raise RuntimeError("QC: не удалось проверить готовый клип через ffprobe.")
    try:
        data = json.loads(probe.stdout or "{}")
        streams = data.get("streams", [])
        video_stream = next(x for x in streams if x.get("codec_type") == "video")
        actual_duration = float((data.get("format") or {}).get("duration") or 0)
        fps_text = str(video_stream.get("avg_frame_rate", "0/1"))
        numerator, denominator = fps_text.split("/", 1)
        fps = float(numerator) / max(float(denominator), 1.0)
    except (ValueError, TypeError, StopIteration, json.JSONDecodeError):
        raise RuntimeError("QC: готовый клип имеет некорректные или неполные метаданные.") from None
    if (int(video_stream.get("width", 0)), int(video_stream.get("height", 0))) != (1080, 1920):
        raise RuntimeError("QC: итоговое разрешение отличается от 1080×1920.")
    if not (MIN_CLIP_SECONDS <= actual_duration <= MAX_CLIP_SECONDS + 1):
        raise RuntimeError(f"QC: длительность клипа {actual_duration:.1f} сек. вне диапазона 60–120 сек.")
    if abs(fps - 30) > 0.2:
        raise RuntimeError(f"QC: частота кадров {fps:.2f} FPS вместо 30 FPS.")
    if source_has_audio and not any(x.get("codec_type") == "audio" for x in streams):
        raise RuntimeError("QC: в исходном видео был звук, но в готовом клипе аудиодорожка отсутствует.")
    if banner and not (path.exists() and path.stat().st_size > 0):
        raise RuntimeError("QC: включён баннер, но итоговый файл пуст.")


async def process_video(message: Message, source: Path, workdir: Path, user_id: int):
    s = settings_for(user_id)
    await message.answer("🔎 Получил видео. Проверяю длительность и анализирую кадры и звук. Это может занять время.")
    try:
        duration, has_audio = await asyncio.to_thread(probe_video, source)
        frames = await asyncio.to_thread(extract_frames, source, workdir, duration)
        observations = []
        for i in range(0, len(frames), 3):
            try:
                batch = frames[i:i+3]
                found = await asyncio.to_thread(analyze_frame_batch, batch)
                observations.extend(found)
                # Stay below the typical Free-tier vision request-per-minute limit.
                if i + 3 < len(frames):
                    await asyncio.sleep(2.1)
            except Exception as e:
                log.warning("Vision batch failed: %s", e)
        transcript = []
        if has_audio:
            status = await message.answer("🎧 Кадры просмотрены. Распознаю речь и ищу подходящие фрагменты…")
            transcript = await asyncio.to_thread(transcribe_audio, source, workdir)
            await status.delete()
        if not observations and not transcript:
            raise RuntimeError("Не удалось получить данные для анализа. Проверь, что Groq поддерживает выбранные модели.")
        clips = await asyncio.to_thread(choose_clips, duration, transcript, observations, s["count"])
        if not clips:
            await message.answer(
                "Не получилось автоматически определить подходящие фрагменты. "
                "В этом видео недостаточно распознанной речи или описаний кадров."
            )
            return
        status = await message.answer(
            f"✂️ Нашёл {len(clips)} моментов. Собираю клипы 1080×1920…"
        )
        for idx, clip in enumerate(clips, 1):
            clip_start, clip_end = float(clip["start"]), float(clip["end"])
            clip_duration = max(0.1, clip_end - clip_start)
            last_update = {"percent": -1, "time": 0.0}

            async def update_render_progress(fraction):
                percent = min(99, max(0, int(fraction * 100)))
                now = asyncio.get_running_loop().time()
                if percent < 100 and percent - last_update["percent"] < 5 and now - last_update["time"] < 4:
                    return
                last_update["percent"] = percent
                last_update["time"] = now
                await status.edit_text(
                    f"🎬 Клип {idx}/{len(clips)} — примерно {percent}% готово\\n"
                    f"⏱ Фрагмент: {int(clip_start//60):02}:{int(clip_start%60):02} — "
                    f"{int(clip_end//60):02}:{int(clip_end%60):02}\\n"
                    "Формат 1080×1920, 9:16."
                )

            loop = asyncio.get_running_loop()
            def progress_from_thread(fraction):
                loop.call_soon_threadsafe(
                    lambda: asyncio.create_task(update_render_progress(fraction))
                )

            await status.edit_text(f"🎬 Начинаю монтаж клипа {idx}/{len(clips)} — 0%")
            media_dir = user_media_dir(user_id)
            banner = media_dir / "banner.mp4"; lower_bg = media_dir / "background.mp4"
            target = await asyncio.to_thread(render_clip, source, clip, transcript, workdir, idx, s["subtitles"],
                                             banner if banner.exists() else None,
                                             lower_bg if lower_bg.exists() else None,
                                             progress_from_thread)
            await asyncio.to_thread(make_telegram_upload_safe, target)
            caption = (
                f"🎬 <b>{str(clip.get('title', 'Интересный момент'))[:120]}</b>\\n"
                f"⭐ Интересность: <b>{int(clip.get('score', 0))}/100</b>\\n"
                f"⏱ {int(clip['start']//60):02}:{int(clip['start']%60):02} — "
                f"{int(clip['end']//60):02}:{int(clip['end']%60):02}\\n"
                f"💡 {str(clip.get('reason', ''))[:350]}"
            )
            try:
                await message.answer_video(FSInputFile(target), caption=caption, supports_streaming=True)
            except Exception as video_error:
                log.exception("Telegram video upload failed; trying document upload: %s", video_error)
                try:
                    await message.answer_document(
                        FSInputFile(target),
                        caption=f"🎬 Клип {idx}/{len(clips)}. Видео отправлено как файл."
                    )
                except Exception as document_error:
                    log.exception("Telegram document upload also failed: %s", document_error)
                    await message.answer(
                        f"⚠️ Клип {idx} создан, но Telegram не смог его принять "
                        f"({target.stat().st_size / 1024 / 1024:.1f} МБ).\\n"
                        f"Видео: {str(video_error)[:250]}\\nФайл: {str(document_error)[:250]}"
                    )
                    return
            await status.edit_text(f"✅ Клип {idx}/{len(clips)} готов и отправлен.")
        await asyncio.to_thread(record_completed_video, user_id, len(clips))
        await message.answer("✅ Готово! Оценка интересности — ориентир ИИ, а не гарантия просмотров.")
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


async def accept_source(message: Message, user_id: int, source_path: Path):
    if user_id in active_users:
        await message.answer("⏳ Я уже обрабатываю твоё видео. Дождись окончания.")
        source_path.unlink(missing_ok=True)
        return
    active_users.add(user_id)
    workdir = source_path.parent
    try:
        await process_video(message, source_path, workdir, user_id)
    except Exception as e:
        log.exception("Video processing failed")
        text = str(e)
        if len(text) > 900:
            text = text[-900:]
        await message.answer("❌ Не удалось обработать видео.\n" + text)
    finally:
        active_users.discard(user_id)
        shutil.rmtree(workdir, ignore_errors=True)


@dp.callback_query(F.data.startswith("twitch_"))
async def twitch_download_choice(callback: CallbackQuery):
    user_id = callback.from_user.id
    url = pending_twitch_downloads.get(user_id)

    if callback.data == "twitch_cancel":
        pending_twitch_downloads.pop(user_id, None)
        await callback.message.edit_text("Загрузка отменена.")
        await callback.answer()
        return

    if not url:
        await callback.answer("Ссылка устарела. Отправь её ещё раз.", show_alert=True)
        return
    if user_id in active_users:
        await callback.answer("Сначала дождись завершения текущей обработки.", show_alert=True)
        return

    mode = callback.data.removeprefix("twitch_")
    if mode not in ("first", "middle", "full"):
        await callback.answer("Неизвестный вариант.", show_alert=True)
        return

    pending_twitch_downloads.pop(user_id, None)
    active_users.add(user_id)
    workdir = Path(tempfile.mkdtemp(prefix="svm_twitch_", dir=DATA_DIR))
    try:
        if mode == "first":
            status_text = "⬇️ Загружаю первый час трансляции. После загрузки сразу начну анализ и нарезку."
        elif mode == "middle":
            status_text = "⬇️ Определяю длительность и загружаю средний час трансляции. После загрузки сразу начну анализ и нарезку."
        else:
            status_text = (
                "⚠️ Загружаю всю запись/трансляцию. Это может занять очень много времени "
                "и потребовать значительный объём памяти. Если эфир ещё идёт, загрузка может "
                "продолжаться до его завершения. После загрузки сразу начну нарезку."
            )
        await callback.message.edit_text(status_text)
        source = await asyncio.to_thread(download_twitch_url, url, workdir, mode)
        await callback.message.answer("✅ Загрузка завершена. ✂️ Сразу начинаю анализ и нарезку…")
        await process_video(callback.message, source, workdir, user_id)
    except Exception as e:
        log.exception("Twitch download/processing failed")
        error_text = str(e)
        if len(error_text) > 900:
            error_text = error_text[-900:]
        await callback.message.answer("❌ Не удалось скачать или обработать трансляцию Twitch.\n" + error_text)
    finally:
        active_users.discard(user_id)
        shutil.rmtree(workdir, ignore_errors=True)
        await callback.answer()


@dp.message(CommandStart())
async def start(message: Message):
    await message.answer(
        "Привет! 🎬 Я <b>Short Video Maker</b>.\n\n"
        "Нажми «Нарезка» и отправь ссылку на завершённый стрим Twitch. "
        "Также можно отправить видеофайл.\n\n"
        "Настройки можно изменить кнопкой ниже.",
        reply_markup=start_keyboard()
    )




@dp.message(F.text.regexp(r"(?i)^админ панель$"))
async def admin_panel_text(message: Message):
    if (message.text or "").strip().casefold() != "админ панель":
        return
    if not is_admin(message.from_user):
        await message.answer("⛔ Эта команда доступна только администратору.")
        return
    await message.answer("🛠 <b>Панель администратора</b>", reply_markup=admin_keyboard())


@dp.callback_query(F.data == "admin_panel")
async def admin_panel_callback(callback: CallbackQuery):
    if not is_admin(callback.from_user):
        await callback.answer("Нет доступа.", show_alert=True)
        return
    await callback.message.edit_text("🛠 <b>Панель администратора</b>", reply_markup=admin_keyboard())
    await callback.answer()


@dp.callback_query(F.data == "admin_stats")
async def admin_stats_callback(callback: CallbackQuery):
    if not is_admin(callback.from_user):
        await callback.answer("Нет доступа.", show_alert=True)
        return
    with db_connect() as conn:
        total = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        since = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
        new = conn.execute("SELECT COUNT(*) FROM users WHERE first_seen>=?", (since,)).fetchone()[0]
        videos = conn.execute("SELECT COALESCE(SUM(videos_processed),0) FROM users").fetchone()[0]
        clips = conn.execute("SELECT COALESCE(SUM(clips_made),0) FROM users").fetchone()[0]
        banned = conn.execute("SELECT COUNT(*) FROM users WHERE banned=1").fetchone()[0]
    await callback.message.edit_text(
        f"📊 <b>Статистика</b>\n👥 Пользователей: <b>{total}</b>"
        f"\n🆕 Новых за 24 часа: <b>{new}</b>\n🎞 Обработано видео: <b>{videos}</b>"
        f"\n✂️ Создано клипов: <b>{clips}</b>\n🚫 Заблокировано: <b>{banned}</b>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="👥 Пользователи", callback_data="admin_users_0")],
            [InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_panel")]
        ])
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("admin_users_"))
async def admin_users_callback(callback: CallbackQuery):
    if not is_admin(callback.from_user):
        await callback.answer("Нет доступа.", show_alert=True)
        return
    page = max(0, int(callback.data.rsplit("_", 1)[1]))
    size = 8
    with db_connect() as conn:
        total = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        rows = [dict(x) for x in conn.execute(
            "SELECT user_id, username, first_name, videos_processed, clips_made, banned FROM users "
            "ORDER BY first_seen DESC LIMIT ? OFFSET ?", (size, page * size)).fetchall()]
    lines = [f"👥 <b>Пользователи</b> — {total}"]
    buttons = []
    for row in rows:
        name = "@" + row["username"] if row["username"] else (row["first_name"] or "Без имени")
        lines.append(f"{'🚫' if row['banned'] else '✅'} <b>{name}</b>\nID: <code>{row['user_id']}</code> · видео: {row['videos_processed']} · клипы: {row['clips_made']}")
        label = ("🔓 Разблокировать " if row["banned"] else "🚫 Заблокировать ") + name[:16]
        buttons.append([InlineKeyboardButton(text=label, callback_data=f"admin_ban_{row['user_id']}_{page}")])
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text="⬅️", callback_data=f"admin_users_{page-1}"))
    if (page + 1) * size < total:
        nav.append(InlineKeyboardButton(text="➡️", callback_data=f"admin_users_{page+1}"))
    if nav:
        buttons.append(nav)
    buttons.append([InlineKeyboardButton(text="⬅️ В админ-панель", callback_data="admin_panel")])
    await callback.message.edit_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
    await callback.answer()


@dp.callback_query(F.data.startswith("admin_ban_"))
async def admin_ban_callback(callback: CallbackQuery):
    if not is_admin(callback.from_user):
        await callback.answer("Нет доступа.", show_alert=True)
        return
    try:
        parts = callback.data.split("_")
        target_id, page = int(parts[2]), int(parts[3])
    except (ValueError, IndexError):
        await callback.answer("Некорректная команда.", show_alert=True)
        return
    if target_id == callback.from_user.id:
        await callback.answer("Нельзя заблокировать самого себя.", show_alert=True)
        return
    with db_connect() as conn:
        row = conn.execute("SELECT banned FROM users WHERE user_id=?", (target_id,)).fetchone()
        if not row:
            await callback.answer("Пользователь не найден.", show_alert=True)
            return
        banned = 0 if row["banned"] else 1
        conn.execute("UPDATE users SET banned=? WHERE user_id=?", (banned, target_id))
    await callback.answer("Пользователь заблокирован." if banned else "Пользователь разблокирован.")
    # CallbackQuery.data is immutable in aiogram; render the updated page directly.
    size = 8
    with db_connect() as conn:
        total = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        rows = [dict(x) for x in conn.execute(
            "SELECT user_id, username, first_name, videos_processed, clips_made, banned FROM users "
            "ORDER BY first_seen DESC LIMIT ? OFFSET ?", (size, page * size)).fetchall()]
    lines = [f"👥 <b>Пользователи</b> — {total}"]
    buttons = []
    for row in rows:
        name = "@" + row["username"] if row["username"] else (row["first_name"] or "Без имени")
        lines.append(f"{'🚫' if row['banned'] else '✅'} <b>{name}</b>\\nID: <code>{row['user_id']}</code> · видео: {row['videos_processed']} · клипы: {row['clips_made']}")
        label = ("🔓 Разблокировать " if row["banned"] else "🚫 Заблокировать ") + name[:16]
        buttons.append([InlineKeyboardButton(text=label, callback_data=f"admin_ban_{row['user_id']}_{page}")])
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton(text="⬅️", callback_data=f"admin_users_{page-1}"))
    if (page + 1) * size < total:
        nav.append(InlineKeyboardButton(text="➡️", callback_data=f"admin_users_{page+1}"))
    if nav:
        buttons.append(nav)
    buttons.append([InlineKeyboardButton(text="⬅️ В админ-панель", callback_data="admin_panel")])
    await callback.message.edit_text("\\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))


@dp.callback_query(F.data == "start_cut")
async def start_cut_callback(callback: CallbackQuery):
    awaiting_twitch_link.add(callback.from_user.id)
    await callback.message.answer(
        "✂️ Отправь ссылку на <b>завершённый стрим Twitch</b> (VOD).\n"
        "Затем выберешь первый час, средний час или всю запись."
    )
    await callback.answer()

@dp.callback_query(F.data.in_({"media_banner", "media_background"}))
async def choose_media_upload(callback: CallbackQuery):
    pending_media_upload[callback.from_user.id] = "banner" if callback.data == "media_banner" else "background"
    prompt = ("Отправь видео с ровным зелёным фоном для баннера." if callback.data == "media_banner"
              else "Отправь видео для нижней половины клипов.")
    await callback.message.answer(prompt)
    await callback.answer()


@dp.message(F.video)
async def save_settings_video(message: Message):
    mode = pending_media_upload.get(message.from_user.id)
    if mode:
        await save_user_media(message, message.video.file_id, mode)
    else:
        raise SkipHandler


@dp.message(F.document)
async def save_settings_document(message: Message):
    mode = pending_media_upload.get(message.from_user.id)
    if not mode:
        raise SkipHandler
    doc=message.document
    if not ((doc.mime_type or "").startswith("video/") or (doc.file_name or "").lower().endswith((".mp4",".mov",".mkv",".webm"))):
        await message.answer("Нужен видеофайл."); return
    await save_user_media(message, doc.file_id, mode)


async def save_user_media(message: Message, file_id: str, mode: str):
    user_id=message.from_user.id; folder=user_media_dir(user_id)
    target=folder/("banner.mp4" if mode=="banner" else "background.mp4")
    temp=folder/f"upload_{uuid.uuid4().hex}.mp4"; normalized=folder/f"normalized_{uuid.uuid4().hex}.mp4"
    try:
        tg=await bot.get_file(file_id); await bot.download_file(tg.file_path,destination=temp)
        await asyncio.to_thread(run_ffmpeg,["-i",str(temp),"-an","-vf","fps=30","-c:v","libx264","-preset","ultrafast","-pix_fmt","yuv420p","-movflags","+faststart",str(normalized)],300)
        normalized.replace(target)
        await message.answer("✅ Видео сохранено.",reply_markup=settings_keyboard(user_id))
    except Exception as e:
        log.exception("Media upload failed"); await message.answer("Не удалось сохранить видео: "+str(e)[-350:])
    finally:
        temp.unlink(missing_ok=True); normalized.unlink(missing_ok=True); pending_media_upload.pop(user_id,None)


@dp.callback_query(F.data == "settings")
async def settings_callback(callback: CallbackQuery):
    await callback.message.edit_text("⚙️ <b>Настройки клипов</b>\nВыбери субтитры и количество клипов:", reply_markup=settings_keyboard(callback.from_user.id))
    await callback.answer()


@dp.callback_query(F.data == "toggle_sub")
async def toggle_sub(callback: CallbackQuery):
    s = settings_for(callback.from_user.id)
    s["subtitles"] = not s["subtitles"]
    await callback.message.edit_reply_markup(reply_markup=settings_keyboard(callback.from_user.id))
    await callback.answer("Настройка обновлена")


@dp.callback_query(F.data.startswith("count_"))
async def set_count(callback: CallbackQuery):
    n = int(callback.data.split("_", 1)[1])
    if n not in (1, 3, 5, 10):
        await callback.answer("Недопустимое количество", show_alert=True)
        return
    settings_for(callback.from_user.id)["count"] = n
    await callback.message.edit_reply_markup(reply_markup=settings_keyboard(callback.from_user.id))
    await callback.answer(f"Буду искать до {n} клипов")


@dp.callback_query(F.data == "settings_done")
async def settings_done(callback: CallbackQuery):
    await callback.message.edit_text("✅ Настройки сохранены для этого запуска бота. Отправь видео или ссылку.")
    await callback.answer()


@dp.callback_query(F.data == "help")
async def help_callback(callback: CallbackQuery):
    await callback.message.answer(
        "📌 <b>Как пользоваться</b>\n"
        "1. Отправь видео как файл или пришли публичную ссылку.\n"
        "2. В настройках выбери субтитры и количество клипов.\n"
        "3. Дождись анализа — бот отправит выбранные фрагменты с оценкой 1–100.\n\n"
        f"Длительность итогового клипа: 60–120 секунд; ограничение исходной записи: до {MAX_VIDEO_MINUTES} минут и {MAX_DOWNLOAD_MB} МБ для ссылок. "
        "Лимит Telegram на скачивание файлов ботом также действует."
    )
    await callback.answer()


@dp.message(F.video)
async def video_message(message: Message):
    user_id = message.from_user.id
    if message.video.file_size and message.video.file_size > 20 * 1024 * 1024:
        await message.answer("Telegram Bot API позволяет боту скачивать файлы размером до 20 МБ. Для больших видео пришли публичную ссылку.")
        return
    workdir = Path(tempfile.mkdtemp(prefix="svm_", dir=DATA_DIR))
    path = workdir / "uploaded_video.mp4"
    try:
        file = await bot.get_file(message.video.file_id)
        await bot.download_file(file.file_path, destination=path)
    except Exception as e:
        shutil.rmtree(workdir, ignore_errors=True)
        await message.answer("Не удалось скачать видео из Telegram. Попробуй отправить его как документ или ссылку.\n" + str(e)[:400])
        return
    if path.stat().st_size > 20 * 1024 * 1024:
        shutil.rmtree(workdir, ignore_errors=True)
        await message.answer("Telegram Bot API позволяет боту скачивать файлы размером до 20 МБ. Для больших видео пришли публичную ссылку.")
        return
    await accept_source(message, user_id, path)


@dp.message(F.document)
async def document_message(message: Message):
    doc = message.document
    name = (doc.file_name or "").lower()
    if not (name.endswith((".mp4", ".mov", ".mkv", ".webm", ".m4v")) or (doc.mime_type or "").startswith("video/")):
        await message.answer("Пришли видеофайл (MP4, MOV, MKV или WEBM) либо публичную ссылку.")
        return
    if doc.file_size and doc.file_size > 20 * 1024 * 1024:
        await message.answer("Telegram Bot API позволяет боту скачивать файлы размером до 20 МБ. Для больших видео пришли публичную ссылку.")
        return
    user_id = message.from_user.id
    workdir = Path(tempfile.mkdtemp(prefix="svm_", dir=DATA_DIR))
    path = workdir / (Path(doc.file_name or "video.mp4").name)
    try:
        file = await bot.get_file(doc.file_id)
        await bot.download_file(file.file_path, destination=path)
    except Exception as e:
        shutil.rmtree(workdir, ignore_errors=True)
        await message.answer("Не удалось скачать файл из Telegram: " + str(e)[:400])
        return
    await accept_source(message, user_id, path)


@dp.message(F.text)
async def text_message(message: Message):
    text = (message.text or "").strip()
    if not text.startswith(("http://", "https://")):
        await message.answer("Отправь видео файлом или публичную ссылку на видео.")
        return
    user_id = message.from_user.id
    if user_id in active_users:
        await message.answer("⏳ Сначала дождись завершения текущего видео.")
        return

    if user_id in awaiting_twitch_link:
        if not is_twitch_stream_url(text):
            await message.answer("Нужна ссылка на завершённую запись Twitch (VOD). Попробуй ещё раз.")
            return
        awaiting_twitch_link.discard(user_id)

    if is_twitch_stream_url(text):
        pending_twitch_downloads[user_id] = text
        await message.answer(
            "🎮 <b>Какую часть трансляции скачать?</b>\n\n"
            "• Первый час — начало завершённой записи (VOD).\n"
            "• Средний час — час из середины завершённой записи (VOD).\n"
            "• Весь стрим — для активного эфира загрузка начнётся с текущего момента "
            "и продолжится до его завершения; это может занять много времени.\n\n"
            "У активного эфира Twitch может не хранить предыдущие часы, поэтому выбрать "
            "их до появления VOD не получится. После загрузки бот автоматически начнёт анализ и нарезку.",
            reply_markup=twitch_download_keyboard()
        )
        return

    workdir = Path(tempfile.mkdtemp(prefix="svm_", dir=DATA_DIR))
    active_users.add(user_id)
    try:
        await message.answer("⬇️ Скачиваю видео по ссылке…")
        source = await asyncio.to_thread(download_url, text, workdir)
        await process_video(message, source, workdir, user_id)
    except Exception as e:
        log.exception("URL processing failed")
        await message.answer("❌ Не удалось обработать ссылку.\n" + str(e)[-900:])
    finally:
        active_users.discard(user_id)
        shutil.rmtree(workdir, ignore_errors=True)


async def health(request):
    return web.Response(text="OK")


async def on_startup(app):
    await bot.set_webhook(
        f"{WEBHOOK_URL}/telegram/webhook",
        secret_token=WEBHOOK_SECRET or None,
        drop_pending_updates=True
    )
    log.info("Telegram webhook configured")


def create_app():
    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    app.on_startup.append(on_startup)
    SimpleRequestHandler(
        dispatcher=dp,
        bot=bot,
        secret_token=WEBHOOK_SECRET or None,
        handle_in_background=True
    ).register(app, path="/telegram/webhook")
    setup_application(app, dp, bot=bot)
    return app


if __name__ == "__main__":
    init_stats_db()
    if not WEBHOOK_URL:
        raise RuntimeError("Set WEBHOOK_URL to your Render service URL, for example https://your-service.onrender.com")
    web.run_app(create_app(), host="0.0.0.0", port=PORT)