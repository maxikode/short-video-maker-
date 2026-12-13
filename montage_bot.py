import asyncio
import logging
import os
import shutil
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart
from aiogram.types import Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton, FSInputFile
from aiogram.exceptions import TelegramBadRequest

TOKEN = os.getenv("BOT_TOKEN")
MAX_UPLOAD_MB = max(1, min(20, int(os.getenv("MAX_UPLOAD_MB", "20"))))
if not TOKEN:
    raise RuntimeError("Не задана переменная окружения BOT_TOKEN")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("montage")
bot = Bot(TOKEN)
dp = Dispatcher()

# Per-user temporary state. Input files remain until reset or service restart.
sessions: dict[int, dict] = {}
# Limit CPU-heavy FFmpeg jobs on small Render instances.
RENDER_SEMAPHORE = asyncio.Semaphore(max(1, int(os.getenv("MAX_CONCURRENT_RENDERS", "1"))))
UPLOAD_ROOT = Path(tempfile.gettempdir()) / "montage_bot"
UPLOAD_TYPES = {
    "banner": ("🟩 Баннер", "banner"),
    "background": ("🌄 Фон снизу", "background"),
    "main": ("🎬 Основное видео", "main"),
}


def get_session(user_id: int) -> dict:
    """Return a normalized session structure for this user."""
    state = sessions.setdefault(user_id, {})
    state.setdefault("files", {})
    return state


def menu(user_id: int) -> InlineKeyboardMarkup:
    state = get_session(user_id)
    files = state["files"]
    def label(key, title):
        return ("✅ " if files.get(key) and Path(files[key]).is_file() else "➕ ") + title
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=label("banner", "Добавить баннер"), callback_data="upload:banner")],
        [InlineKeyboardButton(text=label("background", "Добавить фон снизу"), callback_data="upload:background")],
        [InlineKeyboardButton(text=label("main", "Добавить основное видео"), callback_data="upload:main")],
        [InlineKeyboardButton(text="🎞 Собрать видео", callback_data="render")],
        [InlineKeyboardButton(text="🔄 Сбросить файлы", callback_data="reset")],
    ])


@dp.message(CommandStart())
async def start(message: Message):
    get_session(message.from_user.id)
    await message.answer(
        "Привет! Это отдельный бот для монтажа видео.\n\n"
        "Загрузи три файла: баннер с зелёным фоном, видео для нижней половины "
        "и основное видео. Затем нажми «Собрать видео».",
        reply_markup=menu(message.from_user.id),
    )


@dp.callback_query(F.data.startswith("upload:"))
async def choose_upload(callback: CallbackQuery):
    key = callback.data.split(":", 1)[1]
    if key not in UPLOAD_TYPES:
        await callback.answer("Неизвестный тип файла", show_alert=True)
        return
    state = get_session(callback.from_user.id)
    if state.get("rendering") or state.get("uploading"):
        await callback.answer("Сначала дождись завершения текущей операции.", show_alert=True)
        return
    state["awaiting"] = key
    prompts = {
        "banner": "Отправь видео баннера. Желательно, чтобы фон был ровного зелёного цвета.",
        "background": "Отправь видео, которое будет занимать нижнюю половину итогового ролика.",
        "main": "Отправь основное видео. Оно будет размещено в верхней половине.",
    }
    await callback.answer()
    await callback.message.answer(prompts[key])


@dp.callback_query(F.data == "reset")
async def reset(callback: CallbackQuery):
    current = get_session(callback.from_user.id)
    if current.get("rendering") or current.get("uploading"):
        await callback.answer("Нельзя сбрасывать файлы во время загрузки или монтажа.", show_alert=True)
        return
    old = sessions.pop(callback.from_user.id, {})
    for path in old.get("files", {}).values():
        try:
            Path(path).unlink(missing_ok=True)
        except OSError:
            pass
    sessions[callback.from_user.id] = {"files": {}}
    await callback.answer("Файлы сброшены")
    await callback.message.answer("Загрузи новые видео:", reply_markup=menu(callback.from_user.id))


async def get_video_file(message: Message):
    # The user has already selected a video slot, so accept Telegram documents
    # even when Telegram reports a missing or generic MIME type.
    if message.video:
        return message.video
    if message.document:
        return message.document
    return None


@dp.message(F.video | F.document)
async def receive_video(message: Message):
    user_id = message.from_user.id
    state = get_session(user_id)
    key = state.get("awaiting")
    if state.get("rendering") or state.get("uploading"):
        await message.answer("⏳ Уже идёт загрузка или монтаж. Дождись завершения операции.")
        return
    if key not in UPLOAD_TYPES:
        await message.answer("Сначала выбери, какой файл добавить, с помощью кнопок меню.", reply_markup=menu(user_id))
        return
    media = await get_video_file(message)
    if not media:
        await message.answer("Нужен видеофайл MP4, MOV или другой поддерживаемый Telegram формат.")
        return
    if message.document:
        filename = (message.document.file_name or "").lower()
        mime = (message.document.mime_type or "").lower()
        if not (filename.endswith((".mp4", ".mov", ".mkv", ".webm", ".m4v")) or mime.startswith("video/")):
            await message.answer("Документ не похож на видео. Пришли MP4, MOV, MKV или WEBM.")
            return
    size = getattr(media, "file_size", 0) or 0
    if size > MAX_UPLOAD_MB * 1024 * 1024:
        await message.answer(f"Файл слишком большой. Лимит этого бота — {MAX_UPLOAD_MB} МБ.")
        return

    work = UPLOAD_ROOT / str(user_id)
    work.mkdir(parents=True, exist_ok=True)
    state["uploading"] = True
    suffix = Path(getattr(media, "file_name", "") or "upload.mp4").suffix or ".mp4"
    target = work / f"{key}{suffix}"
    temporary = work / f".{key}.uploading"
    try:
        tg_file = await bot.get_file(media.file_id)
        await bot.download_file(tg_file.file_path, destination=temporary)
        if not temporary.is_file() or temporary.stat().st_size == 0:
            raise RuntimeError("Telegram вернул пустой файл.")
        probe = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "v:0",
             "-show_entries", "stream=codec_type", "-of", "csv=p=0", str(temporary)],
            capture_output=True, text=True, timeout=30
        )
        if probe.returncode != 0 or not probe.stdout.strip():
            raise ValueError("Файл не содержит читаемого видеопотока.")
        os.replace(temporary, target)
    except Exception as exc:
        temporary.unlink(missing_ok=True)
        state["uploading"] = False
        log.exception("Telegram download/validation failed for user %s", user_id)
        await message.answer("Не удалось сохранить видео. Проверь файл и попробуй ещё раз.\n" + str(exc)[:300])
        return

    state["uploading"] = False
    files = state["files"]
    previous = files.get(key)
    # A previous upload can be the same target path, already atomically replaced.
    # Only remove a stale previous path when it is different from the new target.
    if previous and Path(previous) != target:
        Path(previous).unlink(missing_ok=True)
    files[key] = str(target)
    state.pop("awaiting", None)
    saved_count = sum(
        1 for name in UPLOAD_TYPES
        if files.get(name) and Path(files[name]).is_file()
    )
    log.info("Saved %s for user %s at %s (%s/%s files)", key, user_id, target, saved_count, len(UPLOAD_TYPES))
    await message.answer(
        f"✅ Файл «{UPLOAD_TYPES[key][0]}» сохранён.\n"
        f"Добавлено файлов: {saved_count}/{len(UPLOAD_TYPES)}.",
        reply_markup=menu(user_id)
    )


def probe_duration(path: Path) -> float:
    p = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries", "format=duration",
         "-of", "default=noprint_wrappers=1:nokey=1", str(path)],
        capture_output=True, text=True, timeout=30, check=True
    )
    value = float(p.stdout.strip())
    if value <= 0:
        raise ValueError("Не удалось определить длительность основного видео.")
    return value


def render(main: Path, background: Path, banner: Path, output: Path, progress_callback=None):
    duration = probe_duration(main)
    # The montage bot is intended for short clips, not full-length streams.
    if duration <= 0:
        raise ValueError("Не удалось определить длительность основного видео.")
    if duration > 180:
        raise ValueError(
            f"Основное видео длится {duration / 60:.1f} мин. "
            "Максимальная длительность для монтажа — 3 минуты. "
            "Сначала обрежь видео до нужного фрагмента."
        )

    # Place the complete banner clip once: halfway through a 1-minute
    # montage, or at 01:30 for longer (up to 3-minute) montages.
    banner_start = 30 if duration <= 90 else 90
    graph = (
        "[0:v]scale=1080:960:force_original_aspect_ratio=increase,"
        "crop=1080:960,setsar=1[top];"
        "[1:v]scale=1080:960:force_original_aspect_ratio=increase,"
        "crop=1080:960,setsar=1[bottom];"
        "[top][bottom]vstack=inputs=2[base];"
        "[2:v]chromakey=0x00FF00:0.22:0.08,"
        "scale=378:-2,setpts=PTS-STARTPTS+" + str(banner_start) + "/TB[badge];"
        "[base][badge]overlay=(W-w)/2:(H-h)/2:"
        "eof_action=pass:shortest=0[v]"
    )
    cmd = [
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
        "-stats_period", "1", "-progress", "pipe:1",
        "-filter_complex_threads", "2",
        "-i", str(main), "-stream_loop", "-1", "-i", str(background),
        "-i", str(banner),
        "-filter_complex", graph, "-map", "[v]", "-map", "0:a?",
        "-t", f"{duration:.3f}", "-c:v", "libx264", "-preset", "ultrafast",
        "-crf", "27", "-threads", "2", "-pix_fmt", "yuv420p", "-r", "30",
        "-c:a", "aac", "-b:a", "128k", "-movflags", "+faststart",
        str(output),
    ]

    # FFmpeg reports its actual media timestamp, allowing a real percentage
    # instead of a guessed timer. Keep stderr in a temporary file to avoid
    # blocking the progress pipe if FFmpeg prints a long error.
    import time
    started = time.monotonic()
    last_percent = -1
    with tempfile.TemporaryFile(mode="w+t") as error_log:
        process = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=error_log,
            text=True, bufsize=1
        )
        timed_out = threading.Event()

        def stop_after_timeout():
            if process.poll() is None:
                timed_out.set()
                process.kill()

        watchdog = threading.Timer(900, stop_after_timeout)
        watchdog.daemon = True
        watchdog.start()
        try:
            for line in process.stdout:
                if time.monotonic() - started > 900:
                    process.kill()
                    process.wait()
                    raise TimeoutError(
                        "Монтаж превысил лимит 15 минут и был остановлен. "
                        "Попробуй видео меньшего размера или меньшей длительности."
                    )
                if line.startswith("out_time_ms="):
                    try:
                        elapsed = int(line.split("=", 1)[1].strip()) / 1_000_000
                        percent = max(0, min(99, int(elapsed / duration * 100)))
                        if percent != last_percent:
                            last_percent = percent
                            if progress_callback:
                                progress_callback(percent)
                    except (ValueError, ZeroDivisionError):
                        pass
            return_code = process.wait()
        except Exception:
            if process.poll() is None:
                process.kill()
                process.wait()
            raise
        finally:
            watchdog.cancel()
        if timed_out.is_set():
            raise TimeoutError(
                "Монтаж превысил лимит 15 минут и был остановлен. "
                "Попробуй видео меньшего размера или меньшей длительности."
            )
        if return_code:
            error_log.seek(0)
            error_text = error_log.read()
            raise RuntimeError((error_text or "FFmpeg завершился с ошибкой")[-2500:])

    if not output.exists() or output.stat().st_size == 0:
        raise RuntimeError("FFmpeg не создал итоговый видеофайл.")
    if progress_callback:
        progress_callback(100)
    return duration


@dp.callback_query(F.data == "render")
async def render_callback(callback: CallbackQuery):
    user_id = callback.from_user.id
    state = get_session(user_id)
    files = state["files"]
    missing = [UPLOAD_TYPES[k][0] for k in UPLOAD_TYPES if not files.get(k) or not Path(files[k]).exists()]
    if missing:
        await callback.answer("Не хватает файлов", show_alert=True)
        await callback.message.answer("Сначала добавь: " + ", ".join(missing), reply_markup=menu(user_id))
        return
    if state.get("rendering") or state.get("uploading"):
        await callback.answer("Сначала дождись завершения загрузки или текущего монтажа.", show_alert=True)
        return

    state["rendering"] = True
    await callback.answer()
    status = await callback.message.answer("⏳ Монтаж поставлен в очередь. Ожидаю свободный слот…")
    output = UPLOAD_ROOT / str(user_id) / "montage_output.mp4"
    try:
        async with RENDER_SEMAPHORE:
            await status.edit_text("⏳ Начинаю монтаж. Время зависит от длительности и размера файлов.")
            loop = asyncio.get_running_loop()
            progress_updates = asyncio.Queue()

            def report_progress(percent: int):
                loop.call_soon_threadsafe(progress_updates.put_nowait, percent)

            render_task = asyncio.create_task(asyncio.to_thread(
                render, Path(files["main"]), Path(files["background"]),
                Path(files["banner"]), output, report_progress
            ))
            last_shown = -1
            while not render_task.done():
                try:
                    percent = await asyncio.wait_for(progress_updates.get(), timeout=1.5)
                    if percent != last_shown:
                        filled = percent // 10
                        bar = "█" * filled + "░" * (10 - filled)
                        try:
                            await status.edit_text(f"🎞 Монтирую видео…\\n[{bar}] {percent}%")
                            last_shown = percent
                        except Exception:
                            # A Telegram edit/network hiccup must not abort FFmpeg.
                            log.warning("Could not update progress message for user %s", user_id)
                except asyncio.TimeoutError:
                    continue
            await render_task
            await status.edit_text("📤 Монтаж завершён. Отправляю видео…")
            try:
                await callback.message.answer_video(FSInputFile(output), supports_streaming=True)
            except TelegramBadRequest:
                await callback.message.answer_document(FSInputFile(output), caption="Готовое видео")
            await status.edit_text("✅ Готово! Видео собрано.")
    except Exception as exc:
        log.exception("Montage failed for user %s", user_id)
        try:
            await status.edit_text(f"❌ Не удалось собрать видео: {str(exc)[:900]}")
        except Exception:
            pass
    finally:
        state["rendering"] = False
        output.unlink(missing_ok=True)


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = b'{"status":"ok","service":"montage-bot"}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        return


def start_health_server():
    port = int(os.getenv("PORT", "10000"))
    server = ThreadingHTTPServer(("0.0.0.0", port), HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()


async def main():
    # Sessions are in memory; stale files from a previous process cannot be
    # referenced safely after restart, so remove this bot's old temp workspace.
    shutil.rmtree(UPLOAD_ROOT, ignore_errors=True)
    UPLOAD_ROOT.mkdir(parents=True, exist_ok=True)
    start_health_server()
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())


if __name__ == "__main__":
    asyncio.run(main())
