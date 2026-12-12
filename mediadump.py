# MediaDump — выкачивает фото/видео из канала (в т.ч. приватного) и его
# обсуждений (комментариев под постами) в указанную папку с раскладкой по датам,
# контролем свободного места, проверкой целостности, live-прогрессом и автопродолжением.
#
# Команды:
#   .mddump <id|@user> [путь]      запустить/продолжить выгрузку с курсора
#   .mdsync <id|@user> [путь]      проверить весь канал и докачать только отсутствующие/битые файлы
#   .mdcheck [путь] [delete]       локальная проверка целостности фото/видео на диске (без ТГ)
#   .mdstop                        остановить выгрузку (выключает автопродолжение)
#   .mdstatus                      статус выгрузки, live-прогресс, скорость и место
#   .mdpath [путь]                 показать/задать базовую папку сохранения
#   .mdlimit <max_mb> [free_mb]    лимит выгрузки (0 = без лимита) и мин. остаток диска
#   .mdcomments [off|both|only]    режим комментариев (off / посты+комменты / только комменты)
#   .mdcursor [id] [post_id]       показать или вручную задать стартовый post_id
#   .mdreset [id|all]              сбросить курсор канала (качать заново)
#
# Настройки также доступны через .config MediaDump.
# Для максимальной скорости установите cryptg: pip install cryptg

import asyncio
import logging
import mimetypes
import os
import re
import shutil
import time
from pathlib import Path

from herokutl.errors import (
    FileReferenceExpiredError,
    FloodWaitError,
    MessageNotModifiedError,
    MsgIdInvalidError,
)
from herokutl.tl.types import (
    DocumentAttributeFilename,
    DocumentAttributeVideo,
    Message,
)

from .. import loader, utils

logger = logging.getLogger(__name__)

CHUNK_TIMEOUT_SEC = 60  # защита от зависания потока (например при затупе WARP/прокси)
MAX_NET_RETRIES = 3
MAX_REF_RETRIES = 3

try:
    import cryptg  # noqa: F401

    HAS_CRYPTG = True
except ImportError:
    HAS_CRYPTG = False

try:
    from PIL import Image
except ImportError:
    Image = None

IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".gif"}
MP4_EXTS = {".mp4", ".m4v", ".mov"}
EBML_EXTS = {".webm", ".mkv"}


def _sanitize_name(name: str) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]+', "_", name).strip(" ._")
    return cleaned[:64] or "channel"


def _fmt_bytes(num: int | float) -> str:
    size = float(max(0, num))
    for unit in ("Б", "КБ", "МБ", "ГБ", "ТБ"):
        if size < 1024 or unit == "ТБ":
            return f"{size:.1f} {unit}" if unit != "Б" else f"{int(size)} {unit}"
        size /= 1024
    return f"{int(num)} Б"


def _count_files_and_bytes(path: Path) -> tuple[int, int]:
    if not path.exists():
        return 0, 0
    count = 0
    total_bytes = 0
    for root, _, files in os.walk(path):
        for name in files:
            if name.endswith(".part"):
                continue
            count += 1
            try:
                total_bytes += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return count, total_bytes


def _pick_extension(msg: Message) -> str:
    if msg.photo:
        return ".jpg"
    doc = getattr(msg, "document", None)
    if doc:
        for attr in getattr(doc, "attributes", []) or []:
            if isinstance(attr, DocumentAttributeFilename) and attr.file_name:
                ext = Path(attr.file_name).suffix
                if ext:
                    return ext.lower()
        mime = getattr(doc, "mime_type", "") or ""
        if mime:
            ext = mimetypes.guess_extension(mime)
            if ext:
                return ".jpg" if ext == ".jpe" else ext.lower()
        if msg.video or msg.video_note:
            return ".mp4"
    return ".bin"


def _media_kind(msg: Message) -> str | None:
    if msg.photo:
        return "photo"
    if msg.gif:
        return "gif"
    if msg.video or msg.video_note:
        return "video"
    doc = getattr(msg, "document", None)
    if doc:
        mime = getattr(doc, "mime_type", "") or ""
        if mime.startswith("image/"):
            return "photo"
        if mime.startswith("video/"):
            return "video"
        for attr in getattr(doc, "attributes", []) or []:
            if isinstance(attr, DocumentAttributeVideo):
                return "video"
        return "document"
    return None


def _media_size(msg: Message) -> int:
    doc = getattr(msg, "document", None)
    if doc and getattr(doc, "size", None):
        return int(doc.size)
    if msg.file and getattr(msg.file, "size", None):
        return int(msg.file.size)
    return 0


def _verify_mp4_boxes(path: Path, size: int) -> tuple[bool, str]:
    """Быстрая проверка контейнера MP4/MOV по таблице атомов ISO BMFF (без декодирования видео)."""
    if size < 16:
        return False, "слишком маленький файл (<16 байт)"

    has_moov = False
    has_media = False
    offset = 0

    with open(path, "rb") as f:
        while offset < size:
            rem = size - offset
            if rem < 8:
                f.seek(offset)
                tail = f.read(rem)
                if has_moov and has_media and tail.strip(b"\x00") == b"":
                    break
                return False, f"оборван заголовок атома на {offset}/{size}"

            f.seek(offset)
            hdr = f.read(16)
            if len(hdr) < 8:
                return False, "неожиданный EOF при чтении заголовка атома"

            box_size = int.from_bytes(hdr[:4], "big")
            box_type = hdr[4:8]

            if box_size == 0 and box_type == b"\x00\x00\x00\x00":
                # Допускаем нулевой паддинг в самом конце валидного файла
                if has_moov and has_media and rem <= 1024:
                    f.seek(offset)
                    if f.read(rem).strip(b"\x00") == b"":
                        break
                return False, f"нулевой заголовок атома на смещении {offset}"

            if offset == 0 and box_type not in (
                b"ftyp",
                b"styp",
                b"moov",
                b"mdat",
                b"wide",
                b"free",
                b"skip",
            ):
                return False, f"некорректный стартовый атом {box_type!r}"

            if box_size == 1:
                if len(hdr) < 16:
                    return False, "оборван 64-битный размер атома"
                box_size = int.from_bytes(hdr[8:16], "big")
                min_hdr = 16
            elif box_size == 0:
                box_size = rem
                min_hdr = 8
            else:
                min_hdr = 8

            if box_size < min_hdr:
                return False, f"некорректный размер атома ({box_size})"
            if offset + box_size > size:
                atom_name = box_type.decode("latin1", "replace")
                return False, f"оборван атом {atom_name} ({size} из {offset + box_size} байт)"

            if box_type == b"moov":
                has_moov = True
            elif box_type in (b"mdat", b"moof"):
                has_media = True

            offset += box_size

    if not has_moov:
        return False, "отсутствует moov (недокачан индекс видео)"
    if not has_media:
        return False, "отсутствует mdat/moof (нет видеопотока)"
    return True, "ok"


def _verify_media_file(path: Path) -> tuple[bool, str]:
    """Проверяет физическую целостность медиафайла на диске."""
    try:
        if not path.exists():
            return False, "файл не существует"
        size = path.stat().st_size
        if size <= 0:
            return False, "пустой файл (0 байт)"

        ext = (
            Path(path.name[:-5]).suffix
            if path.name.lower().endswith(".part")
            else path.suffix
        ).lower()
        if ext in IMAGE_EXTS:
            if ext in (".jpg", ".jpeg"):
                with open(path, "rb") as f:
                    if f.read(2) != b"\xff\xd8":
                        return False, "нет SOI-маркера JPEG"
            if Image is not None:
                with Image.open(path) as img:
                    img.load()
                return True, "ok"
            if ext in (".jpg", ".jpeg"):
                with open(path, "rb") as f:
                    f.seek(max(0, size - 2))
                    if f.read(2) != b"\xff\xd9":
                        return False, "нет EOI-маркера конца JPEG"
            return True, "ok"

        if ext in MP4_EXTS:
            return _verify_mp4_boxes(path, size)

        if ext in EBML_EXTS:
            if size < 32:
                return False, "слишком маленький WebM/MKV"
            with open(path, "rb") as f:
                if f.read(4) != b"\x1a\x45\xdf\xa3":
                    return False, "нет заголовка EBML (WebM/MKV)"
            return True, "ok"

        return True, "ok"
    except Exception as e:
        return False, str(e)


def _is_file_complete(path: Path, msg: Message, est_size: int) -> bool:
    if not path.exists():
        return False
    actual = path.stat().st_size
    if actual <= 0:
        return False
    if getattr(msg, "document", None) and est_size > 0 and actual != est_size:
        return False
    ok, _ = _verify_media_file(path)
    return ok


def _scan_directory_integrity(root: Path, delete_bad: bool = False) -> dict:
    """Обходит папку на диске и ищет битые медиафайлы и осиротевшие .part."""
    checked = 0
    ok_count = 0
    part_files: list[Path] = []
    corrupt_files: list[tuple[Path, str]] = []
    deleted = 0

    if not root.exists():
        return {
            "checked": 0,
            "ok": 0,
            "parts": 0,
            "corrupt": [],
            "deleted": 0,
        }

    for p in root.rglob("*"):
        if not p.is_file():
            continue
        if p.name.endswith(".part"):
            part_files.append(p)
            if delete_bad:
                try:
                    p.unlink(missing_ok=True)
                    deleted += 1
                except OSError:
                    pass
            continue

        checked += 1
        valid, reason = _verify_media_file(p)
        if valid:
            ok_count += 1
        else:
            corrupt_files.append((p, reason))
            if delete_bad:
                try:
                    p.unlink(missing_ok=True)
                    deleted += 1
                except OSError:
                    pass

    return {
        "checked": checked,
        "ok": ok_count,
        "parts": len(part_files),
        "corrupt": corrupt_files,
        "deleted": deleted,
    }


def _cleanup_part_files(root: Path) -> int:
    removed = 0
    if not root.exists():
        return 0
    for p in root.rglob("*.part"):
        try:
            p.unlink(missing_ok=True)
            removed += 1
        except OSError:
            pass
    return removed


def _has_comments(msg: Message) -> bool:
    replies = getattr(msg, "replies", None)
    return bool(
        replies
        and getattr(replies, "comments", False)
        and (getattr(replies, "replies", 0) or 0) > 0
    )


@loader.tds
class MediaDumpMod(loader.Module):
    """Выкачивает фото и видео из приватных/публичных каналов и их комментариев в локальную папку по датам"""

    strings = {"name": "MediaDump"}

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "base_path",
                str(Path.home() / "tg_dumps"),
                "Базовая папка для сохранения (например /mnt/dumpdisk/tg)",
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "date_format",
                "%Y-%m-%d",
                "Формат подпапки по дате (strftime, например %Y-%m-%d или %Y-%m)",
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "comments_mode",
                "both",
                "Режим обсуждений: off (только канал), both (пост + комменты), only (только комменты)",
                validator=loader.validators.Choice(["off", "both", "only"]),
            ),
            loader.ConfigValue(
                "group_post_folder",
                True,
                "Складывать пост с комментариями в отдельную подпапку post_<id> внутри даты",
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "auto_resume",
                True,
                "Автоматически продолжать активную выгрузку после рестарта бота или обновления модуля",
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "media_types",
                ["photo", "video"],
                "Какие типы медиа скачивать",
                validator=loader.validators.MultiChoice(
                    ["photo", "video", "gif", "document"]
                ),
            ),
            loader.ConfigValue(
                "max_total_mb",
                0,
                "Лимит выгрузки за запуск в МБ (0 = без лимита)",
                validator=loader.validators.Integer(minimum=0),
            ),
            loader.ConfigValue(
                "min_free_mb",
                500,
                "Минимальный остаток свободного места на диске в МБ (стоп при достижении)",
                validator=loader.validators.Integer(minimum=0),
            ),
            loader.ConfigValue(
                "max_file_mb",
                0,
                "Максимальный размер одного файла в МБ (0 = без лимита)",
                validator=loader.validators.Integer(minimum=0),
            ),
            loader.ConfigValue(
                "workers",
                2,
                "Сколько файлов в комментариях качать параллельно (1-4)",
                validator=loader.validators.Integer(minimum=1, maximum=4),
            ),
            loader.ConfigValue(
                "chunk_size_kb",
                512,
                "Размер чанка скачивания в КБ (128 / 256 / 512; при затупах WARP попробуй 256)",
                validator=loader.validators.Choice([128, 256, 512]),
            ),
            loader.ConfigValue(
                "delay",
                0,
                "Пауза между скачиваниями в секундах (0 = без паузы)",
                validator=loader.validators.Integer(minimum=0),
            ),
            loader.ConfigValue(
                "reverse",
                False,
                "Качать посты от старых к новым (False = от новых к старым)",
                validator=loader.validators.Boolean(),
            ),
        )
        self._task: asyncio.Task | None = None
        self._resume_task: asyncio.Task | None = None
        self._status_task: asyncio.Task | None = None
        self._start_lock = asyncio.Lock()
        self._stop_event = asyncio.Event()
        self._unloading = False
        self._active_downloads: dict[str, dict] = {}
        self._pending_files = 0
        self._pending_bytes = 0
        self._disk_scan_cache: tuple[str, float, int, int] = ("", 0.0, 0, 0)
        self._state: dict = {
            "running": False,
            "sync_mode": False,
            "reverse": False,
            "channel_id": None,
            "channel_title": "",
            "target_dir": "",
            "downloaded": 0,
            "skipped": 0,
            "bytes_downloaded": 0,
            "total_downloaded": 0,
            "total_bytes": 0,
            "last_id": 0,
            "max_post_id": 0,
            "posts_done": 0,
            "posts_total": 0,
            "current_post_id": 0,
            "post_comments_done": 0,
            "post_comments_total": 0,
            "last_error": "",
            "stop_reason": "",
            "started_at": 0.0,
        }

    async def client_ready(self):
        saved_base = self.get("saved_base_path")
        if saved_base and self.config["base_path"] == str(Path.home() / "tg_dumps"):
            self.config["base_path"] = saved_base

        if self.config["auto_resume"]:
            job = self.get("active_job")
            if isinstance(job, dict) and job.get("active"):
                self._resume_task = asyncio.create_task(self._auto_resume_job(job))

    async def on_unload(self):
        self._unloading = True
        self._stop_event.set()
        if self._status_task and not self._status_task.done():
            self._status_task.cancel()
        if self._resume_task and not self._resume_task.done():
            self._resume_task.cancel()
        if self._task and not self._task.done():
            self._task.cancel()

    async def _auto_resume_job(self, job: dict):
        try:
            await asyncio.sleep(5)
            cur_job = self.get("active_job")
            if (
                self._unloading
                or not (isinstance(cur_job, dict) and cur_job.get("active"))
                or (self._task and not self._task.done())
            ):
                return
            raw_target = str(job.get("raw_target") or job.get("channel_id") or "")
            if not raw_target:
                return
            base_dir = Path(
                job.get("base_dir")
                or self.get("saved_base_path")
                or self.config["base_path"]
            ).expanduser()
            entity = await self._resolve_channel(raw_target)
            cur_job = self.get("active_job")
            if self._unloading or not (isinstance(cur_job, dict) and cur_job.get("active")):
                return
            await self._start_job(
                entity,
                raw_target,
                base_dir,
                silent_notify=True,
                sync_mode=bool(job.get("sync_mode", False)),
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception("MediaDump: ошибка автопродолжения")
            self._state["last_error"] = f"auto_resume: {e}"

    def _get_cursor(self, channel_key: str) -> int:
        cursors = self.get("cursors", {}) or {}
        return int(cursors.get(channel_key, 0))

    def _set_cursor(self, channel_key: str, msg_id: int) -> None:
        cursors = dict(self.get("cursors", {}) or {})
        cursors[channel_key] = int(msg_id)
        self.set("cursors", cursors)

    def _get_channel_path(self, channel_key: str) -> str | None:
        paths = self.get("channel_paths", {}) or {}
        return paths.get(channel_key)

    def _set_channel_path(self, channel_key: str, base_dir: Path) -> None:
        paths = dict(self.get("channel_paths", {}) or {})
        paths[channel_key] = str(base_dir)
        self.set("channel_paths", paths)

    def _resolve_out_root(self, base_dir: Path, channel_key: str, title: str, entity_id: int) -> Path:
        """Возвращает стабильную папку канала, даже если название канала изменилось."""
        roots = dict(self.get("channel_roots", {}) or {})
        saved_root = roots.get(channel_key)
        if saved_root:
            saved_path = Path(saved_root)
            if saved_path.parent == base_dir and saved_path.exists():
                return saved_path

        if base_dir.exists():
            suffix = f"_{entity_id}"
            for child in base_dir.iterdir():
                if child.is_dir() and child.name.endswith(suffix):
                    roots[channel_key] = str(child)
                    self.set("channel_roots", roots)
                    return child

        out_root = base_dir / f"{_sanitize_name(title)}_{entity_id}"
        roots[channel_key] = str(out_root)
        self.set("channel_roots", roots)
        return out_root

    def _get_channel_stats(self, channel_key: str) -> dict:
        stats = self.get("channel_stats", {}) or {}
        return dict(stats.get(channel_key) or {"downloaded": 0, "bytes": 0})

    def _flush_channel_stats(self, channel_key: str) -> None:
        if self._pending_files <= 0 and self._pending_bytes <= 0:
            return
        all_stats = dict(self.get("channel_stats", {}) or {})
        cur = dict(all_stats.get(channel_key) or {"downloaded": 0, "bytes": 0})
        cur["downloaded"] = int(cur.get("downloaded", 0)) + self._pending_files
        cur["bytes"] = int(cur.get("bytes", 0)) + self._pending_bytes
        all_stats[channel_key] = cur
        self.set("channel_stats", all_stats)
        self._pending_files = 0
        self._pending_bytes = 0

    def _set_active_job(self, data: dict | None) -> None:
        if data is None:
            cur = dict(self.get("active_job") or {})
            cur["active"] = False
            self.set("active_job", cur)
        else:
            self.set("active_job", data)

    def _disk_usage_bytes(self, path: Path) -> tuple[int, int]:
        probe = path
        while not probe.exists() and probe.parent != probe:
            probe = probe.parent
        usage = shutil.disk_usage(probe)
        return usage.free, usage.total

    def _disk_free_bytes(self, path: Path) -> int:
        return self._disk_usage_bytes(path)[0]

    async def _resolve_channel(self, raw_target: str):
        raw = raw_target.strip()
        candidates: list[int | str] = []
        if re.fullmatch(r"-?\d+", raw):
            num = int(raw)
            candidates.append(num)
            if num > 0:
                candidates.append(int(f"-100{num}"))
        else:
            candidates.append(raw)

        for cand in candidates:
            try:
                return await self._client.get_entity(cand)
            except Exception:
                pass

        await self._client.get_dialogs(limit=None)
        last_err: Exception | None = None
        for cand in candidates:
            try:
                return await self._client.get_entity(cand)
            except Exception as e:
                last_err = e
        raise last_err or ValueError(f"Не найден канал: {raw_target}")

    async def _refresh_message(
        self, msg: Message, entity, post_id: int | None = None
    ) -> Message:
        peer = getattr(msg, "peer_id", None) or getattr(msg, "chat_id", None) or entity
        try:
            fresh = await self._client.get_messages(peer, ids=msg.id)
            if isinstance(fresh, list):
                fresh = fresh[0] if fresh else None
            if fresh and getattr(fresh, "media", None):
                return fresh
        except Exception:
            pass

        if post_id is not None and post_id != msg.id:
            async for item in self._client.iter_messages(
                entity,
                reply_to=post_id,
                min_id=msg.id - 1,
                max_id=msg.id + 1,
            ):
                if item.id == msg.id and getattr(item, "media", None):
                    return item

        raise FileNotFoundError(f"Сообщение {msg.id} удалено или недоступно")

    async def _sleep_or_stop(self, seconds: float) -> bool:
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            return True
        except asyncio.TimeoutError:
            return self._stop_event.is_set()

    async def _start_job(
        self,
        entity,
        raw_target: str,
        base_dir: Path,
        silent_notify: bool = False,
        sync_mode: bool = False,
    ) -> Path | None:
        async with self._start_lock:
            if self._task and not self._task.done():
                return None

            title = (
                getattr(entity, "title", None)
                or getattr(entity, "username", None)
                or str(entity.id)
            )
            channel_key = str(entity.id)
            base_dir.mkdir(parents=True, exist_ok=True)
            out_root = self._resolve_out_root(base_dir, channel_key, title, entity.id)
            out_root.mkdir(parents=True, exist_ok=True)

            await utils.run_sync(_cleanup_part_files, out_root)

            if self._task and not self._task.done():
                return None

            self._set_channel_path(channel_key, base_dir)
            self.set("saved_base_path", str(base_dir))
            self.config["base_path"] = str(base_dir)

            totals = self._get_channel_stats(channel_key)
            self._pending_files = 0
            self._pending_bytes = 0
            self._stop_event.clear()
            self._active_downloads.clear()
            self._state = {
                "running": True,
                "sync_mode": sync_mode,
                "reverse": bool(self.config["reverse"]),
                "channel_id": entity.id,
                "channel_title": title,
                "target_dir": str(out_root),
                "downloaded": 0,
                "skipped": 0,
                "bytes_downloaded": 0,
                "total_downloaded": totals["downloaded"],
                "total_bytes": totals["bytes"],
                "last_id": 0 if sync_mode else self._get_cursor(channel_key),
                "max_post_id": 0,
                "posts_done": 0,
                "posts_total": 0,
                "current_post_id": 0,
                "post_comments_done": 0,
                "post_comments_total": 0,
                "last_error": "",
                "stop_reason": "",
                "started_at": time.time(),
            }

            self._set_active_job(
                {
                    "active": True,
                    "sync_mode": sync_mode,
                    "channel_id": entity.id,
                    "raw_target": raw_target,
                    "base_dir": str(base_dir),
                    "target_dir": str(out_root),
                }
            )

            self._task = asyncio.create_task(
                self._dump_worker(entity, channel_key, out_root, sync_mode=sync_mode)
            )

        if silent_notify:
            try:
                mode_str = "докачка пропусков (sync)" if sync_mode else "обычный"
                await self._client.send_message(
                    self.tg_id,
                    "<b>MediaDump: автопродолжение после рестарта</b>\n"
                    f"Канал: <code>{utils.escape_html(title)}</code>\n"
                    f"Режим: <code>{mode_str}</code>\n"
                    f"Папка: <code>{utils.escape_html(str(out_root))}</code>\n"
                    f"Курсор старта: <code>{self._state['last_id']}</code>",
                )
            except Exception:
                pass
        return out_root

    async def _stream_to_file(
        self, msg: Message, part_path: Path, track_key: str, total_size: int, chunk_bytes: int
    ) -> bool:
        started = time.monotonic()
        display_name = part_path.name.removesuffix(".part")
        self._active_downloads[track_key] = {
            "name": display_name,
            "done": 0,
            "total": total_size,
            "speed": 0.0,
        }
        try:
            if getattr(msg, "document", None) and msg.media:
                done = 0
                it = self._client.iter_download(msg.media, request_size=chunk_bytes).__aiter__()
                f = await utils.run_sync(open, part_path, "wb")
                try:
                    while True:
                        if self._stop_event.is_set():
                            return False
                        try:
                            chunk = await asyncio.wait_for(
                                it.__anext__(), timeout=CHUNK_TIMEOUT_SEC
                            )
                        except StopAsyncIteration:
                            break
                        await utils.run_sync(f.write, chunk)
                        done += len(chunk)
                        elapsed = max(0.05, time.monotonic() - started)
                        self._active_downloads[track_key] = {
                            "name": display_name,
                            "done": done,
                            "total": total_size or done,
                            "speed": done / elapsed,
                        }
                finally:
                    try:
                        await utils.run_sync(f.close)
                    except BaseException:
                        f.close()
                        raise
                if not await utils.run_sync(_is_file_complete, part_path, msg, total_size):
                    actual = part_path.stat().st_size if part_path.exists() else 0
                    raise IOError(f"Битый или недокачанный файл ({actual}/{total_size} байт)")
                return True

            def _progress(received: int, total: int):
                elapsed = max(0.05, time.monotonic() - started)
                self._active_downloads[track_key] = {
                    "name": display_name,
                    "done": received,
                    "total": total or total_size,
                    "speed": received / elapsed,
                }

            saved = await asyncio.wait_for(
                msg.download_media(file=str(part_path), progress_callback=_progress),
                timeout=CHUNK_TIMEOUT_SEC * 2,
            )
            if not saved:
                return False
            saved_path = Path(saved)
            if saved_path != part_path and saved_path.exists():
                os.replace(saved_path, part_path)
            if not await utils.run_sync(_is_file_complete, part_path, msg, total_size):
                raise IOError("Битое изображение после скачивания")
            return True
        finally:
            self._active_downloads.pop(track_key, None)

    async def _download_one(
        self,
        msg: Message,
        entity,
        post_id: int,
        target_dir: Path,
        out_root: Path,
        allowed_types: set[str],
        max_total_bytes: int,
        min_free_bytes: int,
        max_file_bytes: int,
        chunk_bytes: int,
        delay: int,
        name_prefix: str = "",
    ) -> str | None:
        if self._stop_event.is_set():
            return "Остановлено пользователем"

        kind = _media_kind(msg)
        if not kind or kind not in allowed_types:
            return None

        est_size = _media_size(msg)
        if max_file_bytes and est_size > max_file_bytes:
            self._state["skipped"] += 1
            return None

        target_dir.mkdir(parents=True, exist_ok=True)
        ext = _pick_extension(msg)
        ts_part = msg.date.strftime("%H%M%S") if getattr(msg, "date", None) else "000000"
        filename = f"{name_prefix}{ts_part}_{msg.id}{ext}"
        final_path = target_dir / filename

        if final_path.exists():
            if await utils.run_sync(_is_file_complete, final_path, msg, est_size):
                self._state["skipped"] += 1
                return None
            logger.warning("MediaDump: найден битый файл %s, перекачиваю", final_path)
            final_path.unlink(missing_ok=True)

        free_now = self._disk_free_bytes(out_root)
        if min_free_bytes and (free_now - est_size) < min_free_bytes:
            return (
                f"Достигнут порог свободного места "
                f"(осталось {_fmt_bytes(free_now)})"
            )

        if (
            max_total_bytes
            and (self._state["bytes_downloaded"] + est_size) > max_total_bytes
            and self._state["downloaded"] > 0
        ):
            return (
                f"Достигнут лимит выгрузки "
                f"({_fmt_bytes(self._state['bytes_downloaded'])})"
            )

        part_path = target_dir / f"{filename}.part"
        track_key = str(msg.id)
        ok = False
        ref_retries = 0
        net_retries = 0

        while True:
            if self._stop_event.is_set():
                part_path.unlink(missing_ok=True)
                return "Остановлено пользователем"
            try:
                ok = await self._stream_to_file(
                    msg, part_path, track_key, est_size, chunk_bytes
                )
                break
            except FileReferenceExpiredError:
                part_path.unlink(missing_ok=True)
                ref_retries += 1
                if ref_retries > MAX_REF_RETRIES:
                    self._state["last_error"] = f"msg {msg.id}: FileReferenceExpired"
                    ok = False
                    break
                try:
                    msg = await self._refresh_message(msg, entity, post_id=post_id)
                except Exception as re_err:
                    self._state["last_error"] = f"refresh msg {msg.id}: {re_err}"
                    ok = False
                    break
            except FloodWaitError as e:
                wait_sec = e.seconds + 3
                logger.warning("MediaDump FloodWait: сплю %s с", wait_sec)
                self._state["last_error"] = f"FloodWait {e.seconds} с"
                if await self._sleep_or_stop(wait_sec):
                    part_path.unlink(missing_ok=True)
                    return "Остановлено пользователем"
            except (asyncio.TimeoutError, ConnectionError, OSError) as e:
                part_path.unlink(missing_ok=True)
                net_retries += 1
                self._state["last_error"] = f"сеть/таймаут msg {msg.id} ({net_retries}/{MAX_NET_RETRIES}): {e}"
                if net_retries > MAX_NET_RETRIES:
                    logger.warning("MediaDump: превышен лимит сетевых ретраев для msg %s: %s", msg.id, e)
                    ok = False
                    break
                await asyncio.sleep(3 * net_retries)
                # После долгого затупа мог протухнуть и file_reference — мягко обновим
                try:
                    msg = await self._refresh_message(msg, entity, post_id=post_id)
                except Exception:
                    pass
            except asyncio.CancelledError:
                part_path.unlink(missing_ok=True)
                raise
            except Exception as e:
                part_path.unlink(missing_ok=True)
                logger.exception("MediaDump: ошибка скачивания msg %s", msg.id)
                self._state["last_error"] = f"msg {msg.id}: {e}"
                ok = False
                break

        if self._stop_event.is_set():
            part_path.unlink(missing_ok=True)
            return "Остановлено пользователем"

        if not ok or not part_path.exists():
            part_path.unlink(missing_ok=True)
            self._state["skipped"] += 1
            return None

        file_size = part_path.stat().st_size
        os.replace(part_path, final_path)

        self._state["downloaded"] += 1
        self._state["bytes_downloaded"] += file_size
        self._state["total_downloaded"] += 1
        self._state["total_bytes"] += file_size
        self._pending_files += 1
        self._pending_bytes += file_size

        if max_total_bytes and self._state["bytes_downloaded"] >= max_total_bytes:
            return (
                f"Достигнут лимит выгрузки "
                f"({_fmt_bytes(self._state['bytes_downloaded'])})"
            )

        if delay > 0:
            await asyncio.sleep(delay)

        return None

    def _current_workers(self) -> int:
        try:
            return max(1, int(self.config["workers"] or 1))
        except (TypeError, ValueError):
            return 2

    async def _dump_comments(
        self,
        entity,
        post_msg: Message,
        target_dir: Path,
        out_root: Path,
        allowed_types: set[str],
        max_total_bytes: int,
        min_free_bytes: int,
        max_file_bytes: int,
        chunk_bytes: int,
        delay: int,
    ) -> str | None:
        net_tries = 0
        while True:
            try:
                comments: list[Message] = []
                async for comment in self._client.iter_messages(
                    entity, reply_to=post_msg.id, reverse=True
                ):
                    if self._stop_event.is_set():
                        return "Остановлено пользователем"
                    kind = _media_kind(comment)
                    if kind and kind in allowed_types:
                        comments.append(comment)
                break
            except FloodWaitError as e:
                wait_sec = e.seconds + 3
                self._state["last_error"] = f"FloodWait comments {e.seconds} с"
                if await self._sleep_or_stop(wait_sec):
                    return "Остановлено пользователем"
            except MsgIdInvalidError:
                return None
            except (asyncio.TimeoutError, ConnectionError, OSError) as e:
                net_tries += 1
                if net_tries > MAX_NET_RETRIES:
                    self._state["last_error"] = f"comments {post_msg.id}: {e}"
                    return None
                await asyncio.sleep(3 * net_tries)
            except Exception as e:
                logger.warning("MediaDump: не удалось прочитать комменты поста %s: %s", post_msg.id, e)
                self._state["last_error"] = f"comments {post_msg.id}: {e}"
                return None

        if not comments:
            return None

        self._state["current_post_id"] = post_msg.id
        self._state["post_comments_done"] = 0
        self._state["post_comments_total"] = len(comments)
        try:
            if len(comments) == 1:
                res = await self._download_one(
                    comments[0],
                    entity,
                    post_msg.id,
                    target_dir,
                    out_root,
                    allowed_types,
                    max_total_bytes,
                    min_free_bytes,
                    max_file_bytes,
                    chunk_bytes,
                    delay,
                )
                self._state["post_comments_done"] = 1
                return res

            comments_iter = iter(comments)
            active_tasks: set[asyncio.Task] = set()
            stop_reason: str | None = None
            exhausted = False

            async def _run_one(c: Message) -> str | None:
                if stop_reason or self._stop_event.is_set():
                    return None
                return await self._download_one(
                    c,
                    entity,
                    post_msg.id,
                    target_dir,
                    out_root,
                    allowed_types,
                    max_total_bytes,
                    min_free_bytes,
                    max_file_bytes,
                    chunk_bytes,
                    delay,
                )

            try:
                while not stop_reason and not self._stop_event.is_set():
                    target_workers = self._current_workers()
                    while not exhausted and len(active_tasks) < target_workers:
                        try:
                            c = next(comments_iter)
                        except StopIteration:
                            exhausted = True
                            break
                        active_tasks.add(asyncio.create_task(_run_one(c)))

                    if not active_tasks:
                        break

                    done, active_tasks = await asyncio.wait(
                        active_tasks, return_when=asyncio.FIRST_COMPLETED
                    )
                    for task in done:
                        self._state["post_comments_done"] += 1
                        res = task.result()
                        if res and not stop_reason:
                            stop_reason = res
            except asyncio.CancelledError:
                for task in active_tasks:
                    task.cancel()
                raise
            finally:
                if active_tasks:
                    if stop_reason or self._stop_event.is_set():
                        for task in active_tasks:
                            task.cancel()
                    await asyncio.gather(*active_tasks, return_exceptions=True)

            return stop_reason
        finally:
            self._state["current_post_id"] = 0
            self._state["post_comments_done"] = 0
            self._state["post_comments_total"] = 0

    async def _dump_worker(
        self, entity, channel_key: str, out_root: Path, sync_mode: bool = False
    ):
        allowed_types = set(self.config["media_types"] or ["photo", "video"])
        max_total_bytes = int(self.config["max_total_mb"]) * 1024 * 1024
        min_free_bytes = int(self.config["min_free_mb"]) * 1024 * 1024
        max_file_bytes = int(self.config["max_file_mb"]) * 1024 * 1024
        chunk_bytes = int(self.config["chunk_size_kb"] or 512) * 1024
        delay = int(self.config["delay"])
        reverse = bool(self.config["reverse"])
        date_fmt = self.config["date_format"] or "%Y-%m-%d"
        comments_mode = self.config["comments_mode"] or "both"
        group_post_folder = bool(self.config["group_post_folder"])

        current_cursor = 0 if sync_mode else self._get_cursor(channel_key)
        stop_reason = (
            "Проверка канала завершена (все пропуски докачаны)"
            if sync_mode
            else "Канал выгружен полностью"
        )
        page_net_errors = 0

        try:
            out_root.mkdir(parents=True, exist_ok=True)
            try:
                latest_msgs = await self._client.get_messages(entity, limit=1)
                if latest_msgs:
                    self._state["max_post_id"] = latest_msgs[0].id
                    total_cnt = getattr(latest_msgs, "total", 0) or 0
                    if total_cnt:
                        self._state["posts_total"] = total_cnt
            except Exception:
                pass

            while not self._stop_event.is_set():
                iter_kwargs: dict = {"reverse": reverse}
                if current_cursor > 0:
                    if reverse:
                        iter_kwargs["min_id"] = current_cursor
                    else:
                        iter_kwargs["offset_id"] = current_cursor

                try:
                    msg_iter = self._client.iter_messages(entity, **iter_kwargs)
                    async for msg in msg_iter:
                        page_net_errors = 0
                        iter_total = getattr(msg_iter, "total", 0) or 0
                        if iter_total and not self._state["posts_total"]:
                            self._state["posts_total"] = iter_total
                        if self._stop_event.is_set():
                            stop_reason = "Остановлено пользователем"
                            break

                        date_dir_name = (
                            msg.date.strftime(date_fmt)
                            if getattr(msg, "date", None)
                            else "unknown_date"
                        )
                        day_dir = out_root / date_dir_name
                        post_has_comments = comments_mode != "off" and _has_comments(msg)
                        target_dir = (
                            day_dir / f"post_{msg.id}"
                            if (post_has_comments and group_post_folder)
                            else day_dir
                        )

                        if comments_mode != "only":
                            reason = await self._download_one(
                                msg,
                                entity,
                                msg.id,
                                target_dir,
                                out_root,
                                allowed_types,
                                max_total_bytes,
                                min_free_bytes,
                                max_file_bytes,
                                chunk_bytes,
                                delay,
                                name_prefix="00_post_"
                                if (post_has_comments and group_post_folder)
                                else "",
                            )
                            if reason:
                                stop_reason = reason
                                break

                        if post_has_comments:
                            reason = await self._dump_comments(
                                entity,
                                msg,
                                target_dir,
                                out_root,
                                allowed_types,
                                max_total_bytes,
                                min_free_bytes,
                                max_file_bytes,
                                chunk_bytes,
                                delay,
                            )
                            if reason:
                                stop_reason = reason
                                break

                        current_cursor = msg.id
                        self._state["last_id"] = msg.id
                        self._state["posts_done"] += 1
                        if not sync_mode:
                            self._set_cursor(channel_key, msg.id)
                        self._flush_channel_stats(channel_key)

                    break
                except FloodWaitError as e:
                    wait_sec = e.seconds + 3
                    logger.warning("MediaDump FloodWait на ленте канала: сплю %s с", wait_sec)
                    self._state["last_error"] = f"FloodWait channel {e.seconds} с"
                    if await self._sleep_or_stop(wait_sec):
                        stop_reason = "Остановлено пользователем"
                        break
                except (asyncio.TimeoutError, ConnectionError, OSError) as e:
                    page_net_errors += 1
                    self._state["last_error"] = f"сеть канала ({page_net_errors}/5): {e}"
                    if page_net_errors > 5:
                        stop_reason = f"Обрыв соединения: {e}"
                        break
                    await asyncio.sleep(5 * page_net_errors)

        except asyncio.CancelledError:
            stop_reason = "Отменено (выгрузка/рестарт модуля)"
            raise
        except Exception as e:
            logger.exception("MediaDump: критическая ошибка воркера")
            stop_reason = f"Ошибка: {e}"
            self._state["last_error"] = str(e)
        finally:
            self._flush_channel_stats(channel_key)
            self._state["running"] = False
            self._state["stop_reason"] = stop_reason
            self._active_downloads.clear()
            if not self._unloading:
                self._set_active_job(None)
                try:
                    await self._client.send_message(
                        self.tg_id,
                        "<b>MediaDump завершил работу</b>\n"
                        f"Канал: <code>{utils.escape_html(self._state['channel_title'])}</code>\n"
                        f"Папка: <code>{utils.escape_html(self._state['target_dir'])}</code>\n"
                        f"За сессию: {self._state['downloaded']} "
                        f"({_fmt_bytes(self._state['bytes_downloaded'])})\n"
                        f"Всего по каналу: {self._state['total_downloaded']} "
                        f"({_fmt_bytes(self._state['total_bytes'])})\n"
                        f"Последний ID: <code>{self._state['last_id']}</code>\n"
                        f"Причина: {utils.escape_html(stop_reason)}",
                    )
                except Exception:
                    logger.exception("MediaDump: не удалось отправить отчёт в Избранное")

    async def _run_dump_cmd(self, message: Message, sync_mode: bool):
        if self._task and not self._task.done():
            await utils.answer(
                message,
                "<b>MediaDump уже работает.</b> Останови через <code>.mdstop</code> "
                "или проверь <code>.mdstatus</code>.",
            )
            return

        args = utils.get_args(message)
        cmd_name = ".mdsync" if sync_mode else ".mddump"
        if not args:
            await utils.answer(
                message,
                f"<b>Использование:</b> <code>{cmd_name} &lt;channel_id|@user&gt; [путь]</code>\n"
                f"Пример: <code>{cmd_name} -1001234567890 /mnt/dumpdisk/tg</code>",
            )
            return

        raw_target = args[0]
        await utils.answer(message, "<b>MediaDump:</b> ищу канал...")
        try:
            entity = await self._resolve_channel(raw_target)
        except Exception as e:
            await utils.answer(
                message,
                f"<b>Не удалось найти канал</b> <code>{utils.escape_html(raw_target)}</code>: "
                f"<code>{utils.escape_html(str(e))}</code>",
            )
            return

        channel_key = str(entity.id)
        if len(args) > 1:
            base_dir = Path(args[1]).expanduser()
        else:
            remembered = (
                self._get_channel_path(channel_key)
                or self.get("saved_base_path")
                or self.config["base_path"]
            )
            base_dir = Path(remembered).expanduser()

        try:
            out_root = await self._start_job(
                entity, raw_target, base_dir, sync_mode=sync_mode
            )
        except Exception as e:
            await utils.answer(
                message,
                f"<b>Не удалось создать папку</b> <code>{utils.escape_html(str(base_dir))}</code>: "
                f"<code>{utils.escape_html(str(e))}</code>",
            )
            return

        if out_root is None:
            await utils.answer(
                message,
                "<b>MediaDump уже работает.</b> Останови через <code>.mdstop</code> "
                "или проверь <code>.mdstatus</code>.",
            )
            return

        free_str = _fmt_bytes(self._disk_free_bytes(out_root))
        crypto_str = "⚡ cryptg" if HAS_CRYPTG else "🐢 pyaes (установи: pip install cryptg)"
        mode_str = "докачка пропусков (сверка с диском)" if sync_mode else "обычный (с курсора)"
        await utils.answer(
            message,
            "<b>MediaDump запущен</b>\n"
            f"Режим: <code>{mode_str}</code>\n"
            f"Канал: <code>{utils.escape_html(self._state['channel_title'])}</code> "
            f"(<code>{entity.id}</code>)\n"
            f"Папка: <code>{utils.escape_html(str(out_root))}</code>\n"
            f"Комментарии: <code>{self.config['comments_mode']}</code> | "
            f"Потоков: <code>{self.config['workers']}</code> | "
            f"Чанк: <code>{self.config['chunk_size_kb']} КБ</code>\n"
            f"Крипто: <code>{crypto_str}</code>\n"
            f"Свободно сейчас: <code>{free_str}</code>\n"
            f"Курсор старта: <code>{self._state['last_id']}</code>",
        )

    @loader.command()
    async def mddump(self, message: Message):
        """<channel_id|@user> [путь] — начать или продолжить выгрузку медиа с сохранённого курсора"""
        await self._run_dump_cmd(message, sync_mode=False)

    @loader.command()
    async def mdsync(self, message: Message):
        """<channel_id|@user> [путь] — пройти весь канал с начала и докачать отсутствующие/битые файлы"""
        await self._run_dump_cmd(message, sync_mode=True)

    @loader.command()
    async def mdcheck(self, message: Message):
        """[путь] [delete] — локально проверить все фото/видео на диске на битость (без запросов в ТГ)"""
        args = utils.get_args(message)
        delete_bad = any(a.lower() == "delete" for a in args)
        path_args = [a for a in args if a.lower() != "delete"]

        if delete_bad and self._task and not self._task.done():
            await utils.answer(
                message,
                "<b>Нельзя запускать</b> <code>.mdcheck delete</code> <b>во время активной закачки.</b>\n"
                "Сначала останови через <code>.mdstop</code> (обычный <code>.mdcheck</code> без delete можно).",
            )
            return

        if path_args:
            scan_root = Path(path_args[0]).expanduser()
        else:
            default_dir = (
                self._state.get("target_dir")
                or self.get("saved_base_path")
                or self.config["base_path"]
            )
            scan_root = Path(default_dir).expanduser()

        if not scan_root.exists():
            await utils.answer(
                message,
                f"<b>Папка не найдена:</b> <code>{utils.escape_html(str(scan_root))}</code>",
            )
            return

        await utils.answer(
            message,
            f"<b>MediaDump:</b> проверяю файлы в <code>{utils.escape_html(str(scan_root))}</code>...\n"
            "<i>Идёт фоновая проверка заголовков MP4 и декодирование фото (бот не блокируется).</i>",
        )

        t0 = time.monotonic()
        res = await utils.run_sync(_scan_directory_integrity, scan_root, delete_bad)
        elapsed = time.monotonic() - t0
        corrupt: list[tuple[Path, str]] = res["corrupt"]

        lines = [
            f"<b>Проверка завершена за {elapsed:.1f} с</b>",
            f"Папка: <code>{utils.escape_html(str(scan_root))}</code>",
            f"Проверено файлов: <code>{res['checked']}</code>",
            f"Целых: <code>{res['ok']}</code> | Битых: <code>{len(corrupt)}</code> | "
            f"Недокачанных (.part): <code>{res['parts']}</code>",
        ]
        if delete_bad:
            lines.append(
                f"Удалено битых/.part: <code>{res['deleted']}</code> "
                "(теперь запусти <code>.mdsync &lt;id&gt;</code> для докачки)"
            )
        elif corrupt or res["parts"]:
            lines.append(
                "\nЧтобы удалить битые файлы и хвосты <code>.part</code>, запусти:\n"
                f"<code>.mdcheck {utils.escape_html(str(scan_root))} delete</code>"
            )

        if corrupt:
            lines.append("\n<b>Примеры битых файлов:</b>")
            for bad_path, reason in corrupt[:12]:
                try:
                    rel = bad_path.relative_to(scan_root)
                except ValueError:
                    rel = bad_path.name
                lines.append(
                    f"• <code>{utils.escape_html(str(rel))}</code> — "
                    f"<i>{utils.escape_html(reason)}</i>"
                )
            if len(corrupt) > 12:
                lines.append(f"<i>...и ещё {len(corrupt) - 12} шт.</i>")

        await utils.answer(message, "\n".join(lines))

    @loader.command()
    async def mdstop(self, message: Message):
        """— остановить текущую выгрузку (курсор сохраняется, автопродолжение выключается)"""
        self._set_active_job(None)
        resume_cancelled = False
        if self._resume_task and not self._resume_task.done():
            self._resume_task.cancel()
            resume_cancelled = True
        if not self._task or self._task.done():
            if resume_cancelled:
                await utils.answer(
                    message,
                    "<b>Автопродолжение MediaDump отменено.</b>",
                )
            else:
                await utils.answer(message, "<b>MediaDump сейчас не запущен.</b>")
            return
        self._stop_event.set()
        await utils.answer(
            message,
            "<b>Останавливаю MediaDump...</b> Курсор и путь сохранены.",
        )

    async def _get_disk_file_stats(self, target_path: Path) -> tuple[int, int]:
        key = str(target_path)
        cached_key, cached_at, cached_count, cached_bytes = self._disk_scan_cache
        now = time.monotonic()
        if cached_key == key and (now - cached_at) < 5.0:
            return cached_count, cached_bytes
        count, total_bytes = await utils.run_sync(_count_files_and_bytes, target_path)
        self._disk_scan_cache = (key, now, count, total_bytes)
        return count, total_bytes

    async def _render_status_text(
        self, live_remaining: int | None = None, live_interval: int = 1
    ) -> str:
        st = self._state
        target_path = Path(
            st["target_dir"] or self.get("saved_base_path") or self.config["base_path"]
        ).expanduser()
        try:
            free_bytes, total_disk_bytes = self._disk_usage_bytes(target_path)
            free_str = _fmt_bytes(free_bytes)
            total_disk_str = _fmt_bytes(total_disk_bytes)
            disk_line = f"Свободно на диске: <code>{free_str}</code> из <code>{total_disk_str}</code>"
        except Exception as e:
            disk_line = f"Свободно на диске: <code>ошибка: {utils.escape_html(str(e))}</code>"

        try:
            disk_files, disk_bytes = await self._get_disk_file_stats(target_path)
            files_line = (
                f"Файлов в папке: <code>{disk_files}</code> "
                f"(<code>{_fmt_bytes(disk_bytes)}</code>)"
            )
        except Exception:
            files_line = "Файлов в папке: <code>?</code>"

        crypto_str = "⚡ cryptg" if HAS_CRYPTG else "🐢 pyaes (pip install cryptg)"
        status_label = (
            ("докачка пропусков (sync)" if st.get("sync_mode") else "работает")
            if st["running"]
            else "остановлен"
        )
        lines = [
            f"<b>MediaDump ({status_label})</b>",
            f"Крипто: <code>{crypto_str}</code> | Потоков: <code>{self.config['workers']}</code> | "
            f"Чанк: <code>{self.config['chunk_size_kb']} КБ</code>",
            f"Базовая папка: <code>{utils.escape_html(self.config['base_path'])}</code>",
            f"Комментарии: <code>{self.config['comments_mode']}</code> | "
            f"Автопродолжение: <code>{'вкл' if self.config['auto_resume'] else 'выкл'}</code>",
            disk_line,
            files_line,
        ]
        if st["channel_id"] is not None:
            max_total_bytes = int(self.config["max_total_mb"] or 0) * 1024 * 1024
            session_str = f"{st['downloaded']} ({_fmt_bytes(st['bytes_downloaded'])})"
            if max_total_bytes > 0:
                limit_pct = min(100.0, st["bytes_downloaded"] / max_total_bytes * 100)
                session_str = (
                    f"{st['downloaded']} ({_fmt_bytes(st['bytes_downloaded'])} / "
                    f"{_fmt_bytes(max_total_bytes)}, {limit_pct:.1f}%)"
                )

            posts_done = int(st.get("posts_done") or 0)
            posts_total = int(st.get("posts_total") or 0)
            last_id = int(st.get("last_id") or 0)
            max_post_id = int(st.get("max_post_id") or 0)
            reverse = bool(st.get("reverse"))

            post_progress_parts: list[str] = []
            if max_post_id > 0 and last_id > 0:
                passed = last_id if reverse else max(0, max_post_id - last_id)
                id_pct = min(100.0, passed / max_post_id * 100)
                post_progress_parts.append(
                    f"пост ID <code>{last_id}</code> / <code>{max_post_id}</code> ({id_pct:.1f}%)"
                )
            elif last_id > 0:
                post_progress_parts.append(f"пост ID <code>{last_id}</code>")

            if posts_total > 0 and posts_done > 0:
                cnt_pct = min(100.0, posts_done / posts_total * 100)
                post_progress_parts.append(
                    f"за сессию: {posts_done} / {posts_total} ({cnt_pct:.1f}%)"
                )
            elif posts_done > 0:
                post_progress_parts.append(f"за сессию: {posts_done}")

            lines.extend(
                [
                    f"Канал: <code>{utils.escape_html(st['channel_title'])}</code> "
                    f"(<code>{st['channel_id']}</code>)",
                    f"Папка: <code>{utils.escape_html(st['target_dir'])}</code>",
                    f"За сессию: {session_str} | Пропущено: {st['skipped']}",
                    f"Всего по каналу: {st['total_downloaded']} ({_fmt_bytes(st['total_bytes'])})",
                ]
            )
            if post_progress_parts:
                lines.append("Прогресс по постам: " + " | ".join(post_progress_parts))

            c_total = int(st.get("post_comments_total") or 0)
            if c_total > 0:
                c_done = int(st.get("post_comments_done") or 0)
                c_pct = min(100.0, c_done / c_total * 100)
                c_post = int(st.get("current_post_id") or 0)
                lines.append(
                    f"Текущий пост <code>#{c_post}</code> (комменты): "
                    f"{c_done} / {c_total} ({c_pct:.1f}%)"
                )

        if self._active_downloads:
            lines.append("<b>Сейчас качается:</b>")
            for info in list(self._active_downloads.values()):
                total = info["total"] or 0
                done = info["done"] or 0
                pct = f"{(done / total * 100):.1f}%" if total > 0 else "?"
                spd = f"{_fmt_bytes(info['speed'])}/с"
                lines.append(
                    f"• <code>{utils.escape_html(info['name'])}</code> — "
                    f"{_fmt_bytes(done)} / {_fmt_bytes(total)} ({pct}, {spd})"
                )
        if st["stop_reason"] and not st["running"]:
            lines.append(f"Причина стопа: {utils.escape_html(st['stop_reason'])}")
        if st["last_error"]:
            lines.append(f"Последняя ошибка: <code>{utils.escape_html(st['last_error'])}</code>")
        if live_remaining is not None:
            lines.append(
                f"<i>🔄 Автообновление: {live_remaining} с (интервал {live_interval} с)</i>"
            )
        return "\n".join(lines)

    def _is_dump_active(self) -> bool:
        return bool(
            self._state["running"]
            or (self._task and not self._task.done())
            or (self._resume_task and not self._resume_task.done())
        )

    async def _edit_status_msg(
        self, target_msg: Message, chat_id, msg_id: int | None, text: str
    ) -> None:
        if chat_id is not None and msg_id is not None:
            await self._client.edit_message(
                chat_id,
                msg_id,
                text,
                parse_mode="html",
                link_preview=False,
            )
            return
        await utils.answer(target_msg, text)

    async def _live_status_loop(
        self,
        target_msg: Message,
        chat_id,
        msg_id: int | None,
        initial_text: str,
        duration_sec: int = 60,
    ):
        deadline = time.monotonic() + duration_sec
        last_text = initial_text
        consecutive_errors = 0
        try:
            while not self._unloading:
                now = time.monotonic()
                remaining = deadline - now
                if remaining <= 0 or not self._is_dump_active():
                    break
                interval = max(5, int(self.config["delay"] or 0))
                await asyncio.sleep(min(interval, remaining))
                if self._unloading:
                    break
                rem_after = max(0, int(round(deadline - time.monotonic())))
                if rem_after <= 0 or not self._is_dump_active():
                    break
                new_text = await self._render_status_text(
                    live_remaining=rem_after, live_interval=interval
                )
                if new_text != last_text:
                    try:
                        await self._edit_status_msg(target_msg, chat_id, msg_id, new_text)
                        last_text = new_text
                        consecutive_errors = 0
                    except MessageNotModifiedError:
                        consecutive_errors = 0
                    except FloodWaitError as e:
                        logger.warning(
                            "MediaDump: FloodWait при обновлении .mdstatus (%s с), останавливаю автообновление",
                            e.seconds,
                        )
                        return
                    except Exception as e:
                        if "not modified" in str(e).lower():
                            consecutive_errors = 0
                            continue
                        consecutive_errors += 1
                        logger.warning(
                            "MediaDump: ошибка автообновления .mdstatus (%s/3): %s",
                            consecutive_errors,
                            e,
                        )
                        if consecutive_errors >= 3:
                            return
                        await asyncio.sleep(2)
            final_text = await self._render_status_text(live_remaining=None)
            if final_text != last_text and not self._unloading:
                try:
                    await self._edit_status_msg(target_msg, chat_id, msg_id, final_text)
                except Exception as e:
                    if "not modified" not in str(e).lower():
                        logger.warning("MediaDump: ошибка финального обновления .mdstatus: %s", e)
        except asyncio.CancelledError:
            raise

    @loader.command()
    async def mdstatus(self, message: Message):
        """— показать статус выгрузки, live-прогресс, скорость и свободное место"""
        if self._status_task and not self._status_task.done():
            self._status_task.cancel()

        interval = max(5, int(self.config["delay"] or 0))
        is_running = self._is_dump_active()
        text = await self._render_status_text(
            live_remaining=60 if is_running else None,
            live_interval=interval,
        )
        sent = await utils.answer(message, text)
        if isinstance(sent, list):
            sent = sent[0] if sent else None
        target_msg = sent if sent is not None else message
        chat_id = (
            getattr(target_msg, "chat_id", None)
            or getattr(target_msg, "peer_id", None)
            or getattr(message, "chat_id", None)
            or getattr(message, "peer_id", None)
        )
        msg_id = getattr(target_msg, "id", None) or getattr(message, "id", None)
        if is_running:
            self._status_task = asyncio.create_task(
                self._live_status_loop(
                    target_msg, chat_id, msg_id, text, duration_sec=60
                )
            )

    @loader.command()
    async def mdpath(self, message: Message):
        """[путь] — показать или изменить базовую папку сохранения (сохраняется в БД)"""
        raw = utils.get_args_raw(message).strip()
        if not raw:
            await utils.answer(
                message,
                f"<b>Базовая папка:</b> <code>{utils.escape_html(self.config['base_path'])}</code>",
            )
            return

        path = Path(raw).expanduser()
        try:
            path.mkdir(parents=True, exist_ok=True)
        except Exception as e:
            await utils.answer(
                message,
                f"<b>Не удалось создать/открыть папку:</b> <code>{utils.escape_html(str(e))}</code>",
            )
            return

        self.config["base_path"] = str(path)
        self.set("saved_base_path", str(path))
        await utils.answer(
            message,
            f"<b>Базовая папка сохранена:</b> <code>{utils.escape_html(str(path))}</code>\n"
            f"Свободно: <code>{_fmt_bytes(self._disk_free_bytes(path))}</code>",
        )

    @loader.command()
    async def mdlimit(self, message: Message):
        """<max_total_mb> [min_free_mb] — задать лимит выгрузки и минимальный остаток диска (МБ)"""
        args = utils.get_args(message)
        if not args or not args[0].isdigit():
            await utils.answer(
                message,
                "<b>Использование:</b> <code>.mdlimit &lt;max_total_mb&gt; [min_free_mb]</code>\n"
                "Пример: <code>.mdlimit 0 1000</code>",
            )
            return

        self.config["max_total_mb"] = int(args[0])
        if len(args) > 1 and args[1].isdigit():
            self.config["min_free_mb"] = int(args[1])

        await utils.answer(
            message,
            "<b>Лимиты обновлены:</b>\n"
            f"Макс. за запуск: <code>{self.config['max_total_mb'] or 'без лимита'} МБ</code>\n"
            f"Мин. остаток на диске: <code>{self.config['min_free_mb']} МБ</code>",
        )

    @loader.command()
    async def mdcomments(self, message: Message):
        """[off|both|only] — режим выгрузки комментариев (обсуждений) канала"""
        arg = utils.get_args_raw(message).strip().lower()
        if not arg:
            await utils.answer(
                message,
                f"<b>Текущий режим комментариев:</b> <code>{self.config['comments_mode']}</code>\n"
                "Варианты: <code>off</code>, <code>both</code>, <code>only</code>.",
            )
            return

        if arg not in ("off", "both", "only"):
            await utils.answer(
                message,
                "<b>Неверный режим.</b> Допустимо: <code>off</code>, <code>both</code>, <code>only</code>.",
            )
            return

        self.config["comments_mode"] = arg
        await utils.answer(
            message,
            f"<b>Режим комментариев обновлён:</b> <code>{arg}</code>",
        )

    @loader.command()
    async def mdcursor(self, message: Message):
        """[channel_id] [post_id] — посмотреть или вручную задать стартовый post_id для канала"""
        args = utils.get_args(message)
        if not args:
            cursors = self.get("cursors", {}) or {}
            paths = self.get("channel_paths", {}) or {}
            if not cursors:
                await utils.answer(message, "<b>Сохранённых курсоров нет.</b>")
                return
            lines = ["<b>Курсоры и папки каналов:</b>"]
            for k, v in cursors.items():
                p = paths.get(k, self.config["base_path"])
                lines.append(
                    f"• <code>{utils.escape_html(str(k))}</code> → пост <code>{utils.escape_html(str(v))}</code> | "
                    f"<code>{utils.escape_html(str(p))}</code>"
                )
            lines.append(
                "\nЗадать вручную: <code>.mdcursor &lt;channel_id&gt; &lt;post_id&gt;</code>"
            )
            await utils.answer(message, "\n".join(lines))
            return

        if len(args) < 2 or not args[1].isdigit():
            await utils.answer(
                message,
                "<b>Использование:</b> <code>.mdcursor &lt;channel_id&gt; &lt;post_id&gt;</code>\n"
                "Пример: <code>.mdcursor -1001234567890 250</code>",
            )
            return

        key = args[0].strip().removeprefix("-100")
        post_id = int(args[1])
        self._set_cursor(key, post_id)
        direction = (
            "новее (от старых к новым)"
            if self.config["reverse"]
            else "старее (от новых к старым)"
        )
        await utils.answer(
            message,
            f"<b>Курсор для</b> <code>{utils.escape_html(key)}</code> "
            f"<b>установлен на пост</b> <code>{post_id}</code>.\n"
            f"Следующий <code>.mddump</code> пойдёт по постам {direction}.",
        )

    @loader.command()
    async def mdreset(self, message: Message):
        """[channel_id|all] — сбросить курсор выгрузки для канала"""
        arg = utils.get_args_raw(message).strip()
        cursors = dict(self.get("cursors", {}) or {})
        if not arg:
            if not cursors:
                await utils.answer(message, "<b>Сохранённых курсоров нет.</b>")
                return
            listing = "\n".join(
                f"• <code>{utils.escape_html(str(k))}</code> → <code>{utils.escape_html(str(v))}</code>"
                for k, v in cursors.items()
            )
            await utils.answer(
                message,
                f"<b>Курсоры каналов:</b>\n{listing}\n\n"
                "Сбросить: <code>.mdreset &lt;id&gt;</code> или <code>.mdreset all</code>",
            )
            return

        if arg.lower() == "all":
            self.set("cursors", {})
            self.set("channel_stats", {})
            await utils.answer(message, "<b>Все курсоры и статистика сброшены.</b>")
            return

        key = arg.removeprefix("-100")
        removed = cursors.pop(arg, None)
        if removed is None:
            removed = cursors.pop(key, None)
        self.set("cursors", cursors)
        if removed is None:
            await utils.answer(
                message,
                f"<b>Курсор для</b> <code>{utils.escape_html(arg)}</code> <b>не найден.</b>",
            )
        else:
            await utils.answer(
                message,
                f"<b>Курсор для</b> <code>{utils.escape_html(arg)}</code> <b>сброшен.</b>",
            )
