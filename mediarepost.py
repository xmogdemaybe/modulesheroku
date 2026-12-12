# MediaRepost — переносит медиа из приватного/публичного канала и его
# обсуждений (комментариев) в твой отдельный ТГК от твоего имени (как в AyuGram).
#
# Особенности:
#   - Отправляет комментарии альбомами до 10 медиа за запрос с точным трекингом прогресса
#   - Автоматически обходит запрет копирования (скачал с проверкой размера -> залил -> удалил)
#   - Запоминает курсор поста И последнего отправленного коммента (без дублей при паузе/рестарте)
#   - Защита от протухания file_reference и зависания соединения (WARP/прокси)
#
# Команды:
#   .mrstart <source_id> <target_id>   запустить/продолжить перенос
#   .mrstop                            остановить перенос (выключает автопродолжение)
#   .mrstatus                          статус, live-прогресс (⬇️/⬆️) и скорость
#   .mrcomments [off|both|only]        режим обсуждений (дефолт: both)
#   .mrcursor [src->dst] [post_id]     показать или задать стартовый post_id
#   .mrreset [all|ключ]                сбросить курсор
#
# Для максимальной скорости установите cryptg: pip install cryptg

import asyncio
import logging
import mimetypes
import os
import re
import tempfile
import time
from pathlib import Path

from herokutl.errors import (
    ChatForwardsRestrictedError,
    FileReferenceExpiredError,
    FloodWaitError,
    MsgIdInvalidError,
)
from herokutl.tl.types import (
    DocumentAttributeFilename,
    DocumentAttributeVideo,
    Message,
)

from .. import loader, utils

logger = logging.getLogger(__name__)

CHUNK_TIMEOUT_SEC = 60
THUMB_TIMEOUT_SEC = 60
UPLOAD_MIN_TIMEOUT_SEC = 300
MAX_NET_RETRIES = 3
MAX_REF_RETRIES = 3


def _upload_timeout(total_bytes: int) -> float:
    return max(UPLOAD_MIN_TIMEOUT_SEC, total_bytes / (64 * 1024) + 120)

try:
    import cryptg  # noqa: F401

    HAS_CRYPTG = True
except ImportError:
    HAS_CRYPTG = False


def _fmt_bytes(num: int | float) -> str:
    size = float(max(0, num))
    for unit in ("Б", "КБ", "МБ", "ГБ", "ТБ"):
        if size < 1024 or unit == "ТБ":
            return f"{size:.1f} {unit}" if unit != "Б" else f"{int(size)} {unit}"
        size /= 1024
    return f"{int(num)} Б"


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


def _is_file_complete(path: Path, msg: Message, est_size: int) -> bool:
    if not path.exists():
        return False
    actual = path.stat().st_size
    if actual <= 0:
        return False
    if getattr(msg, "document", None) and est_size > 0:
        return actual == est_size
    return True


def _has_comments(msg: Message) -> bool:
    replies = getattr(msg, "replies", None)
    return bool(
        replies
        and getattr(replies, "comments", False)
        and (getattr(replies, "replies", 0) or 0) > 0
    )


def _album_bucket(msg: Message, kind: str) -> str:
    if msg.video_note or kind == "gif":
        return f"single_{msg.id}"
    if kind in ("photo", "video"):
        return "visual"
    return "document"


@loader.tds
class MediaRepostMod(loader.Module):
    """Перезаливает фото/видео из приватного канала и его обсуждений в твой ТГК альбомами от твоего имени"""

    strings = {"name": "MediaRepost"}

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "comments_mode",
                "both",
                "Режим обсуждений: off (только канал), both (пост + комменты), only (только комменты)",
                validator=loader.validators.Choice(["off", "both", "only"]),
            ),
            loader.ConfigValue(
                "album_size",
                10,
                "Сколько фото/видео из обсуждений склеивать в один альбом (1-10)",
                validator=loader.validators.Integer(minimum=1, maximum=10),
            ),
            loader.ConfigValue(
                "auto_resume",
                True,
                "Автоматически продолжать активный перенос после рестарта бота или обновления модуля",
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "media_types",
                ["photo", "video"],
                "Какие типы медиа переносить",
                validator=loader.validators.MultiChoice(
                    ["photo", "video", "gif", "document"]
                ),
            ),
            loader.ConfigValue(
                "temp_dir",
                "",
                "Временная папка для скачивания (пусто = /tmp; можно указать /mnt/dumpdisk/tmp)",
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "max_file_mb",
                2000,
                "Макс. размер файла в МБ (2000 без Premium, 4000 с Premium; 0 = без лимита)",
                validator=loader.validators.Integer(minimum=0),
            ),
            loader.ConfigValue(
                "chunk_size_kb",
                512,
                "Размер чанка скачивания в КБ (128 / 256 / 512)",
                validator=loader.validators.Choice([128, 256, 512]),
            ),
            loader.ConfigValue(
                "add_caption_header",
                True,
                "Добавлять дату и номер поста в подпись при переносе",
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "delay",
                2,
                "Пауза между отправками/альбомами в секундах (защита от FloodWait)",
                validator=loader.validators.Integer(minimum=0),
            ),
            loader.ConfigValue(
                "reverse",
                True,
                "Переносить от старых постов к новым (True — сохраняет хронологию в новом ТГК)",
                validator=loader.validators.Boolean(),
            ),
        )
        self._task: asyncio.Task | None = None
        self._resume_task: asyncio.Task | None = None
        self._stop_event = asyncio.Event()
        self._unloading = False
        self._progress: dict = {}
        self._state: dict = {
            "running": False,
            "source_id": None,
            "source_title": "",
            "target_id": None,
            "target_title": "",
            "reposted": 0,
            "skipped": 0,
            "bytes_transferred": 0,
            "last_id": 0,
            "last_error": "",
            "stop_reason": "",
        }

    async def client_ready(self):
        if self.config["auto_resume"]:
            job = self.get("active_job")
            if isinstance(job, dict) and job.get("active"):
                self._resume_task = asyncio.create_task(self._auto_resume_job(job))

    async def on_unload(self):
        self._unloading = True
        self._stop_event.set()
        if self._resume_task and not self._resume_task.done():
            self._resume_task.cancel()
        if self._task and not self._task.done():
            self._task.cancel()

    async def _sleep_or_stop(self, seconds: float) -> bool:
        if seconds <= 0:
            return self._stop_event.is_set()
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            return True
        except asyncio.TimeoutError:
            return self._stop_event.is_set()

    async def _auto_resume_job(self, job: dict):
        try:
            await asyncio.sleep(5)
            cur_job = self.get("active_job")
            if (
                self._unloading
                or not isinstance(cur_job, dict)
                or not cur_job.get("active")
                or (self._task and not self._task.done())
            ):
                return
            src = str(job.get("source_raw") or job.get("source_id") or "")
            dst = str(job.get("target_raw") or job.get("target_id") or "")
            if not src or not dst:
                return
            source_entity = await self._resolve_entity(src)
            target_entity = await self._resolve_entity(dst)
            cur_job = self.get("active_job")
            if (
                self._unloading
                or not isinstance(cur_job, dict)
                or not cur_job.get("active")
            ):
                return
            await self._start_job(
                source_entity, target_entity, src, dst, silent_notify=True
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception("MediaRepost: ошибка автопродолжения")
            self._state["last_error"] = f"auto_resume: {e}"

    def _get_cursor(self, key: str) -> int:
        cursors = self.get("cursors", {}) or {}
        return int(cursors.get(key, 0))

    def _set_cursor(self, key: str, msg_id: int) -> None:
        cursors = dict(self.get("cursors", {}) or {})
        cursors[key] = int(msg_id)
        self.set("cursors", cursors)

    def _get_subcursor(self, key: str, post_id: int) -> dict:
        subs = self.get("subcursors", {}) or {}
        entry = subs.get(key)
        if isinstance(entry, dict) and entry.get("post_id") == post_id:
            return entry
        return {"post_id": post_id, "post_done": False, "last_comment_id": 0}

    def _set_subcursor(
        self, key: str, post_id: int, post_done: bool, last_comment_id: int
    ) -> None:
        subs = dict(self.get("subcursors", {}) or {})
        subs[key] = {
            "post_id": int(post_id),
            "post_done": bool(post_done),
            "last_comment_id": int(last_comment_id),
        }
        self.set("subcursors", subs)

    def _clear_subcursor(self, key: str) -> None:
        subs = dict(self.get("subcursors", {}) or {})
        if key in subs:
            subs.pop(key, None)
            self.set("subcursors", subs)

    def _set_active_job(self, data: dict | None) -> None:
        if data is None:
            cur = dict(self.get("active_job") or {})
            cur["active"] = False
            self.set("active_job", cur)
        else:
            self.set("active_job", data)

    async def _resolve_entity(self, raw_target: str):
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

    async def _start_job(
        self,
        source_entity,
        target_entity,
        src_raw: str,
        dst_raw: str,
        silent_notify: bool = False,
    ) -> bool:
        if self._task and not self._task.done():
            return False
        src_title = (
            getattr(source_entity, "title", None)
            or getattr(source_entity, "username", None)
            or str(source_entity.id)
        )
        dst_title = (
            getattr(target_entity, "title", None)
            or getattr(target_entity, "username", None)
            or str(target_entity.id)
        )
        cursor_key = f"{source_entity.id}->{target_entity.id}"

        self._stop_event.clear()
        self._progress = {}
        self._state = {
            "running": True,
            "source_id": source_entity.id,
            "source_title": src_title,
            "target_id": target_entity.id,
            "target_title": dst_title,
            "reposted": 0,
            "skipped": 0,
            "bytes_transferred": 0,
            "last_id": self._get_cursor(cursor_key),
            "last_error": "",
            "stop_reason": "",
        }
        self._set_active_job(
            {
                "active": True,
                "source_id": source_entity.id,
                "target_id": target_entity.id,
                "source_raw": src_raw,
                "target_raw": dst_raw,
            }
        )
        self._task = asyncio.create_task(
            self._worker(source_entity, target_entity, cursor_key)
        )
        if silent_notify:
            try:
                await self._client.send_message(
                    self.tg_id,
                    "<b>MediaRepost: автопродолжение после рестарта</b>\n"
                    f"Источник: <code>{utils.escape_html(src_title)}</code>\n"
                    f"Цель: <code>{utils.escape_html(dst_title)}</code>\n"
                    f"Курсор старта: <code>{self._state['last_id']}</code>",
                )
            except Exception:
                pass
        return True

    def _build_caption(
        self, msg: Message, post_id: int, is_comment: bool, batch_label: str = ""
    ) -> str:
        parts = []
        if self.config["add_caption_header"]:
            dt = msg.date.strftime("%Y-%m-%d %H:%M") if getattr(msg, "date", None) else ""
            tag = f"💬 пост #{post_id}" if is_comment else f"📌 пост #{post_id}"
            if batch_label:
                tag = f"{tag} ({batch_label})"
            parts.append(f"{tag} | {dt}" if dt else tag)
        raw_text = (getattr(msg, "raw_text", "") or "").strip()
        if raw_text:
            parts.append(raw_text)
        return "\n".join(parts)[:1024]

    async def _refresh_message(
        self, msg: Message, source_entity, post_id: int | None = None
    ) -> Message:
        peer = (
            getattr(msg, "peer_id", None)
            or getattr(msg, "chat_id", None)
            or source_entity
        )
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
                source_entity,
                reply_to=post_id,
                min_id=msg.id - 1,
                max_id=msg.id + 1,
            ):
                if item.id == msg.id and getattr(item, "media", None):
                    return item

        raise FileNotFoundError(f"Сообщение {msg.id} удалено или недоступно")

    async def _download_temp_once(
        self, msg: Message, dest: Path, est_size: int, chunk_bytes: int
    ) -> bool:
        started = time.monotonic()
        self._progress = {
            "phase": "⬇️ скачивание",
            "name": dest.name,
            "done": 0,
            "total": est_size,
            "speed": 0.0,
        }
        if getattr(msg, "document", None) and msg.media:
            done = 0
            it = self._client.iter_download(msg.media, request_size=chunk_bytes).__aiter__()
            f = await utils.run_sync(open, dest, "wb")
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
                    self._progress = {
                        "phase": "⬇️ скачивание",
                        "name": dest.name,
                        "done": done,
                        "total": est_size or done,
                        "speed": done / elapsed,
                    }
            finally:
                try:
                    await utils.run_sync(f.close)
                except BaseException:
                    f.close()
            if not _is_file_complete(dest, msg, est_size):
                actual = dest.stat().st_size if dest.exists() else 0
                raise IOError(f"Недокачан файл ({actual}/{est_size} байт)")
            return True

        def _cb(received: int, total: int):
            elapsed = max(0.05, time.monotonic() - started)
            self._progress = {
                "phase": "⬇️ скачивание",
                "name": dest.name,
                "done": received,
                "total": total or est_size,
                "speed": received / elapsed,
            }

        dest.unlink(missing_ok=True)
        saved = await asyncio.wait_for(
            msg.download_media(file=str(dest), progress_callback=_cb),
            timeout=CHUNK_TIMEOUT_SEC * 2,
        )
        if not saved:
            return False
        saved_path = Path(saved)
        if saved_path != dest and saved_path.exists():
            os.replace(saved_path, dest)
        return _is_file_complete(dest, msg, est_size)

    async def _download_with_retries(
        self,
        msg: Message,
        source_entity,
        post_id: int,
        dest: Path,
        est_size: int,
        chunk_bytes: int,
    ) -> tuple[bool, Message]:
        ref_retries = 0
        net_retries = 0
        while not self._stop_event.is_set():
            try:
                ok = await self._download_temp_once(msg, dest, est_size, chunk_bytes)
                return ok, msg
            except FileReferenceExpiredError:
                dest.unlink(missing_ok=True)
                ref_retries += 1
                if ref_retries > MAX_REF_RETRIES:
                    self._state["last_error"] = f"dl msg {msg.id}: FileReferenceExpired"
                    return False, msg
                try:
                    msg = await self._refresh_message(msg, source_entity, post_id=post_id)
                except Exception as re_err:
                    self._state["last_error"] = f"refresh msg {msg.id}: {re_err}"
                    return False, msg
            except asyncio.CancelledError:
                dest.unlink(missing_ok=True)
                raise
            except FloodWaitError as e:
                self._state["last_error"] = f"FloodWait dl {e.seconds} с"
                if await self._sleep_or_stop(e.seconds + 3):
                    break
            except (asyncio.TimeoutError, ConnectionError, OSError) as e:
                dest.unlink(missing_ok=True)
                net_retries += 1
                self._state["last_error"] = (
                    f"сеть dl msg {msg.id} ({net_retries}/{MAX_NET_RETRIES}): {e}"
                )
                if net_retries > MAX_NET_RETRIES:
                    return False, msg
                if await self._sleep_or_stop(3 * net_retries):
                    break
                try:
                    msg = await self._refresh_message(msg, source_entity, post_id=post_id)
                except Exception:
                    pass
            except Exception as e:
                dest.unlink(missing_ok=True)
                logger.exception("MediaRepost: ошибка скачивания msg %s", msg.id)
                self._state["last_error"] = f"dl msg {msg.id}: {e}"
                return False, msg
        dest.unlink(missing_ok=True)
        return False, msg

    async def _repost_one(
        self,
        msg: Message,
        source_entity,
        target_entity,
        post_id: int,
        is_comment: bool,
        allowed_types: set[str],
        max_file_bytes: int,
        chunk_bytes: int,
        delay: int,
        force_reupload: bool,
        tmp_root: Path,
    ) -> tuple[bool, bool]:
        kind = _media_kind(msg)
        if not kind or kind not in allowed_types:
            return False, force_reupload

        est_size = _media_size(msg)
        if max_file_bytes and est_size > max_file_bytes:
            self._state["skipped"] += 1
            return False, force_reupload

        caption = self._build_caption(msg, post_id, is_comment)

        if not force_reupload:
            while not self._stop_event.is_set():
                try:
                    await self._client.send_file(
                        target_entity, msg.media, caption=caption
                    )
                    self._state["reposted"] += 1
                    self._state["bytes_transferred"] += est_size
                    if delay > 0:
                        await asyncio.sleep(delay)
                    return True, False
                except ChatForwardsRestrictedError:
                    force_reupload = True
                    break
                except FloodWaitError as e:
                    self._state["last_error"] = f"FloodWait send {e.seconds} с"
                    if await self._sleep_or_stop(e.seconds + 3):
                        return False, force_reupload
                except Exception as e:
                    if "PROTECTED" in str(e).upper() or "RESTRICTED" in str(e).upper():
                        force_reupload = True
                        break
                    logger.warning("MediaRepost fast-send failed for msg %s: %s", msg.id, e)
                    break

        if self._stop_event.is_set():
            return False, force_reupload

        ext = _pick_extension(msg)
        tmp_file = tmp_root / f"mr_{post_id}_{msg.id}{ext}"
        thumb_file: Path | None = None
        try:
            ok, msg = await self._download_with_retries(
                msg, source_entity, post_id, tmp_file, est_size, chunk_bytes
            )
            if not ok or self._stop_event.is_set() or not tmp_file.exists():
                self._state["skipped"] += 1
                return False, force_reupload

            file_size = tmp_file.stat().st_size
            send_kwargs: dict = {
                "caption": caption,
                "supports_streaming": (kind == "video"),
                "video_note": bool(msg.video_note),
            }
            doc = getattr(msg, "document", None)
            if doc and getattr(doc, "attributes", None):
                video_attrs = [
                    a for a in doc.attributes if isinstance(a, DocumentAttributeVideo)
                ]
                if video_attrs:
                    send_kwargs["attributes"] = video_attrs
                if getattr(doc, "thumbs", None):
                    thumb_path = tmp_root / f"mr_{post_id}_{msg.id}_thumb.jpg"
                    try:
                        t_saved = await asyncio.wait_for(
                            self._client.download_media(
                                msg, thumb=-1, file=str(thumb_path)
                            ),
                            timeout=THUMB_TIMEOUT_SEC,
                        )
                        if t_saved and Path(t_saved).exists():
                            thumb_file = Path(t_saved)
                            send_kwargs["thumb"] = str(thumb_file)
                    except Exception:
                        thumb_path.unlink(missing_ok=True)

            upload_started = time.monotonic()

            def _up_cb(sent: int, total: int):
                elapsed = max(0.05, time.monotonic() - upload_started)
                self._progress = {
                    "phase": "⬆️ загрузка",
                    "name": tmp_file.name,
                    "done": sent,
                    "total": total or file_size,
                    "speed": sent / elapsed,
                }

            upload_timeout = _upload_timeout(file_size)
            net_retries = 0
            while not self._stop_event.is_set():
                try:
                    upload_started = time.monotonic()
                    await asyncio.wait_for(
                        self._client.send_file(
                            target_entity,
                            str(tmp_file),
                            progress_callback=_up_cb,
                            **send_kwargs,
                        ),
                        timeout=upload_timeout,
                    )
                    self._state["reposted"] += 1
                    self._state["bytes_transferred"] += file_size
                    if delay > 0:
                        await self._sleep_or_stop(delay)
                    return True, force_reupload
                except FloodWaitError as e:
                    self._state["last_error"] = f"FloodWait up {e.seconds} с"
                    if await self._sleep_or_stop(e.seconds + 3):
                        return False, force_reupload
                except (asyncio.TimeoutError, ConnectionError, OSError) as e:
                    net_retries += 1
                    self._state["last_error"] = (
                        f"сеть up msg {msg.id} ({net_retries}/{MAX_NET_RETRIES}): {e}"
                    )
                    if net_retries > MAX_NET_RETRIES:
                        self._state["skipped"] += 1
                        return False, force_reupload
                    if await self._sleep_or_stop(3 * net_retries):
                        return False, force_reupload
                except Exception as e:
                    logger.exception("MediaRepost: ошибка загрузки msg %s", msg.id)
                    self._state["last_error"] = f"up msg {msg.id}: {e}"
                    self._state["skipped"] += 1
                    return False, force_reupload

            return False, force_reupload
        finally:
            self._progress = {}
            tmp_file.unlink(missing_ok=True)
            if thumb_file:
                thumb_file.unlink(missing_ok=True)

    async def _repost_batch(
        self,
        batch: list[Message],
        source_entity,
        target_entity,
        post_id: int,
        batch_label: str,
        allowed_types: set[str],
        max_file_bytes: int,
        chunk_bytes: int,
        delay: int,
        force_reupload: bool,
        tmp_root: Path,
    ) -> bool:
        if len(batch) == 1:
            _, force_reupload = await self._repost_one(
                batch[0],
                source_entity,
                target_entity,
                post_id,
                True,
                allowed_types,
                max_file_bytes,
                chunk_bytes,
                delay,
                force_reupload,
                tmp_root,
            )
            return force_reupload

        album_caption = self._build_caption(
            batch[0], post_id, True, batch_label=batch_label
        )

        if not force_reupload:
            while not self._stop_event.is_set():
                try:
                    await self._client.send_file(
                        target_entity,
                        [m.media for m in batch],
                        caption=album_caption,
                    )
                    self._state["reposted"] += len(batch)
                    self._state["bytes_transferred"] += sum(
                        _media_size(m) for m in batch
                    )
                    if delay > 0:
                        await asyncio.sleep(delay)
                    return False
                except ChatForwardsRestrictedError:
                    force_reupload = True
                    break
                except FloodWaitError as e:
                    self._state["last_error"] = f"FloodWait album {e.seconds} с"
                    if await self._sleep_or_stop(e.seconds + 3):
                        return force_reupload
                except Exception as e:
                    if "PROTECTED" in str(e).upper() or "RESTRICTED" in str(e).upper():
                        force_reupload = True
                        break
                    logger.warning("MediaRepost fast album failed: %s", e)
                    break

        if self._stop_event.is_set():
            return force_reupload

        downloaded_files: list[Path] = []
        downloaded_msgs: list[Message] = []
        try:
            for m in batch:
                if self._stop_event.is_set():
                    return force_reupload
                est = _media_size(m)
                if max_file_bytes and est > max_file_bytes:
                    self._state["skipped"] += 1
                    continue
                ext = _pick_extension(m)
                tmp_file = tmp_root / f"mr_{post_id}_{m.id}{ext}"
                ok, refreshed_m = await self._download_with_retries(
                    m, source_entity, post_id, tmp_file, est, chunk_bytes
                )
                if ok and tmp_file.exists():
                    downloaded_files.append(tmp_file)
                    downloaded_msgs.append(refreshed_m)
                else:
                    tmp_file.unlink(missing_ok=True)
                    self._state["skipped"] += 1

            if not downloaded_files or self._stop_event.is_set():
                return force_reupload

            total_batch_bytes = sum(p.stat().st_size for p in downloaded_files)
            upload_started = time.monotonic()
            completed_bytes = 0
            prev_sent = 0
            prev_total = 0

            def _up_cb(sent: int, total: int):
                nonlocal completed_bytes, prev_sent, prev_total
                if sent < prev_sent:
                    completed_bytes += prev_total
                prev_sent = sent
                prev_total = total or 0
                overall_done = min(total_batch_bytes, completed_bytes + sent)
                elapsed = max(0.05, time.monotonic() - upload_started)
                self._progress = {
                    "phase": f"⬆️ альбом ({len(downloaded_files)} шт.)",
                    "name": f"пост #{post_id} ({batch_label})",
                    "done": overall_done,
                    "total": total_batch_bytes,
                    "speed": overall_done / elapsed,
                }

            album_timeout = _upload_timeout(total_batch_bytes)
            sent_ok = False
            net_retries = 0
            while not self._stop_event.is_set():
                try:
                    completed_bytes = 0
                    prev_sent = 0
                    prev_total = 0
                    upload_started = time.monotonic()
                    await asyncio.wait_for(
                        self._client.send_file(
                            target_entity,
                            [str(p) for p in downloaded_files],
                            caption=album_caption,
                            supports_streaming=True,
                            progress_callback=_up_cb,
                        ),
                        timeout=album_timeout,
                    )
                    self._state["reposted"] += len(downloaded_files)
                    self._state["bytes_transferred"] += total_batch_bytes
                    sent_ok = True
                    if delay > 0:
                        await self._sleep_or_stop(delay)
                    break
                except FloodWaitError as e:
                    self._state["last_error"] = f"FloodWait up album {e.seconds} с"
                    if await self._sleep_or_stop(e.seconds + 3):
                        return force_reupload
                except (asyncio.TimeoutError, ConnectionError, OSError) as e:
                    net_retries += 1
                    self._state["last_error"] = (
                        f"сеть album ({net_retries}/{MAX_NET_RETRIES}): {e}"
                    )
                    if net_retries > MAX_NET_RETRIES:
                        break
                    if await self._sleep_or_stop(3 * net_retries):
                        return force_reupload
                except Exception as e:
                    logger.warning(
                        "MediaRepost album upload failed, fallback 1-by-1: %s", e
                    )
                    self._state["last_error"] = f"album fallback: {e}"
                    break

            if not sent_ok and not self._stop_event.is_set():
                for p, m in zip(downloaded_files, downloaded_msgs):
                    item_size = p.stat().st_size
                    item_timeout = _upload_timeout(item_size)
                    net_retries = 0
                    while not self._stop_event.is_set():
                        try:
                            await asyncio.wait_for(
                                self._client.send_file(
                                    target_entity,
                                    str(p),
                                    caption=self._build_caption(m, post_id, True),
                                    supports_streaming=(_media_kind(m) == "video"),
                                ),
                                timeout=item_timeout,
                            )
                            self._state["reposted"] += 1
                            self._state["bytes_transferred"] += item_size
                            if delay > 0:
                                await self._sleep_or_stop(delay)
                            break
                        except FloodWaitError as e:
                            self._state["last_error"] = f"FloodWait fallback {e.seconds} с"
                            if await self._sleep_or_stop(e.seconds + 3):
                                return force_reupload
                        except (asyncio.TimeoutError, ConnectionError, OSError) as e:
                            net_retries += 1
                            self._state["last_error"] = (
                                f"сеть fallback msg {m.id} ({net_retries}/{MAX_NET_RETRIES}): {e}"
                            )
                            if net_retries > MAX_NET_RETRIES:
                                self._state["skipped"] += 1
                                break
                            if await self._sleep_or_stop(3 * net_retries):
                                return force_reupload
                        except Exception as e:
                            self._state["last_error"] = f"fallback msg {m.id}: {e}"
                            self._state["skipped"] += 1
                            break

            return force_reupload
        finally:
            self._progress = {}
            for p in downloaded_files:
                p.unlink(missing_ok=True)

    async def _worker(self, source_entity, target_entity, cursor_key: str):
        allowed_types = set(self.config["media_types"] or ["photo", "video"])
        max_file_bytes = int(self.config["max_file_mb"]) * 1024 * 1024
        chunk_bytes = int(self.config["chunk_size_kb"] or 512) * 1024
        delay = int(self.config["delay"])
        album_size = int(self.config["album_size"])
        reverse = bool(self.config["reverse"])
        comments_mode = self.config["comments_mode"] or "both"
        force_reupload = bool(getattr(source_entity, "noforwards", False))

        tmp_cfg = (self.config["temp_dir"] or "").strip()
        tmp_root = (
            Path(tmp_cfg).expanduser()
            if tmp_cfg
            else Path(tempfile.gettempdir()) / "heroku_mediarepost"
        )
        tmp_root.mkdir(parents=True, exist_ok=True)
        for stale in tmp_root.glob("mr_*"):
            if stale.is_file():
                try:
                    stale.unlink(missing_ok=True)
                except OSError:
                    pass

        current_cursor = self._get_cursor(cursor_key)
        stop_reason = "Канал перенесён полностью"
        page_net_errors = 0

        try:
            while not self._stop_event.is_set():
                iter_kwargs: dict = {"reverse": reverse}
                if current_cursor > 0:
                    if reverse:
                        iter_kwargs["min_id"] = current_cursor
                    else:
                        iter_kwargs["offset_id"] = current_cursor

                try:
                    async for msg in self._client.iter_messages(
                        source_entity, **iter_kwargs
                    ):
                        page_net_errors = 0
                        if self._stop_event.is_set():
                            stop_reason = "Остановлено пользователем"
                            break

                        sub = self._get_subcursor(cursor_key, msg.id)
                        post_has_comments = comments_mode != "off" and _has_comments(msg)

                        if comments_mode != "only" and not sub["post_done"]:
                            _, force_reupload = await self._repost_one(
                                msg,
                                source_entity,
                                target_entity,
                                msg.id,
                                False,
                                allowed_types,
                                max_file_bytes,
                                chunk_bytes,
                                delay,
                                force_reupload,
                                tmp_root,
                            )
                            if self._stop_event.is_set():
                                stop_reason = "Остановлено пользователем"
                                break
                            sub["post_done"] = True
                            self._set_subcursor(
                                cursor_key, msg.id, True, sub["last_comment_id"]
                            )

                        if post_has_comments:
                            comments: list[tuple[Message, str]] = []
                            last_done_comment = int(sub["last_comment_id"])
                            comment_net_retries = 0
                            while not self._stop_event.is_set():
                                try:
                                    fetched: list[tuple[Message, str]] = []
                                    async for comment in self._client.iter_messages(
                                        source_entity, reply_to=msg.id, reverse=True
                                    ):
                                        if self._stop_event.is_set():
                                            break
                                        if comment.id <= last_done_comment:
                                            continue
                                        kind = _media_kind(comment)
                                        if kind and kind in allowed_types:
                                            fetched.append((comment, kind))
                                    comments = fetched
                                    break
                                except FloodWaitError as e:
                                    self._state["last_error"] = (
                                        f"FloodWait comments {e.seconds} с"
                                    )
                                    if await self._sleep_or_stop(e.seconds + 3):
                                        break
                                except MsgIdInvalidError:
                                    break
                                except (asyncio.TimeoutError, ConnectionError, OSError) as e:
                                    comment_net_retries += 1
                                    self._state["last_error"] = (
                                        f"сеть comments {msg.id} ({comment_net_retries}/{MAX_NET_RETRIES}): {e}"
                                    )
                                    if comment_net_retries > MAX_NET_RETRIES:
                                        break
                                    if await self._sleep_or_stop(3 * comment_net_retries):
                                        break
                                except Exception as e:
                                    self._state["last_error"] = f"comments {msg.id}: {e}"
                                    break

                            if self._stop_event.is_set():
                                stop_reason = "Остановлено пользователем"
                                break

                            batches: list[list[Message]] = []
                            cur_batch: list[Message] = []
                            cur_bucket: str | None = None
                            for c_msg, c_kind in comments:
                                bucket = _album_bucket(c_msg, c_kind)
                                if cur_batch and (
                                    bucket != cur_bucket
                                    or len(cur_batch) >= album_size
                                ):
                                    batches.append(cur_batch)
                                    cur_batch = []
                                cur_batch.append(c_msg)
                                cur_bucket = bucket
                            if cur_batch:
                                batches.append(cur_batch)

                            idx = 1
                            for b in batches:
                                if self._stop_event.is_set():
                                    break
                                end_idx = idx + len(b) - 1
                                label = f"{idx}-{end_idx}" if len(b) > 1 else str(idx)
                                force_reupload = await self._repost_batch(
                                    b,
                                    source_entity,
                                    target_entity,
                                    msg.id,
                                    label,
                                    allowed_types,
                                    max_file_bytes,
                                    chunk_bytes,
                                    delay,
                                    force_reupload,
                                    tmp_root,
                                )
                                if not self._stop_event.is_set():
                                    self._set_subcursor(
                                        cursor_key, msg.id, True, b[-1].id
                                    )
                                idx = end_idx + 1

                            if self._stop_event.is_set():
                                stop_reason = "Остановлено пользователем"
                                break

                        current_cursor = msg.id
                        self._state["last_id"] = msg.id
                        self._set_cursor(cursor_key, msg.id)
                        self._clear_subcursor(cursor_key)

                    break
                except FloodWaitError as e:
                    wait_sec = e.seconds + 3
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
                    if await self._sleep_or_stop(5 * page_net_errors):
                        stop_reason = "Остановлено пользователем"
                        break

        except asyncio.CancelledError:
            stop_reason = "Отменено (выгрузка/рестарт модуля)"
            raise
        except Exception as e:
            logger.exception("MediaRepost: критическая ошибка воркера")
            stop_reason = f"Ошибка: {e}"
            self._state["last_error"] = str(e)
        finally:
            self._state["running"] = False
            self._state["stop_reason"] = stop_reason
            self._progress = {}
            if not self._unloading:
                self._set_active_job(None)
                try:
                    await self._client.send_message(
                        self.tg_id,
                        "<b>MediaRepost завершил работу</b>\n"
                        f"Источник: <code>{utils.escape_html(self._state['source_title'])}</code>\n"
                        f"Цель: <code>{utils.escape_html(self._state['target_title'])}</code>\n"
                        f"Перенесено: {self._state['reposted']} "
                        f"({_fmt_bytes(self._state['bytes_transferred'])})\n"
                        f"Пропущено: {self._state['skipped']}\n"
                        f"Последний ID: <code>{self._state['last_id']}</code>\n"
                        f"Причина: {utils.escape_html(stop_reason)}",
                    )
                except Exception:
                    logger.exception("MediaRepost: не удалось отправить отчёт в Избранное")

    @loader.command()
    async def mrstart(self, message: Message):
        """<source_id> <target_id> — начать/продолжить перенос канала (и его обсуждений) в свой ТГК"""
        if self._task and not self._task.done():
            await utils.answer(
                message,
                "<b>MediaRepost уже работает.</b> Останови через <code>.mrstop</code> "
                "или проверь <code>.mrstatus</code>.",
            )
            return

        args = utils.get_args(message)
        if len(args) < 2:
            await utils.answer(
                message,
                "<b>Использование:</b> <code>.mrstart &lt;source_id&gt; &lt;target_id&gt;</code>\n"
                "Пример: <code>.mrstart -1001111111111 -1002222222222</code>",
            )
            return

        await utils.answer(message, "<b>MediaRepost:</b> ищу каналы...")
        try:
            source_entity = await self._resolve_entity(args[0])
            target_entity = await self._resolve_entity(args[1])
        except Exception as e:
            await utils.answer(
                message,
                f"<b>Не удалось найти канал:</b> <code>{utils.escape_html(str(e))}</code>",
            )
            return

        started = await self._start_job(source_entity, target_entity, args[0], args[1])
        if not started:
            await utils.answer(
                message,
                "<b>MediaRepost уже работает.</b> Останови через <code>.mrstop</code> "
                "или проверь <code>.mrstatus</code>.",
            )
            return

        crypto_str = "⚡ cryptg" if HAS_CRYPTG else "🐢 pyaes (установи: pip install cryptg)"
        await utils.answer(
            message,
            "<b>MediaRepost запущен</b>\n"
            f"Источник: <code>{utils.escape_html(self._state['source_title'])}</code> "
            f"(<code>{source_entity.id}</code>)\n"
            f"Цель: <code>{utils.escape_html(self._state['target_title'])}</code> "
            f"(<code>{target_entity.id}</code>)\n"
            f"Комментарии: <code>{self.config['comments_mode']}</code> | "
            f"Альбомы по: <code>{self.config['album_size']}</code>\n"
            f"Крипто: <code>{crypto_str}</code>\n"
            f"Курсор старта: <code>{self._state['last_id']}</code>",
        )

    @loader.command()
    async def mrstop(self, message: Message):
        """— остановить перенос (курсор сохраняется, автопродолжение выключается)"""
        self._set_active_job(None)
        resume_cancelled = False
        if self._resume_task and not self._resume_task.done():
            self._resume_task.cancel()
            resume_cancelled = True
        if not self._task or self._task.done():
            if resume_cancelled:
                await utils.answer(message, "<b>Автопродолжение MediaRepost отменено.</b>")
            else:
                await utils.answer(message, "<b>MediaRepost сейчас не запущен.</b>")
            return
        self._stop_event.set()
        await utils.answer(message, "<b>Останавливаю MediaRepost...</b>")

    @loader.command()
    async def mrstatus(self, message: Message):
        """— статус переноса, live-прогресс и скорость"""
        st = self._state
        crypto_str = "⚡ cryptg" if HAS_CRYPTG else "🐢 pyaes (pip install cryptg)"
        status_label = "работает" if st["running"] else "остановлен"
        lines = [
            f"<b>MediaRepost ({status_label})</b>",
            f"Крипто: <code>{crypto_str}</code> | Комментарии: <code>{self.config['comments_mode']}</code> | "
            f"Альбомы: <code>{self.config['album_size']}</code>",
        ]
        if st["source_id"] is not None:
            lines.extend(
                [
                    f"Источник: <code>{utils.escape_html(st['source_title'])}</code>",
                    f"Цель: <code>{utils.escape_html(st['target_title'])}</code>",
                    f"Перенесено: {st['reposted']} ({_fmt_bytes(st['bytes_transferred'])}) | "
                    f"Пропущено: {st['skipped']}",
                    f"Последний ID поста: <code>{st['last_id']}</code>",
                ]
            )
        if self._progress:
            p = self._progress
            total = p.get("total") or 0
            done = p.get("done") or 0
            pct = f"{(done / total * 100):.1f}%" if total > 0 else "?"
            spd = f"{_fmt_bytes(p.get('speed', 0))}/с"
            lines.append(
                f"{p['phase']}: <code>{utils.escape_html(p['name'])}</code> — "
                f"{_fmt_bytes(done)} / {_fmt_bytes(total)} ({pct}, {spd})"
            )
        if st["stop_reason"] and not st["running"]:
            lines.append(f"Причина стопа: {utils.escape_html(st['stop_reason'])}")
        if st["last_error"]:
            lines.append(f"Последняя ошибка: <code>{utils.escape_html(st['last_error'])}</code>")

        await utils.answer(message, "\n".join(lines))

    @loader.command()
    async def mrcomments(self, message: Message):
        """[off|both|only] — режим обсуждений"""
        arg = utils.get_args_raw(message).strip().lower()
        if not arg:
            await utils.answer(
                message,
                f"<b>Режим комментариев:</b> <code>{self.config['comments_mode']}</code> "
                "(<code>off</code> / <code>both</code> / <code>only</code>).",
            )
            return
        if arg not in ("off", "both", "only"):
            await utils.answer(
                message,
                "<b>Допустимо:</b> <code>off</code>, <code>both</code>, <code>only</code>.",
            )
            return
        self.config["comments_mode"] = arg
        await utils.answer(message, f"<b>Режим комментариев:</b> <code>{arg}</code>")

    @loader.command()
    async def mrcursor(self, message: Message):
        """[src->dst] [post_id] — посмотреть или вручную задать стартовый post_id"""
        args = utils.get_args(message)
        if not args:
            cursors = self.get("cursors", {}) or {}
            if not cursors:
                await utils.answer(message, "<b>Курсоров нет.</b>")
                return
            listing = "\n".join(
                f"• <code>{utils.escape_html(str(k))}</code> → пост <code>{v}</code>"
                for k, v in cursors.items()
            )
            await utils.answer(
                message,
                f"<b>Курсоры:</b>\n{listing}\n\n"
                "Задать: <code>.mrcursor &lt;src-&gt;dst&gt; &lt;post_id&gt;</code>",
            )
            return
        if len(args) < 2 or not args[1].isdigit():
            await utils.answer(
                message,
                "<b>Использование:</b> <code>.mrcursor &lt;src_id-&gt;dst_id&gt; &lt;post_id&gt;</code>",
            )
            return
        key = args[0].strip()
        self._set_cursor(key, int(args[1]))
        self._clear_subcursor(key)
        await utils.answer(
            message,
            f"<b>Курсор <code>{utils.escape_html(key)}</code> установлен на пост <code>{args[1]}</code>.</b>",
        )

    @loader.command()
    async def mrreset(self, message: Message):
        """[all|ключ] — сбросить курсор переноса"""
        arg = utils.get_args_raw(message).strip()
        cursors = dict(self.get("cursors", {}) or {})
        if not arg:
            if not cursors:
                await utils.answer(message, "<b>Курсоров нет.</b>")
                return
            listing = "\n".join(
                f"• <code>{utils.escape_html(str(k))}</code> → <code>{v}</code>"
                for k, v in cursors.items()
            )
            await utils.answer(
                message,
                f"<b>Курсоры:</b>\n{listing}\n\nСбросить: <code>.mrreset all</code>",
            )
            return
        if arg.lower() == "all":
            self.set("cursors", {})
            self.set("subcursors", {})
            await utils.answer(message, "<b>Все курсоры сброшены.</b>")
            return
        removed = cursors.pop(arg, None)
        self.set("cursors", cursors)
        self._clear_subcursor(arg)
        await utils.answer(
            message,
            f"<b>Курсор <code>{utils.escape_html(arg)}</code> "
            f"{'сброшен' if removed is not None else 'не найден'}.</b>",
        )
