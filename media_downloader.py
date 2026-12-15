"""Downloads media from telegram."""
import asyncio
import inspect
import logging
import os
import shutil
import time
from typing import List, Optional, Tuple, Union

import pyrogram
from loguru import logger
from pyrogram.file_id import FileId
from pyrogram.types import Audio, Document, Photo, Video, VideoNote, Voice
from rich.logging import RichHandler

from module.app import Application, ChatDownloadConfig, DownloadStatus, TaskNode
from module.bot import start_download_bot, stop_download_bot
from module.download_stat import (
    init_download_stat,
    mark_download_status,
    update_download_status,
)
from module.get_chat_history_v2 import get_chat_history_v2
from module.language import _t
from module.pyrogram_extension import (
    HookClient,
    fetch_message,
    get_extension,
    record_download_status,
    report_bot_download_status,
    set_max_concurrent_transmissions,
    set_meta_data,
    update_cloud_upload_stat,
    upload_telegram_chat,
)
from module.web import init_web
from utils.format import (
    extract_drama_title,
    format_byte,
    truncate_filename,
    validate_title,
)
from utils.log import LogFilter
from utils.meta import print_meta
from utils.meta_data import MetaData

logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    datefmt="[%X]",
    handlers=[RichHandler()],
)

CONFIG_NAME = "config.yaml"
DATA_FILE_NAME = "data.yaml"
APPLICATION_NAME = "media_downloader"
app = Application(CONFIG_NAME, DATA_FILE_NAME, APPLICATION_NAME)

queue: asyncio.Queue = asyncio.Queue()
RETRY_TIME_OUT = 3
# 连续无进展的失败次数上限（有进展会清零，用于大文件断点续传）
DOWNLOAD_MAX_RETRY = 5
# 单个文件的总尝试次数上限，防止无限重试
DOWNLOAD_MAX_ATTEMPT = 50
# get_file 的分块大小，续传 offset 以该值为单位
DOWNLOAD_CHUNK_SIZE = 1024 * 1024
# 单块拉取超时时间（秒），防止限速或半死 TCP 连接无限卡死
DOWNLOAD_CHUNK_TIMEOUT = 45
# 渐进式重试退避（秒）
DOWNLOAD_RETRY_BACKOFF = (3, 5, 8, 10)

# 正在活跃下载的文件键，防止相同文件并发写坏同一临时文件
_active_download_keys: dict = {}
# 记录每个 (client_id, dc_id) 当前正在执行的下载数，避免重置 session 时误伤并发任务
_active_dc_downloads: dict = {}

_RETRYABLE_RPC_ERRORS = tuple(
    err
    for err in (
        getattr(pyrogram.errors, "InternalServerError", None),
        getattr(pyrogram.errors, "ServiceUnavailable", None),
    )
    if err is not None
)
_BASE_RPC_ERROR = getattr(pyrogram.errors, "RPCError", None)

logging.getLogger("pyrogram.session.session").addFilter(LogFilter())
logging.getLogger("pyrogram.client").addFilter(LogFilter())

logging.getLogger("pyrogram").setLevel(logging.WARNING)


def _check_download_finish(media_size: int, download_path: str, ui_file_name: str) -> bool:
    """Check download task if finish

    Parameters
    ----------
    media_size: int
        The size of the downloaded resource
    download_path: str
        Resource download hold path
    ui_file_name: str
        Really show file name

    Returns
    -------
    bool
        True if the downloaded file size matches the expected size
    """
    try:
        download_size = os.path.getsize(download_path)
    except OSError:
        download_size = 0

    if not media_size:
        logger.warning(
            f"{_t('Media size is unknown, skip size check')}: {ui_file_name}"
        )
        return True

    if media_size == download_size:
        logger.success(f"{_t('Successfully downloaded')} - {ui_file_name}")
        return True

    logger.warning(
        f"{_t('Media downloaded with wrong size')}: "
        f"{_t('downloaded')}: {download_size}, "
        f"{_t('expected')}: {media_size}, "
        f"{_t('file name')}: {ui_file_name}"
    )
    return False


def _move_to_download_path(temp_download_path: str, download_path: str):
    """Move file to download path

    Parameters
    ----------
    temp_download_path: str
        Temporary download path

    download_path: str
        Download path

    """

    directory, _ = os.path.split(download_path)
    os.makedirs(directory, exist_ok=True)
    shutil.move(temp_download_path, download_path)


def _get_file_size(file_path: str) -> int:
    """Get file size safely, return 0 if the file does not exist."""
    try:
        return os.path.getsize(file_path)
    except OSError:
        return 0


def _resolve_part_file_path(temp_file_name: str, file_unique_id: str) -> str:
    """生成与 message_id 解耦的稳定断点路径，并兼容迁移历史旧临时文件。"""
    if not file_unique_id:
        return temp_file_name

    part_file_name = truncate_filename(
        os.path.join(app.temp_save_path, f"{validate_title(file_unique_id)}.part")
    )
    if (
        part_file_name != temp_file_name
        and not os.path.exists(part_file_name)
        and _get_file_size(temp_file_name) > 0
    ):
        part_dir = os.path.dirname(part_file_name)
        if part_dir:
            os.makedirs(part_dir, exist_ok=True)
        try:
            shutil.move(temp_file_name, part_file_name)
            logger.info(
                f"Migrated legacy temp file to stable checkpoint: {part_file_name}"
            )
        except OSError as e:
            logger.warning(f"Failed to migrate temp file {temp_file_name}: {e}")
    return part_file_name


def _get_retry_delay(failure_count: int) -> int:
    """根据连续失败次数计算渐进式退避秒数。"""
    if failure_count <= 0:
        return DOWNLOAD_RETRY_BACKOFF[0]
    idx = min(failure_count - 1, len(DOWNLOAD_RETRY_BACKOFF) - 1)
    return DOWNLOAD_RETRY_BACKOFF[idx]


async def _reset_media_session(client: pyrogram.client.Client, dc_id: Optional[int]):
    """在连接超时/限速卡死后安全重置对应 DC 的 media_session，强制重建连接。"""
    if dc_id is None:
        return
    dc_key = (id(client), dc_id)
    if _active_dc_downloads.get(dc_key, 0) > 1:
        return

    media_sessions = getattr(client, "media_sessions", None)
    if not isinstance(media_sessions, dict):
        return

    old_session = media_sessions.pop(dc_id, None)
    if old_session is not None:
        try:
            stop_fn = getattr(old_session, "stop", None)
            if callable(stop_fn):
                res = stop_fn()
                if inspect.isawaitable(res):
                    await res
        except Exception as e:
            logger.debug(f"Reset media session dc={dc_id} warning: {e}")


async def _report_progress(
    progress, downloaded_bytes: int, media_size: int, progress_args: tuple
):
    """统一上报真实累计字节进度，兼容同步与异步回调函数。"""
    if not callable(progress):
        return
    reported = min(downloaded_bytes, media_size) if media_size else downloaded_bytes
    if inspect.iscoroutinefunction(progress):
        await progress(reported, media_size, *progress_args)
    else:
        res = progress(reported, media_size, *progress_args)
        if inspect.isawaitable(res):
            await res


def _is_retryable_rpc_error(exc: Exception) -> bool:
    """判断 RPC 异常是否属于可重试的临时服务端错误。"""
    if _RETRYABLE_RPC_ERRORS and isinstance(exc, _RETRYABLE_RPC_ERRORS):
        return True
    if _BASE_RPC_ERROR and isinstance(exc, _BASE_RPC_ERROR):
        code = getattr(exc, "CODE", None)
        return isinstance(code, int) and code >= 500
    return False


async def _download_to_temp(
    client: pyrogram.client.Client,
    message: pyrogram.types.Message,
    media_type: str,
    temp_file_name: str,
    media_size: int,
    progress=None,
    progress_args: tuple = (),
) -> str:
    """Download media into a temp file with resume support.

    pyrogram 自带的 ``download_media`` 每次都用 ``"wb"`` 打开临时文件，
    且捕获异常后会直接 ``os.remove`` 临时文件，所以每次重试都是从 0 开始。
    这里改用底层的 ``client.get_file`` 自己分块拉取，以 ``"ab"`` 追加写入，
    异常时保留已下载的字节，下次调用从断点继续，并自行累计真实进度与单块超时保护。
    """
    media = getattr(message, media_type, None)
    if media is None:
        raise ValueError(f"message has no {media_type}")

    # 每次重新解析 file_id：message 被 refetch 之后 file_reference 才是新的
    file_id_obj = FileId.decode(media.file_id)
    dc_id = getattr(file_id_obj, "dc_id", None)
    dc_key = (id(client), dc_id) if dc_id is not None else None

    directory = os.path.dirname(temp_file_name)
    if directory:
        os.makedirs(directory, exist_ok=True)

    # get_file 的 offset 单位是 chunk 而不是字节，所以向下取整到完整块，
    # 并把文件截断到该边界，避免半块数据导致后续内容错位。
    offset = 0
    resume_bytes = 0
    existing = _get_file_size(temp_file_name)
    if existing > 0:
        offset = existing // DOWNLOAD_CHUNK_SIZE
        resume_bytes = offset * DOWNLOAD_CHUNK_SIZE
        if resume_bytes != existing:
            with open(temp_file_name, "r+b") as file:
                file.truncate(resume_bytes)

    downloaded_bytes = resume_bytes
    if resume_bytes > 0:
        await _report_progress(progress, downloaded_bytes, media_size, progress_args)

    mode = "ab" if offset else "wb"
    gen = None
    if dc_key is not None:
        _active_dc_downloads[dc_key] = _active_dc_downloads.get(dc_key, 0) + 1

    try:
        with open(temp_file_name, mode) as file:
            # 传入 progress=None，避免部分 Pyrogram 版本在 offset>0 时从 0 上报导致进度条跳回
            gen = client.get_file(
                file_id_obj,
                media_size,
                0,
                offset,
                None,
                (),
            )
            aiter = gen.__aiter__()
            while True:
                try:
                    chunk = await asyncio.wait_for(
                        aiter.__anext__(), timeout=DOWNLOAD_CHUNK_TIMEOUT
                    )
                except StopAsyncIteration:
                    break
                if not chunk:
                    continue
                file.write(chunk)
                downloaded_bytes += len(chunk)
                await _report_progress(
                    progress, downloaded_bytes, media_size, progress_args
                )
            file.flush()
    finally:
        if gen is not None and hasattr(gen, "aclose"):
            try:
                await gen.aclose()
            except Exception:
                pass
        if dc_key is not None:
            remaining = _active_dc_downloads.get(dc_key, 1) - 1
            if remaining <= 0:
                _active_dc_downloads.pop(dc_key, None)
            else:
                _active_dc_downloads[dc_key] = remaining

    return temp_file_name


def _remove_file(file_path: str):
    """Remove file safely."""
    try:
        if file_path and os.path.exists(file_path):
            os.remove(file_path)
    except OSError as e:
        logger.warning(f"remove file error: {file_path}, {e}")


def _can_download(_type: str, file_formats: dict, file_format: Optional[str]) -> bool:
    """
    Check if the given file format can be downloaded.

    Parameters
    ----------
    _type: str
        Type of media object.
    file_formats: dict
        Dictionary containing the list of file_formats
        to be downloaded for `audio`, `document` & `video`
        media types
    file_format: str
        Format of the current file to be downloaded.

    Returns
    -------
    bool
        True if the file format can be downloaded else False.
    """
    if _type in ["audio", "document", "video"]:
        allowed_formats: list = file_formats[_type]
        if not file_format in allowed_formats and allowed_formats[0] != "all":
            return False
    return True


def _is_exist(file_path: str) -> bool:
    """
    Check if a file exists and it is not a directory.

    Parameters
    ----------
    file_path: str
        Absolute path of the file to be checked.

    Returns
    -------
    bool
        True if the file exists else False.
    """
    return not os.path.isdir(file_path) and os.path.exists(file_path)


# pylint: disable = R0912


async def _get_media_meta(
    chat_id: Union[int, str],
    message: pyrogram.types.Message,
    media_obj: Union[Audio, Document, Photo, Video, VideoNote, Voice],
    _type: str,
) -> Tuple[str, str, Optional[str]]:
    """Extract file name and file id from media object.

    Parameters
    ----------
    media_obj: Union[Audio, Document, Photo, Video, VideoNote, Voice]
        Media object to be extracted.
    _type: str
        Type of media object.

    Returns
    -------
    Tuple[str, str, Optional[str]]
        file_name, file_format
    """
    if _type in ["audio", "document", "video"]:
        # pylint: disable = C0301
        file_format: Optional[str] = media_obj.mime_type.split("/")[-1]  # type: ignore
    else:
        file_format = None

    file_name = None
    temp_file_name = None
    raw_caption = getattr(message, "caption", None)
    if not raw_caption and getattr(message, "text", None):
        raw_caption = message.text
    if not raw_caption and getattr(message, "media_group_id", None):
        raw_caption = app.get_caption_name(chat_id, message.media_group_id)

    drama_title = None
    if app.auto_extract_drama_title:
        drama_title = extract_drama_title(raw_caption)

    dirname = validate_title(f"{chat_id}")
    if drama_title:
        dirname = validate_title(drama_title)
    elif message.chat and message.chat.title:
        dirname = validate_title(f"{message.chat.title}")

    if message.date:
        datetime_dir_name = message.date.strftime(app.date_format)
    else:
        datetime_dir_name = "0"

    if _type in ["voice", "video_note"]:
        # pylint: disable = C0209
        file_format = media_obj.mime_type.split("/")[-1]  # type: ignore
        file_save_path = app.get_file_save_path(_type, dirname, datetime_dir_name, drama_title)
        file_name = "{} - {}_{}.{}".format(
            message.id,
            _type,
            media_obj.date.isoformat(),  # type: ignore
            file_format,
        )
        file_name = validate_title(file_name)
        temp_file_name = os.path.join(app.temp_save_path, dirname, file_name)

        file_name = os.path.join(file_save_path, file_name)
    else:
        file_name = getattr(media_obj, "file_name", None)
        caption = getattr(message, "caption", None)

        file_name_suffix = ".unknown"
        if not file_name:
            file_name_suffix = get_extension(
                media_obj.file_id, getattr(media_obj, "mime_type", "")
            )
        else:
            # file_name = file_name.split(".")[0]
            _, file_name_without_suffix = os.path.split(os.path.normpath(file_name))
            file_name, file_name_suffix = os.path.splitext(file_name_without_suffix)
            if not file_name_suffix:
                file_name_suffix = get_extension(
                    media_obj.file_id, getattr(media_obj, "mime_type", "")
                )

        if caption:
            caption = validate_title(caption)
            app.set_caption_name(chat_id, message.media_group_id, caption)
            app.set_caption_entities(
                chat_id, message.media_group_id, message.caption_entities
            )
        else:
            caption = app.get_caption_name(chat_id, message.media_group_id)

        if not file_name and message.photo:
            file_name = f"{message.photo.file_unique_id}"

        gen_file_name = (
            app.get_file_name(message.id, file_name, caption) + file_name_suffix
        )

        file_save_path = app.get_file_save_path(_type, dirname, datetime_dir_name, drama_title)

        temp_file_name = os.path.join(app.temp_save_path, dirname, gen_file_name)

        file_name = os.path.join(file_save_path, gen_file_name)
    return truncate_filename(file_name), truncate_filename(temp_file_name), file_format


async def add_download_task(
    message: pyrogram.types.Message,
    node: TaskNode,
):
    """Add Download task"""
    if message.empty:
        return False
    node.download_status[message.id] = DownloadStatus.Downloading
    await queue.put((message, node))
    node.total_task += 1
    return True


async def save_msg_to_file(
    app, chat_id: Union[int, str], message: pyrogram.types.Message
):
    """Write message text into file"""
    drama_title = None
    if app.auto_extract_drama_title and message.text:
        drama_title = extract_drama_title(message.text)

    if drama_title:
        dirname = validate_title(drama_title)
    else:
        dirname = validate_title(
            message.chat.title if message.chat and message.chat.title else str(chat_id)
        )
    datetime_dir_name = message.date.strftime(app.date_format) if message.date else "0"

    file_save_path = app.get_file_save_path("msg", dirname, datetime_dir_name, drama_title)
    file_name = os.path.join(
        app.temp_save_path,
        file_save_path,
        f"{app.get_file_name(message.id, None, None)}.txt",
    )

    os.makedirs(os.path.dirname(file_name), exist_ok=True)

    if _is_exist(file_name):
        return DownloadStatus.SkipDownload, None

    with open(file_name, "w", encoding="utf-8") as f:
        f.write(message.text or "")

    return DownloadStatus.SuccessDownload, file_name


async def download_task(
    client: pyrogram.Client, message: pyrogram.types.Message, node: TaskNode
):
    """Download and Forward media"""

    download_status, file_name = await download_media(
        client, message, app.media_types, app.file_formats, node
    )

    if app.enable_download_txt and message.text and not message.media:
        download_status, file_name = await save_msg_to_file(app, node.chat_id, message)

    if not node.bot:
        app.set_download_id(node, message.id, download_status)

    node.download_status[message.id] = download_status

    file_size = _get_file_size(file_name) if file_name else 0

    await upload_telegram_chat(
        client,
        node.upload_user if node.upload_user else client,
        app,
        node,
        message,
        download_status,
        file_name,
    )

    # rclone upload
    if (
        not node.upload_telegram_chat_id
        and download_status is DownloadStatus.SuccessDownload
    ):
        ui_file_name = file_name
        if app.hide_file_name:
            ui_file_name = f"****{os.path.splitext(file_name)[-1]}"
        if await app.upload_file(
            file_name, update_cloud_upload_stat, (node, message.id, ui_file_name)
        ):
            node.upload_success_count += 1

    await report_bot_download_status(
        node.bot,
        node,
        download_status,
        file_size,
    )


# pylint: disable = R0915,R0914


@record_download_status
async def download_media(
    client: pyrogram.client.Client,
    message: pyrogram.types.Message,
    media_types: List[str],
    file_formats: dict,
    node: TaskNode,
):
    """
    Download media from Telegram.

    Each of the files to download are retried 3 times with a
    delay of 5 seconds each.

    Parameters
    ----------
    client: pyrogram.client.Client
        Client to interact with Telegram APIs.
    message: pyrogram.types.Message
        Message object retrieved from telegram.
    media_types: list
        List of strings of media types to be downloaded.
        Ex : `["audio", "photo"]`
        Supported formats:
            * audio
            * document
            * photo
            * video
            * voice
    file_formats: dict
        Dictionary containing the list of file_formats
        to be downloaded for `audio`, `document` & `video`
        media types.

    Returns
    -------
    int
        Current message id.
    """

    # pylint: disable = R0912

    file_name: str = ""
    ui_file_name: str = ""
    temp_file_name: str = ""
    media_type: str = ""
    file_unique_id: str = ""
    task_start_time: float = time.time()
    media_size = 0
    _media = None
    message = await fetch_message(client, message)
    try:
        for _type in media_types:
            _media = getattr(message, _type, None)
            if _media is None:
                continue
            file_name, temp_file_name, file_format = await _get_media_meta(
                node.chat_id, message, _media, _type
            )
            media_type = _type
            media_size = getattr(_media, "file_size", 0) or 0
            file_unique_id = getattr(_media, "file_unique_id", None) or ""

            ui_file_name = file_name
            if app.hide_file_name:
                ui_file_name = f"****{os.path.splitext(file_name)[-1]}"

            if not _can_download(_type, file_formats, file_format):
                return DownloadStatus.SkipDownload, None

            if _is_exist(file_name):
                file_size = _get_file_size(file_name)
                if not media_size or file_size == media_size:
                    logger.info(
                        f"id={message.id} {ui_file_name} "
                        f"{_t('already download,download skipped')}.\n"
                    )
                    return DownloadStatus.SkipDownload, None

                # 已存在但大小不一致：说明上次是残文件，删掉重新下载
                logger.warning(
                    f"id={message.id} {ui_file_name} "
                    f"{_t('file exists but size mismatch, re-download')}: "
                    f"{file_size}/{media_size}"
                )
                _remove_file(file_name)

            break
    except Exception as e:
        logger.error(
            f"Message[{message.id}]: "
            f"{_t('could not be downloaded due to following exception')}:\n[{e}].",
            exc_info=True,
        )
        node.download_error[message.id] = f"{e.__class__.__name__}: {e}"
        return DownloadStatus.FailedDownload, None
    if _media is None:
        return DownloadStatus.SkipDownload, None

    message_id = message.id
    part_file_name = _resolve_part_file_path(temp_file_name, file_unique_id)
    active_key = file_unique_id or part_file_name
    if active_key in _active_download_keys:
        logger.info(
            f"Message[{message_id}]: active download already running for {ui_file_name}, skipped."
        )
        return DownloadStatus.SkipDownload, None

    _active_download_keys[active_key] = {
        "chat_id": node.chat_id,
        "message_id": message_id,
        "task_id": node.task_id,
    }

    init_download_stat(
        node.chat_id,
        message_id,
        media_size,
        ui_file_name,
        node.task_id,
        down_byte=_get_file_size(part_file_name),
        file_unique_id=file_unique_id,
        start_time=task_start_time,
    )

    def _update_progress_failures(
        before_size: int, cur_failures: int
    ) -> Tuple[int, int]:
        after_size = _get_file_size(part_file_name)
        if after_size > before_size:
            logger.info(
                f"Message[{message.id}]: {_t('resume download')} "
                f"{after_size}/{media_size}"
            )
            return after_size, 0
        return after_size, cur_failures + 1

    def _current_dc_id() -> Optional[int]:
        cur_media = getattr(message, media_type, None) or _media
        fid = getattr(cur_media, "file_id", None)
        if not fid:
            return None
        try:
            return getattr(FileId.decode(fid), "dc_id", None)
        except Exception:
            return None

    # 大文件下载：只要还在续传（文件在变大）就继续重试，避免一次超时直接判失败。
    # consecutive_failures 连续无进展失败次数，attempt 总尝试次数（防止死循环）。
    consecutive_failures = 0
    attempt = 0
    last_error = ""

    try:
        while (
            consecutive_failures < DOWNLOAD_MAX_RETRY
            and attempt < DOWNLOAD_MAX_ATTEMPT
            and not node.is_stop_transmission
        ):
            attempt += 1
            size_before = _get_file_size(part_file_name)
            try:
                temp_download_path = await _download_to_temp(
                    client,
                    message,
                    media_type,
                    part_file_name,
                    media_size,
                    update_download_status,
                    (
                        message_id,
                        ui_file_name,
                        task_start_time,
                        node,
                        client,
                    ),
                )

                if not isinstance(temp_download_path, str) or not temp_download_path:
                    size_after, consecutive_failures = _update_progress_failures(
                        size_before, consecutive_failures
                    )
                    last_error = (
                        f"下载流中断({format_byte(size_after)}/{format_byte(media_size)})"
                    )
                    logger.warning(
                        f"Message[{message.id}]: "
                        f"{_t('download interrupted, retrying')} "
                        f"({consecutive_failures}/{DOWNLOAD_MAX_RETRY})"
                    )
                    await _reset_media_session(client, _current_dc_id())
                    await asyncio.sleep(_get_retry_delay(consecutive_failures))
                    continue

                if not _check_download_finish(
                    media_size, temp_download_path, ui_file_name
                ):
                    # 尺寸不符：保留临时文件用于断点续传；比源文件还大说明文件损坏
                    cur_size = _get_file_size(temp_download_path)
                    if media_size and cur_size > media_size:
                        _remove_file(temp_download_path)
                        consecutive_failures += 1
                        last_error = (
                            f"文件大小异常({format_byte(cur_size)}>{format_byte(media_size)})"
                        )
                    else:
                        size_after, consecutive_failures = _update_progress_failures(
                            size_before, consecutive_failures
                        )
                        last_error = (
                            f"传输中断({format_byte(size_after)}/{format_byte(media_size)})"
                        )
                    await _reset_media_session(client, _current_dc_id())
                    await asyncio.sleep(_get_retry_delay(consecutive_failures))
                    try:
                        message = await fetch_message(client, message)
                    except Exception as fetch_err:
                        logger.warning(
                            f"Message[{message.id}]: refetch error {fetch_err}"
                        )
                    continue

                await asyncio.sleep(0.5)
                _move_to_download_path(temp_download_path, file_name)
                node.download_error.pop(message_id, None)
                node.retry_messages.pop(message_id, None)
                mark_download_status(
                    node.chat_id,
                    message_id,
                    "success",
                    down_byte=media_size or _get_file_size(file_name),
                    total_size=media_size,
                    file_name=ui_file_name,
                    task_id=node.task_id,
                    file_unique_id=file_unique_id,
                )
                return DownloadStatus.SuccessDownload, file_name
            except pyrogram.errors.exceptions.bad_request_400.BadRequest as bad_err:
                size_after, consecutive_failures = _update_progress_failures(
                    size_before, consecutive_failures
                )
                last_error = f"文件引用过期({bad_err.__class__.__name__})"
                logger.warning(
                    f"Message[{message.id}]: {_t('file reference expired, refetching')}..."
                )
                await asyncio.sleep(_get_retry_delay(consecutive_failures))
                try:
                    message = await fetch_message(client, message)
                except Exception as fetch_err:
                    logger.warning(f"Message[{message.id}]: refetch error {fetch_err}")
            except pyrogram.errors.exceptions.flood_420.FloodWait as wait_err:
                last_error = f"触发流控等待 {wait_err.value}s"
                logger.warning(f"Message[{message.id}]: FlowWait {wait_err.value}")
                await asyncio.sleep(wait_err.value)
            except (asyncio.TimeoutError, TimeoutError, ConnectionError, OSError) as e:
                size_after, consecutive_failures = _update_progress_failures(
                    size_before, consecutive_failures
                )
                last_error = f"网络超时/断开({e.__class__.__name__})"
                logger.warning(
                    f"Message[{message.id}]: "
                    f"{_t('download timeout or network error')}"
                    f"({e.__class__.__name__}), {_t('retrying after')} "
                    f"{_get_retry_delay(consecutive_failures)} {_t('seconds')}, "
                    f"{size_after}/{media_size}"
                )
                await _reset_media_session(client, _current_dc_id())
                await asyncio.sleep(_get_retry_delay(consecutive_failures))
                try:
                    message = await fetch_message(client, message)
                except Exception as fetch_err:
                    logger.warning(f"Message[{message.id}]: refetch error {fetch_err}")
            except Exception as e:
                if _is_retryable_rpc_error(e):
                    size_after, consecutive_failures = _update_progress_failures(
                        size_before, consecutive_failures
                    )
                    last_error = f"Telegram 服务端临时错误({e.__class__.__name__})"
                    logger.warning(
                        f"Message[{message.id}]: retryable RPC error {e}, "
                        f"retrying ({consecutive_failures}/{DOWNLOAD_MAX_RETRY})"
                    )
                    await _reset_media_session(client, _current_dc_id())
                    await asyncio.sleep(_get_retry_delay(consecutive_failures))
                    try:
                        message = await fetch_message(client, message)
                    except Exception as fetch_err:
                        logger.warning(
                            f"Message[{message.id}]: refetch error {fetch_err}"
                        )
                    continue

                last_error = f"{e.__class__.__name__}: {e}"
                logger.error(
                    f"Message[{message.id}]: "
                    f"{_t('could not be downloaded due to following exception')}:\n[{e}].",
                    exc_info=True,
                )
                break

        downloaded_bytes = _get_file_size(part_file_name)
        if node.is_stop_transmission:
            error_text = _t("Download Stopped")
            node.download_error[message_id] = error_text
            mark_download_status(
                node.chat_id,
                message_id,
                "stopped",
                error=error_text,
                down_byte=downloaded_bytes,
                total_size=media_size,
                file_name=ui_file_name,
                task_id=node.task_id,
                file_unique_id=file_unique_id,
            )
        else:
            error_text = last_error or _t("Download Failed")
            node.download_error[message_id] = error_text
            node.retry_messages[message_id] = {
                "message": message,
                "client": client,
                "chat_id": node.chat_id,
            }
            mark_download_status(
                node.chat_id,
                message_id,
                "failed",
                error=error_text,
                down_byte=downloaded_bytes,
                total_size=media_size,
                file_name=ui_file_name,
                task_id=node.task_id,
                file_unique_id=file_unique_id,
            )

        logger.error(
            f"Message[{message.id}]: {_t('download failed')}, "
            f"{_t('downloaded')} {downloaded_bytes}/{media_size}, "
            f"{_t('file name')}: {ui_file_name}"
        )
        return DownloadStatus.FailedDownload, None
    finally:
        _active_download_keys.pop(active_key, None)


def _load_config():
    """Load config"""
    app.load_config()


def _check_config() -> bool:
    """Check config"""
    print_meta(logger)
    try:
        _load_config()
        logger.add(
            os.path.join(app.log_file_path, "tdl.log"),
            rotation="10 MB",
            retention="10 days",
            level=app.log_level,
        )
    except Exception as e:
        logger.exception(f"load config error: {e}")
        return False

    return True


async def worker(client: pyrogram.client.Client):
    """Work for download task"""
    while app.is_running:
        try:
            item = await queue.get()
            message = item[0]
            node: TaskNode = item[1]

            if node.is_stop_transmission:
                continue

            if node.client:
                await download_task(node.client, message, node)
            else:
                await download_task(client, message, node)
        except Exception as e:
            logger.exception(f"{e}")


async def download_chat_task(
    client: pyrogram.Client,
    chat_download_config: ChatDownloadConfig,
    node: TaskNode,
):
    """Download all task"""
    messages_iter = get_chat_history_v2(
        client,
        node.chat_id,
        limit=node.limit,
        max_id=node.end_offset_id,
        offset_id=chat_download_config.last_read_message_id,
        reverse=True,
    )

    chat_download_config.node = node

    if chat_download_config.ids_to_retry:
        logger.info(f"{_t('Downloading files failed during last run')}...")
        skipped_messages: list = await client.get_messages(  # type: ignore
            chat_id=node.chat_id, message_ids=chat_download_config.ids_to_retry
        )

        for message in skipped_messages:
            await add_download_task(message, node)

    async for message in messages_iter:  # type: ignore
        meta_data = MetaData()

        caption = message.caption
        if caption:
            caption = validate_title(caption)
            app.set_caption_name(node.chat_id, message.media_group_id, caption)
            app.set_caption_entities(
                node.chat_id, message.media_group_id, message.caption_entities
            )
        else:
            caption = app.get_caption_name(node.chat_id, message.media_group_id)
        set_meta_data(meta_data, message, caption)

        if app.need_skip_message(chat_download_config, message.id):
            continue

        if app.exec_filter(chat_download_config, meta_data):
            await add_download_task(message, node)
        else:
            node.download_status[message.id] = DownloadStatus.SkipDownload
            if message.media_group_id:
                await upload_telegram_chat(
                    client,
                    node.upload_user,
                    app,
                    node,
                    message,
                    DownloadStatus.SkipDownload,
                )

    chat_download_config.need_check = True
    chat_download_config.total_task = node.total_task
    node.is_running = True


async def download_all_chat(client: pyrogram.Client):
    """Download All chat"""
    for key, value in app.chat_download_config.items():
        value.node = TaskNode(chat_id=key)
        try:
            await download_chat_task(client, value, value.node)
        except Exception as e:
            logger.warning(f"Download {key} error: {e}")
        finally:
            value.need_check = True


async def run_until_all_task_finish():
    """Normal download"""
    while True:
        finish: bool = True
        for _, value in app.chat_download_config.items():
            if not value.need_check or value.total_task != value.finish_task:
                finish = False

        if (not app.bot_token and finish) or app.restart_program:
            break

        await asyncio.sleep(1)


def _exec_loop():
    """Exec loop"""

    app.loop.run_until_complete(run_until_all_task_finish())


async def start_server(client: pyrogram.Client):
    """
    Start the server using the provided client.
    """
    await client.start()


async def stop_server(client: pyrogram.Client):
    """
    Stop the server using the provided client.
    """
    await client.stop()


def main():
    """Main function of the downloader."""
    tasks = []
    client = HookClient(
        "media_downloader",
        api_id=app.api_id,
        api_hash=app.api_hash,
        proxy=app.proxy,
        workdir=app.session_file_path,
        start_timeout=app.start_timeout,
        no_updates=True,
    )
    try:
        app.pre_run()
        init_web(app)

        set_max_concurrent_transmissions(client, app.max_concurrent_transmissions)

        app.loop.run_until_complete(start_server(client))
        logger.success(_t("Successfully started (Press Ctrl+C to stop)"))

        app.loop.create_task(download_all_chat(client))
        for _ in range(app.max_download_task):
            task = app.loop.create_task(worker(client))
            tasks.append(task)

        if app.bot_token:
            app.loop.run_until_complete(
                start_download_bot(app, client, add_download_task, download_chat_task)
            )
        _exec_loop()
    except KeyboardInterrupt:
        logger.info(_t("KeyboardInterrupt"))
    except Exception as e:
        logger.exception("{}", e)
    finally:
        app.is_running = False
        if app.bot_token:
            app.loop.run_until_complete(stop_download_bot())
        app.loop.run_until_complete(stop_server(client))
        for task in tasks:
            task.cancel()
        logger.info(_t("Stopped!"))
        # check_for_updates(app.proxy)
        logger.info(f"{_t('update config')}......")
        app.update_config()
        logger.success(
            f"{_t('Updated last read message_id to config file')},"
            f"{_t('total download')} {app.total_download_task}, "
            f"{_t('total upload file')} "
            f"{app.cloud_drive_config.total_upload_success_file_count}"
        )


if __name__ == "__main__":
    if _check_config():
        main()
