"""Download Stat"""
import asyncio
import time
from enum import Enum
from typing import Optional

from pyrogram import Client

from module.app import TaskNode


class DownloadState(Enum):
    """Download state"""

    Downloading = 1
    StopDownload = 2


_download_result: dict = {}
_total_download_speed: int = 0
_total_download_size: int = 0
_last_download_time: float = time.time()
_download_state: DownloadState = DownloadState.Downloading
# 每个会话最多保留多少条下载记录（避免长时间运行内存与页面数据无限增长）
_MAX_RECORD_PER_CHAT = 2000


def get_download_result() -> dict:
    """get global download result"""
    return _download_result


def get_record_status(item: dict) -> str:
    """推断下载记录状态，向后兼容无 status 字段的旧数据。"""
    status = item.get("status")
    if status:
        return status
    total_size = item.get("total_size") or 0
    down_byte = item.get("down_byte") or 0
    if total_size > 0 and down_byte >= total_size:
        return "success"
    return "downloading"


def _has_active_downloading() -> bool:
    """判断当前是否仍存在处于 downloading 状态的记录。"""
    for messages in list(_download_result.values()):
        for item in list(messages.values()):
            if get_record_status(item) == "downloading":
                return True
    return False


def get_effective_item_speed(
    item: dict, now: Optional[float] = None, idle_timeout: float = 5.0
) -> int:
    """获取单条下载任务的实时有效速度，非活跃或超时无分片流入时自动归零。"""
    if get_record_status(item) != "downloading":
        return 0
    cur_time = time.time() if now is None else now
    updated_at = item.get("updated_at") or item.get("end_time") or 0
    if cur_time - updated_at > idle_timeout:
        return 0
    return max(int(item.get("download_speed") or 0), 0)


def get_total_download_speed(idle_timeout: float = 3.0) -> int:
    """获取全局总下载速度，空闲超时或无活跃任务时自动归零。"""
    if not _has_active_downloading():
        return 0
    if time.time() - _last_download_time > idle_timeout:
        return 0
    return max(int(_total_download_speed), 0)


def get_download_state() -> DownloadState:
    """get download state"""
    return _download_state


# pylint: disable = W0603
def set_download_state(state: DownloadState):
    """set download state"""
    global _download_state
    _download_state = state


def _trim_chat_records(chat_id, keep_message_id=None):
    """控制单个会话的记录数量，淘汰最早的记录。"""
    records = _download_result.get(chat_id)
    if not records:
        return
    while len(records) > _MAX_RECORD_PER_CHAT:
        oldest_key = next(iter(records))
        if oldest_key == keep_message_id:
            break
        records.pop(oldest_key, None)


def init_download_stat(
    chat_id,
    message_id: int,
    total_size: int,
    file_name: str,
    task_id: int,
    down_byte: int = 0,
    file_unique_id: str = "",
    start_time: Optional[float] = None,
):
    """初始化下载记录，并在重新下载同一文件时清理旧的失败/停止记录。"""
    now = time.time()
    if file_unique_id:
        for c_id, messages in list(_download_result.items()):
            for m_id, rec in list(messages.items()):
                if (c_id, m_id) == (chat_id, message_id):
                    continue
                if rec.get("file_unique_id") == file_unique_id and get_record_status(
                    rec
                ) in ("failed", "stopped"):
                    messages.pop(m_id, None)

    if not _download_result.get(chat_id):
        _download_result[chat_id] = {}

    _download_result[chat_id][message_id] = {
        "down_byte": down_byte,
        "total_size": total_size,
        "file_name": file_name,
        "start_time": now if start_time is None else start_time,
        "end_time": now,
        "updated_at": now,
        "download_speed": 0,
        "each_second_total_download": 0,
        "task_id": task_id,
        "status": "downloading",
        "error": "",
        "file_unique_id": file_unique_id or "",
    }
    _trim_chat_records(chat_id, message_id)


def mark_download_status(
    chat_id,
    message_id: int,
    status: str,
    error: str = "",
    down_byte: Optional[int] = None,
    total_size: Optional[int] = None,
    file_name: Optional[str] = None,
    task_id: int = 0,
    file_unique_id: str = "",
):
    """同步下载终态/停止状态，并将该任务速度与空闲全局速度及时归零。"""
    # pylint: disable = W0603
    global _total_download_speed
    global _total_download_size

    now = time.time()
    if not _download_result.get(chat_id):
        _download_result[chat_id] = {}

    rec = _download_result[chat_id].get(message_id)
    if rec is None:
        rec = {
            "down_byte": 0 if down_byte is None else down_byte,
            "total_size": 0 if total_size is None else total_size,
            "file_name": file_name or "",
            "start_time": now,
            "end_time": now,
            "updated_at": now,
            "download_speed": 0,
            "each_second_total_download": 0,
            "task_id": task_id,
            "status": status,
            "error": error or "",
            "file_unique_id": file_unique_id or "",
        }
        _download_result[chat_id][message_id] = rec
    else:
        rec["status"] = status
        rec["error"] = error or ""
        rec["download_speed"] = 0
        rec["each_second_total_download"] = 0
        rec["end_time"] = now
        rec["updated_at"] = now
        if down_byte is not None:
            rec["down_byte"] = down_byte
        if total_size is not None:
            rec["total_size"] = total_size
        if file_name:
            rec["file_name"] = file_name
        if task_id:
            rec["task_id"] = task_id
        if file_unique_id:
            rec["file_unique_id"] = file_unique_id

    if status == "success" and (rec.get("total_size") or 0) > 0:
        rec["down_byte"] = rec["total_size"]

    _trim_chat_records(chat_id, message_id)

    if not _has_active_downloading():
        _total_download_speed = 0
        _total_download_size = 0


def get_active_download_by_unique_id(file_unique_id: str):
    """按 file_unique_id 查找正在进行中的下载任务。"""
    if not file_unique_id:
        return None
    for chat_id, messages in list(_download_result.items()):
        for message_id, rec in list(messages.items()):
            if (
                rec.get("file_unique_id") == file_unique_id
                and get_record_status(rec) == "downloading"
            ):
                return chat_id, message_id, rec
    return None


def clear_failed_downloads() -> int:
    """清空所有已失败/已停止的记录，返回清理条数。"""
    cleared = 0
    for messages in list(_download_result.values()):
        for message_id, rec in list(messages.items()):
            if get_record_status(rec) in ("failed", "stopped"):
                messages.pop(message_id, None)
                cleared += 1
    return cleared


async def update_download_status(
    down_byte: int,
    total_size: int,
    message_id: int,
    file_name: str,
    start_time: float,
    node: TaskNode,
    client: Client,
):
    """update_download_status"""
    cur_time = time.time()
    # pylint: disable = W0603
    global _total_download_speed
    global _total_download_size
    global _last_download_time

    if node.is_stop_transmission:
        client.stop_transmission()

    chat_id = node.chat_id

    while get_download_state() == DownloadState.StopDownload:
        if node.is_stop_transmission:
            client.stop_transmission()
        await asyncio.sleep(1)

    if not _download_result.get(chat_id):
        _download_result[chat_id] = {}

    if _download_result[chat_id].get(message_id):
        rec = _download_result[chat_id][message_id]
        last_download_byte = rec["down_byte"]
        last_time = rec["end_time"]
        download_speed = rec["download_speed"]
        each_second_total_download = rec["each_second_total_download"]
        end_time = rec["end_time"]

        if down_byte < last_download_byte:
            # 断点续传/重新下载，进度归零，避免出现负的下载速度
            last_download_byte = 0
            each_second_total_download = 0
            download_speed = 0

        _total_download_size += down_byte - last_download_byte
        each_second_total_download += down_byte - last_download_byte

        if cur_time - last_time >= 1.0:
            download_speed = int(each_second_total_download / (cur_time - last_time))
            end_time = cur_time
            each_second_total_download = 0

        download_speed = max(download_speed, 0)

        rec["down_byte"] = down_byte
        rec["total_size"] = total_size
        rec["file_name"] = file_name
        rec["end_time"] = end_time
        rec["updated_at"] = cur_time
        rec["download_speed"] = download_speed
        rec["each_second_total_download"] = each_second_total_download
        rec["status"] = "downloading"
        rec["error"] = ""
    else:
        each_second_total_download = down_byte
        elapsed = max(cur_time - start_time, 0.001)
        _download_result[chat_id][message_id] = {
            "down_byte": down_byte,
            "total_size": total_size,
            "file_name": file_name,
            "start_time": start_time,
            "end_time": cur_time,
            "updated_at": cur_time,
            "download_speed": down_byte / elapsed,
            "each_second_total_download": each_second_total_download,
            "task_id": node.task_id,
            "status": "downloading",
            "error": "",
            "file_unique_id": "",
        }
        _total_download_size += down_byte

    _trim_chat_records(chat_id, message_id)

    if cur_time - _last_download_time >= 1.0:
        # update speed
        _total_download_speed = int(
            _total_download_size / (cur_time - _last_download_time)
        )
        _total_download_speed = max(_total_download_speed, 0)
        _total_download_size = 0
        _last_download_time = cur_time
