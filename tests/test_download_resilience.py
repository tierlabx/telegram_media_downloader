"""下载稳定性、断点续传、防重、Bot 失败消息及 Web 状态分流单元测试。"""
import asyncio
import importlib.util
import os
import shutil
import sys
import tempfile
import time
import types
import unittest
from datetime import datetime
from unittest import mock


def _ensure_stub_dependencies():
    """在精简测试环境缺失第三方库时，注入轻量可运行 stub 以测试真实业务逻辑。"""
    if importlib.util.find_spec("ruamel") is None:
        ruamel_mod = types.ModuleType("ruamel")
        yaml_mod = types.ModuleType("ruamel.yaml")

        class _CommentedSeq(list):
            pass

        class _YAML:
            def load(self, text):
                return {}

            def dump(self, data, stream):
                return None

        yaml_mod.YAML = _YAML
        yaml_mod.comments = types.SimpleNamespace(CommentedSeq=_CommentedSeq)
        ruamel_mod.yaml = yaml_mod
        sys.modules["ruamel"] = ruamel_mod
        sys.modules["ruamel.yaml"] = yaml_mod

    if importlib.util.find_spec("ply") is None:
        ply_mod = types.ModuleType("ply")
        lex_mod = types.ModuleType("ply.lex")
        yacc_mod = types.ModuleType("ply.yacc")
        lex_mod.lex = lambda **kwargs: types.SimpleNamespace()
        yacc_mod.yacc = lambda **kwargs: types.SimpleNamespace(parse=lambda *a, **kw: True)
        ply_mod.lex = lex_mod
        ply_mod.yacc = yacc_mod
        sys.modules["ply"] = ply_mod
        sys.modules["ply.lex"] = lex_mod
        sys.modules["ply.yacc"] = yacc_mod

    if importlib.util.find_spec("flask_login") is None:
        fl_mod = types.ModuleType("flask_login")

        class _LoginManager:
            def __init__(self):
                self.login_view = None

            def init_app(self, app):
                app.login_manager = self

            def user_loader(self, fn):
                return fn

        class _UserMixin:
            pass

        fl_mod.LoginManager = _LoginManager
        fl_mod.UserMixin = _UserMixin
        fl_mod.login_required = lambda fn: fn
        fl_mod.login_user = lambda user: True
        sys.modules["flask_login"] = fl_mod

    if importlib.util.find_spec("Crypto") is None:
        crypto_mod = types.ModuleType("Crypto")
        cipher_mod = types.ModuleType("Crypto.Cipher")
        aes_mod = types.ModuleType("Crypto.Cipher.AES")
        aes_mod.MODE_CBC = 2
        aes_mod.new = lambda *a, **kw: types.SimpleNamespace(
            encrypt=lambda b: b, decrypt=lambda b: b
        )
        cipher_mod.AES = aes_mod
        crypto_mod.Cipher = cipher_mod
        sys.modules["Crypto"] = crypto_mod
        sys.modules["Crypto.Cipher"] = cipher_mod
        sys.modules["Crypto.Cipher.AES"] = aes_mod

    if importlib.util.find_spec("pyrogram") is None:
        pyro = types.ModuleType("pyrogram")

        class _BadRequest(Exception):
            CODE = 400

        class _FloodWait(Exception):
            CODE = 420

            def __init__(self, value=1):
                super().__init__(f"FloodWait {value}")
                self.value = value

        class _Unauthorized(Exception):
            CODE = 401

        class _RPCError(Exception):
            CODE = 500

        class _InternalServerError(_RPCError):
            CODE = 500

        class _ServiceUnavailable(_RPCError):
            CODE = 503

        errors_mod = types.ModuleType("pyrogram.errors")
        exceptions_mod = types.ModuleType("pyrogram.errors.exceptions")
        bad_mod = types.ModuleType("pyrogram.errors.exceptions.bad_request_400")
        flood_mod = types.ModuleType("pyrogram.errors.exceptions.flood_420")
        unauth_mod = types.ModuleType("pyrogram.errors.exceptions.unauthorized_401")
        bad_mod.BadRequest = _BadRequest
        flood_mod.FloodWait = _FloodWait
        unauth_mod.Unauthorized = _Unauthorized
        exceptions_mod.bad_request_400 = bad_mod
        exceptions_mod.flood_420 = flood_mod
        exceptions_mod.unauthorized_401 = unauth_mod
        errors_mod.exceptions = exceptions_mod
        errors_mod.BadRequest = _BadRequest
        errors_mod.FloodWait = _FloodWait
        errors_mod.Unauthorized = _Unauthorized
        errors_mod.RPCError = _RPCError
        errors_mod.InternalServerError = _InternalServerError
        errors_mod.ServiceUnavailable = _ServiceUnavailable

        from enum import Enum

        class _ParseMode(Enum):
            HTML = "html"
            MARKDOWN = "markdown"

        class _ChatType(Enum):
            BOT = "bot"
            PRIVATE = "private"

        class _MessageMediaType(Enum):
            PHOTO = "photo"
            VIDEO = "video"
            AUDIO = "audio"
            VOICE = "voice"
            DOCUMENT = "document"
            ANIMATION = "animation"

        class _MessageEntityType(Enum):
            TEXT_MENTION = "text_mention"

        enums_mod = types.ModuleType("pyrogram.enums")
        enums_mod.ParseMode = _ParseMode
        enums_mod.ChatType = _ChatType
        enums_mod.MessageMediaType = _MessageMediaType
        enums_mod.MessageEntityType = _MessageEntityType

        class _InlineKeyboardButton:
            def __init__(self, text, callback_data=None, url=None):
                self.text = text
                self.callback_data = callback_data
                self.url = url

        class _InlineKeyboardMarkup:
            def __init__(self, inline_keyboard):
                self.inline_keyboard = inline_keyboard

        class _BotCommand:
            def __init__(self, command, description):
                self.command = command
                self.description = description

        types_mod = types.ModuleType("pyrogram.types")
        types_mod.InlineKeyboardButton = _InlineKeyboardButton
        types_mod.InlineKeyboardMarkup = _InlineKeyboardMarkup
        types_mod.BotCommand = _BotCommand
        types_mod.List = list
        for cls_name in (
            "Audio",
            "Document",
            "Photo",
            "Video",
            "VideoNote",
            "Voice",
            "Message",
            "CallbackQuery",
            "MessageEntity",
            "User",
            "InputMediaPhoto",
            "InputMediaVideo",
            "InputMediaAudio",
            "InputMediaDocument",
            "InputMediaAnimation",
        ):
            setattr(types_mod, cls_name, type(cls_name, (), {}))

        file_id_mod = types.ModuleType("pyrogram.file_id")

        class _FileId:
            def __init__(self, dc_id=2):
                self.dc_id = dc_id

            @classmethod
            def decode(cls, file_id):
                return cls(dc_id=2)

        file_id_mod.FileId = _FileId
        file_id_mod.FILE_REFERENCE_FLAG = 1
        file_id_mod.PHOTO_TYPES = ()
        file_id_mod.WEB_LOCATION_FLAG = 2
        file_id_mod.FileType = type("FileType", (), {})
        file_id_mod.b64_decode = lambda x: b"\x00" * 16
        file_id_mod.rle_decode = lambda x: b"\x00" * 16

        client_mod = types.ModuleType("pyrogram.client")

        class _Cache:
            def __init__(self, capacity):
                self.store = {}

            def __getitem__(self, key):
                return self.store.get(key)

            def __setitem__(self, key, val):
                self.store[key] = val

        client_mod.Cache = _Cache
        client_mod.Client = type("Client", (), {})

        session_mod = types.ModuleType("pyrogram.session")
        session_mod.Session = type("Session", (), {})

        handlers_mod = types.ModuleType("pyrogram.handlers")
        handlers_mod.CallbackQueryHandler = lambda *a, **kw: None
        handlers_mod.MessageHandler = lambda *a, **kw: None

        class _FilterExpr:
            def __and__(self, other):
                return self

        filters_mod = types.ModuleType("pyrogram.filters")
        filters_mod.command = lambda *a, **kw: _FilterExpr()
        filters_mod.user = lambda *a, **kw: _FilterExpr()
        filters_mod.regex = lambda *a, **kw: _FilterExpr()
        filters_mod.media = _FilterExpr()

        mime_mod = types.ModuleType("pyrogram.mime_types")
        mime_mod.mime_types = ""

        parser_mod = types.ModuleType("pyrogram.parser")
        parser_mod.Parser = types.SimpleNamespace(unparse=lambda text, *a: text)
        parser_mod.utils = types.SimpleNamespace(add_surrogates=lambda s: s)

        raw_mod = types.ModuleType("pyrogram.raw")
        raw_mod.base = types.SimpleNamespace(
            MessageEntity=object, InputSingleMedia=object
        )
        raw_mod.types = types.SimpleNamespace(
            InputSingleMedia=object,
            InputMessageEntityMentionName=object,
            UpdateNewMessage=object,
            UpdateNewChannelMessage=object,
            UpdateNewScheduledMessage=object,
        )
        raw_mod.functions = types.SimpleNamespace()

        utils_mod = types.ModuleType("pyrogram.utils")
        utils_mod.zero_datetime = lambda: datetime(1970, 1, 1)
        utils_mod.datetime_to_timestamp = lambda dt: 0

        class _Client:
            def __init__(self, *a, **kw):
                self.is_connected = False
                self.max_concurrent_transmissions = 1

            def stop_transmission(self):
                raise RuntimeError("stop_transmission")

        pyro.Client = _Client
        pyro.errors = errors_mod
        pyro.enums = enums_mod
        pyro.types = types_mod
        pyro.file_id = file_id_mod
        pyro.client = client_mod
        pyro.session = session_mod
        pyro.handlers = handlers_mod
        pyro.filters = filters_mod
        pyro.mime_types = mime_mod
        pyro.parser = parser_mod
        pyro.raw = raw_mod
        pyro.utils = utils_mod

        sys.modules["pyrogram"] = pyro
        sys.modules["pyrogram.errors"] = errors_mod
        sys.modules["pyrogram.errors.exceptions"] = exceptions_mod
        sys.modules["pyrogram.errors.exceptions.bad_request_400"] = bad_mod
        sys.modules["pyrogram.errors.exceptions.flood_420"] = flood_mod
        sys.modules["pyrogram.errors.exceptions.unauthorized_401"] = unauth_mod
        sys.modules["pyrogram.enums"] = enums_mod
        sys.modules["pyrogram.types"] = types_mod
        sys.modules["pyrogram.file_id"] = file_id_mod
        sys.modules["pyrogram.client"] = client_mod
        sys.modules["pyrogram.session"] = session_mod
        sys.modules["pyrogram.handlers"] = handlers_mod
        sys.modules["pyrogram.filters"] = filters_mod
        sys.modules["pyrogram.mime_types"] = mime_mod
        sys.modules["pyrogram.parser"] = parser_mod
        sys.modules["pyrogram.raw"] = raw_mod
        sys.modules["pyrogram.utils"] = utils_mod


_ensure_stub_dependencies()

import pyrogram  # noqa: E402
import media_downloader  # noqa: E402
from module import bot as bot_module  # noqa: E402
from module import download_stat  # noqa: E402
from module import pyrogram_extension  # noqa: E402
from module import web as web_module  # noqa: E402
from module.app import DownloadStatus, TaskNode  # noqa: E402
from module.language import Language, set_language  # noqa: E402


def _make_video_message(
    msg_id: int,
    chat_id: int,
    file_name: str,
    file_size: int,
    file_unique_id: str,
    chat_title: str = "4K影视剧场",
    forward_from_chat=None,
    forward_from_message_id=None,
):
    video = types.SimpleNamespace(
        file_name=file_name,
        mime_type="video/mp4",
        file_size=file_size,
        file_id="BAACAgIAAwNyZWY5MAAGMgkBAAUeBA",
        file_unique_id=file_unique_id,
    )
    media_enum = pyrogram.enums.MessageMediaType.VIDEO
    return types.SimpleNamespace(
        id=msg_id,
        empty=False,
        chat=types.SimpleNamespace(id=chat_id, title=chat_title),
        from_user=types.SimpleNamespace(id=999, username="tester"),
        date=datetime(2026, 12, 15, 9, 0, 0),
        caption="",
        caption_entities=None,
        text=None,
        media=media_enum,
        media_group_id=None,
        video=video,
        forward_from_chat=forward_from_chat,
        forward_from_message_id=forward_from_message_id,
    )


def _reset_global_state(tmp_dir: str):
    pyrogram_extension.reset_download_cache()
    pyrogram_extension.reset_bot_edit_cooldown()
    download_stat._download_result.clear()
    download_stat._total_download_speed = 0
    download_stat._total_download_size = 0
    download_stat._last_download_time = time.time()
    download_stat.set_download_state(download_stat.DownloadState.Downloading)
    media_downloader._active_download_keys.clear()
    media_downloader._active_dc_downloads.clear()

    media_downloader.app.save_path = os.path.join(tmp_dir, "downloads")
    media_downloader.app.temp_save_path = os.path.join(tmp_dir, "temp")
    media_downloader.app.media_types = ["video", "document"]
    media_downloader.app.file_formats = {"video": ["all"], "document": ["all"]}
    media_downloader.app.file_path_prefix = ["chat_title"]
    media_downloader.app.file_name_prefix = ["message_id", "file_name"]
    media_downloader.app.hide_file_name = False
    media_downloader.app.auto_extract_drama_title = False
    set_language(Language.ZH)


class _FakeMediaSession:
    def __init__(self):
        self.stopped = False

    async def stop(self):
        self.stopped = True


class DownloadResilienceTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp(prefix="tmd_test_")
        _reset_global_state(self.tmp_dir)
        self.loop = asyncio.new_event_loop()

    def tearDown(self):
        self.loop.close()
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def test_resume_resets_failures_across_timeout_truncation_and_badrequest(self):
        """模拟 6 次中断（TimeoutError / 静默断流 / BadRequest），每次前进 1MB 均应清零失败计数并成功合并。"""
        chunk_size = 1024 * 1024
        total_size = 6 * chunk_size
        payload = b"".join(bytes([65 + i]) * chunk_size for i in range(6))

        msg = _make_video_message(620, -1001, "movie.mp4", total_size, "UID_RESUME_6MB")
        call_offsets = []

        class _FakeClient:
            def __init__(self):
                self.media_sessions = {}

            async def get_messages(self, chat_id, message_ids):
                return msg

            async def get_file(self, file_id, file_size, limit, offset, progress, args):
                call_offsets.append(offset)
                yield payload[offset * chunk_size : (offset + 1) * chunk_size]
                if offset == 0:
                    raise asyncio.TimeoutError("chunk 1 timeout")
                if offset == 1:
                    # 静默断流：不抛异常但只返回了 1MB
                    return
                if offset == 2:
                    raise pyrogram.errors.exceptions.bad_request_400.BadRequest("FILE_REFERENCE_EXPIRED")
                if offset == 3:
                    raise ConnectionError("reset by peer")
                if offset == 4:
                    return

            def stop_transmission(self):
                pass

        node = TaskNode(chat_id=-1001, task_id=1)
        with mock.patch("media_downloader.DOWNLOAD_RETRY_BACKOFF", (0, 0, 0, 0)), mock.patch(
            "media_downloader.asyncio.sleep", new=mock.AsyncMock(return_value=None)
        ):
            status, out_path = self.loop.run_until_complete(
                media_downloader.download_media(
                    _FakeClient(), msg, ["video"], {"video": ["all"]}, node
                )
            )

        self.assertEqual(status, DownloadStatus.SuccessDownload)
        self.assertEqual(call_offsets, [0, 1, 2, 3, 4, 5])
        self.assertTrue(os.path.exists(out_path))
        with open(out_path, "rb") as f:
            self.assertEqual(f.read(), payload)
        self.assertEqual(
            download_stat.get_record_status(
                download_stat.get_download_result()[-1001][620]
            ),
            "success",
        )

    def test_no_progress_fails_and_records_reason_and_zero_speed(self):
        """连续 5 次无进展超时后应判失败、记录简明原因、归零速度。"""
        total_size = 2 * 1024 * 1024
        msg = _make_video_message(621, -1001, "fail.mp4", total_size, "UID_FAIL_ZERO")

        class _AlwaysTimeoutClient:
            def __init__(self):
                self.media_sessions = {}

            async def get_messages(self, chat_id, message_ids):
                return msg

            async def get_file(self, file_id, file_size, limit, offset, progress, args):
                if False:
                    yield b""
                raise asyncio.TimeoutError("connect timed out")

            def stop_transmission(self):
                pass

        node = TaskNode(chat_id=-1001, task_id=2)
        with mock.patch("media_downloader.DOWNLOAD_RETRY_BACKOFF", (0, 0, 0, 0)), mock.patch(
            "media_downloader.asyncio.sleep", new=mock.AsyncMock(return_value=None)
        ):
            status, out_path = self.loop.run_until_complete(
                media_downloader.download_media(
                    _AlwaysTimeoutClient(), msg, ["video"], {"video": ["all"]}, node
                )
            )

        self.assertEqual(status, DownloadStatus.FailedDownload)
        self.assertIsNone(out_path)
        self.assertIn(621, node.download_error)
        self.assertIn("TimeoutError", node.download_error[621])
        self.assertIn(621, node.retry_messages)

        rec = download_stat.get_download_result()[-1001][621]
        self.assertEqual(download_stat.get_record_status(rec), "failed")
        self.assertEqual(rec["download_speed"], 0)
        self.assertEqual(download_stat.get_total_download_speed(), 0)

    def test_chunk_stall_timeout_resets_media_session_and_recovers(self):
        """单块拉取卡死超时后，应关闭并重建 media_session，然后从断点恢复完成。"""
        chunk_size = 1024 * 1024
        total_size = 2 * chunk_size
        payload = b"X" * chunk_size + b"Y" * chunk_size
        msg = _make_video_message(622, -1001, "stall.mp4", total_size, "UID_STALL_RESET")
        fake_session = _FakeMediaSession()

        class _StallThenRecoverClient:
            def __init__(self):
                self.calls = 0
                self.media_sessions = {2: fake_session}

            async def get_messages(self, chat_id, message_ids):
                return msg

            async def get_file(self, file_id, file_size, limit, offset, progress, args):
                self.calls += 1
                if self.calls == 1:
                    yield payload[:chunk_size]
                    await asyncio.sleep(5)
                else:
                    yield payload[offset * chunk_size :]

            def stop_transmission(self):
                pass

        client = _StallThenRecoverClient()
        node = TaskNode(chat_id=-1001, task_id=3)
        with mock.patch("media_downloader.DOWNLOAD_CHUNK_TIMEOUT", 0.05), mock.patch(
            "media_downloader.DOWNLOAD_RETRY_BACKOFF", (0, 0, 0, 0)
        ):
            status, out_path = self.loop.run_until_complete(
                media_downloader.download_media(
                    client, msg, ["video"], {"video": ["all"]}, node
                )
            )

        self.assertEqual(status, DownloadStatus.SuccessDownload)
        self.assertTrue(fake_session.stopped)
        self.assertNotIn(2, client.media_sessions)
        with open(out_path, "rb") as f:
            self.assertEqual(f.read(), payload)

    def test_cross_message_id_resume_and_dedup(self):
        """msg_id=620 下到 2MB 失败，重新转发 msg_id=628(同 unique_id) 应续传并清理旧失败行。"""
        chunk_size = 1024 * 1024
        total_size = 3 * chunk_size
        payload = b"A" * chunk_size + b"B" * chunk_size + b"C" * chunk_size
        uid = "UID_CROSS_MSG_620_628"

        msg620 = _make_video_message(620, 999, "06.CUT.mp4", total_size, uid)
        msg628 = _make_video_message(628, 999, "06.CUT.mp4", total_size, uid)
        offsets_seen = []

        class _FailAt2MBThenFinishClient:
            def __init__(self, fail_mode=True):
                self.fail_mode = fail_mode
                self.media_sessions = {}

            async def get_messages(self, chat_id, message_ids):
                return msg620 if message_ids == 620 else msg628

            async def get_file(self, file_id, file_size, limit, offset, progress, args):
                offsets_seen.append(offset)
                if self.fail_mode:
                    if offset == 0:
                        yield payload[: 2 * chunk_size]
                    raise RuntimeError("fatal once at 2MB")
                yield payload[offset * chunk_size :]

            def stop_transmission(self):
                pass

        node1 = TaskNode(chat_id=999, task_id=10)
        s1, _ = self.loop.run_until_complete(
            media_downloader.download_media(
                _FailAt2MBThenFinishClient(True),
                msg620,
                ["video"],
                {"video": ["all"]},
                node1,
            )
        )
        self.assertEqual(s1, DownloadStatus.FailedDownload)
        self.assertIn(620, download_stat.get_download_result()[999])

        # 活跃下载查重验证
        download_stat.init_download_stat(999, 628, total_size, "06.CUT.mp4", 11, 0, uid)
        self.assertIsNotNone(download_stat.get_active_download_by_unique_id(uid))
        self.assertNotIn(620, download_stat.get_download_result()[999])

        node2 = TaskNode(chat_id=999, task_id=11)
        s2, out_path = self.loop.run_until_complete(
            media_downloader.download_media(
                _FailAt2MBThenFinishClient(False),
                msg628,
                ["video"],
                {"video": ["all"]},
                node2,
            )
        )
        self.assertEqual(s2, DownloadStatus.SuccessDownload)
        self.assertEqual(offsets_seen[-1], 2)
        self.assertNotIn(620, download_stat.get_download_result()[999])
        with open(out_path, "rb") as f:
            self.assertEqual(f.read(), payload)

    def test_bot_failed_status_render_user_client_switch_and_retry_callback(self):
        """验证 Bot 转发优先切个人号、失败终态不含速度残影且带重试按钮、回调不触发 TaskType(4)。"""
        total_size = 1000 * 1024 * 1024
        uid = "UID_BOT_UI_TEST"
        orig_msg = _make_video_message(88, -100888, "06.CUT.mp4", total_size, uid)
        fwd_msg = _make_video_message(
            628,
            999,
            "06.CUT.mp4",
            total_size,
            uid,
            forward_from_chat=types.SimpleNamespace(id=-100888),
            forward_from_message_id=88,
        )

        sent_edits = []
        sent_messages = []

        class _FakeBotClient:
            async def edit_message_text(self, chat_id, msg_id, text, **kwargs):
                sent_edits.append((text, kwargs.get("reply_markup")))

            async def send_message(self, chat_id, text, **kwargs):
                sent_messages.append((chat_id, text))
                return types.SimpleNamespace(id=9991)

            async def edit_message_reply_markup(self, *a, **kw):
                pass

        class _FakeUserClient:
            async def get_messages(self, chat_id, msg_id):
                if chat_id == -100888 and msg_id == 88:
                    return orig_msg
                return None

        bot_module._bot.client = _FakeUserClient()
        bot_module._bot.bot = _FakeBotClient()
        bot_module._bot.bot_info = types.SimpleNamespace(id=777)

        target_chat_id, resolved_msg, resolved_client = self.loop.run_until_complete(
            bot_module.resolve_user_client_message(fwd_msg)
        )
        self.assertEqual(target_chat_id, -100888)
        self.assertIs(resolved_msg, orig_msg)
        self.assertIs(resolved_client, bot_module._bot.client)

        node = TaskNode(
            chat_id=-100888,
            from_user_id=999,
            reply_message_id=500,
            limit=1,
            bot=_FakeBotClient(),
            task_id=9,
        )
        node.total_task = 1
        node.is_running = True
        node.download_status[88] = DownloadStatus.FailedDownload
        node.download_error[88] = "网络超时/断开(TimeoutError)"
        node.retry_messages[88] = {
            "message": orig_msg,
            "client": bot_module._bot.client,
            "chat_id": -100888,
        }
        download_stat.mark_download_status(
            -100888,
            88,
            "failed",
            error="网络超时/断开(TimeoutError)",
            down_byte=570 * 1024 * 1024,
            total_size=total_size,
            file_name="/downloads/06.CUT.mp4",
            task_id=9,
            file_unique_id=uid,
        )

        self.loop.run_until_complete(
            pyrogram_extension.report_bot_download_status(
                _FakeBotClient(), node, DownloadStatus.FailedDownload, 0
            )
        )

        self.assertEqual(len(sent_edits), 1)
        rendered_text, markup = sent_edits[0]
        self.assertIn("下载失败", rendered_text)
        self.assertIn("失败详情", rendered_text)
        self.assertIn("TimeoutError", rendered_text)
        self.assertNotIn("下载进度", rendered_text)
        self.assertNotIn("KB/s", rendered_text)
        self.assertIsNotNone(markup)
        self.assertEqual(markup.inline_keyboard[0][0].callback_data, "retry_download 9")

        # 测试点击重试按钮不报错且能重新入队
        bot_module._bot.failed_task_nodes[9] = node
        queued_items = []

        async def _fake_add_task(m, n):
            queued_items.append((m, n))
            n.total_task += 1
            return True

        bot_module._bot.add_download_task = _fake_add_task
        answered = []
        fake_query = types.SimpleNamespace(
            data="retry_download 9",
            from_user=types.SimpleNamespace(id=999),
            message=types.SimpleNamespace(id=500),
            answer=lambda text="", show_alert=False: asyncio.sleep(
                0, result=answered.append(text)
            ),
        )
        self.loop.run_until_complete(
            bot_module.on_query_handler(_FakeBotClient(), fake_query)
        )
        self.assertEqual(len(queued_items), 1)
        self.assertEqual(len(answered), 1)

    def test_web_api_status_filter_clear_failed_and_idle_speed_zero(self):
        """验证 Web 接口只返回对应状态任务、可清空失败记录、空闲超时后速度自动归零。"""
        download_stat.init_download_stat(100, 1, 1000, "/d/running.mp4", 1, 400, "U1")
        download_stat.mark_download_status(
            100,
            2,
            "failed",
            error="TimeoutError",
            down_byte=500,
            total_size=1000,
            file_name="/d/failed.mp4",
            task_id=2,
            file_unique_id="U2",
        )
        download_stat.mark_download_status(
            100,
            3,
            "success",
            down_byte=1000,
            total_size=1000,
            file_name="/d/done.mp4",
            task_id=3,
            file_unique_id="U3",
        )

        # 模拟全局速度曾达到 83KB/s 但已超时空闲
        download_stat._total_download_speed = 85288
        download_stat._last_download_time = time.time() - 10
        self.assertEqual(download_stat.get_total_download_speed(), 0)

        flask_app = web_module.get_flask_app()
        flask_app.config["LOGIN_DISABLED"] = True
        client = flask_app.test_client()

        downloading = client.get("/get_download_list?already_down=false").get_json()
        self.assertEqual([item["id"] for item in downloading], [1])

        done = client.get("/get_download_list?already_down=true").get_json()
        self.assertEqual([item["id"] for item in done], [3])

        failed = client.get("/get_download_list?status=failed").get_json()
        self.assertEqual(len(failed), 1)
        self.assertEqual(failed[0]["id"], 2)
        self.assertEqual(failed[0]["error"], "TimeoutError")
        self.assertEqual(failed[0]["download_speed"], "0.00 B/s")

        status_resp = client.get("/get_download_status").get_json()
        self.assertEqual(status_resp["download_speed"], "0.00 B/s")
        self.assertEqual(status_resp["failed_count"], 1)

        clear_resp = client.post("/clear_failed_downloads").get_json()
        self.assertEqual(clear_resp["cleared"], 1)
        self.assertEqual(client.get("/get_download_list?status=failed").get_json(), [])

    def test_bot_floodwait_cooldown_and_deferred_final_edit(self):
        """模拟终态遇到 FloodWait 时不覆盖 last_edit_msg、进入冷却，并在冷却后补发成功。"""
        node = TaskNode(
            chat_id=-1001,
            from_user_id=999,
            reply_message_id=501,
            limit=1,
            bot=object(),
            task_id=5,
        )
        node.total_task = 1
        node.is_running = True
        node.total_download_task = 1
        node.success_download_task = 1
        node.total_download_byte = 1024 * 1024

        calls = []

        class _FloodOnceBot:
            async def edit_message_text(self, chat_id, msg_id, text, **kwargs):
                calls.append(text)
                if len(calls) == 1:
                    raise pyrogram.errors.exceptions.flood_420.FloodWait(value=1)

        bot_client = _FloodOnceBot()
        res1 = self.loop.run_until_complete(
            pyrogram_extension.report_bot_status(bot_client, node, immediate_reply=True)
        )
        self.assertFalse(res1)
        self.assertEqual(node.last_edit_msg, "")
        self.assertFalse(node.final_reply_sent)
        self.assertEqual(len(calls), 1)

        # 冷却期内直接跳过，不会继续撞 FloodWait
        res2 = self.loop.run_until_complete(
            pyrogram_extension.report_bot_status(bot_client, node, immediate_reply=True)
        )
        self.assertFalse(res2)
        self.assertEqual(len(calls), 1)

        # 冷却结束后再次补发，应成功更新为下载完成并标记 final_reply_sent
        pyrogram_extension._bot_edit_cooldown_until = time.time() - 1
        res3 = self.loop.run_until_complete(
            pyrogram_extension.report_bot_status(bot_client, node, immediate_reply=True)
        )
        self.assertTrue(res3)
        self.assertTrue(node.final_reply_sent)
        self.assertIn("下载完成", node.last_edit_msg)
        self.assertEqual(len(calls), 2)


if __name__ == "__main__":
    unittest.main()
