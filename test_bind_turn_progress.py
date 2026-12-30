'''
* This is the projet for brtc R&D Platform
* @Author Leon-liao <liaosiliang@alltman.com>
* @Description //后台整理轮不得新建 progress 占位：只绑入站打开中的回复轮
* @File: test_bind_turn_progress.py
* @Time: 2026/12/27 21:40:00
* @All Rights Reserve By Brtc
'''

from __future__ import annotations

import asyncio
import importlib.util
import sys
import types
from pathlib import Path
from typing import Any, Dict, List


ROOT = Path(__file__).resolve().parent
ACCOUNT_ID = "ffb97cf6-7bab-4a28-9da5-01dada21d33a"
ROOM_ID = "c68c8157-601d-456c-b273-afaca139c58d"
THREAD_ID = f"room:{ROOM_ID}"
SESSION_ID = f"agent:main:harness_mate:dm:{ACCOUNT_ID}:room:{ROOM_ID}"
PEER = "peer-progress-test"


def _install_import_stubs() -> None:
    """
    * @Author Leon-liao
    * @Function: _install_import_stubs()
    * @Description //为单测补齐 adapter 导入依赖，避免本机没有 Hermes / jwt 时装不上
    * @Date :2026/12/27 21:40:00
    * @Param: 无
    * @return：无
    """
    if "jwt" not in sys.modules:
        sys.modules["jwt"] = types.ModuleType("jwt")
    if "websockets" not in sys.modules:
        ws = types.ModuleType("websockets")
        ws.WebSocketClientProtocol = object
        sys.modules["websockets"] = ws
    if "websockets.exceptions" not in sys.modules:
        exc = types.ModuleType("websockets.exceptions")

        class ConnectionClosed(Exception):
            """测试占位异常。"""

        exc.ConnectionClosed = ConnectionClosed
        sys.modules["websockets.exceptions"] = exc
    if "gateway" not in sys.modules:
        sys.modules["gateway"] = types.ModuleType("gateway")
    if "gateway.config" not in sys.modules:
        cfg = types.ModuleType("gateway.config")

        class Platform:
            """测试用 Platform。"""

            def __init__(self, name: str = "") -> None:
                self.name = name

        class PlatformConfig:
            """测试用 PlatformConfig。"""

        cfg.Platform = Platform
        cfg.PlatformConfig = PlatformConfig
        sys.modules["gateway.config"] = cfg
    if "gateway.platforms" not in sys.modules:
        sys.modules["gateway.platforms"] = types.ModuleType("gateway.platforms")
    if "gateway.platforms.base" not in sys.modules:
        base = types.ModuleType("gateway.platforms.base")

        class BasePlatformAdapter:
            """测试用适配器基类。"""

            def __init__(self, config=None, platform=None) -> None:
                self.config = config
                self.platform = platform

        class ExecApprovalPrompt:
            """测试占位。"""

        class MessageEvent:
            """测试占位。"""

        class MessageType:
            """测试占位。"""

            TEXT = "text"
            PHOTO = "photo"
            VIDEO = "video"
            AUDIO = "audio"
            DOCUMENT = "document"

        class SendResult:
            """测试用发送结果。"""

            def __init__(self, success: bool = True, error: str = "", retryable: bool = False, message_id: str = "") -> None:
                self.success = success
                self.error = error
                self.retryable = retryable
                self.message_id = message_id

        base.BasePlatformAdapter = BasePlatformAdapter
        base.ExecApprovalPrompt = ExecApprovalPrompt
        base.MessageEvent = MessageEvent
        base.MessageType = MessageType
        base.SendResult = SendResult
        sys.modules["gateway.platforms.base"] = base
    if "gateway.platforms.helpers" not in sys.modules:
        helpers = types.ModuleType("gateway.platforms.helpers")

        class MessageDeduplicator:
            """测试用去重器。"""

            def __init__(self, max_size: int = 0) -> None:
                self.max_size = max_size

        helpers.MessageDeduplicator = MessageDeduplicator
        sys.modules["gateway.platforms.helpers"] = helpers


def _load_adapter():
    """
    * @Author Leon-liao
    * @Function: _load_adapter()
    * @Description //把 plugin/hermes 加入路径后导入 adapter
    * @Date :2026/12/27 21:40:00
    * @Param: 无
    * @return：adapter 模块
    """
    _install_import_stubs()
    pkg_name = "harness_mate_plugin_ut"
    if pkg_name not in sys.modules:
        pkg = types.ModuleType(pkg_name)
        pkg.__path__ = [str(ROOT)]
        pkg.__package__ = pkg_name
        sys.modules[pkg_name] = pkg
    mod_name = f"{pkg_name}.adapter"
    if mod_name in sys.modules:
        return sys.modules[mod_name]
    spec = importlib.util.spec_from_file_location(
        mod_name,
        ROOT / "adapter.py",
        submodule_search_locations=[str(ROOT)],
    )
    if spec is None or spec.loader is None:
        raise RuntimeError("无法加载 adapter.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = module
    spec.loader.exec_module(module)
    return module


def _make_adapter(adapter_mod):
    """
    * @Author Leon-liao
    * @Function: _make_adapter(adapter_mod)
    * @Description //构造不连网关的适配器实例，只保留 turn / 进度所需字段
    * @Date :2026/12/27 21:40:00
    * @Param: adapter_mod: adapter 模块
    * @return：HarnessMateAdapter 实例
    """
    inst = adapter_mod.HarnessMateAdapter.__new__(adapter_mod.HarnessMateAdapter)
    inst.bot_id = "bot-progress-test"
    inst._reply_targets = {(ACCOUNT_ID, THREAD_ID): PEER}
    inst._room_by_thread = {THREAD_ID: {"room_id": ROOM_ID, "reply_to": "in-1"}}
    inst._reply_fingerprints = {}
    inst._stream_sent = {}
    inst._turn_msg_id = {}
    inst._msg_by_turn = {}
    inst._active_turn_by_thread = {}
    inst._typing_last_sent = {}
    inst._typing_lock = asyncio.Lock()
    return inst


def _hook_kwargs(turn_id: str) -> Dict[str, str]:
    """
    * @Author Leon-liao
    * @Function: _hook_kwargs(turn_id)
    * @Description //构造能解析到本房间线程的 hook 参数
    * @Date :2026/12/27 21:40:00
    * @Param: turn_id: Hermes 本轮 turn
    * @return：hook kwargs
    """
    return {"session_id": SESSION_ID, "turn_id": turn_id}


class _ProgressProbe:
    """收集进度帧，并把 WS 发送改成同步记录。"""

    def __init__(self, adapter_mod, inst) -> None:
        """
        * @Author Leon-liao
        * @Function: _ProgressProbe.__init__(adapter_mod, inst)
        * @Description //挂上实例、事件循环和假发送
        * @Date :2026/12/27 21:40:00
        * @Param: adapter_mod: adapter 模块；inst: 适配器实例
        * @return：无
        """
        self.adapter_mod = adapter_mod
        self.inst = inst
        self.sent: List[Dict[str, Any]] = []
        self.loop = asyncio.new_event_loop()
        self._orig_threadsafe = adapter_mod.asyncio.run_coroutine_threadsafe

        async def _fake_send(peer, payload, **kwargs):
            """
            * @Author Leon-liao
            * @Function: _fake_send(peer, payload)
            * @Description //记录发出的业务帧
            * @Date :2026/12/27 21:40:00
            * @Param: peer: 对端；payload: 业务帧
            * @return：True
            """
            del peer, kwargs
            self.sent.append(payload)
            return True

        def _run_now(coro, loop):
            """
            * @Author Leon-liao
            * @Function: _run_now(coro, loop)
            * @Description //单测里同步跑完进度协程
            * @Date :2026/12/27 21:40:00
            * @Param: coro: 待执行协程；loop: 事件循环
            * @return：占位 future
            """
            del loop
            self.loop.run_until_complete(coro)

            class _Done:
                def result(self, timeout=None):
                    del timeout
                    return None

            return _Done()

        inst._send_ws = _fake_send
        adapter_mod._HM_INSTANCE = inst
        adapter_mod._HM_LOOP = self.loop
        adapter_mod.asyncio.run_coroutine_threadsafe = _run_now

    def close(self) -> None:
        """
        * @Author Leon-liao
        * @Function: close()
        * @Description //还原全局实例与事件循环补丁
        * @Date :2026/12/27 21:40:00
        * @Param: 无
        * @return：无
        """
        self.adapter_mod.asyncio.run_coroutine_threadsafe = self._orig_threadsafe
        self.adapter_mod._HM_INSTANCE = None
        self.adapter_mod._HM_LOOP = None
        self.loop.close()

    def progress_ids(self) -> List[str]:
        """
        * @Author Leon-liao
        * @Function: progress_ids()
        * @Description //取出已发送进度帧的 message_id
        * @Date :2026/12/27 21:40:00
        * @Param: 无
        * @return：message_id 列表
        """
        ids: List[str] = []
        for payload in self.sent:
            data = payload.get("data") if isinstance(payload, dict) else None
            if isinstance(data, dict) and data.get("done") is False:
                ids.append(str(data.get("message_id") or ""))
        return ids


def _fire_tool_hooks(adapter_mod, turn_id: str, call_id: str) -> None:
    """
    * @Author Leon-liao
    * @Function: _fire_tool_hooks(adapter_mod, turn_id, call_id)
    * @Description //模拟一次工具 pre/post hook
    * @Date :2026/12/27 21:40:00
    * @Param: adapter_mod: adapter 模块；turn_id: 本轮 turn；call_id: 工具调用 ID
    * @return：无
    """
    kwargs = _hook_kwargs(turn_id)
    adapter_mod._hm_hook_pre_tool_call(
        tool_name="skill_view",
        args={"name": "demo"},
        tool_call_id=call_id,
        **kwargs,
    )
    adapter_mod._hm_hook_post_tool_call(
        tool_name="skill_view",
        args={"name": "demo"},
        tool_call_id=call_id,
        result={"ok": True},
        duration_ms=12,
        **kwargs,
    )


def test_inbound_hook_done_late_hook_and_background_turn() -> None:
    """
    * @Author Leon-liao
    * @Function: test_inbound_hook_done_late_hook_and_background_turn()
    * @Description //入站轮进度用本轮 id；done 后同 turn 迟到 hook 仍用该 id；无入站的后台轮不发 progress；新入站换新 id
    * @Date :2026/12/27 21:40:00
    * @Param: 无
    * @return：无
    """
    adapter_mod = _load_adapter()
    tool_trace_mod = sys.modules.get("harness_mate_plugin_ut.tool_trace")
    if tool_trace_mod is None:
        import tool_trace as tool_trace_mod  # type: ignore
    _tt_reset = tool_trace_mod.reset
    _tt_reset(THREAD_ID)

    inst = _make_adapter(adapter_mod)
    probe = _ProgressProbe(adapter_mod, inst)
    try:
        first_id = inst._turn_message_id(THREAD_ID, renew=True)
        assert first_id
        _fire_tool_hooks(adapter_mod, "turn-user-1", "call-user-1")
        assert probe.progress_ids() == [first_id]
        assert inst._msg_by_turn.get("turn-user-1") == first_id

        probe.loop.run_until_complete(
            inst._send_reply(
                ACCOUNT_ID,
                PEER,
                THREAD_ID,
                "你好",
                first_id,
                {"thread_id": THREAD_ID},
                finalize=True,
            )
        )
        assert THREAD_ID not in inst._turn_msg_id
        assert THREAD_ID not in inst._active_turn_by_thread
        assert inst._msg_by_turn.get("turn-user-1") == first_id

        before_late = len(probe.progress_ids())
        _fire_tool_hooks(adapter_mod, "turn-user-1", "call-user-1-late")
        late_ids = probe.progress_ids()[before_late:]
        assert late_ids == [first_id]

        before_bg = len(probe.sent)
        _fire_tool_hooks(adapter_mod, "turn-bg-skill", "call-bg-1")
        assert probe.sent[before_bg:] == []
        assert "turn-bg-skill" not in inst._msg_by_turn
        assert THREAD_ID not in inst._turn_msg_id

        second_id = inst._turn_message_id(THREAD_ID, renew=True)
        assert second_id
        assert second_id != first_id
        before_next = len(probe.progress_ids())
        _fire_tool_hooks(adapter_mod, "turn-user-2", "call-user-2")
        next_ids = probe.progress_ids()[before_next:]
        assert next_ids == [second_id]
        assert inst._msg_by_turn.get("turn-user-2") == second_id
    finally:
        probe.close()
        _tt_reset(THREAD_ID)


def test_bind_turn_without_open_reply_returns_empty() -> None:
    """
    * @Author Leon-liao
    * @Function: test_bind_turn_without_open_reply_returns_empty()
    * @Description //没有入站打开轮时 _bind_turn 返回空串，不再生成新 uuid
    * @Date :2026/12/27 21:40:00
    * @Param: 无
    * @return：无
    """
    adapter_mod = _load_adapter()
    inst = _make_adapter(adapter_mod)
    assert inst._bind_turn(THREAD_ID, "turn-orphan") == ""
    assert inst._msg_by_turn == {}
    assert inst._turn_msg_id == {}


if __name__ == "__main__":
    test_bind_turn_without_open_reply_returns_empty()
    test_inbound_hook_done_late_hook_and_background_turn()
    print("ok")
