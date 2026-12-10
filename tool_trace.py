'''
* This is the projet for brtc R&D Platform
* @Author Leon-liao <liaosiliang@alltman.com>
* @Description //工具调用轨迹缓冲：采集 GatewayAgent 的 tool 事件，供 reply 帧附带 agent_thoughts
* @File: tool_trace.py
* @Time: 2026/10/30 09:10:00
* @All Rights Reserve By Brtc
'''

from __future__ import annotations

import json
import threading
import time
import uuid
from typing import Any

TTL_SECONDS = 600  # 10 分钟：下发前丢弃超时残留
MAX_OBSERVATION = 300
MAX_TOOL_INPUT = 500

_lock = threading.Lock()
_inflight: dict[str, dict] = {}
# 按 thread|turn 双键分桶；set_turn / reset 清旧轮，TTL 兜底防残留
_steps: dict[str, list[dict]] = {}
_seq: dict[str, int] = {}
_turn_thread: dict[str, str] = {}
_current_thread = ""
_current_turn = ""


def current_thread() -> str:
    """当前处理的会话线程"""
    return str(_current_thread or "")


def bind_turn(thread_id: str, turn_id: str) -> None:
    """把本轮 turn 钉到入站时的 thread，后续工具步骤按 turn 找回，不被全局 _current_thread 覆盖"""
    t = str(thread_id or "").strip()
    u = str(turn_id or "").strip()
    if not t or not u:
        return
    with _lock:
        _turn_thread[u] = t


def thread_of_turn(turn_id: str) -> str:
    """按 turn 查入站时绑定的 thread；查不到返回空串"""
    u = str(turn_id or "").strip()
    if not u:
        return ""
    with _lock:
        return str(_turn_thread.get(u) or "")


def set_thread(thread_id: str) -> None:
    """标记当前处理的会话线程，工具步骤按线程分桶，避免多轮并发互相抢走"""
    global _current_thread
    _current_thread = str(thread_id or "")


def set_turn(turn_id: str, thread_id: str = "") -> None:
    """标记当前轮次（message_id / hermes turn），并清掉该 thread 下其它旧 turn 桶。"""
    global _current_turn
    u = str(turn_id or "").strip()
    _current_turn = u
    if not u:
        return
    with _lock:
        tid = (
            str(thread_id or "").strip()
            or str(_turn_thread.get(u) or "")
            or str(_current_thread or "").strip()
        )
        if not tid:
            return
        _turn_thread[u] = tid
        new_key = f"{tid}|{u}"
        prefix = f"{tid}|"
        for k in [k for k in _steps.keys() if k.startswith(prefix) and k != new_key]:
            _steps.pop(k, None)
            _seq.pop(k, None)


def _bucket_key(thread_id: str = "", turn_id: str = "") -> str:
    """桶键：thread|turn，双键隔离，跨轮/跨会话都不串"""
    t = str(thread_id or _current_thread or "").strip()
    u = str(turn_id or _current_turn or "").strip()
    return f"{t}|{u}"


def _bucket(thread_id: str = "", turn_id: str = "") -> list:
    """取指定线程+轮次（缺省当前）的步骤桶"""
    return _steps.setdefault(_bucket_key(thread_id, turn_id), [])


def _fresh(items: list[dict], *, now: int | None = None) -> list[dict]:
    """丢掉 created_at 超过 TTL 的步骤（下发前兜底；无时间戳视作过期）"""
    cutoff = int(now if now is not None else time.time()) - TTL_SECONDS
    return [
        item for item in items
        if int(item.get("created_at") or 0) >= cutoff
    ]


def _prune_locked(thread_id: str = "", turn_id: str = "") -> list[dict]:
    """就地剪掉超时步骤，返回仍有效的副本（调用方须已持锁）"""
    key = _bucket_key(thread_id, turn_id)
    bucket = _steps.get(key)
    if not bucket:
        return []
    kept = _fresh(bucket)
    if len(kept) != len(bucket):
        bucket[:] = kept
    return list(kept)


def snapshot(thread_id: str = "", turn_id: str = "") -> list:
    """取指定线程+轮次的步骤副本（不清空）；下发前丢弃超时残留。"""
    with _lock:
        return _prune_locked(thread_id, turn_id)


def _truncate(text: str, limit: int) -> str:
    """
    * @Author Leon-liao
    * @Function:
    _truncate(text, limit)
    * @Description //按字符长度截断字符串
    * @Date :2026/10/30 09:10:00
    * @Param:
    text: 原文；limit: 最大长度
    * @return：截断后的字符串
    """
    value = text or ""
    if len(value) <= limit:
        return value
    return value[:limit]


def _serialize_tool_input(args: Any) -> str:
    """
    * @Author Leon-liao
    * @Function:
    _serialize_tool_input(args)
    * @Description //将工具入参序列化为截断后的 JSON 字符串
    * @Date :2026/10/30 09:10:00
    * @Param:
    args: 工具参数（通常是 dict）
    * @return：截断后的字符串
    """
    try:
        if isinstance(args, dict):
            raw = json.dumps(args, ensure_ascii=False, default=str)
        else:
            raw = json.dumps(args if args is not None else {}, ensure_ascii=False, default=str)
    except Exception:
        raw = str(args)
    return _truncate(raw, MAX_TOOL_INPUT)


def _serialize_observation(result: Any, is_error: bool) -> str:
    """
    * @Author Leon-liao
    * @Function:
    _serialize_observation(result, is_error)
    * @Description //将工具结果序列化为 observation，错误时加前缀
    * @Date :2026/10/30 09:10:00
    * @Param:
    result: 工具返回；is_error: 是否失败
    * @return：截断后的 observation
    """
    try:
        if isinstance(result, str):
            raw = result
        else:
            raw = json.dumps(result, ensure_ascii=False, default=str)
    except Exception:
        raw = str(result)
    if is_error:
        raw = f"错误：{raw}"
    return _truncate(raw, MAX_OBSERVATION)


def record_start(
        call_id: str,
        name: str,
        args: dict | None,
        thread_id: str = "",
        turn_id: str = "",
) -> None:
    """
    * @Author Leon-liao
    * @Function:
    record_start(call_id, name, args)
    * @Description //记录工具调用开始；顺手清同桶超 10 分钟残留
    * @Date :2026/10/30 09:10:00
    * @Param:
    call_id: 调用 id；name: 工具名；args: 入参
    * @return：无
    """
    with _lock:
        step_thread = str(thread_id or _current_thread or "").strip()
        step_turn = str(turn_id or _current_turn or "").strip()
        # 同桶超时残留先剪掉，避免旧步骤跟着新一轮一起被 snapshot / drain
        _prune_locked(step_thread, step_turn)
        _inflight[str(call_id or "")] = {
            "name": name or "tool",
            "thread": step_thread,
            "turn": step_turn,
            "args": args if isinstance(args, dict) else {},
            "started": time.time(),
        }


def record_complete(
        call_id: str,
        name: str,
        duration: float,
        is_error: bool,
        result: Any,
        thread_id: str = "",
        turn_id: str = "",
) -> None:
    """
    * @Author Leon-liao
    * @Function:
    record_complete(call_id, name, duration, is_error, result)
    * @Description //记录工具调用完成，写入待 drain 的步骤列表
    * @Date :2026/10/30 09:10:00
    * @Param:
    call_id: 调用 id；name: 工具名；duration: 耗时秒；is_error: 是否失败；result: 返回值
    * @return：无
    """
    key = str(call_id or "")
    with _lock:
        started_meta = _inflight.pop(key, None)
        args = {}
        # 优先入参 → inflight 快照 → 全局（避免并发会话覆盖全局后串桶）
        step_thread = str(thread_id or "").strip()
        step_turn = str(turn_id or "").strip()
        if isinstance(started_meta, dict):
            if not step_thread:
                step_thread = str(started_meta.get("thread") or "")
            if not step_turn:
                step_turn = str(started_meta.get("turn") or "")
            maybe_args = started_meta.get("args")
            if isinstance(maybe_args, dict):
                args = maybe_args
            if not name:
                name = str(started_meta.get("name") or "tool")
        if not step_thread:
            step_thread = _current_thread
        if not step_turn:
            step_turn = _current_turn
        bkey = _bucket_key(step_thread, step_turn)
        # 写入前先剪掉本桶超时残留，避免旧步骤跟着新步一起被 snapshot
        _prune_locked(step_thread, step_turn)
        seq = int(_seq.get(bkey) or 0) + 1
        _seq[bkey] = seq
        step = {
            "id": key or str(uuid.uuid4()),
            "event": "agent_action",
            "thought": "",
            "tool": name or "tool",
            "tool_input": _serialize_tool_input(args),
            "observation": _serialize_observation(result, bool(is_error)),
            "latency": round(float(duration or 0), 2),
            "created_at": int(time.time()),
            "seq": seq,
            "status": 2 if is_error else 1,
        }
        bucket = _bucket(step_thread, step_turn)
        bucket.append(step)
        return step


def drain(thread_id: str = "", turn_id: str = "") -> list[dict]:
    """
    * @Author Leon-liao
    * @Function:
    drain()
    * @Description //取出并清空本轮 thread|turn 桶；超时步骤直接丢掉。
    * @Date :2026/10/30 09:10:00
    * @Param:
    thread_id: 会话线程；turn_id: 本轮 turn
    * @return：步骤列表
    """
    key = _bucket_key(thread_id, turn_id)
    with _lock:
        kept = _fresh(_steps.pop(key, []))
        _seq.pop(key, None)
        # 本轮结束：顺手清掉该线程其它旧轮次，避免残留到下一轮
        t = str(thread_id or _current_thread or "").strip()
        if t:
            prefix = f"{t}|"
            for k in [k for k in _steps.keys() if k.startswith(prefix) and k != key]:
                _steps.pop(k, None)
                _seq.pop(k, None)
        return kept


def reset(thread_id: str = "") -> None:
    """
    * @Function: reset(thread_id)
    * @Description //新一轮 turn 开始（第一条 progress 前）：清空该 thread 下所有 turn 桶，避免跨轮串步
    * @Param: thread_id
    * @return：无
    """
    t = str(thread_id or _current_thread or "").strip()
    with _lock:
        if t:
            prefix = f"{t}|"
            for k in [k for k in _steps.keys() if k.startswith(prefix)]:
                _steps.pop(k, None)
                _seq.pop(k, None)
            for u in [u for u, v in _turn_thread.items() if v == t]:
                _turn_thread.pop(u, None)
        # 空桶是 hook 拿不到线程时的兜底，跨轮残留同样要清
        _steps.pop("", None)
        _steps.pop("|", None)
        _seq.pop("", None)
        _seq.pop("|", None)


def clear() -> None:
    """
    * @Author Leon-liao
    * @Function:
    clear()
    * @Description //清空 inflight 与待上报步骤
    * @Date :2026/10/30 09:10:00
    * @Param:
    无
    * @return：无
    """
    with _lock:
        _inflight.clear()
        _steps.clear()
        _seq.clear()
        _turn_thread.clear()
