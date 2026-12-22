#!/usr/bin/env python3
"""最小同步单测：_HM_HOOK_CALL_IDS 按 thread 分桶 / 缺 id 配对 / 跨 thread 不互 pop / 超 200 淘汰。"""
from __future__ import annotations

import ast
import importlib.util
import sys
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).resolve().parent


def _load_helpers():
    """避免 gateway 依赖：从 adapter.py 抽出 helper 源码 exec。"""
    src = (ROOT / "adapter.py").read_text(encoding="utf-8")
    ast.parse(src)
    start = src.index("# pre/post_tool_call 配对")
    end = src.index("\ndef _push_tool_progress")
    chunk = src[start:end]
    mod = ModuleType("hm_hook_call_ids")
    exec(compile(chunk, "adapter.py", "exec"), mod.__dict__)
    return mod, src


def main() -> None:
    m, src = _load_helpers()
    assert isinstance(m._HM_HOOK_CALL_IDS, dict)
    assert m._HM_HOOK_CALL_IDS_MAX == 200
    m._HM_HOOK_CALL_IDS.clear()

    # 同 thread 缺 id：LIFO 配对
    m._hook_call_ids_push("t1", "a")
    m._hook_call_ids_push("t1", "b")
    assert m._hook_call_ids_pop("t1", "") == "b"
    assert m._hook_call_ids_pop("t1", "") == "a"
    assert m._hook_call_ids_pop("t1", "") == ""

    # 跨 thread 不互 pop
    m._hook_call_ids_push("t1", "x")
    m._hook_call_ids_push("t2", "y")
    assert m._hook_call_ids_pop("t2", "") == "y"
    assert m._HM_HOOK_CALL_IDS.get("t1") == ["x"]
    assert m._hook_call_ids_pop("t1", "x") == "x"

    # 超过 200：旧项被淘汰
    m._HM_HOOK_CALL_IDS.clear()
    for i in range(205):
        m._hook_call_ids_push("t1", f"c{i}")
    bucket = m._HM_HOOK_CALL_IDS["t1"]
    assert len(bucket) == 200, len(bucket)
    assert bucket[0] == "c5"
    assert bucket[-1] == "c204"

    # register 初始化：源码含 clear
    assert "_HM_HOOK_CALL_IDS.clear()" in src
    print("ok: hook_call_ids per-thread bucket + cap 200")


if __name__ == "__main__":
    main()
