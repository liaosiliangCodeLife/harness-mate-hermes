'''
* This is the projet for brtc R&D Platform
* @Author Leon-liao <liaosiliang@alltman.com>
* @Description //覆盖 Hermes session_id 解析到 HarnessMate thread_id 的规则
* @File: test_thread_from_session_id.py
* @Time: 2026/12/27 20:19:23
* @All Rights Reserve By Brtc
'''

from __future__ import annotations

import ast
from pathlib import Path
from types import ModuleType


ROOT = Path(__file__).resolve().parent


def _load_parser() -> ModuleType:
    """
    * @Author Leon-liao
    * @Function: _load_parser()
    * @Description //从 adapter.py 抽出解析函数，避免导入 Hermes gateway 依赖
    * @Date :2026/12/27 20:19:23
    * @Param: 无
    * @return：含 _thread_from_session_id 的模块对象
    """
    src = (ROOT / "adapter.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    wanted = {
        "_HM_ROOM_IN_SESSION_RE",
        "_HM_DM_SESSION_RE",
        "_thread_from_session_id",
    }
    chunks: list[str] = []
    for node in tree.body:
        names: set[str] = set()
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    names.add(target.id)
        elif isinstance(node, ast.FunctionDef):
            names.add(node.name)
        if names & wanted:
            chunks.append(ast.get_source_segment(src, node) or "")
    mod = ModuleType("hm_thread_from_session_id")
    preamble = "from __future__ import annotations\nimport re\nfrom typing import Any\n"
    exec(compile(preamble + "\n\n".join(chunks), "adapter.py", "exec"), mod.__dict__)
    return mod


def test_thread_from_session_id_room() -> None:
    """
    * @Author Leon-liao
    * @Function: test_thread_from_session_id_room()
    * @Description //群会话键解析为 room:<uuid>
    * @Date :2026/12/27 20:19:23
    * @Param: 无
    * @return：无
    """
    parse = _load_parser()._thread_from_session_id
    session_id = (
        "agent:main:harness_mate:dm:ffb97cf6-7bab-4a28-9da5-01dada21d33a:"
        "room:c68c8157-601d-456c-b273-afaca139c58d"
    )
    assert parse(session_id) == "room:c68c8157-601d-456c-b273-afaca139c58d"


def test_thread_from_session_id_dm() -> None:
    """
    * @Author Leon-liao
    * @Function: test_thread_from_session_id_dm()
    * @Description //私聊会话键解析为最后一段 thread_file_id
    * @Date :2026/12/27 20:19:23
    * @Param: 无
    * @return：无
    """
    parse = _load_parser()._thread_from_session_id
    session_id = (
        "agent:main:harness_mate:dm:ffb97cf6-7bab-4a28-9da5-01dada21d33a:"
        "td-1795664184560"
    )
    assert parse(session_id) == "td-1795664184560"


def test_thread_from_session_id_empty() -> None:
    """
    * @Author Leon-liao
    * @Function: test_thread_from_session_id_empty()
    * @Description //空串与空白输入返回空串
    * @Date :2026/12/27 20:19:23
    * @Param: 无
    * @return：无
    """
    parse = _load_parser()._thread_from_session_id
    assert parse("") == ""
    assert parse("   ") == ""
    assert parse(None) == ""


def test_thread_from_session_id_garbage() -> None:
    """
    * @Author Leon-liao
    * @Function: test_thread_from_session_id_garbage()
    * @Description //乱七八糟格式解析不到时返回空串，避免误归属
    * @Date :2026/12/27 20:19:23
    * @Param: 无
    * @return：无
    """
    parse = _load_parser()._thread_from_session_id
    assert parse("20261224_101425_4c5590d9") == ""
    assert parse("agent:main:telegram:dm:123") == ""
    assert parse("not-a-session") == ""
    assert parse("agent:main:harness_mate:dm:only-chat-id") == ""
    assert parse("room:not-a-uuid") == ""
    assert parse(":::room:::") == ""


if __name__ == "__main__":
    test_thread_from_session_id_room()
    test_thread_from_session_id_dm()
    test_thread_from_session_id_empty()
    test_thread_from_session_id_garbage()
    print("ok")
