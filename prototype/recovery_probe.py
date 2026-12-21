"""一次性原型：比较 ToolNode 与独立 task 在进程退出后的工具结果复用。

运行：conda run --prefix .scratch/recovery-prototype-env python -s prototype/recovery_probe.py
使用模拟模型、工具和 SQLite；不验证 PostgreSQL、队列事务或多 Worker。
实验通过本任务子进程自行退出模拟崩溃，不终止其他进程；产物留在 .scratch。
"""

import argparse
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
from importlib.metadata import version
from typing import Annotated, TypedDict

# 即便当前 shell 配置了 tracing，本实验也不得外发模拟内容。
os.environ["LANGSMITH_TRACING"] = "false"
os.environ["LANGCHAIN_TRACING_V2"] = "false"
os.environ["PYTHONNOUSERSITE"] = "1"

from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.tools import tool
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.func import task
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.prebuilt import ToolNode


ROOT = Path(__file__).resolve().parents[1]
CONTEXT = {}


class ProbeState(TypedDict):
    """保存原型的模拟模型响应和工具消息。"""

    messages: Annotated[list, add_messages]


def record(event: str, **fields) -> None:
    """立即提交实验事件，独立于被观察的检查点数据库。

    Args:
        event: 稳定事件名。
        **fields: 模式、阶段和工具等实验字段。
    """
    with sqlite3.connect(CONTEXT["audit"]) as connection:
        connection.execute(
            "INSERT INTO events (payload) VALUES (?)",
            (json.dumps({"event": event, "phase": CONTEXT["phase"], **fields}),),
        )


@tool
def fast_observation() -> str:
    """模拟快速取得一份指标结果，不访问外部服务。"""
    record("tool_started", tool="fast")
    time.sleep(0.1)
    record("tool_returned", tool="fast")
    return "模拟指标：历史快照 A"


@tool
def slow_observation() -> str:
    """模拟慢查询及结果未保存前的进程退出，不访问外部服务。"""
    record("tool_started", tool="slow")
    if CONTEXT["phase"] == "crash":
        time.sleep(3)
        record("process_exiting", tool="slow")
        os._exit(73)
    time.sleep(0.2)
    record("tool_returned", tool="slow")
    return "模拟日志：历史快照 B"


@task
def durable_fast(call: dict) -> ToolMessage:
    """通过独立持久化任务执行快速工具。

    Args:
        call: 模拟模型生成的完整工具调用。

    Returns:
        快速工具的结果消息。
    """
    return fast_observation.invoke(call)


@task
def durable_slow(call: dict) -> ToolMessage:
    """通过独立持久化任务执行慢速工具。

    Args:
        call: 模拟模型生成的完整工具调用。

    Returns:
        慢速工具的结果消息。
    """
    return slow_observation.invoke(call)


def fake_model(state: ProbeState) -> dict:
    """生成固定工具请求，隔离真实模型及生成随机性。

    Args:
        state: 当前图消息状态。

    Returns:
        带两个独立工具调用的完整模型响应。
    """
    record("model_called")
    return {"messages": [AIMessage(content="", id="model-response", tool_calls=[
        {"name": "fast_observation", "args": {}, "id": "call-fast", "type": "tool_call"},
        {"name": "slow_observation", "args": {}, "id": "call-slow", "type": "tool_call"},
    ])]}


def durable_tools(state: ProbeState) -> dict:
    """调度独立任务并汇总结果，不自建结果缓存。

    Args:
        state: 包含工具请求的模型响应状态。

    Returns:
        两个工具的结果消息。
    """
    calls = state["messages"][-1].tool_calls
    fast = durable_fast(calls[0])
    slow = durable_slow(calls[1])
    return {"messages": [fast.result(), slow.result()]}


def child_run(mode: str, phase: str, directory: Path) -> None:
    """在独立进程中开始或恢复同一图执行。

    Args:
        mode: toolnode 或 tasks。
        phase: normal、crash 或 resume。
        directory: 本案例独占的临时目录。
    """
    CONTEXT.update(audit=str(directory / "audit.sqlite"), phase=phase)
    with sqlite3.connect(CONTEXT["audit"]) as connection:
        connection.execute("CREATE TABLE IF NOT EXISTS events (payload TEXT NOT NULL)")
    with SqliteSaver.from_conn_string(str(directory / "checkpoint.sqlite")) as saver:
        builder = StateGraph(ProbeState)
        builder.add_node("model", fake_model)
        builder.add_node("tools", ToolNode([fast_observation, slow_observation]) if mode == "toolnode" else durable_tools)
        builder.add_edge(START, "model")
        builder.add_edge("model", "tools")
        builder.add_edge("tools", END)
        graph = builder.compile(checkpointer=saver)
        config = {"configurable": {"thread_id": "same-investigation"}}
        result = graph.invoke(None if phase == "resume" else {"messages": []}, config, durability="sync")
        print(json.dumps({"phase": phase, "messages": [message.type for message in result["messages"]]}, ensure_ascii=False))


def inspect_case(directory: Path) -> dict:
    """读取检查点与实验事件，展示已持久化状态。

    Args:
        directory: 本案例独占的临时目录。

    Returns:
        调用次数、事件、检查点任务位置及待提交写入信息。
    """
    with sqlite3.connect(directory / "audit.sqlite") as connection:
        events = [json.loads(row[0]) for row in connection.execute("SELECT payload FROM events ORDER BY rowid")]
    with SqliteSaver.from_conn_string(str(directory / "checkpoint.sqlite")) as saver:
        saved = saver.get_tuple({"configurable": {"thread_id": "same-investigation"}})
        checkpoint = {
            "id": saved.checkpoint["id"],
            "pending_channels": [write[1] for write in saved.pending_writes or []],
            "messages": [message.type for message in saved.checkpoint["channel_values"].get("messages", [])],
        } if saved else None
    return {
        "started": {name: sum(event["event"] == "tool_started" and event.get("tool") == name for event in events) for name in ("fast", "slow")},
        "model_calls": sum(event["event"] == "model_called" for event in events),
        "events": events,
        "checkpoint": checkpoint,
    }


def launch(mode: str, phase: str, directory: Path) -> None:
    """运行本原型的子进程并检查其预期退出方式。

    Args:
        mode: 实验实现模式。
        phase: 正常、崩溃或恢复阶段。
        directory: 本案例独占的临时目录。

    Raises:
        RuntimeError: 子进程未按本阶段约定退出。
    """
    completed = subprocess.run([sys.executable, "-s", str(Path(__file__).resolve()), "--child", "--mode", mode, "--phase", phase, "--directory", str(directory)], capture_output=True, text=True, encoding="utf-8", timeout=60)
    print(json.dumps({"mode": mode, "phase": phase, "returncode": completed.returncode, "stdout": completed.stdout, "stderr": completed.stderr}, ensure_ascii=False), flush=True)
    expected = 73 if phase == "crash" else 0
    if completed.returncode != expected:
        raise RuntimeError(f"子进程退出码 {completed.returncode}，预期 {expected}")


def main() -> None:
    """运行正常对照和真实进程退出恢复对照，保留全部实验产物。"""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--child", action="store_true")
    parser.add_argument("--mode", choices=("toolnode", "tasks"))
    parser.add_argument("--phase", choices=("normal", "crash", "resume"))
    parser.add_argument("--directory", type=Path)
    args = parser.parse_args()
    if args.child:
        child_run(args.mode, args.phase, args.directory)
        return
    directory = Path(tempfile.mkdtemp(prefix="PROTOTYPE-recovery-", dir=ROOT / ".scratch"))
    summary = {"directory": str(directory), "versions": {name: version(name) for name in ("langgraph", "langgraph-prebuilt", "langgraph-checkpoint", "langgraph-checkpoint-sqlite", "langchain-core")}, "cases": {}}
    print(json.dumps({"artifact": str(directory), "versions": summary["versions"]}, ensure_ascii=False), flush=True)
    for mode in ("toolnode", "tasks"):
        normal = directory / f"{mode}-normal"
        normal.mkdir()
        launch(mode, "normal", normal)
        summary["cases"][f"{mode}-normal"] = inspect_case(normal)
        interrupted = directory / f"{mode}-interrupted"
        interrupted.mkdir()
        launch(mode, "crash", interrupted)
        before = inspect_case(interrupted)
        print(json.dumps({"mode": mode, "before_resume": before}, ensure_ascii=False), flush=True)
        launch(mode, "resume", interrupted)
        after = inspect_case(interrupted)
        summary["cases"][f"{mode}-interrupted"] = {"before_resume": before, "after_resume": after}
        print(json.dumps({"mode": mode, "after_resume": after}, ensure_ascii=False), flush=True)
    (directory / "result.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"完整实验记录：{directory / 'result.json'}", flush=True)


if __name__ == "__main__":
    main()
