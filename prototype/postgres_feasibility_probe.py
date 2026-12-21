"""本地 PostgreSQL 一次性可行性探针，仅使用模拟模型与工具。

运行前由调用方临时注入 PGPASSWORD；使用指定环境 python -s 执行。
保留专用库内每次运行的业务、checkpoint、真实 Procrastinate schema 与原始产物。
不宣称产品可靠性、多 worker 接管或外部副作用恰好一次。
"""

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from importlib.metadata import distributions, version
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import traceback
from typing import Annotated, TypedDict
from uuid import uuid4

os.environ["LANGSMITH_TRACING"] = "false"
os.environ["LANGCHAIN_TRACING_V2"] = "false"
os.environ["LANGCHAIN_TRACING"] = "false"
os.environ["PYTHONNOUSERSITE"] = "1"

import procrastinate
import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.func import task
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages

ROOT = Path(__file__).resolve().parents[1]
CTX = {}
SUMMARY = {}
PACKAGES = ("langgraph", "langgraph-checkpoint", "langchain-core", "langgraph-checkpoint-postgres", "procrastinate", "psycopg", "psycopg-binary", "psycopg-pool")


class ProbeState(TypedDict):
    """保存完整模拟模型响应与工具消息。"""

    messages: Annotated[list, add_messages]


def safe_text(value):
    """脱敏异常及子进程输出，避免环境凭证进入产物。"""
    text = str(value)
    secret = os.environ.get("PGPASSWORD")
    return text.replace(secret, "[REDACTED]") if secret else text


def save(name, value):
    """将可复查 JSON 写入本次运行目录。"""
    (Path(CTX["directory"]) / name).write_text(safe_text(json.dumps(value, ensure_ascii=False, indent=2, default=str)), encoding="utf-8")


def emit(event, **fields):
    """记录固定字段 JSON Lines，不记录连接串或凭证。"""
    level = "ERROR" if event.endswith("_failed") else "INFO"
    entry = {"timestamp": datetime.now(timezone.utc).isoformat(), "level": level, "service": "postgres_probe", "environment": "local", "logger": "probe", "event": event, "message": "本地可行性实验", **fields}
    text = safe_text(json.dumps(entry, ensure_ascii=False, default=str))
    with (Path(CTX["directory"]) / f"events-{os.getpid()}.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(text + "\n")
    print(text, flush=True)


def check(name, actual, expected):
    """保存精确预期与实际值；不满足时立即失败。

    Args:
        name: 断言身份。
        actual: 真实观测值。
        expected: 期望值。

    Raises:
        AssertionError: 观测与期望不一致。
    """
    entry = {"name": name, "actual": actual, "expected": expected, "passed": actual == expected}
    SUMMARY.setdefault("assertions", []).append(entry)
    save("assertions.json", SUMMARY["assertions"])
    emit("assertion_completed", **entry)
    if not entry["passed"]:
        raise AssertionError(name)


def conninfo(kind="biz", database="faultlens_feasibility"):
    """构造不含密码的连接参数，密码仅由 libpq 读取环境。"""
    args = dict(host="localhost", port=5432, user="postgres", dbname=database, connect_timeout=5)
    if kind:
        # schema 名由本程序生成；值仍交由 libpq 正确编码，不接受外部标识符。
        args["options"] = f"-csearch_path={CTX[kind]},pg_catalog -cstatement_timeout=20000 -clock_timeout=15000"
    return make_conninfo(**args)


def connect(kind="biz", autocommit=True):
    """建立独立连接并启用 saver 所需字典行及自动提交设置。"""
    return psycopg.connect(conninfo(kind), autocommit=autocommit, row_factory=dict_row, prepare_threshold=0)


def audit(event, **fields):
    """用独立已提交事务记录真实调用，与被测事务隔离。"""
    value = {"event": event, "thread": CTX.get("thread"), "phase": CTX.get("phase"), **fields}
    with connect() as connection:
        connection.execute("INSERT INTO audit(payload) VALUES (%s)", (Jsonb(value),))
    emit(event, **fields)


def events(thread=None):
    """从独立连接读取审计事实。"""
    with connect() as connection:
        if thread is None:
            rows = connection.execute("SELECT payload FROM audit ORDER BY id").fetchall()
        else:
            rows = connection.execute("SELECT payload FROM audit WHERE payload->>'thread'=%s ORDER BY id", (thread,)).fetchall()
    return [row["payload"] for row in rows]


def counts(thread):
    """汇总模型与工具实际启动次数，不从产物存在推导成功。"""
    records = events(thread)
    return {key: sum(row["event"] == key for row in records) for key in ("model_called", "fast_started", "slow_started", "observation_started")}


def message(name):
    """生成固定完整工具消息，用于精确比较持久返回值。"""
    return ToolMessage(content=f"模拟观测：{name} 的原始材料", tool_call_id=f"call-{name}", name=name, id=f"result-{name}", artifact={"source": "mock", "value": name})


def pending(thread):
    """经独立 saver 连接读取该 thread 各检查点的真实 pending writes。"""
    found = []
    with connect("cp") as connection:
        saver = PostgresSaver(connection)
        for saved in saver.list({"configurable": {"thread_id": thread}}):
            for task_id, channel, value in saved.pending_writes or []:
                found.append({"checkpoint": saved.config, "task_id": task_id, "channel": channel, "value": value.model_dump() if isinstance(value, ToolMessage) else value})
    return found


def wait_fast():
    """等待完整 fast 消息真实持久化；只以数据库事实决定退出点。

    Raises:
        TimeoutError: 在截止时间前未见匹配的真实 pending write。
    """
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        writes = pending(CTX["thread"])
        matches = [row for row in writes if row["value"] == message("fast").model_dump()]
        if matches:
            save("A-crash-barrier.json", matches)
            audit("fast_pending_committed", writes=matches)
            return
        time.sleep(0.03)
    raise TimeoutError("完整 fast ToolMessage 未进入已提交 pending writes")


@task
def durable_fast(call):
    """执行快速独立 task，并保留逻辑工具调用身份。"""
    if call["id"] != "call-fast":
        raise ValueError("fast 逻辑调用身份不一致")
    audit("fast_started")
    return message("fast")


@task
def durable_slow(call):
    """在真实持久化屏障后自行退出，恢复时返回完整消息。"""
    if call["id"] != "call-slow":
        raise ValueError("slow 逻辑调用身份不一致")
    audit("slow_started")
    if CTX["phase"] == "crash":
        wait_fast()
        audit("process_exiting", exitcode=73)
        os._exit(73)
    return message("slow")


def fake_model(state):
    """模拟一次模型响应，记录真实调用并生成完整 AIMessage。"""
    audit("model_called")
    names = ("fast", "slow") if CTX["group"] == "A" else (CTX["logical"],)
    return {"messages": [AIMessage(content="", id="model-response", tool_calls=[{"name": name, "args": {"target": "same-target"}, "id": f"call-{name}", "type": "tool_call"} for name in names])]}


def material_message(logical, material_id, body):
    """保持材料引用、内容和逻辑调用 ID 的一致性。"""
    return ToolMessage(content=body, name=logical, tool_call_id=f"call-{logical}", id=f"result-{logical}", artifact={"material_id": material_id, "provenance": "agent"})


@task
def durable_material(call):
    """保存材料和完成记录后才返回；原逻辑调用只复用完整已提交材料。

    Args:
        call: 模型发出的完整工具调用。

    Returns:
        引用已提交材料的完整 ToolMessage。

    Raises:
        ValueError: 完成记录缺少或引用不完整材料。
    """
    logical = call["name"]
    investigation = CTX.get("investigation", "B-investigation")
    with connect(autocommit=False) as connection:
        existing = connection.execute("SELECT c.material_id,m.body,m.provenance FROM completions c LEFT JOIN materials m ON m.id=c.material_id WHERE c.investigation=%s AND c.logical=%s", (investigation, logical)).fetchone()
        if existing:
            if not existing["body"] or existing["provenance"] != "agent":
                raise ValueError("完成记录引用的材料缺失或不完整")
            result = material_message(logical, existing["material_id"], existing["body"])
            audit("material_reused", logical=logical, material_id=existing["material_id"])
        else:
            audit("observation_started", logical=logical)
            material_id = str(uuid4())
            body = f"模拟业务材料：{logical}，目标 same-target，材料 {material_id}"
            connection.execute("INSERT INTO materials(id,body,provenance) VALUES (%s,%s,%s)", (material_id, body, "agent"))
            connection.execute("INSERT INTO completions(investigation,logical,material_id) VALUES (%s,%s,%s)", (investigation, logical, material_id))
            result = material_message(logical, material_id, body)
    if CTX["phase"] == "crash":
        audit("material_committed_before_return", message=result.model_dump())
        os._exit(73)
    return result


def tools_node(state):
    """按固定顺序调度独立 task，不自建 LangGraph 返回值缓存。"""
    calls = state["messages"][-1].tool_calls
    if CTX["group"] == "A":
        fast = durable_fast(calls[0])
        slow = durable_slow(calls[1])
        return {"messages": [fast.result(), slow.result()]}
    return {"messages": [durable_material(calls[0]).result()]}


def graph_child():
    """在子进程中用真实 PostgresSaver 开始或恢复相同图。"""
    with connect("cp") as connection:
        builder = StateGraph(ProbeState)
        builder.add_node("model", fake_model)
        builder.add_node("tools", tools_node)
        builder.add_edge(START, "model")
        builder.add_edge("model", "tools")
        builder.add_edge("tools", END)
        graph = builder.compile(checkpointer=PostgresSaver(connection))
        result = graph.invoke(None if CTX["phase"] == "resume" else {"messages": []}, {"configurable": {"thread_id": CTX["thread"]}}, durability="sync")
        save(f"{CTX['thread']}-{CTX['phase']}-messages.json", [item.model_dump() for item in result["messages"]])


def launch(mode, expected=0, **fields):
    """仅管理本任务子进程，保存退出码和脱敏输出并实施有限超时。

    Args:
        mode: 图或真实 worker 子进程。
        expected: 期望退出码。
        **fields: 子进程无凭证上下文。

    Raises:
        AssertionError: 退出码不符。
        subprocess.TimeoutExpired: 子进程超时，subprocess 只结束本次创建的子进程。
    """
    context = {**CTX, **fields}
    identity = f"{mode}-{fields.get('thread', 'queue')}-{fields.get('phase', uuid4().hex[:6])}"
    path = Path(CTX["directory"]) / f"{identity}-context.json"
    path.write_text(json.dumps(context, ensure_ascii=False), encoding="utf-8")
    command = [sys.executable, "-s", str(Path(__file__).resolve()), "--child", mode, "--context", str(path)]
    try:
        child = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", errors="replace", env={**os.environ, "PYTHONNOUSERSITE": "1", "PYTHONIOENCODING": "utf-8"}, timeout=90)
    except subprocess.TimeoutExpired as exc:
        save(f"{identity}-exit.json", {"timed_out": True, "stdout": str(exc.stdout), "stderr": str(exc.stderr)})
        raise
    save(f"{identity}-exit.json", {"returncode": child.returncode, "stdout": child.stdout, "stderr": child.stderr})
    check(f"{identity}.exitcode", child.returncode, expected)


def read_messages(thread, phase):
    """读取正常子进程落盘的完整消息。"""
    return json.loads((Path(CTX["directory"]) / f"{thread}-{phase}-messages.json").read_text(encoding="utf-8"))


def group_a():
    """验证正常对照及 fast 已持久化后真实进程退出恢复。"""
    for interrupted in (False, True):
        thread = "A-interrupted" if interrupted else "A-normal"
        phase = "crash" if interrupted else "normal"
        launch("graph", 73 if interrupted else 0, group="A", thread=thread, phase=phase)
        if interrupted:
            before = pending(thread)
            save("A-before-resume.json", before)
            check("A.fast_full_pending", any(row["value"] == message("fast").model_dump() for row in before), True)
            check("A.slow_not_pending", any(row["value"] == message("slow").model_dump() for row in before), False)
            launch("graph", group="A", thread=thread, phase="resume")
        actual = counts(thread)
        check(f"{thread}.calls", actual, {"model_called": 1, "fast_started": 1, "slow_started": 2 if interrupted else 1, "observation_started": 0})
        messages = read_messages(thread, "resume" if interrupted else "normal")
        check(f"{thread}.full_tool_messages", messages[1:], [message("fast").model_dump(), message("slow").model_dump()])
    SUMMARY["cases"]["A"] = "passed"


def group_b():
    """验证材料事务已提交而 task 未返回的恢复、新逻辑 ID 和缺失材料失败。"""
    launch("graph", 73, group="B", thread="B-original", logical="original", phase="crash")
    with connect() as connection:
        row = connection.execute("SELECT c.material_id,m.body,m.provenance FROM completions c JOIN materials m ON m.id=c.material_id WHERE investigation=%s AND logical=%s", ("B-investigation", "original")).fetchone()
    check("B.material_visible_after_exit", bool(row and row["body"] and row["provenance"] == "agent"), True)
    before = pending("B-original")
    save("B-before-resume.json", before)
    check("B.task_return_not_persisted", any(isinstance(item["value"], dict) and item["value"].get("tool_call_id") == "call-original" for item in before), False)
    launch("graph", group="B", thread="B-original", logical="original", phase="resume")
    check("B.original_calls", counts("B-original"), {"model_called": 1, "fast_started": 0, "slow_started": 0, "observation_started": 1})
    check("B.original_exact_reference", read_messages("B-original", "resume")[1:], [material_message("original", row["material_id"], row["body"]).model_dump()])
    launch("graph", group="B", thread="B-new-id", logical="new-id", phase="normal")
    check("B.same_args_new_id_observed", counts("B-new-id")["observation_started"], 1)
    with connect() as connection:
        connection.execute("INSERT INTO completions(investigation,logical,material_id) VALUES (%s,%s,%s)", ("B-investigation", "missing", "deliberately-absent"))
    launch("graph", 1, group="B", thread="B-missing", logical="missing", phase="normal")
    failure = json.loads((Path(CTX["directory"]) / "graph-B-missing-normal-exit.json").read_text(encoding="utf-8"))
    check("B.missing_explicit_material_failure", "完成记录引用的材料缺失或不完整" in failure["stdout"], True)
    check("B.missing_no_observation", counts("B-missing")["observation_started"], 0)
    check("B.missing_no_generated_material", any(row.get("logical") == "missing" and row["event"] == "material_reused" for row in events()), False)
    SUMMARY["cases"]["B"] = "passed"


def queue_app():
    """注册真实 Procrastinate 任务，入队和 worker 共用相同名称及实现。

    Returns:
        真实 app 与绑定任务；调用方负责打开与关闭 app。
    """
    app = procrastinate.App(connector=procrastinate.PsycopgConnector(conninfo=conninfo("queue"), min_size=1, max_size=3, timeout=10))

    @app.task(name="faultlens_probe_wake", queue="probe", pass_context=True)
    def wake(context, investigation, token, category):
        """短事务门禁领取有效唤醒；不在模拟模型或工具调用期间持行锁。"""
        job_id = context.job.id
        audit("worker_received", investigation=investigation, token=token, job_id=job_id, category=category)
        if category == "C":
            audit("queue_effect", investigation=investigation, job_id=job_id)
            return
        with connect(autocommit=False) as connection:
            row = connection.execute("SELECT state,wake FROM investigations WHERE id=%s FOR UPDATE", (investigation,)).fetchone()
            accepted = row["state"] == "queued" and row["wake"] == token
            if accepted:
                connection.execute("UPDATE investigations SET state=%s WHERE id=%s", ("running", investigation))
        if not accepted:
            audit("wake_rejected", investigation=investigation, token=token, job_id=job_id)
            return
        audit("worker_model_called", investigation=investigation, job_id=job_id)
        audit("worker_tool_called", investigation=investigation, job_id=job_id)
        with connect(autocommit=False) as connection:
            row = connection.execute("SELECT state FROM investigations WHERE id=%s FOR UPDATE", (investigation,)).fetchone()
            if row["state"] != "running":
                raise ValueError("领取后状态发生变化，不得复活调查")
            connection.execute("UPDATE investigations SET state=%s WHERE id=%s", ("completed", investigation))

    return app, wake


def worker_child():
    """真实 worker 单并发处理本次 schema 的队列并在无待处理 job 时退出。"""
    if sys.platform == "win32":
        # psycopg 异步连接不支持 Windows 默认 ProactorEventLoop。
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    app, _ = queue_app()
    app.run_worker(queues=["probe"], concurrency=1, wait=False, listen_notify=False, install_signal_handlers=False, delete_jobs="never", fetch_job_polling_interval=0.1)


def insert_investigation(identity, state="waiting", token="current"):
    """在独立事务内建立本案例的最小调查行。"""
    with connect() as connection:
        connection.execute("INSERT INTO investigations(id,state,wake) VALUES (%s,%s,%s)", (identity, state, token))


def queue_count(identity):
    """从独立连接读取该调查的真实队列 job 数量。"""
    with connect("queue") as connection:
        return connection.execute("SELECT count(*) AS n FROM procrastinate_jobs WHERE args->>'investigation'=%s", (identity,)).fetchone()["n"]


def snapshot(identity):
    """独立连接观测回答、queued 状态及真实队列，避免误认未提交数据。"""
    with connect() as connection:
        row = connection.execute("SELECT state,(SELECT count(*) FROM answers WHERE investigation=%s) AS answers FROM investigations WHERE id=%s", (identity, identity)).fetchone()
    return [row["answers"], row["state"], queue_count(identity)]


def group_c():
    """用显式 psycopg connection 验证回答、状态、defer 同事务提交及两类回滚。"""
    app, wake = queue_app()
    with app.open():
        for mode in ("commit", "rollback-business", "rollback-defer"):
            identity = f"C-{mode}"
            insert_investigation(identity)
            with connect("queue", autocommit=False) as connection:
                # 显式连接同时看到本 run 的业务及队列表，不向 public 写对象。
                connection.execute(sql.SQL("SET LOCAL search_path TO {},{},pg_catalog").format(sql.Identifier(CTX["queue"]), sql.Identifier(CTX["biz"])))
                with connection.transaction():
                    connection.execute("INSERT INTO answers(investigation,body) VALUES (%s,%s)", (identity, "模拟用户回答"))
                    connection.execute("UPDATE investigations SET state=%s WHERE id=%s", ("queued", identity))
                    check(f"{identity}.before_defer_invisible", snapshot(identity), [0, "waiting", 0])
                    if mode == "rollback-business":
                        raise psycopg.Rollback()
                    job_id = wake.configure(connection=connection).defer(investigation=identity, token="current", category="C")
                    save(f"{identity}-defer.json", {"job_id": job_id, "connection_pid": connection.info.backend_pid})
                    check(f"{identity}.after_defer_invisible", snapshot(identity), [0, "waiting", 0])
                    if mode == "rollback-defer":
                        raise psycopg.Rollback()
            check(f"{identity}.after_transaction", snapshot(identity), [1, "queued", 1] if mode == "commit" else [0, "waiting", 0])
    launch("worker")
    effects = [row["investigation"] for row in events() if row["event"] == "queue_effect"]
    check("C.real_worker_only_committed", effects, ["C-commit"])
    SUMMARY["cases"]["C"] = "passed"


def locked_action(connection, wake, identity, action):
    """在调查行锁内执行最小状态协议；调用方决定事务提交边界。

    Args:
        connection: 持有或等待行锁的真实独立连接。
        wake: 真实 Procrastinate task。
        identity: 调查 ID。
        action: 回答、取消、补充或完成。

    Returns:
        本次动作是否被业务协议接受。
    """
    row = connection.execute("SELECT state,wake,pending FROM investigations WHERE id=%s FOR UPDATE", (identity,)).fetchone()
    if action == "answer":
        if row["state"] != "waiting":
            return False
        connection.execute("INSERT INTO answers(investigation,body) VALUES (%s,%s)", (identity, "模拟回答"))
        connection.execute("UPDATE investigations SET state=%s WHERE id=%s", ("queued", identity))
        wake.configure(connection=connection).defer(investigation=identity, token=row["wake"], category="D")
    elif action == "cancel":
        if row["state"] in ("cancelled", "completed", "failed"):
            return False
        connection.execute("UPDATE investigations SET state=%s WHERE id=%s", ("cancelled", identity))
    elif action == "supplement":
        accepted = row["state"] not in ("cancelled", "completed", "failed")
        connection.execute("INSERT INTO supplements(case_id,investigation,body) VALUES (%s,%s,%s)", (identity, identity if accepted else None, "模拟补充"))
        if accepted:
            connection.execute("UPDATE investigations SET pending=pending+1 WHERE id=%s", (identity,))
        return accepted
    elif action == "complete":
        if row["state"] != "running" or row["pending"]:
            return False
        connection.execute("UPDATE investigations SET state=%s WHERE id=%s", ("completed", identity))
    else:
        raise ValueError("未知竞争动作")
    return True


def race_second(connection, wake, identity, action):
    """由第二独立连接执行竞争动作并提交，错误通过 Future 可见传播。"""
    with connection:
        result = locked_action(connection, wake, identity, action)
    return result


def ordered_race(wake, identity, first, second, initial):
    """借助 pg_blocking_pids 事实屏障控制两个行锁事务的顺序。

    Args:
        wake: 真实队列 task。
        identity: 隔离案例调查 ID。
        first: 先持锁动作。
        second: 后获取锁动作。
        initial: 调查初始状态。

    Returns:
        两个动作的接受情况。

    Raises:
        TimeoutError: 未观测到第二连接由第一连接阻塞。
    """
    insert_investigation(identity, initial)
    with connect("queue", autocommit=False) as one, connect("queue", autocommit=False) as two:
        for connection in (one, two):
            connection.execute(sql.SQL("SET search_path TO {},{},pg_catalog").format(sql.Identifier(CTX["queue"]), sql.Identifier(CTX["biz"])))
            connection.commit()
        pid_one, pid_two = one.info.backend_pid, two.info.backend_pid
        one.execute("SELECT id FROM investigations WHERE id=%s FOR UPDATE", (identity,))
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(race_second, two, wake, identity, second)
            try:
                deadline = time.monotonic() + 10
                with connect() as observer:
                    while time.monotonic() < deadline:
                        blockers = observer.execute("SELECT pg_blocking_pids(%s) AS pids", (pid_two,)).fetchone()["pids"]
                        if pid_one in blockers:
                            save(f"{identity}-lock-barrier.json", {"blocking_pid": pid_one, "blocked_pid": pid_two, "pg_blocking_pids": blockers})
                            break
                        if future.done():
                            future.result()
                            raise AssertionError("第二事务在锁屏障前结束")
                        time.sleep(0.03)
                    else:
                        raise TimeoutError("未观测到真实行锁等待")
                accepted_one = locked_action(one, wake, identity, first)
                one.commit()
                accepted_two = future.result(timeout=20)
            finally:
                # 仅释放本任务拥有的事务，异常时不让 executor 等待仍被自己锁住的连接。
                one.rollback()
    return [accepted_one, accepted_two]


def group_d():
    """验证两个竞争顺序及真实 worker 对重复、过期和终态唤醒的门禁。"""
    app, wake = queue_app()
    with app.open():
        for identity, first, second, initial, accepted, state, jobs in (
            ("D-answer-first", "answer", "cancel", "waiting", [True, True], "cancelled", 1),
            ("D-cancel-first", "cancel", "answer", "waiting", [True, False], "cancelled", 0),
            ("D-supplement-first", "supplement", "complete", "running", [True, False], "running", 0),
            ("D-complete-first", "complete", "supplement", "running", [True, False], "completed", 0),
        ):
            check(f"{identity}.accepted", ordered_race(wake, identity, first, second, initial), accepted)
            with connect() as connection:
                row = connection.execute("SELECT state,pending FROM investigations WHERE id=%s", (identity,)).fetchone()
            check(f"{identity}.state", row["state"], state)
            check(f"{identity}.jobs", queue_count(identity), jobs)
        with connect() as connection:
            check("D.complete_first_supplement_not_associated", connection.execute("SELECT investigation FROM supplements WHERE case_id=%s", ("D-complete-first",)).fetchone()["investigation"], None)
            check("D.supplement_first_pending", connection.execute("SELECT pending FROM investigations WHERE id=%s", ("D-supplement-first",)).fetchone()["pending"], 1)
        insert_investigation("D-valid", "queued")
        ids = [wake.defer(investigation="D-valid", token="current", category="D") for _ in range(2)]
        check("D.duplicate_jobs_distinct_ids", len(set(ids)), 2)
        # 旧唤醒拥有独立 queued 调查，确保失败由身份而非终态短路决定。
        insert_investigation("D-stale", "queued", "new-generation")
        wake.defer(investigation="D-stale", token="old-generation", category="D")
        for state in ("waiting", "cancelling", "cancelled", "completed", "failed"):
            identity = f"D-gate-{state}"
            insert_investigation(identity, state)
            wake.defer(investigation=identity, token="current", category="D")
    launch("worker")
    records = events()
    for event in ("worker_model_called", "worker_tool_called"):
        check(f"D.{event}.only_valid_once", [row["investigation"] for row in records if row["event"] == event], ["D-valid"])
    received = [row for row in records if row["event"] == "worker_received" and row.get("category") == "D"]
    check("D.real_worker_received_all", len(received), 9)
    for state in ("waiting", "cancelling", "cancelled", "completed", "failed"):
        with connect() as connection:
            actual = connection.execute("SELECT state FROM investigations WHERE id=%s", (f"D-gate-{state}",)).fetchone()["state"]
        check(f"D.{state}.not_revived", actual, state)
    with connect() as connection:
        check("D.cancelled_answer_job_not_revived", connection.execute("SELECT state FROM investigations WHERE id=%s", ("D-answer-first",)).fetchone()["state"], "cancelled")
        check("D.stale_did_not_claim", connection.execute("SELECT state FROM investigations WHERE id=%s", ("D-stale",)).fetchone()["state"], "queued")
    SUMMARY["cases"]["D"] = "passed"


def initialize():
    """只在专用库建立本 run 的三个 schema，运行真实组件初始化。

    Raises:
        RuntimeError: 缺少临时环境凭证；不从源码或参数构造密码。
    """
    if not os.environ.get("PGPASSWORD"):
        raise RuntimeError("缺少临时 PGPASSWORD 环境；拒绝将凭证写入源码、产物或命令参数")
    with psycopg.connect(conninfo(None, "postgres"), autocommit=True) as admin:
        exists = admin.execute("SELECT 1 FROM pg_database WHERE datname=%s", ("faultlens_feasibility",)).fetchone()
        if not exists:
            admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier("faultlens_feasibility")))
    with psycopg.connect(conninfo(None), autocommit=True) as connection:
        SUMMARY["server_version"] = connection.execute("SHOW server_version").fetchone()[0]
        for kind in ("biz", "cp", "queue"):
            connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(CTX[kind])))
            SUMMARY["schemas_created"].append(CTX[kind])
    with connect() as connection:
        connection.execute("CREATE TABLE audit(id bigserial PRIMARY KEY,payload jsonb NOT NULL)")
        connection.execute("CREATE TABLE materials(id text PRIMARY KEY,body text,provenance text)")
        # 故意不设材料外键，才能构造完成记录引用缺失材料的 fail-fast 测试。
        connection.execute("CREATE TABLE completions(investigation text,logical text,material_id text,PRIMARY KEY(investigation,logical))")
        connection.execute("CREATE TABLE investigations(id text PRIMARY KEY,state text NOT NULL,wake text NOT NULL,pending integer NOT NULL DEFAULT 0)")
        connection.execute("CREATE TABLE answers(investigation text PRIMARY KEY,body text NOT NULL)")
        connection.execute("CREATE TABLE supplements(case_id text,investigation text,body text NOT NULL)")
    with connect("cp") as connection:
        PostgresSaver(connection).setup()
    app, _ = queue_app()
    with app.open():
        app.schema_manager.apply_schema()
    with connect() as connection:
        tables = connection.execute("SELECT table_schema,table_name FROM information_schema.tables WHERE table_schema=ANY(%s) ORDER BY table_schema,table_name", ([CTX[kind] for kind in ("biz", "cp", "queue")],)).fetchall()
    save("schema-tables.json", tables)
    check("schema.saver_isolated", any(row["table_schema"] == CTX["cp"] and row["table_name"] == "checkpoints" for row in tables), True)
    check("schema.queue_isolated", any(row["table_schema"] == CTX["queue"] and row["table_name"] == "procrastinate_jobs" for row in tables), True)


def execute_run():
    """执行四组探针；失败同样保留版本、断言、堆栈及非零退出码。"""
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "_" + uuid4().hex[:10]
    directory = ROOT / ".scratch" / "postgres-feasibility" / run_id
    directory.mkdir(parents=True)
    CTX.update(directory=str(directory), run_id=run_id, biz=f"fl_{run_id.lower()}_biz", cp=f"fl_{run_id.lower()}_cp", queue=f"fl_{run_id.lower()}_queue")
    SUMMARY.update(run_id=run_id, directory=str(directory), schemas={key: CTX[key] for key in ("biz", "cp", "queue")}, schemas_created=[], versions={name: version(name) for name in PACKAGES}, cases={name: "not_run" for name in "ABCD"}, assertions=[], status="started", exitcode=1)
    save("versions.json", {"python": sys.version, "executable": sys.executable, "user_site_enabled": __import__("site").ENABLE_USER_SITE, "packages": SUMMARY["versions"], "resolved": sorted(f"{dist.metadata['Name']}=={dist.version}" for dist in distributions())})
    emit("run_started", run_id=run_id, schemas=SUMMARY["schemas"])
    current = "initialization"
    try:
        dependency = subprocess.run([sys.executable, "-s", "-m", "pip", "check"], capture_output=True, text=True, encoding="utf-8", timeout=30)
        save("pip-check.json", {"returncode": dependency.returncode, "stdout": dependency.stdout, "stderr": dependency.stderr})
        check("dependencies.pip_check", dependency.returncode, 0)
        initialize()
        for name, operation in (("A", group_a), ("B", group_b), ("C", group_c), ("D", group_d)):
            current = name
            emit("case_started", case=name)
            operation()
            save("result.json", SUMMARY)
            emit("case_completed", case=name)
        with connect("queue") as connection:
            jobs = connection.execute("SELECT id,task_name,status,args FROM procrastinate_jobs ORDER BY id").fetchall()
        save("queue-jobs.json", jobs)
        check("queue.all_real_jobs_succeeded", all(row["status"] == "succeeded" for row in jobs), True)
        save("database-audit.json", events())
        SUMMARY.update(status="passed", exitcode=0)
        emit("run_completed", assertions=len(SUMMARY["assertions"]))
    except Exception:
        # 顶层只为留证捕获异常，保留脱敏完整堆栈并明确非零，不实现业务兜底。
        failure = safe_text(traceback.format_exc())
        SUMMARY.update(status="failed", failed_case=current, error=failure, exitcode=1)
        if current in SUMMARY["cases"]:
            SUMMARY["cases"][current] = "failed"
        save("failure.json", {"case": current, "traceback": failure})
        emit("run_failed", case=current, traceback=failure)
    finally:
        save("result.json", SUMMARY)
        save("exitcode.json", {"exitcode": SUMMARY["exitcode"]})
    return SUMMARY["exitcode"]


def main():
    """解析无凭证参数；子进程异常直接失败，父进程负责保存其退出证据。"""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--child", choices=("graph", "worker"))
    parser.add_argument("--context", type=Path)
    args = parser.parse_args()
    if args.child:
        CTX.update(json.loads(args.context.read_text(encoding="utf-8")))
        try:
            graph_child() if args.child == "graph" else worker_child()
        except Exception:
            emit("child_failed", traceback=safe_text(traceback.format_exc()))
            return 1
        return 0
    return execute_run()


if __name__ == "__main__":
    sys.exit(main())
