"""dsh_delegate / dsh_status / dsh_cancel：把编程任务派给 DeepSeek Harness（dsh）。

形态是「异构子代理」：任务整包交给 dsh，由它自己的 agent 循环动手，Hermes 只负责
派活、审批、收结果。运行治理照 DSH 官方的 subagent 外部后端模式：

  * 一次运行一个受管会话（新会话，或 ``session_id`` 续接持久化会话）；
  * 取消控制：``dsh_cancel`` → session/cancel，取消优先于结果竞态；
  * 严格结果验收：只认正常结束 + 非空正文，其余是 stage/category 诊断；
  * 分层 teardown、并发上限；
  * 结算后把结果注入回派发它的会话（配置 plugins.entries.dsh-worker.allow_gateway_injection）。

两种跑法：
  * background=False（默认）：后台线程跑，立即返回 task_id，不占当前轮。
  * wait=True：阻塞等它跑完再返回（短任务可用，长时间编译不要用）。
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)

# 任务注册表：task_id → 状态字典。内存为主，终态落盘快照。
_TASKS: dict[str, dict[str, Any]] = {}
_LOCK = threading.Lock()

# register_tools 时注入，供后台线程发完成通知（inject_message 需要显式 session_key）。
_CTX: Any = None


def _hermes_home() -> Path:
    home = os.environ.get("HERMES_HOME")
    if home:
        return Path(home)
    base = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
    return Path(base) / "hermes"


STATE_DIR = _hermes_home() / "cache" / "dsh-worker"
DEFAULT_TIMEOUT = 86400         # 默认 24 小时，长编译/批量测试不必反复续跑
MAX_TIMEOUT = 86400             # 上限 24 小时
MAX_CONCURRENT = 3              # 同时运行的 dsh 进程上限（每个是独立 Electron 进程）
REASONING_EFFORT = "max"        # 每次派活都显式把会话思考档位设满（ACP 不会自动继承 profile 配置）

_TERMINAL_STATES = {"succeeded", "failed", "timeout", "aborted", "interrupted"}
_NOTIFY_RESULT_CHARS = 1500


def _state_path(task_id: str) -> Path:
    return STATE_DIR / f"{task_id}.json"


def _persist(task_id: str) -> None:
    rec = _TASKS.get(task_id)
    if rec is None:
        return
    try:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        snapshot = {
            k: v for k, v in rec.items()
            if k not in {"thread", "cancel_event"}
        }
        tmp = _state_path(task_id)
        tmp.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        logger.debug("[dsh-worker] 落盘任务状态失败", exc_info=True)


def _capture_session_key() -> str:
    """派发时捕获来源会话（后台线程里 ContextVar 不可靠，必须现在记下来）。

    走插件公开 API：gateway.session_context.get_session_env（见 hermes_cli/data/plugin_api.json）。
    """
    try:
        from gateway.session_context import get_session_env
        key = get_session_env("HERMES_SESSION_KEY", "") or ""
        if key:
            return str(key)
    except Exception:
        pass
    return str(os.environ.get("HERMES_SESSION_KEY") or "")


def _new_task(goal: str, cwd: str, timeout: float, profile: str, session_id: str) -> str:
    task_id = "dsh-" + uuid.uuid4().hex[:10]
    with _LOCK:
        _TASKS[task_id] = {
            "task_id": task_id,
            "status": "running",
            "goal": goal[:2000],
            "cwd": cwd,
            "profile": profile,
            "timeout_s": timeout,
            "session_id": session_id,
            "started_at": time.time(),
            "finished_at": None,
            "phase": "startup",
            "result": "",
            "reasoning": "",
            "stop_reason": "",
            "elapsed_s": 0.0,
            "permission_requests": 0,
            "denied": [],
            "error": "",
            "category": "",
            "session_key": _capture_session_key(),
            "cancel_event": threading.Event(),
            "pid": os.getpid(),
        }
    # 创建即落盘：网关重启会带走内存任务表，先留一份快照，重启后才能区分
    # 「还在跑」和「被中途打断」（见 dsh_status 的 interrupted 判定）。
    _persist(task_id)
    return task_id


def _update(task_id: str, **fields: Any) -> None:
    with _LOCK:
        rec = _TASKS.get(task_id)
        if rec is None:
            return
        rec.update(fields)
        terminal = rec.get("status") in _TERMINAL_STATES
    if terminal:
        _persist(task_id)


def _notify_completion(task_id: str) -> None:
    """结算后把结果注入回派发它的会话。没有通道（cron/子代理/无 session_key）就只落盘。"""
    with _LOCK:
        rec = dict(_TASKS.get(task_id) or {})
    if not rec:
        return
    session_key = str(rec.get("session_key") or "")
    ctx = _CTX
    if not session_key or ctx is None:
        return

    status = rec.get("status")
    goal = str(rec.get("goal") or "")[:200].replace("\n", " ")
    elapsed = rec.get("elapsed_s") or 0
    if status == "succeeded":
        body = str(rec.get("result") or "")
        clipped = body[:_NOTIFY_RESULT_CHARS]
        suffix = "" if len(body) <= _NOTIFY_RESULT_CHARS else "\n…（完整结果用 dsh_status 取）"
        text = (
            f"[dsh 任务完成] {task_id} · 耗时 {elapsed:.0f}s · 会话 {rec.get('session_id') or '?'}\n"
            f"目标：{goal}\n结果：\n{clipped}{suffix}"
        )
    elif status == "aborted":
        text = f"[dsh 任务已取消] {task_id} · 耗时 {elapsed:.0f}s · 目标：{goal}"
    else:
        error = str(rec.get("error") or "")[:800]
        text = (
            f"[dsh 任务失败] {task_id} · 耗时 {elapsed:.0f}s · 阶段 {rec.get('phase')} · "
            f"类别 {rec.get('category') or 'unknown'}\n目标：{goal}\n错误：{error}"
        )
    try:
        ok = ctx.inject_message(text, role="user", session_key=session_key)
        if not ok:
            logger.info("[dsh-worker] 完成通知未投递（session_key 失效或未开 allow_gateway_injection）")
    except Exception:
        logger.warning("[dsh-worker] 完成通知异常", exc_info=True)


def _run(task_id: str, *, profile: str, cwd: str, timeout: float, resume_id: str) -> None:
    from . import acp as acp_mod
    from .approval_bridge import make_callback

    with _LOCK:
        rec = _TASKS.get(task_id) or {}
        prompt_text = rec.get("_prompt") or ""
        cancel_event = rec.get("cancel_event") or threading.Event()

    try:
        with acp_mod.AcpSession(profile=profile, cwd=cwd, approval_fn=make_callback()) as session:
            session.open_session(resume_id=resume_id, timeout=min(timeout, 180.0))
            try:
                session.set_reasoning_effort(REASONING_EFFORT)
            except Exception:
                logger.warning(
                    "[dsh-worker] 设置思考档位 %s 失败（沿用会话默认）", REASONING_EFFORT, exc_info=True
                )
            _update(task_id, session_id=session._session_id or resume_id, phase="prompt")
            result = session.prompt(prompt_text, timeout=timeout, cancel_event=cancel_event)

        if result.cancelled:
            _update(
                task_id,
                status="aborted",
                finished_at=time.time(),
                session_id=result.session_id,
                stop_reason=result.stop_reason,
                elapsed_s=round(result.elapsed_s, 1),
                permission_requests=result.permission_requests,
                denied=result.denied,
            )
            logger.info("[dsh-worker] 任务 %s 已取消（%.0fs）", task_id, result.elapsed_s)
        else:
            _update(
                task_id,
                status="succeeded",
                finished_at=time.time(),
                session_id=result.session_id,
                result=result.text,
                reasoning=result.reasoning,
                stop_reason=result.stop_reason,
                elapsed_s=round(result.elapsed_s, 1),
                permission_requests=result.permission_requests,
                denied=result.denied,
            )
            logger.info("[dsh-worker] 任务 %s 完成（%.0fs）", task_id, result.elapsed_s)
    except acp_mod.RunFailure as exc:
        logger.warning("[dsh-worker] 任务 %s 失败（%s）", task_id, exc.diagnosis())
        _update(
            task_id,
            status="failed",
            finished_at=time.time(),
            error=str(exc),
            phase=exc.stage,
            category=exc.category,
            elapsed_s=round(time.time() - float(rec.get("started_at") or time.time()), 1),
        )
    except Exception as exc:
        logger.warning("[dsh-worker] 任务 %s 异常", task_id, exc_info=True)
        _update(
            task_id,
            status="failed",
            finished_at=time.time(),
            error=f"{type(exc).__name__}: {exc}",
            category="unknown",
            elapsed_s=round(time.time() - float(rec.get("started_at") or time.time()), 1),
        )
    finally:
        with _LOCK:
            cur = _TASKS.get(task_id)
            if cur is not None:
                cur.pop("_prompt", None)
        _notify_completion(task_id)


def dsh_delegate(args: Any = None, **kwargs: Any) -> dict[str, Any]:
    """派一个编程任务给 dsh。session_id 非空则恢复该会话继续干（上下文延续）。

    兼容两种调用方式：``handler(args_dict)``（tools.registry.dispatch 的实际约定）
    与直接传参调用（离线测试用）。
    """
    from . import acp as acp_mod

    if isinstance(args, dict):
        goal = args.get("goal")
        context = args.get("context") or ""
        cwd = args.get("cwd") or ""
        timeout_s = args.get("timeout_s", DEFAULT_TIMEOUT)
        profile = args.get("profile") or ""
        session_id = args.get("session_id") or ""
        wait = bool(args.get("wait"))
    else:
        goal = args
        context = kwargs.get("context", "")
        cwd = kwargs.get("cwd", "")
        timeout_s = kwargs.get("timeout_s", DEFAULT_TIMEOUT)
        profile = kwargs.get("profile", "")
        session_id = kwargs.get("session_id", "")
        wait = bool(kwargs.get("wait"))

    goal = str(goal or "").strip()
    if not goal:
        return {"success": False, "error": "goal 不能为空"}

    with _LOCK:
        running = sum(1 for r in _TASKS.values() if r.get("status") == "running")
    if running >= MAX_CONCURRENT:
        return {
            "success": False,
            "error": f"已有 {running} 个 dsh 任务在跑（上限 {MAX_CONCURRENT}）。等一个结束，或用 dsh_cancel 取消其中一个。",
        }

    session_id = (session_id or "").strip()
    profile = (profile or "").strip()

    # 续接会话必须知道它创建时的工作目录（resume 的硬要求）
    workdir = (cwd or "").strip()
    if session_id and not workdir:
        try:
            for s in acp_mod.AcpSession.list_sessions(profile=profile or acp_mod.DEFAULT_PROFILE):
                if str(s.get("sessionId") or "") == session_id:
                    workdir = str(s.get("cwd") or "")
                    break
        except Exception:
            logger.warning("[dsh-worker] 查会话工作目录失败", exc_info=True)
        if not workdir:
            return {
                "success": False,
                "error": f"续接会话 {session_id} 时必须给 cwd（创建会话时的工作目录），或确认 session_id 有效。",
            }

    workdir = workdir or str(Path.cwd())
    try:
        workdir_path = Path(workdir).expanduser().resolve()
    except Exception as exc:
        return {"success": False, "error": f"cwd 无效：{exc}"}
    if not workdir_path.is_dir():
        return {"success": False, "error": f"工作目录不存在：{workdir_path}"}

    try:
        timeout = max(60, min(int(timeout_s or DEFAULT_TIMEOUT), MAX_TIMEOUT))
    except Exception:
        timeout = DEFAULT_TIMEOUT

    prompt_text = goal if not context.strip() else f"{goal}\n\n背景与约束：\n{context.strip()}"
    if not session_id:
        # 新会话提示一次 dsh 可用的团队协作与创造能力；
        # 续接的会话已经在上下文里，不重复注入。
        prompt_text += (
            "\n\n（执行提示：你有智能体团队——team_task_* 任务板 + list_agents/send_message，"
            "适合把活拆成并行子任务；也有创造模式工具——plugin_manager、tool-cordis。按需用上。）"
        )
    task_id = _new_task(goal, str(workdir_path), timeout, profile, session_id)
    with _LOCK:
        if task_id in _TASKS:
            _TASKS[task_id]["_prompt"] = prompt_text

    thread = threading.Thread(
        target=_run,
        args=(task_id,),
        kwargs={
            "profile": profile or acp_mod.DEFAULT_PROFILE,
            "cwd": str(workdir_path),
            "timeout": timeout,
            "resume_id": session_id,
        },
        daemon=True,
        name=f"dsh-{task_id}",
    )
    with _LOCK:
        if task_id in _TASKS:
            _TASKS[task_id]["thread"] = thread
    thread.start()

    if wait:
        thread.join(timeout=timeout + 120)
        return dsh_status(task_id, include_result=True)

    return {
        "success": True,
        "task_id": task_id,
        "status": "running",
        "session_id": session_id,
        "cwd": str(workdir_path),
        "timeout_s": timeout,
        "note": (
            "任务已在后台启动。完成后结果会自动发回本会话；也可用 dsh_status 查。"
            "要继续该会话请带本次返回的 session_id（或结果里的会话 id）再派。"
        ),
    }


def dsh_cancel(args: Any = None, **kwargs: Any) -> dict[str, Any]:
    """取消一个运行中的 dsh 任务（发 session/cancel，等 dsh 结算）。"""
    if isinstance(args, dict):
        task_id = args.get("task_id")
    else:
        task_id = args if args is not None else kwargs.get("task_id")
    task_id = str(task_id or "").strip()
    if not task_id:
        return {"success": False, "error": "task_id 不能为空"}

    with _LOCK:
        rec = _TASKS.get(task_id)
        if rec is None:
            return {"success": False, "error": f"找不到任务 {task_id}"}
        status = rec.get("status")
        event = rec.get("cancel_event")

    if status in _TERMINAL_STATES:
        return {"success": False, "status": status, "note": "任务已结束，无需取消。"}

    if event is None:
        return {"success": False, "error": "任务缺少取消句柄（可能是旧版本任务）。"}

    event.set()
    logger.info("[dsh-worker] 已请求取消 %s", task_id)
    return {"success": True, "task_id": task_id, "status": "cancelling", "note": "已请求取消（session/cancel），用 dsh_status 看最终结算。"}


def dsh_status(args: Any = None, include_result: bool = True, **kwargs: Any) -> dict[str, Any]:
    """查一个或多个 dsh 任务的状态。task_id 留空则列出在跑的。"""
    if isinstance(args, dict):
        task_id = args.get("task_id")
        if "include_result" in args:
            include_result = bool(args.get("include_result"))
    else:
        task_id = args if args is not None else kwargs.get("task_id")
    task_id = str(task_id or "").strip()

    if not task_id:
        with _LOCK:
            running = [
                {
                    "task_id": tid,
                    "status": rec.get("status"),
                    "goal": str(rec.get("goal") or "")[:120],
                    "session_id": rec.get("session_id") or "",
                    "elapsed_s": round(time.time() - float(rec.get("started_at") or 0), 1),
                }
                for tid, rec in _TASKS.items()
                if rec.get("status") == "running"
            ]
        return {"success": True, "running_count": len(running), "tasks": running}

    with _LOCK:
        rec = dict(_TASKS.get(task_id) or {})

    if not rec:
        # 内存里没有就回落到落盘快照（进程重启后的存量任务）
        path = _state_path(task_id)
        if path.is_file():
            try:
                rec = json.loads(path.read_text(encoding="utf-8"))
            except Exception as exc:
                return {"success": False, "error": f"读取任务状态失败：{exc}"}
        else:
            return {"success": False, "error": f"找不到任务 {task_id}"}

    # 旧进程留下的 running 快照 = 网关重启时被中断的任务：任务线程随进程消失，
    # 不会再有任何终态写入，这里动态改判为 interrupted，别让它永远显示「在跑」。
    if rec.get("status") == "running" and rec.get("pid") and int(rec["pid"]) != os.getpid():
        rec["status"] = "interrupted"
        rec["error"] = rec.get("error") or "网关重启，任务被中断（完成通知不会再到达）"

    out: dict[str, Any] = {
        "success": True,
        "task_id": rec.get("task_id"),
        "status": rec.get("status"),
        "cwd": rec.get("cwd"),
        "session_id": rec.get("session_id") or "",
        "elapsed_s": rec.get("elapsed_s")
        or (round(time.time() - float(rec.get("started_at") or 0), 1)
            if rec.get("status") == "running" else None),
        "permission_requests": rec.get("permission_requests") or 0,
        "stop_reason": rec.get("stop_reason") or "",
    }
    if rec.get("phase") and rec.get("status") in {"failed", "timeout"}:
        out["phase"] = rec.get("phase")
    if rec.get("category"):
        out["category"] = rec.get("category")
    if rec.get("error"):
        out["error"] = rec["error"]
    if rec.get("denied"):
        out["denied"] = rec["denied"]
    if include_result and rec.get("result"):
        out["result"] = rec["result"]
    elif rec.get("status") == "running":
        out["note"] = "仍在执行，稍后再查（完成后会自动通知）。"
    return out


_SCHEMA_DELEGATE = {
    "type": "object",
    "properties": {
        "goal": {
            "type": "string",
            "description": "要交给 dsh 执行的任务。写清楚目标、验收标准和你期望的产出位置。",
        },
        "context": {
            "type": "string",
            "description": "背景、约束、相关文件路径。dsh 看不到本会话历史，这里不写它就不知道。",
        },
        "cwd": {
            "type": "string",
            "description": "工作目录（绝对路径）。dsh 被沙箱限制在此目录内写入。留空用当前目录。",
        },
        "timeout_s": {
            "type": "integer",
            "description": f"超时秒数，默认 {DEFAULT_TIMEOUT}，上限 {MAX_TIMEOUT}。",
        },
        "profile": {
            "type": "string",
            "description": "dsh profile 名，默认 hermes-worker（需在 dsh 中预先创建该 profile，见 README）。",
        },
        "session_id": {
            "type": "string",
            "description": (
                "续接会话：传之前任务的 session_id（或 dsh 返回的会话 id）则恢复该会话继续干，"
                "上下文延续。留空 = 新会话。续接时建议把该会话的 cwd 一起传。"
            ),
        },
        "wait": {
            "type": "boolean",
            "description": "true = 阻塞等它跑完再返回（会占住本轮，长时间编译不要用）。",
        },
    },
    "required": ["goal"],
}

_SCHEMA_STATUS = {
    "type": "object",
    "properties": {
        "task_id": {"type": "string", "description": "任务 id；留空列出所有在跑的任务。"},
        "include_result": {
            "type": "boolean",
            "description": "是否包含最终结果正文，默认 true。",
        },
    },
}

_SCHEMA_CANCEL = {
    "type": "object",
    "properties": {
        "task_id": {"type": "string", "description": "要取消的任务 id。"},
    },
    "required": ["task_id"],
}


def _json_result(handler):
    """Hermes tools.registry 只接受 str 结果（或 _multimodal envelope）——dict 会让分发层
    报 unsupported result type。这里统一把 handler 的 dict 序列化成 JSON 字符串。"""

    def wrapped(args: Any = None, **kwargs: Any) -> str:
        result = handler(args, **kwargs)
        if isinstance(result, str):
            return result
        return json.dumps(result, ensure_ascii=False)

    wrapped.__name__ = getattr(handler, "__name__", "wrapped")
    return wrapped


def register_tools(ctx) -> None:
    global _CTX
    _CTX = ctx
    ctx.register_tool(
        name="dsh_delegate",
        toolset="dsh",
        handler=_json_result(dsh_delegate),
        description=(
            "把一个编程任务派给 DeepSeek Harness（dsh）这个异构 agent 去执行。"
            "dsh 有自己的 agent 循环、工具和智能体团队，适合多文件改造、跑测试、"
            "批量重构这类任务。它在后台执行，先返回 task_id，完成后结果自动发回本会话，"
            "也可用 dsh_status 查。传 session_id 可恢复之前的会话继续干（上下文延续）。"
            "注意：dsh 看不到本会话历史，goal 和 context 必须自包含。"
        ),
        schema=_SCHEMA_DELEGATE,
        emoji="\U0001f9f1",
    )
    ctx.register_tool(
        name="dsh_status",
        toolset="dsh",
        handler=_json_result(dsh_status),
        description="查 dsh 任务进度与结果。task_id 留空则列出所有在跑的任务。",
        schema=_SCHEMA_STATUS,
        emoji="\U0001f4cb",
    )
    ctx.register_tool(
        name="dsh_cancel",
        toolset="dsh",
        handler=_json_result(dsh_cancel),
        description="取消一个运行中的 dsh 任务（发 session/cancel，取消优先于结果）。",
        schema=_SCHEMA_CANCEL,
        emoji="\U0001f6d1",
    )
