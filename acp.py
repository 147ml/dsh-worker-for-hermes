"""dsh-worker 的 ACP 客户端。

实现模式参照 DSH 官方 subagent provider（@deepseek-ai/dsh-subagent-claude-code）：

  * 一次运行 = 一个独立子进程 + 一个受管会话（新建，或恢复此前持久化的会话）。
  * 取消控制：外部 AbortEvent → 发 session/cancel 通知 → 等 dsh 结算（取消优先于结果竞态）。
  * 严格结果验收：只有 stopReason 正常结束且正文非空才算成功；其余映射为
    ``stage + category`` 的结构化失败诊断（limit / product-error / invalid-result /
    process / unknown），推理、工具流水、stderr 不进上游。
  * 分层 teardown：session/close（协议层优雅关）→ 关 stdin 等退出 → terminate → kill。

协议要点（在 dsh 桌面版 0.2.2-rc.5 上实测）：
  * stdout 是换行分隔的 JSON-RPC 帧，只能放协议流量。
  * ``session/update`` 通知用来收集 text-delta / reasoning-delta / 工具事件。
  * ``session/request_permission`` 是 server→client 请求，必须同步回 outcome。
  * 一个 ACP 会话同一时刻只允许一个进行中的 prompt。
  * ``session/list`` / ``session/resume`` / ``session/close`` 由持久化层提供；
    resume 必须同时给 sessionId 和创建时的绝对 cwd（缺 cwd 报 Invalid params）。
  * ``session/cancel`` 是无 id 的通知；没有进行中的 prompt 时取消自主工作、未知会话为空操作。
"""

from __future__ import annotations

import json
import logging
import os
import queue
import subprocess
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional

logger = logging.getLogger(__name__)

# 安装位置默认为 Windows 用户级安装目录；可用 DSH_INSTALL_DIR 覆盖。
# 路径带空格，必须走完整 exe + ELECTRON_RUN_AS_NODE。
_local_appdata = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
DSH_HOME_DIR = Path(
    os.environ.get("DSH_INSTALL_DIR") or (Path(_local_appdata) / "Programs" / "DeepSeek Harness")
)
DSH_EXE = DSH_HOME_DIR / "DeepSeek Harness.exe"
# cli.js 在 app.asar 归档内，磁盘上没有独立文件——只能校验归档本身存在。
DSH_ASAR = DSH_HOME_DIR / "resources/app.asar"
DSH_CLI_JS = DSH_ASAR / "dsh/node_modules/@deepseek-ai/dsh-desktop-host/lib/cli.js"

DEFAULT_PROFILE = "hermes-worker"
_PROTOCOL_VERSION = 1

# 审批结果 → ACP outcome
_ALLOW_OPTION = "allow-once"
_REJECT_OPTION = "reject-once"

# teardown 宽限：先礼后兵
_TEARDOWN_GRACE_S = 10.0   # 关 stdin 后等进程自行退出
_TEARDOWN_KILL_S = 5.0     # terminate 后再等，最后 kill

# 失败阶段 / 类别（按 DSH 官方 subagent 的失败分类口径）
STAGE_STARTUP = "startup"
STAGE_PROMPT = "prompt"
STAGE_TEARDOWN = "teardown"

CAT_LIMIT = "limit"
CAT_PRODUCT = "product-error"
CAT_INVALID = "invalid-result"
CAT_PROCESS = "process"
CAT_UNKNOWN = "unknown"


class DshError(RuntimeError):
    """dsh 侧返回的协议错误或进程异常。"""


class RunFailure(DshError):
    """带 stage/category 的结构化失败诊断（诊断文本安全、可回上游）。"""

    def __init__(self, stage: str, category: str, detail: str = "", exit_code: Optional[int] = None):
        self.stage = stage
        self.category = category
        self.detail = detail
        self.exit_code = exit_code
        parts = [f"product: dsh", f"stage: {stage}", f"category: {category}"]
        if exit_code is not None:
            parts.append(f"exit code: {exit_code}")
        message = "Product subagent failure (" + "; ".join(parts) + ")"
        if detail:
            message = f"{message}: {detail}"
        super().__init__(message)

    def diagnosis(self) -> str:
        extra = f" exit={self.exit_code}" if self.exit_code is not None else ""
        return f"stage={self.stage} category={self.category}{extra}"


@dataclass
class RunResult:
    text: str
    reasoning: str
    session_id: str
    stop_reason: str = ""
    updates: int = 0
    elapsed_s: float = 0.0
    permission_requests: int = 0
    denied: list[str] = field(default_factory=list)
    tool_events: list[str] = field(default_factory=list)
    cancelled: bool = False


def _stop_category(stop_reason: str) -> str:
    if stop_reason in {"max_tokens", "max_turn_requests", "max_turns"}:
        return CAT_LIMIT
    if stop_reason == "refusal":
        return CAT_PRODUCT
    return CAT_UNKNOWN


class AcpSession:
    """一条 ACP 连接 = 一个 dsh 进程 = 一个可新建或恢复的会话。"""

    def __init__(
        self,
        *,
        profile: str = DEFAULT_PROFILE,
        cwd: Optional[str] = None,
        approval_fn: Optional[Callable[[str, str], bool]] = None,
        stderr_sink: Optional[list[str]] = None,
    ) -> None:
        self.profile = profile
        self.cwd = str(Path(cwd or os.getcwd()).resolve())
        self._approval_fn = approval_fn
        self._stderr_lines: list[str] = []
        self._stderr_sink = stderr_sink if stderr_sink is not None else self._stderr_lines

        self._proc: Optional[subprocess.Popen[str]] = None
        self._inbox: queue.Queue[dict[str, Any]] = queue.Queue()
        self._request_ids = iter(range(1, 1 << 62))
        self._session_id: Optional[str] = None
        self._lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._closed = False
        self._models: list[dict[str, Any]] = []

    # ── 进程生命周期 ────────────────────────────────────────────────

    def _spawn(self) -> subprocess.Popen[str]:
        if not DSH_EXE.is_file():
            raise DshError(f"找不到 dsh 可执行文件：{DSH_EXE}")
        if not DSH_ASAR.is_file():
            raise DshError(f"找不到 dsh 归档：{DSH_ASAR}")
        env = os.environ.copy()
        env["ELECTRON_RUN_AS_NODE"] = "1"
        logger.info("[dsh-worker] 启动 profile=%s cwd=%s", self.profile, self.cwd)
        proc = subprocess.Popen(
            [str(DSH_EXE), "--expose-internals", str(DSH_CLI_JS), "--profile", self.profile],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            cwd=self.cwd,
            env=env,
        )
        if proc.stdin is None or proc.stdout is None:
            proc.kill()
            raise DshError("dsh 子进程未暴露 stdin/stdout")

        threading.Thread(
            target=self._pump_stdout, args=(proc.stdout,), daemon=True, name="dsh-acp-stdout"
        ).start()
        threading.Thread(
            target=self._pump_stderr, args=(proc.stderr,), daemon=True, name="dsh-acp-stderr"
        ).start()
        return proc

    def _pump_stdout(self, stream) -> None:
        try:
            for line in stream:
                line = line.strip()
                if not line:
                    continue
                try:
                    self._inbox.put(json.loads(line))
                except Exception:
                    logger.debug("[dsh-worker] 非 JSON 输出：%s", line[:300])
        except Exception:
            logger.debug("[dsh-worker] stdout 泵结束", exc_info=True)

    def _pump_stderr(self, stream) -> None:
        try:
            for line in stream:
                line = line.rstrip("\n")
                self._stderr_sink.append(line)
                if len(self._stderr_sink) > 200:
                    del self._stderr_sink[0]
                logger.debug("[dsh-worker:stderr] %s", line)
        except Exception:
            pass

    def close(self) -> None:
        """分层 teardown：协议优雅关闭 → 关 stdin → terminate → kill。"""
        with self._lock:
            if self._closed:
                return
            self._closed = True
        proc = self._proc
        if proc is None:
            return

        # 1) 协议层：session/close 让 dsh 停稳（取消在途工作、flush 会话持久化）
        if self._session_id and proc.poll() is None:
            try:
                self._request("session/close", {"sessionId": self._session_id}, timeout=15.0)
            except Exception:
                logger.debug("[dsh-worker] session/close 失败（继续硬关闭）", exc_info=True)

        # 2) 关 stdin，等进程自行退出
        try:
            if proc.stdin and not proc.stdin.closed:
                proc.stdin.close()
        except Exception:
            pass
        try:
            proc.wait(timeout=_TEARDOWN_GRACE_S)
            logger.info("[dsh-worker] 会话进程已退出（优雅）")
            return
        except Exception:
            pass

        # 3) terminate → kill
        try:
            proc.terminate()
            proc.wait(timeout=_TEARDOWN_KILL_S)
            logger.info("[dsh-worker] 会话进程已退出（terminate）")
            return
        except Exception:
            pass
        try:
            proc.kill()
            proc.wait(timeout=5)
            logger.info("[dsh-worker] 会话进程已退出（kill）")
        except Exception:
            logger.warning("[dsh-worker] 会话进程无法回收", exc_info=True)

    def __enter__(self) -> "AcpSession":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # ── 协议收发 ────────────────────────────────────────────────────

    def _send_raw(self, payload: dict[str, Any]) -> None:
        proc = self._proc
        if proc is None or proc.stdin is None or proc.stdin.closed:
            raise DshError("dsh 进程未启动或 stdin 已关闭")
        data = json.dumps(payload, ensure_ascii=False) + "\n"
        with self._write_lock:
            proc.stdin.write(data)
            proc.stdin.flush()

    def _notify(self, method: str, params: dict[str, Any]) -> None:
        self._send_raw({"jsonrpc": "2.0", "method": method, "params": params})

    def _request(
        self,
        method: str,
        params: dict[str, Any],
        *,
        timeout: float,
        collector: Optional["_Collector"] = None,
    ) -> Any:
        """发一个请求并等它自己的响应；途中处理通知和 server→client 请求。"""
        request_id = next(self._request_ids)
        self._send_raw({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params})

        deadline = time.monotonic() + timeout
        proc = self._proc
        while time.monotonic() < deadline:
            if proc is not None and proc.poll() is not None:
                time.sleep(0.1)
                raise RunFailure(
                    STAGE_PROMPT if method == "session/prompt" else STAGE_STARTUP,
                    CAT_PROCESS,
                    detail=f"dsh 进程提前退出（{method}）。stderr 尾部：\n" + "\n".join(self._stderr_sink[-10:]),
                    exit_code=proc.returncode,
                )
            try:
                msg = self._inbox.get(timeout=0.25)
            except queue.Empty:
                continue

            # 自身响应
            if msg.get("id") == request_id and ("result" in msg or "error" in msg):
                if "error" in msg:
                    raise DshError(f"ACP {method} 失败：{json.dumps(msg['error'], ensure_ascii=False)}")
                return msg.get("result")

            self._handle_async(msg, collector=collector)

        raise RunFailure(
            STAGE_PROMPT if method == "session/prompt" else STAGE_STARTUP,
            CAT_UNKNOWN,
            detail=f"等待 ACP {method} 响应超时（{timeout:.0f}s）",
        )

    def _handle_async(self, msg: dict[str, Any], *, collector: Optional["_Collector"]) -> None:
        """处理不属于当前请求的通知与 server→client 请求。"""
        method = msg.get("method")
        if method is None:
            return

        if method == "session/update":
            if collector is not None:
                collector.feed((msg.get("params") or {}).get("update") or {})
            return

        if method == "session/request_permission":
            self._respond_permission(msg, collector=collector)
            return

        # 其余 server→client 请求一律回「不支持」，避免对方挂在等响应上
        if "id" in msg:
            try:
                self._send_raw({
                    "jsonrpc": "2.0",
                    "id": msg["id"],
                    "error": {"code": -32601, "message": f"method '{method}' not supported by Hermes dsh bridge"},
                })
            except Exception:
                logger.debug("[dsh-worker] 回 unsupported 失败", exc_info=True)

    def _respond_permission(self, msg: dict[str, Any], *, collector: Optional["_Collector"]) -> None:
        params = msg.get("params") or {}
        tool_call = params.get("toolCall") or {}
        options = params.get("options") or []

        # dsh 的 permission 请求只带 toolCallId，标题与参数在更早的 tool_call
        # 通知里。按 id 找回带参数的那条，否则审批卡片是空白的。
        call_id = str(tool_call.get("toolCallId") or "")
        known = (collector.tool_calls.get(call_id) if collector is not None else None) or {}

        name = str(
            tool_call.get("title")
            or tool_call.get("kind")
            or known.get("title")
            or "未知操作"
        ).strip()
        raw_input = tool_call.get("rawInput") if tool_call.get("rawInput") is not None else known.get("rawInput")
        subject, detail = _describe_call(name, raw_input)

        allow_id = next(
            (o.get("optionId") for o in options if o.get("kind") == "allow_once"), _ALLOW_OPTION
        )
        reject_id = next(
            (o.get("optionId") for o in options if o.get("kind") == "reject_once"), _REJECT_OPTION
        )

        allowed = False
        reason = "无审批通道"
        if self._approval_fn is not None:
            try:
                allowed = bool(self._approval_fn(subject, detail))
                reason = "已批准" if allowed else "已拒绝"
            except Exception:
                logger.warning("[dsh-worker] 审批回调异常，按拒绝处理", exc_info=True)
                allowed = False
                reason = "审批回调异常"

        if collector is not None:
            collector.permission_requests += 1
            if not allowed:
                collector.denied.append(f"{subject}: {detail}"[:200])

        logger.info("[dsh-worker] 审批 %s → %s（%s）", subject, "批准" if allowed else "拒绝", reason)

        try:
            self._send_raw({
                "jsonrpc": "2.0",
                "id": msg.get("id"),
                "result": {
                    "outcome": {
                        "outcome": "selected",
                        "optionId": allow_id if allowed else reject_id,
                    }
                },
            })
        except Exception:
            logger.warning("[dsh-worker] 回审批结果失败", exc_info=True)

    # ── 对外 API ───────────────────────────────────────────────────

    def _initialize(self, timeout: float = 90.0) -> dict[str, Any]:
        init = self._request(
            "initialize",
            {
                "protocolVersion": _PROTOCOL_VERSION,
                "clientCapabilities": {"fs": {"readTextFile": True, "writeTextFile": True}},
                "clientInfo": {"name": "hermes-agent", "title": "Hermes Agent", "version": "2.0.0"},
            },
            timeout=timeout,
        )
        logger.info("[dsh-worker] initialize: %s", json.dumps(init or {}, ensure_ascii=False)[:300])
        return init or {}

    def open_session(self, *, resume_id: str = "", timeout: float = 120.0) -> str:
        """启动进程并新建（或恢复）会话。resume_id 非空时走 session/resume。"""
        self._proc = self._spawn()
        self._initialize()

        if resume_id:
            # resume 必须带创建时的绝对 cwd（实测：缺 cwd 报 Invalid params）
            result = self._request(
                "session/resume",
                {"sessionId": resume_id, "cwd": self.cwd.replace("\\", "/"), "mcpServers": []},
                timeout=timeout,
            ) or {}
            session_id = str(result.get("sessionId") or resume_id).strip()
            self._session_id = session_id
            self._models = list(result.get("configOptions") or [])
            logger.info("[dsh-worker] session 已恢复：%s", session_id)
            return session_id

        result = self._request(
            "session/new", {"cwd": self.cwd.replace("\\", "/"), "mcpServers": []}, timeout=timeout
        ) or {}
        session_id = str(result.get("sessionId") or "").strip()
        if not session_id:
            raise RunFailure(STAGE_STARTUP, CAT_INVALID, detail="dsh 未返回 sessionId")
        self._session_id = session_id
        self._models = list(result.get("configOptions") or [])
        logger.info("[dsh-worker] session 已建立：%s", session_id)
        return session_id

    def select_model(self, provider: str, model: str, effort: str = "") -> None:
        """把会话切到指定 provider/model（可选推理档位）。失败只告警，不中断任务。"""
        if not self._session_id:
            return
        value = json.dumps([provider, model], ensure_ascii=False, separators=(",", ":"))
        try:
            self._set_config("model", value)
        except DshError as exc:
            logger.warning("[dsh-worker] 设置模型失败（沿用会话默认）：%s", exc)
            return
        if effort:
            try:
                self._set_config("reasoning_effort", effort)
            except DshError as exc:
                logger.warning("[dsh-worker] 设置推理档位失败（沿用默认）：%s", exc)

    def set_reasoning_effort(self, effort: str) -> None:
        """把会话切到指定思考档位（如 max）。

        dsh 的 ACP 会话创建时只继承 provider/model，不继承 agent-default-model 里配的
        reasoningEffort（实测 currentValue 恒为空 = provider 默认），所以档位必须在
        open_session/resume 之后显式设置一次。
        """
        if not self._session_id:
            return
        self._set_config("reasoning_effort", effort)

    def _set_config(self, config_id: str, value: str) -> None:
        self._request(
            "session/set_config_option",
            {"sessionId": self._session_id, "configId": config_id, "value": value},
            timeout=60.0,
        )

    def cancel(self) -> None:
        """发 session/cancel 通知（无 id）。由取消看门狗线程调用。"""
        if not self._session_id:
            return
        self._notify("session/cancel", {"sessionId": self._session_id})
        logger.info("[dsh-worker] 已发 session/cancel")

    @staticmethod
    def list_sessions(profile: str = DEFAULT_PROFILE, cwd: str = "", timeout: float = 60.0) -> list[dict[str, Any]]:
        """起一个短进程做 session/list（不花 token）。cwd 给了就按工作目录筛选。"""
        session = AcpSession(profile=profile, cwd=cwd or os.getcwd())
        try:
            session._proc = session._spawn()
            session._initialize(timeout=min(timeout, 90.0))
            params: dict[str, Any] = {}
            if cwd:
                params["cwd"] = str(Path(cwd).resolve()).replace("\\", "/")
            result = session._request("session/list", params, timeout=timeout) or {}
            return list(result.get("sessions") or [])
        finally:
            session._session_id = None  # 不触发 session/close
            session.close()

    def prompt(self, text: str, *, timeout: float = 2400.0, cancel_event: Optional[threading.Event] = None) -> RunResult:
        """发一条 prompt 并等结算。cancel_event 触发时发 session/cancel，取消优先于结果竞态。"""
        if not self._session_id:
            raise DshError("会话尚未建立，先调用 open_session()")
        started = time.monotonic()
        collector = _Collector()

        done = threading.Event()
        cancel_sent = threading.Event()

        def watch_cancel() -> None:
            while not done.wait(0.25):
                if cancel_event is not None and cancel_event.is_set():
                    try:
                        self.cancel()
                        cancel_sent.set()
                    except Exception:
                        logger.warning("[dsh-worker] 发送取消失败", exc_info=True)
                    return

        watcher: Optional[threading.Thread] = None
        if cancel_event is not None:
            watcher = threading.Thread(target=watch_cancel, daemon=True, name="dsh-acp-cancel")
            watcher.start()

        try:
            result = self._request(
                "session/prompt",
                {"sessionId": self._session_id, "prompt": [{"type": "text", "text": text}]},
                timeout=timeout,
                collector=collector,
            ) or {}
        finally:
            done.set()

        stop_reason = str(result.get("stopReason") or result.get("stop_reason") or "")
        text_out = collector.text.strip()

        run_result = RunResult(
            text=text_out,
            reasoning=collector.reasoning.strip(),
            session_id=self._session_id or "",
            stop_reason=stop_reason,
            updates=collector.updates,
            elapsed_s=time.monotonic() - started,
            permission_requests=collector.permission_requests,
            denied=collector.denied,
            tool_events=collector.tool_events,
            cancelled=(stop_reason == "cancelled" or cancel_sent.is_set()),
        )

        # 严格结果验收（照 DSH：只认正常结束 + 非空正文；取消单独结算）
        if run_result.cancelled:
            return run_result
        if stop_reason and stop_reason != "end_turn":
            raise RunFailure(STAGE_PROMPT, _stop_category(stop_reason), detail=f"stopReason={stop_reason}")
        if not text_out:
            raise RunFailure(STAGE_PROMPT, CAT_INVALID, detail="模型返回空正文（finish=%s）" % (stop_reason or "unknown"))
        return run_result


class _Collector:
    """收集一条 prompt 过程中的流式增量。"""

    def __init__(self) -> None:
        self.text_parts: list[str] = []
        self.reasoning_parts: list[str] = []
        self.updates = 0
        self.permission_requests = 0
        self.denied: list[str] = []
        self.tool_events: list[str] = []
        # callId → {title, rawInput}：审批请求只带 callId，靠它回填可读信息。
        self.tool_calls: dict[str, dict[str, Any]] = {}

    def feed(self, update: dict[str, Any]) -> None:
        self.updates += 1
        kind = str(update.get("sessionUpdate") or "").strip()
        content = update.get("content")
        chunk = ""
        if isinstance(content, dict):
            chunk = str(content.get("text") or "")
        elif isinstance(content, str):
            chunk = content

        if kind == "agent_message_chunk" and chunk:
            self.text_parts.append(chunk)
        elif kind == "agent_thought_chunk" and chunk:
            self.reasoning_parts.append(chunk)
        elif kind in {"tool_call", "tool_call_update"}:
            call_id = str(update.get("toolCallId") or "")
            title = str(update.get("title") or "").strip()
            if call_id and (title or update.get("rawInput") is not None):
                entry = self.tool_calls.setdefault(call_id, {})
                if title:
                    entry["title"] = title
                if update.get("rawInput") is not None:
                    entry["rawInput"] = update.get("rawInput")
            status = str(update.get("status") or "").strip()
            if title and len(self.tool_events) < 60:
                self.tool_events.append(f"{title} [{status}]".strip())

    @property
    def text(self) -> str:
        return "".join(self.text_parts)

    @property
    def reasoning(self) -> str:
        return "".join(self.reasoning_parts)


def _describe_call(name: str, raw_input: Any) -> tuple[str, str]:
    """把一次工具调用压成「一句话主题 + 明细」，供审批卡片展示。"""
    detail = ""
    if isinstance(raw_input, dict):
        # 提权重试是最需要看清原命令的场景，优先展示它到底要跑什么。
        for key in ("command", "cmd", "script", "path", "file_path", "pattern"):
            value = raw_input.get(key)
            if isinstance(value, str) and value.strip():
                detail = value.strip()
                break
        else:
            detail = json.dumps(raw_input, ensure_ascii=False)
    elif raw_input is not None:
        detail = str(raw_input)
    detail = detail.strip()

    lowered = name.lower()
    if "permission" in lowered or "escalat" in lowered:
        subject = "dsh 请求提升权限"
    elif "bash" in lowered or "pwsh" in lowered or "shell" in lowered or "command" in lowered:
        subject = f"dsh 请求执行命令（{name}）"
    elif "write" in lowered or "edit" in lowered or "patch" in lowered:
        subject = f"dsh 请求修改文件（{name}）"
    else:
        subject = f"dsh 请求执行 {name}"

    if len(detail) > 1200:
        detail = detail[:1200] + "\n…（已截断）"
    return subject, detail
