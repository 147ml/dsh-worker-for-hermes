"""把 dsh 的审批请求桥接给 Hermes 的审批闸门。

为什么不自己造一套审批：
  Hermes 的 ``tools.approval`` 已经把「本会话允许 / 始终允许 / 智能拒绝 /
  超时兜底 / 拒绝熔断」全都做完了，并且按 session_key 分流到当前聊天窗口。
  这里只要构造一条合成的命令描述喂给 ``check_all_command_guards``，就会
  走同一条人机通道——用户在聊天窗口点的那张卡片，和平时终端审批是同一个。

一个坑：``_presence()`` 在网关内靠「该 session_key 是否注册了 notify 回调」
判断有没有人能回答问题。回调由网关在每轮开始时注册，所以只要在工具执行
期间调用，就是活的；跑在 cron 里则会自动降级成 ``approvals.cron_mode``。

同步性：dsh 的 ``session/request_permission`` 是在它自己的读线程里发出的，
我们必须在同一线程同步给出答案，因此这里用阻塞调用，不加线程池。
"""

from __future__ import annotations

import logging
from typing import Any, Optional

logger = logging.getLogger(__name__)

# 合成命令前缀：让审批卡片一眼能看出这是外部 agent 的请求，
# 同时作为 allowlist 的 pattern_key 前缀（用户选「始终允许」时按它记）。
_PREFIX = "dsh-worker"


def _approval_result(approved: bool, detail: str = "") -> bool:
    if not approved:
        logger.info("[dsh-worker] 审批被拒绝：%s", detail or "用户未批准")
    return approved


def request_permission(title: str, detail: str) -> bool:
    """同步阻塞地向用户要一次批准。返回 True = 放行。"""
    try:
        from tools.approval import check_all_command_guards
    except Exception:
        logger.warning("[dsh-worker] 审批模块不可用，按拒绝处理", exc_info=True)
        return False

    command = f"{_PREFIX}: {title}"
    if detail:
        command = f"{command}\n{detail}"

    try:
        verdict: dict[str, Any] = check_all_command_guards(command, env_type="local")
    except Exception:
        logger.warning("[dsh-worker] 审批闸门调用异常，按拒绝处理", exc_info=True)
        return False

    approved = bool(verdict.get("approved"))
    if not approved:
        status = verdict.get("status") or verdict.get("outcome") or ""
        message = str(verdict.get("message") or "").strip()
        logger.info(
            "[dsh-worker] 审批未通过 status=%s outcome=%s message=%s",
            status, verdict.get("outcome") or "", message[:200],
        )
    return _approval_result(approved, str(verdict.get("outcome") or status))


def make_callback() -> Optional[object]:
    """给 AcpSession 用的审批回调；恒可用（最差情况是拒绝）。"""
    return request_permission
