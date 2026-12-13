"""dsh-worker 插件入口。

Hermes 插件约定：模块里必须有 ``register(ctx)``，在其中调用
``ctx.register_tool``。写成 ``register_tools`` 会报 no register() 且静默不加载。
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


def register(ctx) -> None:
    try:
        from .tools import register_tools

        register_tools(ctx)
        logger.info("[dsh-worker] ✓ dsh_delegate / dsh_status / dsh_cancel 已注册")
    except Exception:
        logger.warning("[dsh-worker] 注册失败", exc_info=True)


__all__ = ["register"]
