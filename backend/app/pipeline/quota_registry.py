"""配额领用注册表：给配额服务与转写任务服务提供同一份领用/结算事实。

服务层各自持有领域逻辑，但「这笔任务领了多少分钟、现在能不能开工」
必须只有一份答案，否则配额页看到的余额和产出入口校验的余额会分叉。
"""
from __future__ import annotations

from app.pipeline.transcribe_quota_manager import TranscribeQuotaManager

_shared = TranscribeQuotaManager()


def shared_quota_manager() -> TranscribeQuotaManager:
    return _shared


def reset_shared_quota_manager() -> TranscribeQuotaManager:
    """测试或计量窗口整体重置时替换成一份干净的注册表。"""
    global _shared
    _shared = TranscribeQuotaManager()
    return _shared
