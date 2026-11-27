"""通用接口契约；模块字段由领域服务持有，不再为每个模块复制一份模型类。"""
from __future__ import annotations

from typing import Any, Generic, TypeVar

from pydantic import BaseModel, Field

T = TypeVar("T")


class PageResult(BaseModel, Generic[T]):
    items: list[T]
    total: int
    page: int = 1
    size: int = 20


class ActionResult(BaseModel):
    ok: bool
    message: str
    entry: dict[str, Any] | None = None


class EntryPayload(BaseModel):
    values: dict[str, Any] = Field(default_factory=dict)
    remark: str | None = None


class ActionPayload(BaseModel):
    action: str
    remark: str | None = None
    values: dict[str, Any] = Field(default_factory=dict)


class QuotaClaimPayload(BaseModel):
    """领用/结算请求：任务号、申请分钟与可选的配额归属。"""

    task_id: str
    minutes: int = 0
    channel: str | None = None
    engine: str | None = None
    quota_id: str | None = None
    outcome: str | None = None
    receipt_id: str | None = None
    reason: str | None = None


class QuotaReleasePayload(BaseModel):
    """释放额度回执：回执号用于幂等，分钟按原申请释放。"""

    receipt_id: str
    task_id: str
    minutes: int
    channel: str | None = None
    engine: str | None = None
    quota_id: str | None = None


class QuotaTaskReasonPayload(BaseModel):
    """执行端放弃或等待中断的说明：任务号可省略，路径里已经带了。"""

    task_id: str | None = None
    reason: str | None = None


class ProducePayload(BaseModel):
    """转写产出请求：带可选领用许可号，未获许可的产出不得确认。"""

    line_count: int = 0
    avg_confidence: float = 0.0
    elapsed_seconds: int = 0
    claim_id: str | None = None
