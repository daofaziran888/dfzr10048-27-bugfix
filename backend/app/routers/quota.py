"""转写配额与领用结算接口：配额页与转写任务共用的配额动作入口。"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Query

from app.schemas import (
    ActionResult,
    ProducePayload,
    QuotaClaimPayload,
    QuotaReleasePayload,
    QuotaTaskReasonPayload,
)
from app.services import service_for
from app.services.transcribe_quota import TranscribeQuotaService
from app.services.transcribe_task import TranscribeTaskService

router = APIRouter(prefix="/api/quota", tags=["转写配额领用"])


def quota_service() -> TranscribeQuotaService:
    service = service_for("transcribe_quota")
    assert isinstance(service, TranscribeQuotaService)
    return service


def task_service() -> TranscribeTaskService:
    service = service_for("transcribe_task")
    assert isinstance(service, TranscribeTaskService)
    return service


@router.get("/balances")
def list_balances(
    channel: str | None = Query(default=None),
    engine: str | None = Query(default=None),
) -> dict[str, Any]:
    """配额页余额：每个渠道+引擎的限额、已用、可用与排队数。"""
    service = quota_service()
    return {"items": service.balance_view(channel=channel, engine=engine)}


@router.get("/queue")
def list_queue(
    channel: str | None = Query(default=None),
    engine: str | None = Query(default=None),
) -> dict[str, Any]:
    """待领列表：原申请分钟、所需分钟、余额与等待/拒绝原因。"""
    service = quota_service()
    return {"items": service.queue_view(channel=channel, engine=engine)}


@router.post("/claims", response_model=ActionResult)
def create_claim(payload: QuotaClaimPayload) -> ActionResult:
    """从配额页领用额度：余额不足时入队并返回拒绝原因。"""
    service = quota_service()
    result = service.claim(
        payload.task_id, payload.minutes,
        channel=payload.channel, engine=payload.engine, quota_id=payload.quota_id,
    )
    message = result.get("reason") or (
        f"任务 {payload.task_id} 领用 {result['required_minutes']} 分钟，"
        f"剩余 {result['next_available_minutes']} 分钟"
    )
    entry = dict(result.get("claim") or {})
    entry["available_minutes"] = result.get("next_available_minutes", entry.get("available_minutes", 0))
    return ActionResult(ok=bool(result.get("ok")), message=message, entry=entry)


@router.get("/claims/{claim_id}")
def get_claim(claim_id: str) -> dict[str, Any]:
    view = quota_service().claim_view(claim_id)
    if view is None:
        raise HTTPException(status_code=404, detail=f"领用许可 {claim_id} 不存在")
    return view


@router.post("/claims/{claim_id}/settle", response_model=ActionResult)
def settle_claim(claim_id: str, payload: QuotaClaimPayload) -> ActionResult:
    """结算领用许可：success / abandon / interrupt 只能生效一次。"""
    outcome = (payload.outcome or "").strip()
    if outcome not in ("success", "abandon", "interrupt"):
        raise HTTPException(status_code=400, detail="结算结论必须是 success、abandon 或 interrupt")
    ok, message, entry = quota_service().settle(
        claim_id, outcome, receipt_id=payload.receipt_id or "", reason=payload.reason or "")
    return ActionResult(ok=ok, message=message, entry=entry)


@router.post("/releases", response_model=ActionResult)
def register_release(payload: QuotaReleasePayload) -> ActionResult:
    """释放额度的迟到回执：同一回执号只生效一次，并放行够分钟数的排队项。"""
    service = quota_service()
    record = service.release_receipt(
        payload.receipt_id, payload.task_id, payload.minutes,
        channel=payload.channel, engine=payload.engine, quota_id=payload.quota_id,
    )
    return ActionResult(ok=bool(record.get("ok")), message=record.get("message", ""), entry=record)


@router.post("/tasks/{task_id}/start", response_model=ActionResult)
def start_task(task_id: str) -> ActionResult:
    """实际开工校验：排队中或已结算的任务禁止开工。"""
    ok, message, entry = task_service().start_transcription(task_id)
    return ActionResult(ok=ok, message=message, entry=entry)


@router.post("/tasks/{task_id}/produce", response_model=ActionResult)
def produce_task(task_id: str, payload: ProducePayload) -> ActionResult:
    """转写产出入口：未获许可不得确认，成功后结算且只结算一次。"""
    ok, message, entry = task_service().produce_transcription(
        task_id, payload.line_count, payload.avg_confidence,
        payload.elapsed_seconds, claim_id=payload.claim_id,
    )
    return ActionResult(ok=ok, message=message, entry=entry)


@router.post("/tasks/{task_id}/abandon", response_model=ActionResult)
def abandon_task(task_id: str, payload: QuotaTaskReasonPayload | None = None) -> ActionResult:
    """执行端放弃：退回额度，同一许可只能结算一次。"""
    reason = (payload.reason if payload else None) or "执行端放弃"
    ok, message, entry = task_service().abandon_claim(task_id, reason)
    return ActionResult(ok=ok, message=message, entry=entry)


@router.post("/tasks/{task_id}/interrupt", response_model=ActionResult)
def interrupt_task(task_id: str, payload: QuotaTaskReasonPayload | None = None) -> ActionResult:
    """额度等待中断或放行失败：登记可查询的异常原因。"""
    reason = (payload.reason if payload else None) or "额度等待中断"
    ok, message, entry = task_service().interrupt_claim(task_id, reason)
    return ActionResult(ok=ok, message=message, entry=entry)


@router.get("/tasks/{task_id}")
def task_claim(task_id: str) -> dict[str, Any]:
    """转写任务页核对：许可状态、所需分钟、余额与拒绝原因。"""
    return task_service().claim_info(task_id)
