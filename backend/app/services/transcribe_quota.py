"""转写配额校验领域服务：按渠道维护每日转写分钟配额，超额时排队而非丢弃已完成转写。

配额页与转写任务共用同一份领用结算事实（见 app.pipeline.quota_registry）：
- 领用时同时记录任务号、申请分钟、可用分钟与拒绝原因
- 释放额度的回执按回执号幂等，重复上报不会重复释放
- 排队项按原申请分钟放行，余额不足的继续等待且原因可查
- 同一笔领用许可在成功或放弃时只结算一次
"""
from __future__ import annotations

from typing import Any

from app.pipeline.quota_registry import shared_quota_manager
from app.pipeline.transcribe_quota_manager import (
    STATUS_GRANTED,
    QuotaClaim,
    QuotaSlot,
)
from app.services.base import BaseModuleService
from app.store import store


class TranscribeQuotaService(BaseModuleService):
    MODULE = "transcribe_quota"
    ENTITY = "配额条目"
    OPERATION_TERM = "校验"
    LIST_FIELDS = ["配额编号", "来源渠道", "转写引擎", "日配额分钟", "已用分钟", "计量窗口", "超额处置", "最近结算"]
    REQUIRED_FIELDS = ["配额编号", "来源渠道", "转写引擎"]
    STATUS_ORDER = ["充足", "接近上限", "已超额", "已冻结"]
    ACTION_RULES = {"调整配额": "接近上限", "登记超额": "已超额", "冻结配额": "已冻结"}
    NEGATIVE_ACTIONS = []

    # ---- 槽位与行同步 ----------------------------------------------
    def _row_for(self, channel: str, engine: str) -> dict[str, Any] | None:
        for row in store.rows(self.MODULE):
            if row.get("来源渠道") == channel and row.get("转写引擎") == engine:
                return row
        return None

    def _row_by_quota_id(self, quota_id: str) -> dict[str, Any] | None:
        for row in store.rows(self.MODULE):
            if row.get("配额编号") == quota_id:
                return row
        return None

    def _slot_for(
        self, channel: str, engine: str, create: bool = True,
    ) -> QuotaSlot | None:
        mgr = shared_quota_manager()
        slot = mgr.get_slot(channel, engine)
        if slot is not None:
            return slot
        if not create:
            return None
        row = self._row_for(channel, engine)
        if row is None:
            return None
        try:
            limit = int(float(row.get("日配额分钟") or 0))
        except (TypeError, ValueError):
            limit = 300
        slot = mgr.register_slot(channel, engine, max(0, limit))
        # 只在槽位首次建立时用行里的已用分钟做初始值；之后以领用结算为准
        if not slot.initialized:
            try:
                slot.used_minutes = max(0, int(float(row.get("已用分钟") or 0)))
            except (TypeError, ValueError):
                slot.used_minutes = 0
            slot.initialized = True
        slot.frozen = row.get("status") == "已冻结"
        return slot

    def _sync_row(self, channel: str, engine: str) -> dict[str, Any] | None:
        """把槽位余额写回配额条目，配额页读到的就是结算后的真实余额。"""
        slot = shared_quota_manager().get_slot(channel, engine)
        row = self._row_for(channel, engine)
        if slot is None or row is None:
            return row
        row["已用分钟"] = str(slot.used_minutes)
        row["最近结算"] = "2026-11-27 00:00"
        if slot.frozen:
            row["status"] = "已冻结"
        elif slot.available() <= 0:
            row["status"] = "已超额"
        elif slot.daily_limit and slot.used_minutes / slot.daily_limit >= 0.9:
            row["status"] = "接近上限"
        else:
            row["status"] = "充足"
        if slot.queue:
            row["超额处置"] = "排队等待"
        elif slot.available() <= 0:
            row["超额处置"] = "已超额待结算"
        else:
            row["超额处置"] = "-"
        row["pending"] = bool(slot.queue) or row["status"] in ("接近上限", "已超额")
        row["abnormal"] = row["status"] in ("已超额", "已冻结")
        return row

    def list_entries(self, **kwargs: Any) -> tuple[list[dict[str, Any]], int]:
        for row in store.rows(self.MODULE):
            channel = str(row.get("来源渠道") or "")
            engine = str(row.get("转写引擎") or "")
            if channel and engine:
                self._slot_for(channel, engine)
                self._sync_row(channel, engine)
        return super().list_entries(**kwargs)

    # ---- 领用 / 排队 / 放行 / 结算 ---------------------------------
    def resolve_scope(
        self,
        *,
        task_id: str = "",
        channel: str | None = None,
        engine: str | None = None,
        quota_id: str | None = None,
    ) -> tuple[str, str]:
        """解析配额归属：优先配额编号，其次渠道+引擎，最后按任务引擎推断。"""
        if quota_id:
            row = self._row_by_quota_id(quota_id)
            if row is not None:
                return str(row.get("来源渠道") or ""), str(row.get("转写引擎") or "")
        if channel and engine:
            return channel, engine
        task = None
        if task_id:
            for r in store.rows("transcribe_task"):
                if r.get("任务编号") == task_id:
                    task = r
                    break
        task_engine = str(task.get("转写引擎") or "") if task else ""
        engine = engine or task_engine
        if channel and engine:
            return channel, engine
        # 同渠道+引擎的重复配额条目只算一个归属，避免登记重复时无法领用
        scopes: list[tuple[str, str]] = []
        for r in store.rows(self.MODULE):
            pair = (str(r.get("来源渠道") or ""), str(r.get("转写引擎") or ""))
            if not pair[0] or not pair[1] or pair in scopes:
                continue
            if channel and pair[0] != channel:
                continue
            if engine and pair[1] != engine:
                continue
            scopes.append(pair)
        if len(scopes) == 1:
            return scopes[0]
        return channel or "", engine or ""

    def claim(
        self, task_id: str, minutes: int, *,
        channel: str | None = None, engine: str | None = None,
        quota_id: str | None = None,
    ) -> dict[str, Any]:
        """从配额页领用额度：返回许可详情，含余额、所需分钟与拒绝原因。"""
        channel, engine = self.resolve_scope(
            task_id=task_id, channel=channel, engine=engine, quota_id=quota_id)
        if not channel or not engine:
            return {
                "ok": False,
                "status": "已拒绝",
                "reason": "无法确定配额归属，请提供配额编号或来源渠道与转写引擎",
                "claim": None,
            }
        slot = self._slot_for(channel, engine)
        if slot is None:
            return {
                "ok": False,
                "status": "已拒绝",
                "reason": f"配额槽位 {channel}/{engine} 不存在，请先登记配额条目",
                "claim": None,
            }
        claim, created = shared_quota_manager().reserve(channel, engine, task_id, int(minutes))
        self._sync_row(channel, engine)
        return {
            "ok": claim.status == STATUS_GRANTED,
            "created": created,
            "status": claim.status,
            "reason": claim.reason,
            "required_minutes": claim.minutes,
            "available_minutes": claim.available_minutes,
            "balance_after": claim.balance_after,
            "next_available_minutes": slot.available(),
            "claim": claim.to_dict(),
        }

    def release_receipt(
        self, receipt_id: str, task_id: str, minutes: int, *,
        channel: str | None = None, engine: str | None = None,
        quota_id: str | None = None,
    ) -> dict[str, Any]:
        """登记释放额度的回执：同一回执号只生效一次，放行失败也留下原因。"""
        channel, engine = self.resolve_scope(
            task_id=task_id, channel=channel, engine=engine, quota_id=quota_id)
        slot = self._slot_for(channel, engine, create=False)
        if slot is None:
            return {
                "ok": False,
                "receipt_id": receipt_id,
                "released_minutes": 0,
                "reason": f"配额槽位 {channel}/{engine} 不存在，回执未生效",
                "granted": [],
                "waiting": [],
            }
        record = slot.settle_receipt(receipt_id, task_id, int(minutes))
        self._sync_row(channel, engine)
        record["ok"] = True
        return record

    def settle(
        self, claim_id: str, outcome: str, receipt_id: str = "",
        reason: str = "",
    ) -> tuple[bool, str, dict[str, Any] | None]:
        """结算领用许可：成功、放弃或中断，只允许结算一次。"""
        mgr = shared_quota_manager()
        claim = mgr.find_claim(claim_id)
        if claim is None:
            return False, f"领用许可 {claim_id} 不存在", None
        ok, msg, result = mgr.settle(
            claim_id, outcome, receipt_id=receipt_id, reason=reason)
        self._sync_row(claim.channel, claim.engine)
        return ok, msg, result

    # ---- 查询 -------------------------------------------------------
    def claim_view(self, claim_id: str) -> dict[str, Any] | None:
        view = shared_quota_manager().check_claim(claim_id)
        if view is None:
            return None
        slot = shared_quota_manager().get_slot(view["channel"], view["engine"])
        if slot is not None:
            view["next_available_minutes"] = slot.available()
            view["daily_limit"] = slot.daily_limit
            view["used_minutes"] = slot.used_minutes
        return view

    def task_claim(self, task_id: str) -> QuotaClaim | None:
        return shared_quota_manager().latest_claim_for_task(task_id)

    def queue_view(
        self, *, channel: str | None = None, engine: str | None = None,
    ) -> list[dict[str, Any]]:
        """待领列表：每个等待项都带原申请分钟、可用分钟与等待原因。"""
        mgr = shared_quota_manager()
        items: list[dict[str, Any]] = []
        for slot in mgr.slots():
            if channel and slot.channel != channel:
                continue
            if engine and slot.engine != engine:
                continue
            for index, claim in enumerate(slot.queue):
                item = claim.to_dict()
                item.update({
                    "position": index + 1,
                    "daily_limit": slot.daily_limit,
                    "used_minutes": slot.used_minutes,
                    "available_minutes": slot.available(),
                    "next_available_minutes": slot.available(),
                    "waiting_reason": claim.reason,
                })
                items.append(item)
        return items

    def balance_view(
        self, *, channel: str | None = None, engine: str | None = None,
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for row in store.rows(self.MODULE):
            row_channel = str(row.get("来源渠道") or "")
            row_engine = str(row.get("转写引擎") or "")
            if channel and row_channel != channel:
                continue
            if engine and row_engine != engine:
                continue
            slot = self._slot_for(row_channel, row_engine)
            self._sync_row(row_channel, row_engine)
            rows.append({
                "quota_id": row.get("配额编号"),
                "channel": row_channel,
                "engine": row_engine,
                "daily_limit": slot.daily_limit if slot else 0,
                "used_minutes": slot.used_minutes if slot else 0,
                "available_minutes": slot.available() if slot else 0,
                "queued_count": len(slot.queue) if slot else 0,
                "frozen": slot.frozen if slot else False,
                "next_available_minutes": slot.available() if slot else 0,
                "status": row.get("status"),
            })
        return rows

    # ---- 动作 -------------------------------------------------------
    def create_entry(self, values: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
        entry, missing = super().create_entry(values)
        if entry is not None:
            channel = str(entry.get("来源渠道") or "")
            engine = str(entry.get("转写引擎") or "")
            if channel and engine:
                self._slot_for(channel, engine)
                self._sync_row(channel, engine)
        return entry, missing

    def run_action(
        self, entry_id: int, action: str, values: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any] | None, str]:
        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
        channel = str(entry.get("来源渠道") or "")
        engine = str(entry.get("转写引擎") or "")
        if action == "冻结配额":
            slot = self._slot_for(channel, engine)
            if slot is not None:
                slot.frozen = True
                slot.mark_head_blocked()
            entry["status"] = "已冻结"
            entry["pending"] = True
            entry["abnormal"] = True
            self._sync_row(channel, engine)
            return entry, f"{self.ENTITY}已冻结，排队项等待原因已更新"
        if action == "调整配额":
            values = values or {}
            raw_limit = values.get("日配额分钟")
            if raw_limit not in (None, ""):
                try:
                    new_limit = int(float(raw_limit))
                except (TypeError, ValueError):
                    return None, "日配额分钟必须是整数"
                if new_limit < 0:
                    return None, "日配额分钟不能为负数"
                entry["日配额分钟"] = str(new_limit)
                slot = self._slot_for(channel, engine)
                if slot is not None:
                    slot.daily_limit = new_limit
                    slot.refresh_waiting()
                    self._sync_row(channel, engine)
            return entry, f"{self.ENTITY}配额已调整"
        return super().run_action(entry_id, action, values)
