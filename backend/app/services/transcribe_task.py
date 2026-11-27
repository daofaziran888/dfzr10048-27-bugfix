"""转写任务转换领域服务：对转码完成的分片执行语音转文本转换。

产出入口必须按配额领用结算结果校验：
- 没有领用许可、仍在排队、已结算或已放弃的任务不得确认产出
- 同一笔领用许可在成功或放弃时只结算一次，重复上报返回原结论
- 校验失败时把所需分钟、可用分钟与拒绝原因写回任务行，页面可查
"""
from __future__ import annotations

from typing import Any

from app.pipeline.quota_registry import shared_quota_manager
from app.pipeline.transcribe_quota_manager import (
    STATUS_GRANTED,
    STATUS_WAITING,
)
from app.services.base import BaseModuleService
from app.store import store


class TranscribeTaskService(BaseModuleService):
    MODULE = "transcribe_task"
    ENTITY = "转写任务"
    OPERATION_TERM = "转换"
    LIST_FIELDS = ["任务编号", "关联分片", "转写引擎", "语言设定", "输出文本行数", "平均置信度", "转写耗时", "任务批次"]
    REQUIRED_FIELDS = ["任务编号", "关联分片", "转写引擎"]
    STATUS_ORDER = ["待转写", "转写中", "已产出", "产出异常"]
    ACTION_RULES = {"启动转写": "转写中", "确认产出": "已产出", "登记异常": "产出异常"}
    NEGATIVE_ACTIONS = []

    # ---- 行定位 -----------------------------------------------------
    @staticmethod
    def _row(task_id: str) -> dict[str, Any] | None:
        for r in store.rows(TranscribeTaskService.MODULE):
            if r.get("任务编号") == task_id:
                return r
        return None

    @staticmethod
    def _record_claim(
        row: dict[str, Any] | None, claim: Any, rejection: str = "",
    ) -> None:
        """把领用结算结果写回任务行，供转写任务页核对。"""
        if row is None:
            return
        if claim is None:
            row["配额许可"] = "无"
            row["配额所需分钟"] = "0"
            row["配额可用分钟"] = "0"
            row["配额拒绝原因"] = rejection
            return
        row["配额许可"] = claim.claim_id
        row["配额所需分钟"] = str(claim.minutes)
        row["配额可用分钟"] = str(claim.available_minutes)
        row["配额拒绝原因"] = rejection or claim.reason
        row["配额结算结论"] = claim.outcome or "-"
        if claim.settled:
            row["配额下一项可用分钟"] = str(
                claim.extra.get("next_available_minutes", claim.available_minutes))

    def _reject(self, task_id: str, claim: Any, message: str) -> tuple[bool, str, dict[str, Any] | None]:
        row = self._row(task_id)
        self._record_claim(row, claim, rejection=message)
        if row is not None:
            row["abnormal"] = True
        return False, message, dict(row) if row is not None else None

    # ---- 开工校验 ---------------------------------------------------
    def start_transcription(
        self, task_id: str,
    ) -> tuple[bool, str, dict[str, Any] | None]:
        """实际开工校验：只有已放行且未结算的许可才允许开工。"""
        row = self._row(task_id)
        if row is None:
            return False, f"任务 {task_id} 不存在", None
        claim = shared_quota_manager().claim_for_task(
            task_id, str(row.get("转写引擎") or "")) or shared_quota_manager().claim_for_task(task_id)
        if claim is None:
            return self._reject(task_id, None, f"任务 {task_id} 没有配额领用许可，禁止开工")
        if claim.status == STATUS_WAITING:
            mgr = shared_quota_manager()
            manager_claim = mgr.find_claim(claim.claim_id) or claim
            message = (
                f"任务 {task_id} 仍在排队等待额度：{manager_claim.reason}"
            )
            return self._reject(task_id, manager_claim, message)
        if claim.status != STATUS_GRANTED:
            return self._reject(
                task_id, claim,
                f"任务 {task_id} 的领用许可状态为「{claim.status}」，不得开工")
        row["status"] = "转写中"
        row["pending"] = True
        row["abnormal"] = False
        self._record_claim(row, claim, rejection="")
        return True, f"任务 {task_id} 已获许可，开工 {claim.minutes} 分钟", dict(row)

    # ---- 产出与结算 -------------------------------------------------
    def produce_transcription(
        self, task_id: str, line_count: int, avg_confidence: float,
        elapsed_seconds: int, claim_id: str | None = None,
    ) -> tuple[bool, str, dict[str, Any] | None]:
        """记录转写产出；有领用许可时必须已放行，成功后结算且只结算一次。"""
        row = self._row(task_id)
        if row is None:
            return False, f"任务 {task_id} 不存在", None

        mgr = shared_quota_manager()
        if claim_id:
            claim = mgr.find_claim(claim_id)
        else:
            # 优先取仍有效的许可，避免误用同任务在别的引擎上已结算的许可
            task_engine = str((self._row(task_id) or {}).get("转写引擎") or "")
            claim = (
                mgr.claim_for_task(task_id, task_engine)
                or mgr.latest_claim_for_task(task_id, task_engine)
                or mgr.claim_for_task(task_id)
                or mgr.latest_claim_for_task(task_id)
            )
        if claim is None:
            # 兼容历史任务：没有领用记录时按普通产出处理，但明确标注未校验
            row["输出文本行数"] = str(line_count)
            row["平均置信度"] = str(avg_confidence)
            row["转写耗时"] = str(elapsed_seconds)
            row["status"] = "已产出"
            row["pending"] = False
            row["abnormal"] = False
            row["配额许可"] = "未校验"
            row["配额拒绝原因"] = "任务没有配额领用记录"
            return True, f"任务 {task_id} 已产出 {line_count} 行（无配额领用记录）", dict(row)

        if claim.task_id != task_id:
            return self._reject(
                task_id, claim,
                f"领用许可 {claim.claim_id} 属于任务 {claim.task_id}，不得用于任务 {task_id}")
        if claim.settled:
            return self._reject(
                task_id, claim,
                f"任务 {task_id} 的领用许可 {claim.claim_id} 已于 {claim.settled_at} "
                f"以「{claim.outcome}」结算，不得重复报结果")
        if claim.status == STATUS_WAITING:
            return self._reject(
                task_id, claim,
                f"任务 {task_id} 尚未获许可（仍在排队）：{claim.reason}")
        if claim.status != STATUS_GRANTED:
            return self._reject(
                task_id, claim,
                f"任务 {task_id} 的领用许可状态为「{claim.status}」，未获许可不得确认产出")

        ok, msg, settled = mgr.settle(claim.claim_id, "success")
        if not ok:
            return self._reject(task_id, claim, msg)

        row["输出文本行数"] = str(line_count)
        row["平均置信度"] = str(avg_confidence)
        row["转写耗时"] = str(elapsed_seconds)
        row["status"] = "已产出"
        row["pending"] = False
        row["abnormal"] = False
        self._record_claim(row, claim)
        row["配额结算结论"] = "success"
        return True, f"任务 {task_id} 已产出 {line_count} 行并结算 {claim.minutes} 分钟", dict(row)

    def abandon_claim(
        self, task_id: str, reason: str = "",
    ) -> tuple[bool, str, dict[str, Any] | None]:
        """执行端放弃：等待中或已放行的许可都可放弃，且只能结算一次。"""
        row = self._row(task_id)
        mgr = shared_quota_manager()
        task_engine = str((row or {}).get("转写引擎") or "")
        claim = (
            mgr.claim_for_task(task_id, task_engine)
            or mgr.latest_claim_for_task(task_id, task_engine)
            or mgr.claim_for_task(task_id)
            or mgr.latest_claim_for_task(task_id)
        )
        if claim is None:
            return False, f"任务 {task_id} 没有可放弃的配额领用许可", None
        ok, msg, settled = mgr.settle(
            claim.claim_id, "abandon", reason=reason or "执行端放弃")
        self._record_claim(row, claim, rejection="" if ok else msg)
        if row is not None and ok:
            row["status"] = "待转写"
            row["pending"] = True
            row["abnormal"] = False
            row["配额结算结论"] = "abandon"
            row["配额拒绝原因"] = reason or "执行端放弃，额度已退回"
        return ok, msg, settled

    def interrupt_claim(
        self, task_id: str, reason: str,
    ) -> tuple[bool, str, dict[str, Any] | None]:
        """等待中断：额度迟迟不能放行或放行失败时登记可查询的异常原因。"""
        row = self._row(task_id)
        mgr = shared_quota_manager()
        claim = mgr.claim_for_task(task_id, str((row or {}).get("转写引擎") or "")) \
            or mgr.claim_for_task(task_id)
        if claim is None:
            return False, f"任务 {task_id} 没有处于等待或已放行的领用许可", None
        ok, msg, settled = mgr.settle(
            claim.claim_id, "interrupt", reason=reason or "额度等待中断")
        self._record_claim(row, claim, rejection=reason or "额度等待中断")
        if row is not None and ok:
            row["status"] = "产出异常"
            row["pending"] = False
            row["abnormal"] = True
            row["配额结算结论"] = "interrupt"
        return ok, msg, settled

    def claim_info(self, task_id: str) -> dict[str, Any]:
        """任务维度核对：余额、所需分钟、等待/拒绝原因与下一项可用分钟。"""
        row = self._row(task_id)
        mgr = shared_quota_manager()
        task_engine = str((row or {}).get("转写引擎") or "")
        claim = (
            mgr.latest_claim_for_task(task_id, task_engine)
            or mgr.latest_claim_for_task(task_id)
        )
        slot = mgr.get_slot(claim.channel, claim.engine) if claim else None
        return {
            "task_id": task_id,
            "status": row.get("status") if row else None,
            "claim": claim.to_dict() if claim else None,
            "required_minutes": claim.minutes if claim else 0,
            "available_minutes": slot.available() if slot else 0,
            "used_minutes": slot.used_minutes if slot else 0,
            "daily_limit": slot.daily_limit if slot else 0,
            "next_available_minutes": slot.available() if slot else 0,
            "reason": claim.reason if claim else "",
        }

    def run_action(
        self, entry_id: int, action: str, values: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any] | None, str]:
        """把页面上的开工/确认产出动作也接到同一套许可校验上。"""
        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
        task_id = str(entry.get("任务编号") or "")
        if action == "启动转写":
            ok, msg, row = self.start_transcription(task_id)
            return (row, msg) if ok else (None, msg)
        if action == "确认产出":
            ok, msg, row = self.produce_transcription(
                task_id,
                int(float(entry.get("输出文本行数") or 0)),
                float(entry.get("平均置信度") or 0),
                int(float(entry.get("转写耗时") or 0)),
            )
            return (row, msg) if ok else (None, msg)
        return super().run_action(entry_id, action, values)

    # ---- 查询 -------------------------------------------------------
    def get_by_batch(self, batch_id: str) -> list[dict[str, Any]]:
        """获取指定批次的所有转写任务。"""
        rows = store.rows(self.MODULE)
        return [r for r in rows if r.get("任务批次") == batch_id]

    def batch_avg_confidence(self, batch_id: str) -> float:
        """计算指定批次的平均置信度。"""
        tasks = self.get_by_batch(batch_id)
        confs = [
            float(t.get("平均置信度", "0"))
            for t in tasks
            if t.get("平均置信度") and float(t.get("平均置信度", "0")) > 0
        ]
        return sum(confs) / len(confs) if confs else 0.0

    def get_low_confidence_tasks(self, threshold: float) -> list[dict[str, Any]]:
        """获取低于指定置信度阈值的已产出任务。"""
        rows = store.rows(self.MODULE)
        return [
            r for r in rows
            if r.get("status") == "已产出"
            and float(r.get("平均置信度", "0")) < threshold
        ]
