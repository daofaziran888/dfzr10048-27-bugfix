"""转写配额管理器：超额排队而非丢弃已完成转写。

核心行为：
- 按渠道与引擎维护日配额分钟与已用量（不同引擎互不占用余额）
- 排队项必须同时记录任务号与申请分钟，放行时按分钟逐个校验
- 余额不足的排队项保持等待并给出可查询的拒绝原因
- 释放额度的迟到回执按回执号幂等，重复上报不会重复释放
- 领用许可在成功或放弃时只能结算一次
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any

# 领用许可状态
STATUS_WAITING = "等待中"
STATUS_GRANTED = "已放行"
STATUS_SETTLED = "已结算"
STATUS_ABANDONED = "已放弃"
STATUS_INTERRUPTED = "已中断"
STATUS_REJECTED = "已拒绝"


@dataclass
class QuotaClaim:
    """一笔配额领用许可：排队时也保留原申请分钟。"""

    claim_id: str
    channel: str
    engine: str
    task_id: str
    minutes: int
    status: str = STATUS_WAITING
    reason: str = ""
    balance_after: int = 0
    available_minutes: int = 0
    settled: bool = False
    outcome: str = ""
    sequence: int = 0
    receipt_id: str = ""
    settled_at: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def granted(self) -> bool:
        """是否已经获得过额度（成功结算后仍保留这一事实）。"""
        return self.status in (STATUS_GRANTED, STATUS_SETTLED)

    @property
    def permitted(self) -> bool:
        """当前是否处于可开工/可产出的许可状态。"""
        return self.status == STATUS_GRANTED

    def to_dict(self) -> dict[str, Any]:
        return {
            "claim_id": self.claim_id,
            "channel": self.channel,
            "engine": self.engine,
            "task_id": self.task_id,
            "minutes": self.minutes,
            "required_minutes": self.minutes,
            "status": self.status,
            "reason": self.reason,
            "balance_after": self.balance_after,
            "available_minutes": self.available_minutes,
            "settled": self.settled,
            "outcome": self.outcome,
            "sequence": self.sequence,
            "receipt_id": self.receipt_id,
            "settled_at": self.settled_at,
            **self.extra,
        }


class QuotaSlot:
    """单个配额槽位：记录渠道+引擎的配额状态与按序排队项。"""

    def __init__(
        self, channel: str, engine: str, daily_limit_minutes: int,
    ):
        self.channel = channel
        self.engine = engine
        self.daily_limit = daily_limit_minutes
        self.used_minutes = 0
        self.frozen = False
        self.queue: deque[QuotaClaim] = deque()
        self.claims: dict[str, QuotaClaim] = {}
        self.receipts: dict[str, dict[str, Any]] = {}
        self._seq = 0
        # 槽位是否已经用配额条目里的“已用分钟”初始化过；初始化后以领用结算为准
        self.initialized = False

    # ---- 余额与排队 -------------------------------------------------
    @property
    def remaining(self) -> int:
        return self.daily_limit - self.used_minutes

    def available(self) -> int:
        """实际可用分钟：冻结时不可再领用，已用分钟可被结算退款压回 0。"""
        if self.frozen:
            return 0
        return max(0, self.remaining)

    @property
    def reserved_minutes(self) -> int:
        """已放行但尚未结算的许可所占分钟：释放回执不能把这部分退掉。"""
        return sum(c.minutes for c in self.claims.values() if c.status == STATUS_GRANTED)

    def release_minutes(self, minutes: int) -> int:
        """把释放额度写回已用分钟，但不低于在途许可占用的分钟。"""
        floor = min(self.used_minutes, self.reserved_minutes)
        new_used = max(floor, self.used_minutes - max(0, minutes))
        actual = self.used_minutes - new_used
        self.used_minutes = new_used
        return actual

    def next_claim_id(self) -> str:
        self._seq += 1
        return f"QCLM-{self.channel}-{self.engine}-{self._seq:04d}"

    def enqueue(self, task_id: str, minutes: int, reason: str) -> QuotaClaim:
        """把申请按原分钟挂到队尾，等待后续释放额度。"""
        claim = QuotaClaim(
            claim_id=self.next_claim_id(),
            channel=self.channel,
            engine=self.engine,
            task_id=task_id,
            minutes=minutes,
            status=STATUS_WAITING,
            reason=reason,
            available_minutes=self.available(),
            sequence=len(self.claims) + 1,
        )
        self.claims[claim.claim_id] = claim
        self.queue.append(claim)
        return claim

    def find_waiting(self, task_id: str) -> QuotaClaim | None:
        for claim in self.queue:
            if claim.task_id == task_id:
                return claim
        return None

    # ---- 放行 -------------------------------------------------------
    def _promote_fitting(self, released: list[QuotaClaim]) -> None:
        """按排队顺序放行余额够用的项。

        队首 A 需 8 分钟而可用不足时 A 继续等待；后面 B 只需 4 分钟、
        余额够它自己就能放行。放行永远只扣真实的可用分钟，绝不放出
        超过余额的任务。
        """
        still_waiting: deque[QuotaClaim] = deque()
        while self.queue:
            claim = self.queue.popleft()
            if claim.minutes > self.available():
                still_waiting.append(claim)
                continue
            self.used_minutes += claim.minutes
            claim.status = STATUS_GRANTED
            claim.reason = ""
            claim.balance_after = self.used_minutes
            claim.available_minutes = self.available()
            released.append(claim)
        self.queue = still_waiting

    def grant_fitting(self) -> list[QuotaClaim]:
        """在余额充裕时按排队顺序放行，余额不足的保持等待。"""
        if self.frozen:
            return []
        released: list[QuotaClaim] = []
        self._promote_fitting(released)
        return released

    def try_consume(self, task_id: str, minutes_needed: int) -> tuple[bool, str]:
        """尝试消费配额：没有排队时余额够本项就扣减，否则按原分钟排队。"""
        if not self.frozen and not self.queue and minutes_needed <= self.available():
            self.used_minutes += minutes_needed
            claim = QuotaClaim(
                claim_id=self.next_claim_id(),
                channel=self.channel,
                engine=self.engine,
                task_id=task_id,
                minutes=minutes_needed,
                status=STATUS_GRANTED,
                balance_after=self.used_minutes,
                available_minutes=self.available(),
                sequence=len(self.claims) + 1,
            )
            self.claims[claim.claim_id] = claim
            return True, f"配额扣减 {minutes_needed} 分钟，剩余 {self.remaining}"

        if self.frozen:
            self.enqueue(
                task_id, minutes_needed,
                f"配额已冻结：所需 {minutes_needed} 分钟，可用 {self.available()} 分钟，"
                f"任务 {task_id} 进入排队",
            )
            return False, f"配额已冻结，任务 {task_id} 进入排队"

        self.enqueue(
            task_id, minutes_needed,
            f"额度不足：所需 {minutes_needed} 分钟，可用 {self.available()} 分钟",
        )
        self.mark_head_blocked()
        return False, (
            f"配额不足：已用 {self.used_minutes}/{self.daily_limit}，"
            f"任务 {task_id} 进入排队"
        )

    def release_queued(self, released_minutes: int) -> list[str]:
        """释放额度并按原申请分钟逐个放行排队任务。"""
        self.release_minutes(released_minutes)
        return [c.task_id for c in self.refresh_waiting()]

    def mark_head_blocked(self) -> None:
        """刷新每个等待项的可查询原因：额度够就该放行，不够要说明差多少。"""
        if self.frozen:
            for claim in self.queue:
                claim.reason = (
                    f"配额已冻结：所需 {claim.minutes} 分钟，可用 {self.available()} 分钟，"
                    f"任务 {claim.task_id} 继续排队"
                )
            return
        for claim in self.queue:
            if claim.minutes > self.available():
                claim.reason = (
                    f"额度不足：所需 {claim.minutes} 分钟，"
                    f"可用 {self.available()} 分钟，继续排队"
                )
            else:
                claim.reason = ""

    def refresh_waiting(self) -> list[QuotaClaim]:
        """余额变化后统一刷新：先按余额放行，再给仍等待的项写原因。"""
        released = self.grant_fitting()
        self.mark_head_blocked()
        return released

    def settle_receipt(
        self, receipt_id: str, task_id: str, released_minutes: int,
    ) -> dict[str, Any]:
        """处理释放额度的迟到回执：同一回执只生效一次，重复上报不再释放。"""
        if receipt_id in self.receipts:
            processed = self.receipts[receipt_id]
            processed["duplicate"] = True
            processed["effective_minutes"] = 0
            processed["message"] = (
                f"回执 {receipt_id} 已处理过，本次为重复上报，未重复释放额度"
            )
            return processed

        minutes = max(0, int(released_minutes))
        before = self.used_minutes
        actual = self.release_minutes(minutes)
        released = self.refresh_waiting()

        granted = [c.to_dict() for c in released]
        waiting = [c.to_dict() for c in self.queue]
        blocked_reason = waiting[0]["reason"] if waiting else ""
        record = {
            "receipt_id": receipt_id,
            "task_id": task_id,
            "requested_minutes": minutes,
            "released_minutes": actual,
            "used_before": before,
            "used_after": self.used_minutes,
            "available_minutes": self.available(),
            "granted": granted,
            "waiting": waiting,
            "blocked_reason": blocked_reason,
            "duplicate": False,
            "effective_minutes": actual,
            "message": (
                f"回执 {receipt_id} 释放 {actual} 分钟，"
                f"放行 {len(released)} 个任务，可用 {self.available()} 分钟"
                + (f"；仍等待：{blocked_reason}" if blocked_reason else "")
            ),
        }
        self.receipts[receipt_id] = record
        for claim in released:
            claim.receipt_id = receipt_id
            claim.extra["released_by_receipt"] = receipt_id
        return record

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "engine": self.engine,
            "daily_limit": self.daily_limit,
            "used_minutes": self.used_minutes,
            "remaining_minutes": self.remaining,
            "available_minutes": self.available(),
            "queued_count": len(self.queue),
            "queued": [c.to_dict() for c in self.queue],
            "frozen": self.frozen,
            "claims": [c.to_dict() for c in self.claims.values()],
        }


class TranscribeQuotaManager:
    """转写配额管理器：领用、排队、放行与结算的单一事实来源。"""

    def __init__(self) -> None:
        self._slots: dict[str, QuotaSlot] = {}
        self._claims: dict[str, QuotaClaim] = {}

    def _slot_key(self, channel: str, engine: str) -> str:
        return f"{channel}::{engine}"

    def register_slot(
        self, channel: str, engine: str, daily_limit_minutes: int,
    ) -> QuotaSlot:
        key = self._slot_key(channel, engine)
        if key not in self._slots:
            self._slots[key] = QuotaSlot(channel, engine, daily_limit_minutes)
        return self._slots[key]

    def get_slot(self, channel: str, engine: str) -> QuotaSlot | None:
        return self._slots.get(self._slot_key(channel, engine))

    def find_claim(self, claim_id: str) -> QuotaClaim | None:
        return self._claims.get(claim_id)

    def claim_for_task(
        self, task_id: str, engine: str | None = None,
    ) -> QuotaClaim | None:
        """按任务号反查最近一笔未结束（等待或已放行）的许可。"""
        active = [
            c for c in self._claims.values()
            if c.task_id == task_id
            and c.status in (STATUS_WAITING, STATUS_GRANTED)
            and (engine is None or c.engine == engine)
        ]
        return active[-1] if active else None

    def latest_claim_for_task(
        self, task_id: str, engine: str | None = None,
    ) -> QuotaClaim | None:
        """按任务号反查最近一笔许可（含已结算，供页面核对）。"""
        claims = [
            c for c in self._claims.values()
            if c.task_id == task_id and (engine is None or c.engine == engine)
        ]
        return claims[-1] if claims else None

    def slots(self) -> list[QuotaSlot]:
        return list(self._slots.values())

    def consume(
        self, channel: str, engine: str, task_id: str, minutes: int,
    ) -> tuple[bool, str]:
        """消费配额：余额充足直接放行，不足则带着申请分钟入队等待。"""
        claim, _ = self.reserve(channel, engine, task_id, minutes)
        if claim.status == STATUS_GRANTED:
            slot = self._slots[self._slot_key(channel, engine)]
            return True, f"配额扣减 {claim.minutes} 分钟，剩余 {slot.remaining}"
        return False, claim.reason or f"配额不足，任务 {task_id} 进入排队"

    def reserve(
        self, channel: str, engine: str, task_id: str, minutes: int,
    ) -> tuple[QuotaClaim, bool]:
        """领用配额：返回 (许可, 是否新创建)。同一任务重复领用返回原许可。"""
        if minutes <= 0:
            claim = QuotaClaim(
                claim_id=f"QCLM-INVALID-{task_id}",
                channel=channel,
                engine=engine,
                task_id=task_id,
                minutes=minutes,
                status=STATUS_REJECTED,
                reason=f"申请分钟必须为正数，收到 {minutes}",
            )
            return claim, True

        slot = self.register_slot(channel, engine, 300)
        existing = slot.find_waiting(task_id)
        if existing is not None:
            return existing, False
        # 同一任务已经放行但尚未结算：重复领用返回原许可，不重复扣分钟
        for claim in slot.claims.values():
            if claim.task_id == task_id and claim.status == STATUS_GRANTED:
                return claim, False

        # 余额够本项就直接放行；只有不够的才按原分钟排队等待
        if not slot.frozen and minutes <= slot.available():
            claim = QuotaClaim(
                claim_id=slot.next_claim_id(),
                channel=channel,
                engine=engine,
                task_id=task_id,
                minutes=minutes,
                status=STATUS_GRANTED,
                balance_after=slot.used_minutes + minutes,
                available_minutes=slot.available() - minutes,
                sequence=len(slot.claims) + 1,
            )
            slot.used_minutes += minutes
            slot.claims[claim.claim_id] = claim
            self._claims[claim.claim_id] = claim
            return claim, True

        # 余额不足、冻结或前面已有排队项：按原分钟入队，不越队占用余额
        if slot.frozen:
            reason = (
                f"配额已冻结：所需 {minutes} 分钟，可用 {slot.available()} 分钟，"
                f"任务 {task_id} 进入排队"
            )
        elif slot.queue:
            head = slot.queue[0]
            if minutes <= slot.available():
                reason = (
                    f"前面有 {len(slot.queue)} 个等待项（队首 {head.task_id} 需 {head.minutes} 分钟），"
                    f"本项需 {minutes} 分钟，可用 {slot.available()} 分钟，任务 {task_id} 进入排队"
                )
            else:
                reason = (
                    f"额度不足：所需 {minutes} 分钟，可用 {slot.available()} 分钟，"
                    f"任务 {task_id} 进入排队"
                )
        else:
            reason = (
                f"额度不足：所需 {minutes} 分钟，可用 {slot.available()} 分钟，"
                f"任务 {task_id} 进入排队"
            )
        claim = slot.enqueue(task_id, minutes, reason)
        self._claims[claim.claim_id] = claim
        self._sync(claim)
        slot.mark_head_blocked()
        return claim, True

    def _sync(self, claim: QuotaClaim) -> None:
        slot = self._slots.get(self._slot_key(claim.channel, claim.engine))
        if slot is not None:
            claim.available_minutes = slot.available()

    def release_queued(self, channel: str, engine: str, released_minutes: int) -> list[str]:
        """释放额度并放行排队任务（兼容旧接口，返回被放行的任务号）。"""
        slot = self.register_slot(channel, engine, 300)
        slot.release_minutes(released_minutes)
        released = slot.refresh_waiting()
        return [c.task_id for c in released]

    def release(
        self, channel: str, engine: str, receipt_id: str, task_id: str,
        released_minutes: int,
    ) -> dict[str, Any]:
        """处理释放额度的回执，按回执号幂等并让排队项按原分钟放行。"""
        slot = self.register_slot(channel, engine, 300)
        return slot.settle_receipt(receipt_id, task_id, released_minutes)

    def start_task(self, task_id: str) -> tuple[bool, str, dict[str, Any] | None]:
        """实际开工校验：只有处于已放行（未结算）状态的许可才允许开工。"""
        claim = self.claim_for_task(task_id)
        if claim is None:
            return False, f"任务 {task_id} 没有可用的配额领用许可，禁止开工", None
        if claim.status == STATUS_WAITING:
            return False, (
                f"任务 {task_id} 仍在排队等待额度：{claim.reason}"
            ), claim.to_dict()
        if claim.status == STATUS_GRANTED:
            return True, f"任务 {task_id} 已获许可，可开工 {claim.minutes} 分钟", claim.to_dict()
        return False, (
            f"任务 {task_id} 的领用许可状态为「{claim.status}」，不得重复开工"
        ), claim.to_dict()

    def check_claim(self, claim_id: str) -> dict[str, Any] | None:
        claim = self._claims.get(claim_id)
        if claim is None:
            return None
        self._sync(claim)
        return claim.to_dict()

    def settle(
        self, claim_id: str, outcome: str, receipt_id: str = "",
        used_minutes: int | None = None, reason: str = "",
        revert_minutes: bool = True,
    ) -> tuple[bool, str, dict[str, Any] | None]:
        """结算一笔领用许可：成功或放弃只能结算一次，重复上报返回原结果。"""
        claim = self._claims.get(claim_id)
        if claim is None:
            return False, f"领用许可 {claim_id} 不存在", None
        if claim.settled:
            return False, (
                f"领用许可 {claim_id} 已于 {claim.settled_at} 以「{claim.outcome}」结算，"
                f"不得重复结算"
            ), claim.to_dict()

        slot = self._slots[self._slot_key(claim.channel, claim.engine)]
        if outcome == "success":
            if claim.status != STATUS_GRANTED:
                return False, (
                    f"领用许可 {claim_id} 状态为「{claim.status}」，未获放行不得确认产出"
                ), claim.to_dict()
            claim.status = STATUS_SETTLED
            claim.outcome = "success"
            claim.reason = ""
            claim.extra["settled_minutes"] = (
                claim.minutes if used_minutes is None else min(claim.minutes, max(0, used_minutes))
            )
        elif outcome in ("abandon", "interrupt"):
            if claim.status not in (STATUS_GRANTED, STATUS_WAITING):
                return False, (
                    f"领用许可 {claim_id} 状态为「{claim.status}」，不可{('中断' if outcome == 'interrupt' else '放弃')}"
                ), claim.to_dict()
            if revert_minutes and claim.status == STATUS_GRANTED:
                # 放弃/中断时把这笔许可占用的额度退回（先摘掉状态再算在途占用）
                refund = claim.minutes
                claim.status = STATUS_WAITING
                slot.release_minutes(refund)
                claim.extra["refunded_minutes"] = refund
            self._remove_from_queue(slot, claim)
            claim.status = STATUS_ABANDONED if outcome == "abandon" else STATUS_INTERRUPTED
            claim.outcome = outcome
        else:
            return False, f"未知结算结论「{outcome}」", claim.to_dict()

        claim.settled = True
        claim.settled_at = "2026-11-27"
        claim.receipt_id = receipt_id or claim.receipt_id
        claim.reason = reason or claim.reason
        claim.balance_after = slot.used_minutes
        claim.available_minutes = slot.available()
        claim.extra["next_available_minutes"] = slot.available()

        released = slot.refresh_waiting()
        claim.extra["released_after_settle"] = [c.task_id for c in released]
        return True, (
            f"领用许可 {claim_id} 已结算（{claim.outcome}），"
            f"该引擎下一项可用 {slot.available()} 分钟"
        ), claim.to_dict()

    @staticmethod
    def _remove_from_queue(slot: QuotaSlot, claim: QuotaClaim) -> None:
        kept = deque(c for c in slot.queue if c.claim_id != claim.claim_id)
        slot.queue = kept

    def reset_window(self, channel: str, engine: str) -> tuple[bool, str]:
        """重置计量窗口：释放全部已用分钟并放行排队任务。"""
        slot = self.get_slot(channel, engine)
        if slot is None:
            return False, f"配额槽位 {channel}/{engine} 不存在"
        slot.used_minutes = 0
        released = slot.refresh_waiting()
        return True, f"配额已重置，放行 {len(released)} 个排队任务"

    def snapshot(self) -> dict[str, Any]:
        slots = [s.to_dict() for s in self._slots.values()]
        return {
            "slots": slots,
            "total_queued": sum(len(s.queue) for s in self._slots.values()),
            "claims": [c.to_dict() for c in self._claims.values()],
        }
