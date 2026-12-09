"""Deterministic delivery adjudication: ready batches never queue behind slow depots."""

from __future__ import annotations

from typing import TYPE_CHECKING, Sequence

from .contracts import (
    BATCH_DELIVERED,
    BATCH_FAILED,
    BATCH_READY,
    DeliveryDecision,
)

if TYPE_CHECKING:
    from .service import BatchRecoveryService


class BatchDeliveryScheduler:
    """Ranks batches for delivery using priority, readiness age, and a deterministic tie-break.

    A batch still waiting on a slow depot is classified ``WAIT`` and never blocks batches
    whose full manifest has reported. The ordering is a pure function of persisted batch
    state, so repeated adjudication after restart yields the same decision sequence.
    """

    def __init__(self, service: "BatchRecoveryService") -> None:
        self.service = service

    def adjudicate(self, batch_ids: Sequence[str] | None = None) -> tuple[DeliveryDecision, ...]:
        """Return every batch decision, with deliverable batches ranked first."""
        records = self.service.list_batches()
        if batch_ids is not None:
            wanted = set(batch_ids)
            records = tuple(r for r in records if r.batch_id in wanted)

        decisions: list[DeliveryDecision] = []
        deliverable: list[DeliveryDecision] = []
        waiting: list[DeliveryDecision] = []
        skipped: list[DeliveryDecision] = []

        for rec in records:
            missing = rec.missing_depot_ids
            if rec.status == BATCH_DELIVERED:
                decision = DeliveryDecision(
                    batch_id=rec.batch_id,
                    action="SKIP",
                    rank=0,
                    priority=rec.priority,
                    status=rec.status,
                    created_at=rec.created_at,
                    ready_at=rec.ready_at,
                    missing_depot_ids=(),
                    reason="already_delivered",
                    order_key=(0, 0, 0.0, 0.0, rec.batch_id),
                )
                skipped.append(decision)
                continue
            if rec.status == BATCH_FAILED:
                decision = DeliveryDecision(
                    batch_id=rec.batch_id,
                    action="WAIT",
                    rank=0,
                    priority=rec.priority,
                    status=rec.status,
                    created_at=rec.created_at,
                    ready_at=rec.ready_at,
                    missing_depot_ids=missing,
                    reason="batch_failed",
                    order_key=(1, -rec.priority, rec.created_at, rec.batch_id),
                )
                waiting.append(decision)
                continue

            if missing or rec.status not in (BATCH_READY,):
                reason = (
                    f"waiting_for_depots:{','.join(missing)}"
                    if missing
                    else f"status_{rec.status.lower()}"
                )
                decision = DeliveryDecision(
                    batch_id=rec.batch_id,
                    action="WAIT",
                    rank=0,
                    priority=rec.priority,
                    status=rec.status,
                    created_at=rec.created_at,
                    ready_at=rec.ready_at,
                    missing_depot_ids=missing,
                    reason=reason,
                    order_key=(1, -rec.priority, rec.created_at, rec.batch_id),
                )
                waiting.append(decision)
                continue

            ready_at = rec.ready_at if rec.ready_at is not None else rec.updated_at
            # Higher priority first; then earlier readiness; then earlier creation; then id.
            order_key = (0, -rec.priority, ready_at, rec.created_at, rec.batch_id)
            decision = DeliveryDecision(
                batch_id=rec.batch_id,
                action="DELIVER",
                rank=0,  # filled after sorting
                priority=rec.priority,
                status=rec.status,
                created_at=rec.created_at,
                ready_at=rec.ready_at,
                missing_depot_ids=(),
                reason="ready_priority_then_age",
                order_key=order_key,
            )
            deliverable.append(decision)

        deliverable.sort(key=lambda d: d.order_key)
        ranked: list[DeliveryDecision] = []
        for rank, decision in enumerate(deliverable, start=1):
            ranked.append(
                DeliveryDecision(
                    batch_id=decision.batch_id,
                    action=decision.action,
                    rank=rank,
                    priority=decision.priority,
                    status=decision.status,
                    created_at=decision.created_at,
                    ready_at=decision.ready_at,
                    missing_depot_ids=decision.missing_depot_ids,
                    reason=decision.reason,
                    order_key=decision.order_key,
                )
            )
        waiting.sort(key=lambda d: d.order_key)
        skipped.sort(key=lambda d: d.batch_id)
        return tuple(ranked + waiting + skipped)

    def next_deliverable(self, batch_ids: Sequence[str] | None = None) -> DeliveryDecision | None:
        for decision in self.adjudicate(batch_ids):
            if decision.action == "DELIVER":
                return decision
        return None

    def deliver_next(
        self,
        batch_ids: Sequence[str] | None = None,
        idempotency_key: str | None = None,
    ):
        """Adjudicate and deliver the highest-ranked ready batch; None when nothing is ready."""
        decision = self.next_deliverable(batch_ids)
        if decision is None:
            return None
        return self.service.deliver_batch(decision.batch_id, idempotency_key=idempotency_key)

    # Alternative vocabulary aliases.
    schedule = adjudicate
    decide = adjudicate


# Short name alias.
DeliveryScheduler = BatchDeliveryScheduler
