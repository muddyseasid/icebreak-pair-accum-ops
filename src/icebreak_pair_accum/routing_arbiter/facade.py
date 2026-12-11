"""Budget-aware version routing arbiter.

Pure-stdlib O(K) decision service: it compares a read-only shadow trial against
the active primary rule and returns a deterministic ``promote`` / ``hold`` /
``rollback`` verdict with explicit evidence. The arbitration pass is itself
measured (wall latency and tracemalloc overhead) so the caller can prove the
decision stays inside the original latency and memory budget.
"""

from __future__ import annotations

import math
import time
import tracemalloc
from typing import Any, Mapping, Sequence

from .schemas import (
    RoutingArbiterError,
    RoutingBudget,
    RoutingDecision,
    ShadowEvaluation,
    VALID_VERDICTS,
    VERDICT_HOLD,
    VERDICT_PROMOTE,
    VERDICT_ROLLBACK,
)


def _finite(value: Any) -> float:
    val = float(value)
    if not math.isfinite(val):
        raise RoutingArbiterError(f"Arbitration metric must be finite, got {value!r}")
    return val


class RoutingArbiter:
    """Decides whether a shadow/candidate rule version may replace the primary."""

    def __init__(self, budget: RoutingBudget | None = None) -> None:
        self._budget = budget or RoutingBudget()

    @property
    def budget(self) -> RoutingBudget:
        return self._budget

    @staticmethod
    def _snapshot_delta_bytes(before: tracemalloc.Snapshot, after: tracemalloc.Snapshot) -> int:
        """Bounded O(K) memory delta between two tracemalloc snapshots, keyed by file/line."""
        before_sizes: dict[tuple[str, int], int] = {}
        for stat in before.statistics("lineno"):
            key = (stat.traceback[0].filename, stat.traceback[0].lineno) if stat.traceback else ("<unknown>", 0)
            before_sizes[key] = before_sizes.get(key, 0) + stat.size
        delta = 0
        for stat in after.statistics("lineno"):
            key = (stat.traceback[0].filename, stat.traceback[0].lineno) if stat.traceback else ("<unknown>", 0)
            delta += max(0, stat.size - before_sizes.get(key, 0))
        return int(delta)

    def evaluate_shadow(
        self,
        shadow_epoch_id: str,
        primary_epoch_id: str,
        primary_stats: Mapping[str, Mapping[str, Any]],
        shadow_stats: Mapping[str, Mapping[str, Any]],
        primary_quarantined: int,
        shadow_quarantined: int,
    ) -> ShadowEvaluation:
        """Derive bounded per-corridor drift metrics from two stat views of the same batch."""
        if not shadow_epoch_id or not primary_epoch_id:
            raise RoutingArbiterError("shadow_epoch_id and primary_epoch_id must be non-empty")
        corridors = sorted(set(primary_stats) | set(shadow_stats))
        if not corridors:
            raise RoutingArbiterError("Cannot arbitrate without any corridor statistics")

        max_rank = 0.0
        max_weight = 0.0
        max_priority = 0.0
        drifts: dict[str, dict[str, float]] = {}
        primary_active = shadow_active = 0
        for cor in corridors:
            p = primary_stats.get(cor, {})
            s = shadow_stats.get(cor, {})
            primary_active += int(p.get("active_count", 0))
            shadow_active += int(s.get("active_count", 0))
            rank_drift = abs(
                float(p.get("mean_resistance_kpa", 0.0)) - float(s.get("mean_resistance_kpa", 0.0))
            )
            var_drift = abs(float(p.get("variance_kpa2", 0.0)) - float(s.get("variance_kpa2", 0.0)))
            priority_drift = abs(
                float(p.get("weighted_priority", 0.0)) - float(s.get("weighted_priority", 0.0))
            )
            p_grads = p.get("mean_gradient", [0.0, 0.0, 0.0, 0.0])
            s_grads = s.get("mean_gradient", [0.0, 0.0, 0.0, 0.0])
            weight_drift = max(
                abs(float(a) - float(b)) for a, b in zip(p_grads, s_grads, strict=False)
            )
            drifts[cor] = {
                "rank_mean_drift": rank_drift,
                "variance_drift": var_drift,
                "weight_drift": weight_drift,
                "priority_drift": priority_drift,
            }
            max_rank = max(max_rank, rank_drift, var_drift)
            max_weight = max(max_weight, weight_drift)
            max_priority = max(max_priority, priority_drift)

        return ShadowEvaluation(
            shadow_epoch_id=shadow_epoch_id,
            primary_epoch_id=primary_epoch_id,
            shadow_active_samples=shadow_active,
            primary_active_samples=primary_active,
            shadow_quarantined=int(shadow_quarantined),
            primary_quarantined=int(primary_quarantined),
            max_rank_drift=max_rank,
            max_weight_drift=max_weight,
            max_priority_drift=max_priority,
            corridor_drifts=drifts,
        )

    def _quarantine_delta_ratio(self, evaluation: ShadowEvaluation) -> float:
        base = max(1, evaluation.primary_active_samples + evaluation.primary_quarantined)
        return abs(evaluation.shadow_quarantined - evaluation.primary_quarantined) / float(base)

    def arbitrate(
        self,
        evaluation: ShadowEvaluation,
        primary_weight_drift: float = 0.0,
        primary_regression: bool = False,
        target_epoch_id: str | None = None,
    ) -> RoutingDecision:
        """Return a budget-bounded, evidence-backed routing verdict."""
        if evaluation.primary_epoch_id == evaluation.shadow_epoch_id:
            raise RoutingArbiterError("Shadow and primary epoch ids must differ for arbitration")
        for name, val in (
            ("max_rank_drift", evaluation.max_rank_drift),
            ("max_weight_drift", evaluation.max_weight_drift),
            ("max_priority_drift", evaluation.max_priority_drift),
        ):
            if not math.isfinite(val) or val < 0.0:
                raise RoutingArbiterError(f"{name} must be a finite non-negative number")
        primary_weight_drift = _finite(primary_weight_drift)

        started = time.perf_counter()
        owner_started = not tracemalloc.is_tracing()
        if owner_started:
            tracemalloc.start()
        before_snapshot = tracemalloc.take_snapshot()
        try:
            quarantine_ratio = self._quarantine_delta_ratio(evaluation)
            budget = self._budget
            reasons: list[str] = []

            under_sample = evaluation.shadow_active_samples < budget.min_shadow_samples
            rank_breach = evaluation.max_rank_drift > budget.max_rank_drift
            weight_breach = max(evaluation.max_weight_drift, primary_weight_drift) > budget.max_weight_drift
            priority_breach = evaluation.max_priority_drift > budget.max_priority_drift
            quarantine_breach = quarantine_ratio > budget.max_quarantine_delta_ratio

            if primary_regression:
                verdict = VERDICT_ROLLBACK
                target = target_epoch_id or evaluation.primary_epoch_id
                reasons.append("primary_epoch_regression_reported")
            elif under_sample or rank_breach or weight_breach or priority_breach or quarantine_breach:
                verdict = VERDICT_HOLD
                target = evaluation.primary_epoch_id
                if under_sample:
                    reasons.append(
                        f"insufficient_shadow_samples:{evaluation.shadow_active_samples}"
                        f"<{budget.min_shadow_samples}"
                    )
                if rank_breach:
                    reasons.append(f"rank_drift_breach:{evaluation.max_rank_drift:.6g}>{budget.max_rank_drift}")
                if weight_breach:
                    reasons.append(
                        f"weight_drift_breach:{max(evaluation.max_weight_drift, primary_weight_drift):.6g}"
                        f">{budget.max_weight_drift}"
                    )
                if priority_breach:
                    reasons.append(
                        f"priority_drift_breach:{evaluation.max_priority_drift:.6g}>{budget.max_priority_drift}"
                    )
                if quarantine_breach:
                    reasons.append(
                        f"quarantine_delta_breach:{quarantine_ratio:.6g}>{budget.max_quarantine_delta_ratio}"
                    )
            else:
                verdict = VERDICT_PROMOTE
                target = target_epoch_id or evaluation.shadow_epoch_id
                reasons.append("all_drift_metrics_within_budget")

            metrics = {
                "max_rank_drift": round(evaluation.max_rank_drift, 12),
                "max_weight_drift": round(evaluation.max_weight_drift, 12),
                "primary_weight_drift": round(primary_weight_drift, 12),
                "max_priority_drift": round(evaluation.max_priority_drift, 12),
                "quarantine_delta_ratio": round(quarantine_ratio, 12),
                "shadow_active_samples": evaluation.shadow_active_samples,
                "shadow_quarantined": evaluation.shadow_quarantined,
                "primary_quarantined": evaluation.primary_quarantined,
                "primary_regression": bool(primary_regression),
            }
            after_snapshot = tracemalloc.take_snapshot()
            peak_bytes = self._snapshot_delta_bytes(before_snapshot, after_snapshot)
        finally:
            if owner_started:
                tracemalloc.stop()
        latency_ms = (time.perf_counter() - started) * 1000.0

        within_budget = (
            latency_ms <= budget.max_decision_latency_ms
            and peak_bytes <= budget.max_overhead_bytes
        )
        if not within_budget:
            reasons.insert(0, "arbitration_overhead_budget_breached")
            # An over-budget decision cannot be trusted to act on: force hold.
            verdict = VERDICT_HOLD
            target = evaluation.primary_epoch_id

        if verdict not in VALID_VERDICTS:
            raise RoutingArbiterError(f"Illegal routing verdict: {verdict}")
        return RoutingDecision(
            verdict=verdict,
            target_epoch_id=str(target),
            primary_epoch_id=evaluation.primary_epoch_id,
            within_budget=within_budget,
            reasons=tuple(reasons),
            metrics=metrics,
            observed_latency_ms=latency_ms,
            observed_overhead_bytes=int(peak_bytes),
            budget=budget.to_dict(),
        )

    def arbitrate_from_metrics(
        self,
        shadow_epoch_id: str,
        primary_epoch_id: str,
        primary_stats: Mapping[str, Mapping[str, Any]],
        shadow_stats: Mapping[str, Mapping[str, Any]],
        primary_quarantined: int,
        shadow_quarantined: int,
        primary_weight_drift: float = 0.0,
        primary_regression: bool = False,
        target_epoch_id: str | None = None,
    ) -> RoutingDecision:
        """Convenience one-shot evaluation + arbitration used by the HTTP/CLI layer."""
        evaluation = self.evaluate_shadow(
            shadow_epoch_id=shadow_epoch_id,
            primary_epoch_id=primary_epoch_id,
            primary_stats=primary_stats,
            shadow_stats=shadow_stats,
            primary_quarantined=primary_quarantined,
            shadow_quarantined=shadow_quarantined,
        )
        return self.arbitrate(
            evaluation,
            primary_weight_drift=primary_weight_drift,
            primary_regression=primary_regression,
            target_epoch_id=target_epoch_id,
        )

    def compare_weight_vectors(
        self, primary: Sequence[float], candidate: Sequence[float]
    ) -> float:
        """Maximum absolute component drift between two 4-D ranking weight vectors."""
        if len(primary) != len(candidate):
            raise RoutingArbiterError("Weight vectors must share the same dimensionality")
        return max(abs(_finite(a) - _finite(b)) for a, b in zip(primary, candidate))
