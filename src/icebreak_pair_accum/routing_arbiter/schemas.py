"""Schemas for budget-aware rule-version routing arbitration (switch / hold / rollback)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


# Routing verdicts. ``promote`` means the shadow/candidate epoch is safe to make
# primary; ``hold`` means keep running the current primary; ``rollback`` means the
# active epoch already shows regression and must retreat to its parent version.
VERDICT_PROMOTE = "promote"
VERDICT_HOLD = "hold"
VERDICT_ROLLBACK = "rollback"

VALID_VERDICTS = frozenset({VERDICT_PROMOTE, VERDICT_HOLD, VERDICT_ROLLBACK})


class RoutingArbiterError(ValueError):
    """Raised when arbitration inputs violate the routing contract."""


@dataclass(frozen=True)
class RoutingBudget:
    """Hard latency/memory envelope the arbitration itself must stay inside."""

    max_decision_latency_ms: float = 5.0
    max_overhead_bytes: int = 256 * 1024
    min_shadow_samples: int = 8
    max_rank_drift: float = 0.15
    max_weight_drift: float = 0.35
    max_quarantine_delta_ratio: float = 0.10
    max_priority_drift: float = 0.10

    def to_dict(self) -> dict[str, Any]:
        return {
            "max_decision_latency_ms": self.max_decision_latency_ms,
            "max_overhead_bytes": self.max_overhead_bytes,
            "min_shadow_samples": self.min_shadow_samples,
            "max_rank_drift": self.max_rank_drift,
            "max_weight_drift": self.max_weight_drift,
            "max_quarantine_delta_ratio": self.max_quarantine_delta_ratio,
            "max_priority_drift": self.max_priority_drift,
        }


@dataclass(frozen=True)
class ShadowEvaluation:
    """Read-only shadow-vs-primary comparison produced by a shadow trial run."""

    shadow_epoch_id: str
    primary_epoch_id: str
    shadow_active_samples: int
    primary_active_samples: int
    shadow_quarantined: int
    primary_quarantined: int
    # Per-corridor ranking/stat deltas derived from the same candidate batch.
    max_rank_drift: float
    max_weight_drift: float
    max_priority_drift: float
    corridor_drifts: dict[str, dict[str, float]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "shadow_epoch_id": self.shadow_epoch_id,
            "primary_epoch_id": self.primary_epoch_id,
            "shadow_active_samples": self.shadow_active_samples,
            "primary_active_samples": self.primary_active_samples,
            "shadow_quarantined": self.shadow_quarantined,
            "primary_quarantined": self.primary_quarantined,
            "max_rank_drift": round(self.max_rank_drift, 12),
            "max_weight_drift": round(self.max_weight_drift, 12),
            "max_priority_drift": round(self.max_priority_drift, 12),
            "corridor_drifts": {
                cor: {k: round(v, 12) for k, v in vals.items()}
                for cor, vals in sorted(self.corridor_drifts.items())
            },
        }


@dataclass(frozen=True)
class RoutingDecision:
    """Deterministic version-switch verdict with explicit, auditable evidence."""

    verdict: str
    target_epoch_id: str
    primary_epoch_id: str
    within_budget: bool
    reasons: tuple[str, ...]
    metrics: dict[str, Any]
    observed_latency_ms: float
    observed_overhead_bytes: int
    budget: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "verdict": self.verdict,
            "target_epoch_id": self.target_epoch_id,
            "primary_epoch_id": self.primary_epoch_id,
            "within_budget": self.within_budget,
            "reasons": list(self.reasons),
            "metrics": self.metrics,
            "observed_latency_ms": round(self.observed_latency_ms, 6),
            "observed_overhead_bytes": self.observed_overhead_bytes,
            "budget": self.budget,
        }
