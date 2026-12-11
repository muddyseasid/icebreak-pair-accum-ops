"""Unit tests for the budget-aware routing arbiter verdicts and evidence."""

from __future__ import annotations

import math
import unittest

from icebreak_pair_accum.routing_arbiter import (
    RoutingArbiter,
    RoutingArbiterError,
    RoutingBudget,
    VERDICT_HOLD,
    VERDICT_PROMOTE,
    VERDICT_ROLLBACK,
)


def _stats(mean: float, variance: float, priority: float, grads: tuple[float, ...], active: int = 4) -> dict:
    return {
        "ross_east": {
            "active_count": active,
            "mean_resistance_kpa": mean,
            "variance_kpa2": variance,
            "weighted_priority": priority,
            "mean_gradient": list(grads),
            "quarantined_count": 0,
        }
    }


class TestRoutingArbiter(unittest.TestCase):
    def setUp(self) -> None:
        self.arbiter = RoutingArbiter(RoutingBudget(min_shadow_samples=4))

    def test_near_identical_shadow_is_promoted_within_budget(self) -> None:
        primary = _stats(1e9 + 5.0, 12.0, 0.5, (0.1, 0.1, 0.1, 0.1))
        shadow = _stats(1e9 + 5.02, 12.01, 0.505, (0.11, 0.1, 0.1, 0.1))
        decision = self.arbiter.arbitrate_from_metrics(
            shadow_epoch_id="ep-shadow", primary_epoch_id="ep-primary",
            primary_stats=primary, shadow_stats=shadow,
            primary_quarantined=0, shadow_quarantined=0,
        )
        self.assertEqual(decision.verdict, VERDICT_PROMOTE)
        self.assertEqual(decision.target_epoch_id, "ep-shadow")
        self.assertTrue(decision.within_budget)
        self.assertIn("all_drift_metrics_within_budget", decision.reasons)
        self.assertLessEqual(decision.observed_latency_ms, decision.budget["max_decision_latency_ms"])
        self.assertLessEqual(decision.observed_overhead_bytes, decision.budget["max_overhead_bytes"])

    def test_large_rank_drift_forces_hold_with_evidence(self) -> None:
        primary = _stats(1e9 + 5.0, 12.0, 0.5, (0.1, 0.1, 0.1, 0.1))
        shadow = _stats(1e9 + 9.0, 12.0, 0.5, (0.1, 0.1, 0.1, 0.1))
        decision = self.arbiter.arbitrate_from_metrics(
            shadow_epoch_id="ep-shadow", primary_epoch_id="ep-primary",
            primary_stats=primary, shadow_stats=shadow,
            primary_quarantined=0, shadow_quarantined=0,
        )
        self.assertEqual(decision.verdict, VERDICT_HOLD)
        self.assertEqual(decision.target_epoch_id, "ep-primary")
        self.assertTrue(any(r.startswith("rank_drift_breach") for r in decision.reasons))

    def test_insufficient_shadow_samples_forces_hold(self) -> None:
        primary = _stats(1e9 + 5.0, 12.0, 0.5, (0.1, 0.1, 0.1, 0.1), active=4)
        shadow = _stats(1e9 + 5.0, 12.0, 0.5, (0.1, 0.1, 0.1, 0.1), active=2)
        decision = self.arbiter.arbitrate_from_metrics(
            shadow_epoch_id="ep-shadow", primary_epoch_id="ep-primary",
            primary_stats=primary, shadow_stats=shadow,
            primary_quarantined=0, shadow_quarantined=0,
        )
        self.assertEqual(decision.verdict, VERDICT_HOLD)
        self.assertTrue(any(r.startswith("insufficient_shadow_samples") for r in decision.reasons))

    def test_quarantine_surge_forces_hold(self) -> None:
        primary = _stats(1e9 + 5.0, 12.0, 0.5, (0.1, 0.1, 0.1, 0.1), active=10)
        shadow = _stats(1e9 + 5.0, 12.0, 0.5, (0.1, 0.1, 0.1, 0.1), active=10)
        decision = self.arbiter.arbitrate_from_metrics(
            shadow_epoch_id="ep-shadow", primary_epoch_id="ep-primary",
            primary_stats=primary, shadow_stats=shadow,
            primary_quarantined=0, shadow_quarantined=3,
        )
        self.assertEqual(decision.verdict, VERDICT_HOLD)
        self.assertTrue(any(r.startswith("quarantine_delta_breach") for r in decision.reasons))

    def test_primary_regression_overrides_to_rollback(self) -> None:
        primary = _stats(1e9 + 5.0, 12.0, 0.5, (0.1, 0.1, 0.1, 0.1))
        shadow = _stats(1e9 + 5.01, 12.0, 0.5, (0.1, 0.1, 0.1, 0.1))
        decision = self.arbiter.arbitrate_from_metrics(
            shadow_epoch_id="ep-shadow", primary_epoch_id="ep-primary",
            primary_stats=primary, shadow_stats=shadow,
            primary_quarantined=0, shadow_quarantined=0,
            primary_regression=True, target_epoch_id="ep-grandparent",
        )
        self.assertEqual(decision.verdict, VERDICT_ROLLBACK)
        self.assertEqual(decision.target_epoch_id, "ep-grandparent")
        self.assertIn("primary_epoch_regression_reported", decision.reasons)

    def test_compare_weight_vectors_reports_max_component_drift(self) -> None:
        drift = self.arbiter.compare_weight_vectors((0.35, 0.30, 0.20, 0.15), (0.30, 0.30, 0.20, 0.10))
        self.assertAlmostEqual(drift, 0.05, places=12)
        with self.assertRaises(RoutingArbiterError):
            self.arbiter.compare_weight_vectors((0.35, 0.30), (0.35, 0.30, 0.20))

    def test_same_epoch_and_non_finite_inputs_are_rejected(self) -> None:
        stats = _stats(1e9 + 5.0, 12.0, 0.5, (0.1, 0.1, 0.1, 0.1))
        with self.assertRaises(RoutingArbiterError):
            self.arbiter.arbitrate_from_metrics(
                shadow_epoch_id="ep-x", primary_epoch_id="ep-x",
                primary_stats=stats, shadow_stats=stats,
                primary_quarantined=0, shadow_quarantined=0,
            )
        with self.assertRaises(RoutingArbiterError):
            self.arbiter.arbitrate_from_metrics(
                shadow_epoch_id="ep-s", primary_epoch_id="ep-p",
                primary_stats={}, shadow_stats={},
                primary_quarantined=0, shadow_quarantined=0,
            )

    def test_decision_serializes_all_evidence_fields(self) -> None:
        primary = _stats(1e9 + 5.0, 12.0, 0.5, (0.1, 0.1, 0.1, 0.1))
        shadow = _stats(1e9 + 5.01, 12.0, 0.5, (0.1, 0.1, 0.1, 0.1))
        payload = self.arbiter.arbitrate_from_metrics(
            shadow_epoch_id="ep-shadow", primary_epoch_id="ep-primary",
            primary_stats=primary, shadow_stats=shadow,
            primary_quarantined=0, shadow_quarantined=0,
        ).to_dict()
        for key in (
            "verdict", "target_epoch_id", "primary_epoch_id", "within_budget",
            "reasons", "metrics", "observed_latency_ms", "observed_overhead_bytes", "budget",
        ):
            self.assertIn(key, payload)
        self.assertTrue(all(math.isfinite(v) for v in payload["metrics"].values()
                            if isinstance(v, float)))


if __name__ == "__main__":
    unittest.main()
