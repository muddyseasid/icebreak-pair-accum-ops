"""Unit tests for shadow-epoch trials, stale-epoch fencing, promotion, and exact rollback restore."""

from __future__ import annotations

import pathlib
import tempfile
import unittest

from icebreak_pair_accum.cargo_weight_step import VersionGuardError
from icebreak_pair_accum.convoy_order_bench import ConvoyOrderBench
from icebreak_pair_accum.polar_epoch_store import (
    DEFAULT_INITIAL_RULE,
    EpochNotFoundError,
    PolarEpochRule,
    VersionConflictError,
)
from icebreak_pair_accum.workflow import PolarConvoyWorkflow


def _shadow_rule(epoch_id: str, version: int, parent: str) -> PolarEpochRule:
    return PolarEpochRule(
        epoch_id=epoch_id,
        version=version,
        watermark_ts=DEFAULT_INITIAL_RULE.watermark_ts + 900,
        baseline_resistance_kpa=DEFAULT_INITIAL_RULE.baseline_resistance_kpa,
        max_drift_kpa=320.0,
        temperature=1.05,
        learning_rate=0.05,
        max_grad_norm=1.8,
        decay_rate=0.95,
        is_active=False,
        mode="shadow",
        parent_epoch_id=parent,
    )


class TestShadowEpochWorkflow(unittest.TestCase):
    def setUp(self) -> None:
        self.bench = ConvoyOrderBench()
        self.workflow = PolarConvoyWorkflow(":memory:")
        self.rule = self.workflow.store.get_active_epoch()
        self.legs = [leg.to_dict() for leg in self.bench.generate_synthetic_legs(18, seed=11, rule=self.rule)]

    def tearDown(self) -> None:
        self.workflow.close()

    def test_shadow_trial_does_not_mutate_primary_ranking(self) -> None:
        self.workflow.submit_convoy_batch("primary-1", self.legs[:10], flush=True)
        primary_state = self.workflow.get_state()

        shadow = _shadow_rule("polar-ep-shadow-1", 2, self.rule.epoch_id)
        self.workflow.publish_epoch(shadow, expected_version=1, activate=False)
        result = self.workflow.submit_convoy_batch(
            "shadow-1", self.legs[10:], shadow_epoch_id=shadow.epoch_id
        )
        self.assertTrue(result["shadow_mode"])
        self.assertEqual(result["epoch_id"], self.rule.epoch_id)
        self.assertNotIn("checkpoint", result)

        after = self.workflow.get_state()
        self.assertEqual(after["corridor_stats"], primary_state["corridor_stats"])
        self.assertEqual(after["stepper_state"]["weights"], primary_state["stepper_state"]["weights"])
        self.assertEqual(after["stepper_state"]["step_count"], primary_state["stepper_state"]["step_count"])
        self.assertIn(shadow.epoch_id, after["shadow_epochs"])

        shadow_state = self.workflow.get_shadow_state(shadow.epoch_id)
        self.assertEqual(shadow_state["shadow_epoch"]["mode"], "shadow")
        self.assertEqual(shadow_state["shadow_counters"]["batches"], 1)
        self.assertGreater(shadow_state["shadow_counters"]["active"], 0)

    def test_shadow_requires_known_distinct_epoch(self) -> None:
        with self.assertRaises(EpochNotFoundError):
            self.workflow.submit_convoy_batch(
                "bad-shadow", self.legs[:2], shadow_epoch_id="missing-epoch"
            )
        with self.assertRaises(Exception):
            self.workflow.submit_convoy_batch(
                "self-shadow", self.legs[:2], shadow_epoch_id=self.rule.epoch_id
            )

    def test_stale_epoch_request_is_rejected_before_mutation(self) -> None:
        before = self.workflow.get_state()
        with self.assertRaises(VersionGuardError):
            self.workflow.submit_convoy_batch(
                "stale", self.legs[:2], expected_epoch_id="polar-ep-retired"
            )
        self.assertEqual(self.workflow.get_state(), before)

    def test_promote_shadow_uses_optimistic_lock_and_activates_primary(self) -> None:
        shadow = _shadow_rule("polar-ep-shadow-2", 2, self.rule.epoch_id)
        self.workflow.publish_epoch(shadow, expected_version=1, activate=False)
        self.workflow.submit_convoy_batch(
            "shadow-promote", self.legs[:8], shadow_epoch_id=shadow.epoch_id
        )
        with self.assertRaises(VersionConflictError):
            self.workflow.promote_shadow_epoch(shadow.epoch_id, expected_version=99)

        promoted = self.workflow.promote_shadow_epoch(shadow.epoch_id, expected_version=2)
        self.assertEqual(promoted["epoch"]["epoch_id"], shadow.epoch_id)
        active = self.workflow.store.get_active_epoch()
        self.assertEqual(active.epoch_id, shadow.epoch_id)
        self.assertEqual(active.mode, "primary")
        self.assertEqual(active.is_active, True)
        self.assertNotIn(shadow.epoch_id, self.workflow.get_state()["shadow_epochs"])

        # Promotion is a single-winner transition: a second attempt must conflict.
        with self.assertRaises(VersionConflictError):
            self.workflow.promote_shadow_epoch(shadow.epoch_id, expected_version=2)

        # Requests pinned to the old primary epoch are now fenced.
        with self.assertRaises(VersionGuardError):
            self.workflow.submit_convoy_batch(
                "after-promote", self.legs[:2], expected_epoch_id=self.rule.epoch_id
            )

    def test_arbitration_returns_budget_bounded_verdict_with_reasons(self) -> None:
        shadow = _shadow_rule("polar-ep-shadow-3", 2, self.rule.epoch_id)
        self.workflow.publish_epoch(shadow, expected_version=1, activate=False)
        self.workflow.submit_convoy_batch(
            "shadow-arb", self.legs, shadow_epoch_id=shadow.epoch_id
        )
        payload = self.workflow.arbitrate_shadow(shadow.epoch_id)
        decision = payload["decision"]
        self.assertIn(decision["verdict"], ("promote", "hold", "rollback"))
        self.assertTrue(decision["within_budget"])
        self.assertTrue(decision["reasons"])
        self.assertLessEqual(
            decision["observed_latency_ms"], decision["budget"]["max_decision_latency_ms"]
        )
        self.assertLessEqual(
            decision["observed_overhead_bytes"], decision["budget"]["max_overhead_bytes"]
        )

    def test_arbitration_without_trial_data_is_rejected(self) -> None:
        shadow = _shadow_rule("polar-ep-shadow-4", 2, self.rule.epoch_id)
        self.workflow.publish_epoch(shadow, expected_version=1, activate=False)
        with self.assertRaises(ValueError):
            self.workflow.arbitrate_shadow(shadow.epoch_id)

    def test_rollback_restores_exact_corridor_accumulator_and_weights(self) -> None:
        self.workflow.submit_convoy_batch("v1-a", self.legs[:9], flush=True)
        self.workflow.submit_convoy_batch("v1-b", self.legs[9:], flush=True)
        expected = self.workflow.get_state()

        v2 = PolarEpochRule(
            epoch_id="polar-ep-002", version=2, watermark_ts=self.rule.watermark_ts + 1500,
            baseline_resistance_kpa=self.rule.baseline_resistance_kpa, max_drift_kpa=360.0,
            temperature=1.1, learning_rate=0.05, max_grad_norm=2.0, decay_rate=0.95,
            parent_epoch_id=self.rule.epoch_id,
        )
        self.workflow.publish_epoch(v2, expected_version=1, activate=True)
        self.workflow.submit_convoy_batch(
            "v2-batch",
            [leg.to_dict() for leg in self.bench.generate_synthetic_legs(8, seed=5, rule=v2)],
            flush=False,
        )
        result = self.workflow.rollback_epoch(self.rule.epoch_id, reason="ridge_regression")
        restored = self.workflow.get_state()

        self.assertEqual(restored["corridor_stats"], expected["corridor_stats"])
        self.assertEqual(
            restored["stepper_state"]["weights"], expected["stepper_state"]["weights"]
        )
        self.assertEqual(
            restored["stepper_state"]["step_count"], expected["stepper_state"]["step_count"]
        )
        self.assertEqual(restored["stepper_state"]["pending_active_count"], 0)
        self.assertEqual(result["restored_corridor_stats"], expected["corridor_stats"])

    def test_restart_from_file_db_rebuilds_exact_accumulator(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(pathlib.Path(tmpdir) / "polar_restart.db")
            first = PolarConvoyWorkflow(db_path)
            try:
                first.submit_convoy_batch("persist-1", self.legs[:10], flush=True)
                first.submit_convoy_batch("persist-2", self.legs[10:], flush=True)
                expected = first.get_state()
            finally:
                first.close()

            reborn = PolarConvoyWorkflow(db_path)
            try:
                reopened = reborn.get_state()
                self.assertEqual(reopened["corridor_stats"], expected["corridor_stats"])
                self.assertEqual(
                    reopened["stepper_state"]["weights"],
                    expected["stepper_state"]["weights"],
                )
                self.assertEqual(
                    reopened["stepper_state"]["step_count"],
                    expected["stepper_state"]["step_count"],
                )
            finally:
                reborn.close()


if __name__ == "__main__":
    unittest.main()
