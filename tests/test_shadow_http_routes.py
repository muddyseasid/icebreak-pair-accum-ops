"""Unit tests for Phase-2 HTTP routes: shadow lifecycle, arbitration, and epoch fencing."""

from __future__ import annotations

import json
import unittest

from icebreak_pair_accum.convoy_order_bench import ConvoyOrderBench
from icebreak_pair_accum.http_api import PolarApiRouter
from icebreak_pair_accum.workflow import PolarConvoyWorkflow


class TestShadowHttpRoutes(unittest.TestCase):
    def setUp(self) -> None:
        self.bench = ConvoyOrderBench()
        self.workflow = PolarConvoyWorkflow(":memory:")
        self.router = PolarApiRouter(self.workflow)
        self.rule = self.workflow.store.get_active_epoch()
        self.legs = [leg.to_dict() for leg in self.bench.generate_synthetic_legs(12, seed=8, rule=self.rule)]

    def tearDown(self) -> None:
        self.workflow.close()

    def _shadow_payload(self, epoch_id: str = "polar-ep-shadow-http") -> dict:
        return {
            "epoch_id": epoch_id,
            "expected_version": 1,
            "watermark_ts": self.rule.watermark_ts + 900,
            "baseline_resistance_kpa": self.rule.baseline_resistance_kpa,
            "max_drift_kpa": 320.0,
            "temperature": 1.05,
            "learning_rate": 0.05,
            "max_grad_norm": 1.8,
            "decay_rate": 0.95,
        }

    def test_routes_list_advertises_phase2_endpoints(self) -> None:
        status, body = self.router.dispatch("GET", "/routes")
        self.assertEqual(status, 200)
        paths = {item["path"] for item in body["routes"]}
        for path in (
            "/api/v1/polar/shadow-epochs",
            "/api/v1/polar/promote-shadow",
            "/api/v1/polar/arbitrate",
            "/api/v1/polar/shadow-state",
        ):
            self.assertIn(path, paths)

    def test_full_shadow_lifecycle_over_http(self) -> None:
        st, body = self.router.dispatch(
            "POST", "/api/v1/polar/shadow-epochs",
            json.dumps(self._shadow_payload()).encode("utf-8"),
        )
        self.assertEqual(st, 200)
        self.assertEqual(body["epoch"]["mode"], "shadow")
        self.assertFalse(body["epoch"]["is_active"])

        sub = {
            "batch_key": "http-shadow-1",
            "legs": self.legs,
            "shadow_epoch_id": "polar-ep-shadow-http",
        }
        st, body = self.router.dispatch(
            "POST", "/api/v1/polar/convoys", json.dumps(sub).encode("utf-8")
        )
        self.assertEqual(st, 200)
        self.assertTrue(body["shadow_mode"])
        self.assertEqual(body["epoch_id"], self.rule.epoch_id)

        st, body = self.router.dispatch(
            "GET", "/api/v1/polar/shadow-state?shadow_epoch_id=polar-ep-shadow-http"
        )
        self.assertEqual(st, 200)
        self.assertEqual(body["shadow_counters"]["batches"], 1)

        st, body = self.router.dispatch(
            "POST", "/api/v1/polar/arbitrate",
            json.dumps({"shadow_epoch_id": "polar-ep-shadow-http"}).encode("utf-8"),
        )
        self.assertEqual(st, 200)
        self.assertIn(body["decision"]["verdict"], ("promote", "hold"))
        self.assertTrue(body["decision"]["within_budget"])

        st, body = self.router.dispatch(
            "POST", "/api/v1/polar/promote-shadow",
            json.dumps(
                {"shadow_epoch_id": "polar-ep-shadow-http", "expected_version": 2}
            ).encode("utf-8"),
        )
        self.assertEqual(st, 200)
        self.assertTrue(body["epoch"]["is_active"])

    def test_stale_epoch_request_returns_409(self) -> None:
        payload = {
            "batch_key": "http-stale",
            "legs": self.legs[:2],
            "expected_epoch_id": "polar-ep-retired",
        }
        status, body = self.router.dispatch(
            "POST", "/api/v1/polar/convoys", json.dumps(payload).encode("utf-8")
        )
        self.assertEqual(status, 409)
        self.assertEqual(body["error"], "version_conflict")

    def test_shadow_publish_validation_and_unknown_epoch_errors(self) -> None:
        bad = dict(self._shadow_payload())
        del bad["temperature"]
        status, body = self.router.dispatch(
            "POST", "/api/v1/polar/shadow-epochs", json.dumps(bad).encode("utf-8")
        )
        self.assertEqual(status, 400)
        self.assertEqual(body["error"], "bad_request")

        status, body = self.router.dispatch(
            "POST", "/api/v1/polar/arbitrate",
            json.dumps({"shadow_epoch_id": "unknown-shadow"}).encode("utf-8"),
        )
        self.assertEqual(status, 404)
        self.assertEqual(body["error"], "epoch_not_found")


if __name__ == "__main__":
    unittest.main()
