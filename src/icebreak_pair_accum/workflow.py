"""Top-level workflow orchestrating all polar convoy pairing and gradient accumulation modules."""

from __future__ import annotations

from collections import OrderedDict
import threading
from typing import Any, Sequence

from .cargo_weight_step import CargoWeightStepper, VersionGuardError, config_from_rule
from .convoy_rank_merge import ConvoyRankMerger, LegContribution, ShardAccumulator
from .floe_drift_arbiter import ArbiterConfig, FloeDriftArbiter
from .hull_escort_align import HullEscortAligner, HullNormConfig
from .packice_leg_intake import IntakeError, IntakePolicy, LegCandidate, LegIntakeFacade
from .polar_epoch_store import DEFAULT_INITIAL_RULE, PolarEpochRule, PolarEpochStore
from .routing_arbiter import RoutingArbiter, RoutingBudget


class PolarConvoyWorkflow:
    """End-to-end stateful workflow propagating active epoch rules across downstream modules."""

    def __init__(
        self,
        db_path: str = ":memory:",
        initial_rule: PolarEpochRule = DEFAULT_INITIAL_RULE,
        max_retract_cache: int = 64,
        routing_budget: RoutingBudget | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self._store = PolarEpochStore(db_path=db_path, initial_rule=initial_rule)
        self._intake = LegIntakeFacade()
        self._aligner = HullEscortAligner()
        self._arbiter = FloeDriftArbiter()
        self._merger = ConvoyRankMerger(self._arbiter)
        self._routing_arbiter = RoutingArbiter(routing_budget)
        active_rule = self._store.get_active_epoch()
        self._stepper = CargoWeightStepper(config_from_rule(active_rule))
        self._accumulator = ShardAccumulator(epoch_id=active_rule.epoch_id)
        self._max_retract_cache = max(1, int(max_retract_cache))
        self._retract_cache: OrderedDict[
            str, tuple[str, tuple[LegContribution, ...], tuple[int, int, int, int], int]
        ] = OrderedDict()
        # Read-only shadow trial state, keyed by shadow epoch id. Shadow sessions
        # never mutate primary accumulators, commit records, or checkpoints.
        self._shadow_accumulators: dict[str, ShardAccumulator] = {}
        self._shadow_counters: dict[str, dict[str, int]] = {}

        latest = self._store.get_latest_checkpoint(active_rule.epoch_id)
        if latest is not None:
            self._stepper.switch_epoch(
                active_rule, restored_weights=latest.weights, restored_step_count=latest.step_count
            )
            self._accumulator = self._restore_accumulator(latest, active_rule.epoch_id)

    @property
    def store(self) -> PolarEpochStore:
        return self._store

    @property
    def routing_arbiter(self) -> RoutingArbiter:
        return self._routing_arbiter

    def close(self) -> None:
        with self._lock:
            self._store.close()

    def _restore_accumulator(self, checkpoint: Any, expected_epoch_id: str) -> ShardAccumulator:
        """Losslessly rebuild a ShardAccumulator from a checkpoint, tolerating legacy rows."""
        exact = checkpoint.corridor_stats.get("__exact_state__") if checkpoint.corridor_stats else None
        if isinstance(exact, dict) and exact.get("epoch_id") == expected_epoch_id:
            return ShardAccumulator.from_exact_state(exact)
        # Legacy checkpoint without embedded fixed-point state: start an empty
        # accumulator rather than fabricating precision we no longer have.
        return ShardAccumulator(epoch_id=expected_epoch_id)

    def _coerce_candidates(self, raw_legs: Sequence[LegCandidate | dict[str, Any]]) -> tuple[LegCandidate, ...]:
        if not raw_legs:
            return ()
        if isinstance(raw_legs[0], LegCandidate):
            return tuple(item for item in raw_legs if isinstance(item, LegCandidate))
        return self._intake.parse_candidates(raw_legs)  # type: ignore[arg-type]

    def _cache_for_retraction(
        self, batch_key: str, epoch_id: str, contribs: tuple[LegContribution, ...], shard: ShardAccumulator
    ) -> None:
        self._retract_cache[batch_key] = (
            epoch_id,
            contribs,
            shard.total_scaled_grad_sums,
            shard.total_active,
        )
        while len(self._retract_cache) > self._max_retract_cache:
            self._retract_cache.popitem(last=False)

    def _run_pipeline(
        self,
        candidates: tuple[LegCandidate, ...],
        rule: PolarEpochRule,
        weights: tuple[float, float, float, float],
    ) -> dict[str, Any]:
        """Stateless intake -> align -> arbitrate -> reduce run reusable by primary and shadow."""
        filtered = self._intake.filter_and_order(
            candidates, IntakePolicy(rule.epoch_id, rule.watermark_ts)
        )
        alignment = self._aligner.align_batch(
            filtered, HullNormConfig(rule.epoch_id, rule.baseline_resistance_kpa)
        )
        drift = self._arbiter.arbitrate_batch(
            filtered, ArbiterConfig(rule.epoch_id, rule.max_drift_kpa, rule.temperature)
        )
        contribs = self._merger.build_contributions(
            alignment, drift, weights, rule.baseline_resistance_kpa
        )
        shard = self._merger.reduce_contributions(rule.epoch_id, contribs)
        return {
            "filtered": filtered,
            "alignment": alignment,
            "drift": drift,
            "contribs": contribs,
            "shard": shard,
        }

    def submit_convoy_batch(
        self,
        batch_key: str,
        raw_legs: Sequence[LegCandidate | dict[str, Any]],
        flush: bool = True,
        expected_epoch_id: str | None = None,
        shadow_epoch_id: str | None = None,
    ) -> dict[str, Any]:
        """Execute intake -> align -> arbitrate -> merge -> weight step -> WAL checkpoint.

        ``expected_epoch_id`` fences stale producers: a request pinned to an epoch
        that is no longer active is rejected before any state mutation.
        ``shadow_epoch_id`` routes the batch through a read-only shadow pipeline
        while the primary rule keeps publishing the official ranking.
        """
        if not isinstance(batch_key, str) or not batch_key.strip():
            raise IntakeError("batch_key must be a non-empty string")
        candidates = self._coerce_candidates(raw_legs)

        with self._lock:
            rule = self._store.get_active_epoch()
            if expected_epoch_id is not None and expected_epoch_id != rule.epoch_id:
                raise VersionGuardError(
                    f"Stale epoch request: expected {expected_epoch_id}, active {rule.epoch_id}"
                )

            if shadow_epoch_id is not None:
                return self._run_shadow_batch(batch_key, candidates, shadow_epoch_id, rule)

            if self._stepper.epoch_id != rule.epoch_id:
                self._stepper.switch_epoch(rule)
                self._accumulator = ShardAccumulator(epoch_id=rule.epoch_id)

            pipeline = self._run_pipeline(candidates, rule, self._stepper.weights)
            filtered = pipeline["filtered"]
            drift = pipeline["drift"]

            commit_rec, already_applied = self._store.record_convoy_commit(
                batch_key=batch_key, epoch_id=rule.epoch_id, active_digest=filtered.active_digest,
                active_count=filtered.summary.active_count, masked_count=filtered.summary.masked_count,
                quarantined_count=drift.quarantined_count,
                future_leaked_count=filtered.summary.future_leaked_count,
            )
            if already_applied:
                latest_ckpt = self._store.get_latest_checkpoint(rule.epoch_id)
                return {
                    "batch_key": batch_key, "epoch_id": rule.epoch_id, "idempotent_replay": True,
                    "commit": commit_rec.to_dict(), "stepper_state": self._stepper.state().to_dict(),
                    "corridor_stats": self._accumulator.to_stats_dict(),
                    "checkpoint": latest_ckpt.to_dict() if latest_ckpt else None,
                }

            shard: ShardAccumulator = pipeline["shard"]
            self._accumulator = self._merger.merge_shards((self._accumulator, shard), rule.epoch_id)
            self._stepper.accumulate_shard(shard)
            self._cache_for_retraction(batch_key, rule.epoch_id, pipeline["contribs"], shard)

            step_payload = self._stepper.flush_step().to_dict() if flush else None
            checkpoint = self._store.save_checkpoint(
                epoch_id=rule.epoch_id, step_count=self._stepper.step_count,
                weights=self._stepper.weights, corridor_stats=self._accumulator.to_stats_dict(),
                exact_accumulator_state=self._accumulator.to_exact_state(),
            )
            return {
                "batch_key": batch_key, "epoch_id": rule.epoch_id, "idempotent_replay": False,
                "active_digest": filtered.active_digest, "intake": filtered.summary.to_dict(),
                "drift": drift.to_dict(), "step": step_payload,
                "stepper_state": self._stepper.state().to_dict(),
                "corridor_stats": self._accumulator.to_stats_dict(), "checkpoint": checkpoint.to_dict(),
            }

    def _run_shadow_batch(
        self,
        batch_key: str,
        candidates: tuple[LegCandidate, ...],
        shadow_epoch_id: str,
        primary_rule: PolarEpochRule,
    ) -> dict[str, Any]:
        """Evaluate a batch under a shadow rule without touching primary ranking state."""
        if shadow_epoch_id == primary_rule.epoch_id:
            raise IntakeError("shadow_epoch_id must differ from the active primary epoch")
        shadow_rule = self._store.get_epoch(shadow_epoch_id)
        if shadow_rule.is_active and shadow_rule.mode != "shadow":
            raise IntakeError(f"Epoch {shadow_epoch_id} is already a primary epoch, not a shadow")

        shadow_ckpt = self._store.get_latest_checkpoint(shadow_rule.epoch_id)
        shadow_weights = shadow_ckpt.weights if shadow_ckpt is not None else None
        weights = shadow_weights or self._stepper.weights
        pipeline = self._run_pipeline(candidates, shadow_rule, weights)
        shard: ShardAccumulator = pipeline["shard"]
        drift = pipeline["drift"]
        filtered = pipeline["filtered"]

        existing = self._shadow_accumulators.get(shadow_rule.epoch_id)
        if existing is None:
            merged = shard
        else:
            merged = self._merger.merge_shards((existing, shard), shadow_rule.epoch_id)
        self._shadow_accumulators[shadow_rule.epoch_id] = merged
        counters = self._shadow_counters.setdefault(
            shadow_rule.epoch_id,
            {"batches": 0, "active": 0, "masked": 0, "quarantined": 0, "future_leaked": 0},
        )
        counters["batches"] += 1
        counters["active"] += filtered.summary.active_count
        counters["masked"] += filtered.summary.masked_count
        counters["quarantined"] += drift.quarantined_count
        counters["future_leaked"] += filtered.summary.future_leaked_count

        return {
            "batch_key": batch_key,
            "epoch_id": primary_rule.epoch_id,
            "shadow_epoch_id": shadow_rule.epoch_id,
            "idempotent_replay": False,
            "shadow_mode": True,
            "intake": filtered.summary.to_dict(),
            "drift": drift.to_dict(),
            "shadow_corridor_stats": merged.to_stats_dict(),
            "primary_corridor_stats": self._accumulator.to_stats_dict(),
            "shadow_counters": dict(counters),
        }

    def get_shadow_state(self, shadow_epoch_id: str) -> dict[str, Any]:
        """Return the read-only shadow trial snapshot for arbitration/auditing."""
        with self._lock:
            shadow_rule = self._store.get_epoch(shadow_epoch_id)
            accumulator = self._shadow_accumulators.get(shadow_epoch_id)
            counters = self._shadow_counters.get(shadow_epoch_id, {})
            return {
                "shadow_epoch": shadow_rule.to_dict(),
                "primary_epoch_id": self._store.get_active_epoch().epoch_id,
                "shadow_corridor_stats": accumulator.to_stats_dict() if accumulator else {},
                "shadow_counters": dict(counters),
            }

    def promote_shadow_epoch(
        self, shadow_epoch_id: str, expected_version: int, reason: str = "shadow_promotion"
    ) -> dict[str, Any]:
        """Atomically promote a validated shadow epoch to active primary.

        Stale producers racing the promotion lose the store-level optimistic
        version check and receive VersionConflictError; subsequent pinned requests
        are fenced by ``expected_epoch_id`` in submit_convoy_batch.
        """
        with self._lock:
            created = self._store.promote_shadow_epoch(
                shadow_epoch_id=shadow_epoch_id,
                expected_version=expected_version,
                reason=reason,
            )
            switch_summary = self._stepper.switch_epoch(created)
            self._accumulator = ShardAccumulator(epoch_id=created.epoch_id)
            self._shadow_accumulators.pop(shadow_epoch_id, None)
            self._shadow_counters.pop(shadow_epoch_id, None)
            self._retract_cache.clear()
            return {
                "epoch": created.to_dict(),
                "switch_summary": switch_summary.to_dict(),
            }

    def retract_batch(self, batch_key: str, reason: str = "late_shard_retraction") -> dict[str, Any]:
        """Idempotently retract a late convoy shard and restore corridor accumulator state."""
        with self._lock:
            commit_rec, already_retracted = self._store.retract_convoy_commit(
                batch_key=batch_key, reason=reason
            )
            retracted_active = 0
            if not already_retracted and batch_key in self._retract_cache:
                cached_epoch, contribs, scaled_grads, active_cnt = self._retract_cache.pop(batch_key)
                if cached_epoch == self._accumulator.epoch_id:
                    self._accumulator, delta = self._merger.retract_contributions(
                        self._accumulator, contribs
                    )
                    retracted_active = delta.retracted_active_count
                    self._stepper.retract_scaled_grads(cached_epoch, active_cnt, scaled_grads)
                    self._store.save_checkpoint(
                        cached_epoch, self._stepper.step_count, self._stepper.weights,
                        self._accumulator.to_stats_dict(),
                        exact_accumulator_state=self._accumulator.to_exact_state(),
                    )
            return {
                "batch_key": batch_key, "already_retracted": already_retracted,
                "retracted_active_count": retracted_active, "commit": commit_rec.to_dict(),
                "corridor_stats": self._accumulator.to_stats_dict(),
            }

    def publish_epoch(self, rule: PolarEpochRule, expected_version: int, activate: bool = True) -> dict[str, Any]:
        """Publish a new ice-class rule with optimistic lock and isolate pending accumulators."""
        with self._lock:
            created = self._store.publish_epoch(
                rule=rule, expected_version=expected_version, activate=activate
            )
            switch_summary = None
            if activate:
                switch_summary = self._stepper.switch_epoch(created)
                self._accumulator = ShardAccumulator(epoch_id=created.epoch_id)
                self._retract_cache.clear()
            return {"epoch": created.to_dict(), "switch_summary": switch_summary.to_dict() if switch_summary else None}

    def rollback_epoch(self, target_epoch_id: str, reason: str = "api_rollback") -> dict[str, Any]:
        """Atomically roll back active epoch and discard stale pending micro-batch gradients.

        The target epoch's ranking weights and its full fixed-point corridor
        accumulator are restored from the latest checkpoint, so scheduling can
        read the target version's corridor totals immediately after rollback.
        """
        with self._lock:
            rolled = self._store.rollback_to_epoch(target_epoch_id, reason=reason)
            target_ckpt = self._store.get_latest_checkpoint(rolled.epoch_id)
            switch_summary = self._stepper.switch_epoch(
                rolled,
                restored_weights=target_ckpt.weights if target_ckpt else None,
                restored_step_count=target_ckpt.step_count if target_ckpt else 0,
            )
            self._accumulator = (
                self._restore_accumulator(target_ckpt, rolled.epoch_id)
                if target_ckpt is not None
                else ShardAccumulator(epoch_id=rolled.epoch_id)
            )
            self._shadow_accumulators.pop(target_epoch_id, None)
            self._shadow_counters.pop(target_epoch_id, None)
            self._retract_cache.clear()
            return {
                "active_epoch": rolled.to_dict(), "switch_summary": switch_summary.to_dict(),
                "restored_checkpoint": target_ckpt.to_dict() if target_ckpt else None,
                "restored_corridor_stats": self._accumulator.to_stats_dict(),
                "stepper_state": self._stepper.state().to_dict(),
            }

    def arbitrate_shadow(self, shadow_epoch_id: str, primary_regression: bool = False) -> dict[str, Any]:
        """Arbitrate whether a shadow trial may replace the primary within latency/memory budget."""
        with self._lock:
            primary_rule = self._store.get_active_epoch()
            shadow_rule = self._store.get_epoch(shadow_epoch_id)
            shadow_acc = self._shadow_accumulators.get(shadow_epoch_id)
            if shadow_acc is None:
                raise IntakeError(
                    f"No shadow trial data for epoch {shadow_epoch_id}; submit shadow batches first"
                )
            shadow_counters = self._shadow_counters.get(shadow_epoch_id, {})
            primary_ckpt = self._store.get_latest_checkpoint(primary_rule.epoch_id)
            shadow_ckpt = self._store.get_latest_checkpoint(shadow_epoch_id)
            primary_weight_drift = self._routing_arbiter.compare_weight_vectors(
                primary_ckpt.weights if primary_ckpt else self._stepper.weights,
                shadow_ckpt.weights if shadow_ckpt else self._stepper.weights,
            )
            primary_quarantined = sum(
                int(stats.get("quarantined_count", 0))
                for stats in self._accumulator.to_stats_dict().values()
            )
            decision = self._routing_arbiter.arbitrate_from_metrics(
                shadow_epoch_id=shadow_rule.epoch_id,
                primary_epoch_id=primary_rule.epoch_id,
                primary_stats=self._accumulator.to_stats_dict(),
                shadow_stats=shadow_acc.to_stats_dict(),
                primary_quarantined=primary_quarantined,
                shadow_quarantined=int(shadow_counters.get("quarantined", 0)),
                primary_weight_drift=primary_weight_drift,
                primary_regression=primary_regression,
            )
            return {
                "decision": decision.to_dict(),
                "shadow_state": self.get_shadow_state(shadow_epoch_id),
                "primary_corridor_stats": self._accumulator.to_stats_dict(),
            }

    def get_state(self) -> dict[str, Any]:
        with self._lock:
            active = self._store.get_active_epoch()
            latest = self._store.get_latest_checkpoint(active.epoch_id)
            return {
                "active_epoch": active.to_dict(), "stepper_state": self._stepper.state().to_dict(),
                "corridor_stats": self._accumulator.to_stats_dict(),
                "shadow_epochs": sorted(self._shadow_accumulators),
                "latest_checkpoint": latest.to_dict() if latest else None,
            }

    def get_audit(self, limit: int = 25) -> dict[str, Any]:
        with self._lock:
            snap = self._store.snapshot(commit_limit=limit)
            return {
                "active_epoch": snap.active_epoch.to_dict(),
                "epochs": [e.to_dict() for e in snap.epochs],
                "recent_commits": [c.to_dict() for c in snap.recent_commits],
                "retracted_count": snap.retracted_count,
                "latest_checkpoint": snap.latest_checkpoint.to_dict() if snap.latest_checkpoint else None,
            }

    def health(self) -> dict[str, Any]:
        with self._lock:
            active = self._store.get_active_epoch()
            latest = self._store.get_latest_checkpoint()
            return {
                "status": "ok", "service": "icebreak_pair_accum",
                "active_epoch": active.epoch_id, "active_version": active.version,
                "checkpoint_digest": latest.checkpoint_digest if latest else None,
            }
