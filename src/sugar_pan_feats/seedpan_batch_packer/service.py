from __future__ import annotations

import math
from typing import Any

from sugar_pan_feats.supersat_welford_stat.contracts import FeatureNormStats

from .contracts import (
    ACTION_CLASSES,
    DEFAULT_PACK_CHANNELS,
    EMPTY_SEQUENCE,
    OOD_ACCEPTED,
    OOD_REJECTED,
    PAD_VALUE,
    BatchInferenceReport,
    HelmholtzCalibrationConfig,
    PackedPanBatch,
    PanSeedPrediction,
    PanSequenceSample,
)


class SeedpanBatchPackerService:
    """Batch-invariant sequence packer with temperature-calibrated softmax and Helmholtz OOD gate."""

    def __init__(
        self,
        locked_stats: dict[str, FeatureNormStats] | None = None,
        calibration: HelmholtzCalibrationConfig | None = None,
        feature_names: tuple[str, ...] = DEFAULT_PACK_CHANNELS,
    ) -> None:
        self.feature_names = feature_names
        self.locked_stats = dict(locked_stats or {})
        self.calibration = calibration or HelmholtzCalibrationConfig()
        if self.calibration.temperature <= 0.0:
            raise ValueError("Calibration temperature must be strictly positive")
        self._rebuild_kernel_ctx()

    def update_calibration(self, calibration: HelmholtzCalibrationConfig) -> None:
        if calibration.temperature <= 0.0:
            raise ValueError("Calibration temperature must be strictly positive")
        self.calibration = calibration

    def update_locked_stats(self, stats_map: dict[str, FeatureNormStats]) -> None:
        self.locked_stats = dict(stats_map)
        self._rebuild_kernel_ctx()

    def _rebuild_kernel_ctx(self) -> None:
        """Precompute channel-aligned arrays so the hot scoring loop avoids
        per-row dict lookups, stat-map gets and index-map rebuilds."""
        self._feature_index: dict[str, int] = {fn: i for i, fn in enumerate(self.feature_names)}
        means: list[float] = []
        stds: list[float] = []
        constants: list[bool] = []
        for fn in self.feature_names:
            stat = self.locked_stats.get(fn)
            if stat is None or stat.is_constant:
                means.append(0.0)
                stds.append(1.0)
                constants.append(True)
            else:
                means.append(float(stat.mean))
                stds.append(float(stat.std))
                constants.append(False)
        self._stat_mean = tuple(means)
        self._stat_std = tuple(stds)
        self._stat_constant = tuple(constants)
        self._ch_brix = self._feature_index.get("massecuite_brix_bx")
        self._ch_vac = self._feature_index.get("vacuum_kpa")
        self._ch_cond = self._feature_index.get("conductivity_ms_cm")
        self._ch_sup = self._feature_index.get("supersat_ratio")
        self._ch_load = self._feature_index.get("agitator_load_ratio")

    @staticmethod
    def _coerce_sample(raw: PanSequenceSample | dict[str, Any], index: int) -> PanSequenceSample:
        if isinstance(raw, PanSequenceSample):
            return raw
        steps_raw = raw.get("steps", [])
        steps = tuple({str(k): float(v) for k, v in step.items() if v is not None} for step in steps_raw)
        return PanSequenceSample(
            sample_id=str(raw.get("sample_id", f"sample_{index}")),
            pan_id=str(raw.get("pan_id", "PAN-UNKNOWN")),
            steps=steps,
        )

    def pack_batch(
        self,
        samples: list[PanSequenceSample | dict[str, Any]],
        pad_to: int | None = None,
    ) -> PackedPanBatch:
        if not samples:
            return PackedPanBatch(
                batch_size=0,
                max_seq_len=0,
                feature_names=self.feature_names,
                sample_ids=(),
                tensor=[],
                valid_mask=[],
                valid_lengths=(),
            )
        coerced = [self._coerce_sample(s, idx) for idx, s in enumerate(samples)]
        max_len = max([1] + [len(s.steps) for s in coerced])
        if pad_to is not None and pad_to > max_len:
            max_len = int(pad_to)

        dim = len(self.feature_names)
        tensor: list[list[list[float]]] = []
        valid_mask: list[list[int]] = []
        valid_lengths: list[int] = []
        sample_ids: list[str] = []

        for sample in coerced:
            sample_ids.append(sample.sample_id)
            seq_rows: list[list[float]] = []
            mask_row: list[int] = []
            for t in range(max_len):
                if t < len(sample.steps):
                    step_dict = sample.steps[t]
                    row_vec = [float(step_dict.get(fn, PAD_VALUE)) for fn in self.feature_names]
                    seq_rows.append(row_vec)
                    mask_row.append(1)
                else:
                    seq_rows.append([PAD_VALUE] * dim)
                    mask_row.append(0)
            tensor.append(seq_rows)
            valid_mask.append(mask_row)
            valid_lengths.append(len(sample.steps))

        return PackedPanBatch(
            batch_size=len(coerced),
            max_seq_len=max_len,
            feature_names=self.feature_names,
            sample_ids=tuple(sample_ids),
            tensor=tensor,
            valid_mask=valid_mask,
            valid_lengths=tuple(valid_lengths),
        )

    @staticmethod
    def stable_softmax(logits: tuple[float, ...], temperature: float = 1.0) -> tuple[float, ...]:
        scaled = [z / temperature for z in logits]
        max_val = max(scaled)
        exps = [math.exp(v - max_val) for v in scaled]
        denom = sum(exps)
        if denom <= 0.0 or not math.isfinite(denom):
            uniform = 1.0 / len(logits)
            return tuple(uniform for _ in logits)
        return tuple(e / denom for e in exps)

    @staticmethod
    def helmholtz_free_energy(logits: tuple[float, ...], temperature: float = 1.0) -> float:
        scaled = [z / temperature for z in logits]
        max_val = max(scaled)
        lse = max_val + math.log(sum(math.exp(v - max_val) for v in scaled))
        return -temperature * lse

    def _standardize_step(self, step_vec: list[float]) -> tuple[list[float], float]:
        z_vec: list[float] = []
        sq_sum = 0.0
        for idx, fn in enumerate(self.feature_names):
            raw_x = step_vec[idx]
            stat = self.locked_stats.get(fn)
            if stat is None or stat.is_constant:
                z = 0.0
            else:
                z = (raw_x - stat.mean) / stat.std
            z_vec.append(z)
            sq_sum += z * z
        rms_dist = math.sqrt(sq_sum / max(1, len(self.feature_names)))
        return z_vec, rms_dist

    def _standardize_row_fast(self, raw_vec: list[float] | tuple[float, ...]) -> tuple[list[float], float]:
        """Channel-array aligned twin of ``_standardize_step`` with identical
        arithmetic order (keeps the 1e-6 batch-invariance contract)."""
        z_vec: list[float] = []
        sq_sum = 0.0
        for idx in range(len(self.feature_names)):
            if self._stat_constant[idx]:
                z = 0.0
            else:
                z = (raw_vec[idx] - self._stat_mean[idx]) / self._stat_std[idx]
            z_vec.append(z)
            sq_sum += z * z
        return z_vec, math.sqrt(sq_sum / max(1, len(self.feature_names)))

    def _score_valid_rows(
        self,
        sample_id: str,
        row_vecs: list[list[float]] | tuple[tuple[float, ...], ...],
        positions: list[int] | tuple[int, ...],
    ) -> PanSeedPrediction:
        """Shared batch-invariant scoring core.

        ``row_vecs`` are the valid step rows in chronological order aligned to
        ``feature_names``; ``positions`` are their (padded) time indices used
        for the recency bias. Padding never reaches this core.
        """
        step_z_vecs: list[list[float]] = []
        step_attn_scores: list[float] = []
        step_dists: list[float] = []
        last_position = max(1, positions[-1])

        for order, (raw_vec, t) in enumerate(zip(row_vecs, positions)):
            z_vec, dist = self._standardize_row_fast(raw_vec)
            step_z_vecs.append(z_vec)
            step_dists.append(dist)
            # Attention emphasis on recency + supersaturation proximity
            recency_bias = 0.25 * (t / last_position)
            supersat_z = z_vec[self._ch_sup] if self._ch_sup is not None else 0.0
            step_attn_scores.append(recency_bias + 0.35 * supersat_z)

        attn_weights = self.stable_softmax(tuple(step_attn_scores), temperature=1.0)
        dim = len(self.feature_names)
        pooled = [0.0] * dim
        for w, z_vec in zip(attn_weights, step_z_vecs):
            for d in range(dim):
                pooled[d] += w * z_vec[d]

        # Extract physical z-coordinates for interpretable seeding decision logits
        z_brix = pooled[self._ch_brix] if self._ch_brix is not None else 0.0
        z_vac = pooled[self._ch_vac] if self._ch_vac is not None else 0.0
        z_cond = pooled[self._ch_cond] if self._ch_cond is not None else 0.0
        z_sup = pooled[self._ch_sup] if self._ch_sup is not None else 0.0
        z_load = pooled[self._ch_load] if self._ch_load is not None else 0.0

        # Physical supersaturation target zone in z-space: ~[0.0, 1.0] around 1.18..1.25
        # Penalize out-of-manifold distance inside logit amplitude so OOD inputs raise Helmholtz free energy
        mean_dist = sum(w * d for w, d in zip(attn_weights, step_dists))
        in_dist_attenuation = math.exp(-0.22 * max(0.0, mean_dist - 1.5))

        logit_hold = (1.6 - 1.9 * z_sup - 0.6 * z_brix + 0.3 * z_cond) * in_dist_attenuation
        logit_seed = (2.35 - 1.45 * abs(z_sup - 0.35) + 0.45 * z_load + 0.25 * z_vac) * in_dist_attenuation
        logit_dilute = (-1.1 + 2.1 * z_sup + 0.55 * z_brix - 0.35 * z_cond) * in_dist_attenuation

        logits = (round(logit_hold, 8), round(logit_seed, 8), round(logit_dilute, 8))
        temp = self.calibration.temperature
        probs = self.stable_softmax(logits, temperature=temp)
        energy = self.helmholtz_free_energy(logits, temperature=temp)

        is_ood = (
            energy > self.calibration.ood_energy_threshold
            or mean_dist > self.calibration.ood_distance_threshold
        )
        best_idx = max(range(len(ACTION_CLASSES)), key=lambda i: probs[i])
        status = OOD_REJECTED if is_ood else OOD_ACCEPTED
        recommended = "REJECT_OOD_MANUAL_CHECK" if is_ood else ACTION_CLASSES[best_idx]

        return PanSeedPrediction(
            sample_id=sample_id,
            recommended_action=recommended,
            calibrated_probs={
                ACTION_CLASSES[i]: round(probs[i], 8) for i in range(len(ACTION_CLASSES))
            },
            raw_logits=logits,
            helmholtz_energy=round(energy, 8),
            standardized_distance=round(mean_dist, 8),
            is_ood=is_ood,
            status_code=status,
            valid_steps_used=len(row_vecs),
        )

    def _empty_prediction(self, sample_id: str) -> PanSeedPrediction:
        return PanSeedPrediction(
            sample_id=sample_id,
            recommended_action=ACTION_CLASSES[0],
            calibrated_probs={cls_name: round(1.0 / len(ACTION_CLASSES), 6) for cls_name in ACTION_CLASSES},
            raw_logits=(0.0, 0.0, 0.0),
            helmholtz_energy=0.0,
            standardized_distance=0.0,
            is_ood=True,
            status_code=EMPTY_SEQUENCE,
            valid_steps_used=0,
        )

    def _score_single_row(
        self,
        sample_id: str,
        seq_matrix: list[list[float]],
        mask_row: list[int],
    ) -> PanSeedPrediction:
        valid_indices = [t for t, m in enumerate(mask_row) if m == 1]
        if not valid_indices:
            return self._empty_prediction(sample_id)
        row_vecs = [seq_matrix[t] for t in valid_indices]
        return self._score_valid_rows(sample_id, row_vecs, valid_indices)

    def _score_compact_sample(self, sample: PanSequenceSample) -> PanSeedPrediction:
        """Allocation-light scoring straight from coerced step dicts.

        No dense padded tensor or mask is materialized; missing channels keep
        the legacy ``PAD_VALUE`` (0.0) semantics of ``pack_batch``.
        """
        steps = sample.steps
        if not steps:
            return self._empty_prediction(sample.sample_id)
        row_vecs: list[tuple[float, ...]] = []
        for step_dict in steps:
            row_vecs.append(tuple(float(step_dict.get(fn, PAD_VALUE)) for fn in self.feature_names))
        positions = tuple(range(len(row_vecs)))
        return self._score_valid_rows(sample.sample_id, row_vecs, positions)

    def score_packed_batch(self, packed: PackedPanBatch) -> BatchInferenceReport:
        predictions: list[PanSeedPrediction] = []
        ood_count = 0
        empty_count = 0
        for b in range(packed.batch_size):
            pred = self._score_single_row(
                sample_id=packed.sample_ids[b],
                seq_matrix=packed.tensor[b],
                mask_row=packed.valid_mask[b],
            )
            if pred.status_code == EMPTY_SEQUENCE:
                empty_count += 1
            if pred.is_ood:
                ood_count += 1
            predictions.append(pred)

        return BatchInferenceReport(
            batch_size=packed.batch_size,
            max_seq_len=packed.max_seq_len,
            predictions=predictions,
            ood_rejected_count=ood_count,
            empty_sequence_count=empty_count,
        )

    def score_samples(
        self,
        samples: list[PanSequenceSample | dict[str, Any]],
        pad_to: int | None = None,
        kernel: str = "compact",
    ) -> BatchInferenceReport:
        """Score samples with batch-invariant per-sample semantics.

        ``kernel="compact"`` (default) scores coerced step rows directly without
        materializing the dense padded 3-D tensor (lower peak memory, fewer
        allocations). ``kernel="dense"`` reproduces the legacy pack -> mask ->
        score path used by the large-batch memory baseline.
        """
        if kernel == "dense":
            packed = self.pack_batch(samples, pad_to=pad_to)
            return self.score_packed_batch(packed)

        coerced = [self._coerce_sample(s, idx) for idx, s in enumerate(samples)]
        max_len = max([1] + [len(s.steps) for s in coerced])
        if pad_to is not None and pad_to > max_len:
            max_len = int(pad_to)

        predictions: list[PanSeedPrediction] = []
        ood_count = 0
        empty_count = 0
        for sample in coerced:
            pred = self._score_compact_sample(sample)
            if pred.status_code == EMPTY_SEQUENCE:
                empty_count += 1
            if pred.is_ood:
                ood_count += 1
            predictions.append(pred)

        return BatchInferenceReport(
            batch_size=len(coerced),
            max_seq_len=max_len,
            predictions=predictions,
            ood_rejected_count=ood_count,
            empty_sequence_count=empty_count,
        )

    @staticmethod
    def compute_ece(
        prob_vectors: list[dict[str, float]],
        true_labels: list[str],
        n_bins: int = 10,
    ) -> float:
        """Expected Calibration Error across confidence bins."""
        if not prob_vectors or len(prob_vectors) != len(true_labels):
            return 0.0
        bins: list[list[tuple[float, float]]] = [[] for _ in range(max(1, n_bins))]
        for probs, label in zip(prob_vectors, true_labels):
            best_cls = max(probs, key=lambda k: probs[k])
            conf = float(probs[best_cls])
            acc = 1.0 if best_cls == label else 0.0
            bin_idx = min(n_bins - 1, max(0, int(conf * n_bins)))
            bins[bin_idx].append((conf, acc))

        total = len(prob_vectors)
        ece = 0.0
        for bucket in bins:
            if not bucket:
                continue
            avg_conf = sum(c for c, _ in bucket) / len(bucket)
            avg_acc = sum(a for _, a in bucket) / len(bucket)
            ece += (len(bucket) / total) * abs(avg_acc - avg_conf)
        return round(ece, 8)
