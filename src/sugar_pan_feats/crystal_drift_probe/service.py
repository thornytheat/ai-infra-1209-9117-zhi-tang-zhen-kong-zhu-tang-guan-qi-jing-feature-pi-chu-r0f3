from __future__ import annotations

import math
from typing import Any

from .contracts import (
    BUCKET_BOTH_EMPTY,
    BUCKET_EMPTY_CUR,
    BUCKET_EMPTY_REF,
    BUCKET_VALID,
    DRIFT_MODERATE,
    DRIFT_OK,
    DRIFT_SEVERE,
    SLICE_EMPTY,
    SLICE_NO_NEGATIVES,
    SLICE_NO_POSITIVES,
    SLICE_VALID,
    BucketDriftDetail,
    ChannelDriftReport,
    DriftProbeReport,
    SliceClassificationEval,
)


class CrystalDriftProbeService:
    """Offline PSI/KS drift probe & imbalanced slice evaluator isolating empty buckets safely."""

    def __init__(
        self,
        psi_moderate_threshold: float = 0.10,
        psi_severe_threshold: float = 0.25,
        smoothing_eps: float = 1e-6,
    ) -> None:
        self.psi_moderate_threshold = float(psi_moderate_threshold)
        self.psi_severe_threshold = float(psi_severe_threshold)
        self.smoothing_eps = float(smoothing_eps)

    @staticmethod
    def _assign_bucket(value: float, bin_edges: list[float]) -> int:
        # Clamp extreme values into first or last bucket rather than dropping them silently
        num_buckets = len(bin_edges) - 1
        if value <= bin_edges[0]:
            return 0
        if value >= bin_edges[-1]:
            return num_buckets - 1
        for idx in range(num_buckets):
            if bin_edges[idx] <= value < bin_edges[idx + 1]:
                return idx
        return num_buckets - 1

    @staticmethod
    def compute_ks(reference_values: list[float], current_values: list[float]) -> tuple[float, str]:
        if not reference_values or not current_values:
            return 0.0, SLICE_EMPTY
        ref_sorted = sorted(float(v) for v in reference_values)
        cur_sorted = sorted(float(v) for v in current_values)
        n_ref = len(ref_sorted)
        n_cur = len(cur_sorted)

        i = 0
        j = 0
        max_diff = 0.0
        while i < n_ref and j < n_cur:
            if ref_sorted[i] < cur_sorted[j]:
                val = ref_sorted[i]
            elif cur_sorted[j] < ref_sorted[i]:
                val = cur_sorted[j]
            else:
                val = ref_sorted[i]
            while i < n_ref and ref_sorted[i] <= val:
                i += 1
            while j < n_cur and cur_sorted[j] <= val:
                j += 1
            cdf_ref = i / n_ref
            cdf_cur = j / n_cur
            max_diff = max(max_diff, abs(cdf_ref - cdf_cur))

        return round(max_diff, 8), SLICE_VALID

    def compute_channel_drift(
        self,
        channel: str,
        reference_raw: list[float | None],
        current_raw: list[float | None],
        bin_edges: list[float],
    ) -> ChannelDriftReport:
        if len(bin_edges) < 2 or any(bin_edges[i] >= bin_edges[i + 1] for i in range(len(bin_edges) - 1)):
            raise ValueError(f"bin_edges for '{channel}' must be strictly increasing with >=2 boundaries")

        ref_valid = [float(v) for v in reference_raw if v is not None and math.isfinite(float(v))]
        cur_valid = [float(v) for v in current_raw if v is not None and math.isfinite(float(v))]

        ref_missing = (
            (len(reference_raw) - len(ref_valid)) / len(reference_raw)
            if reference_raw
            else 0.0
        )
        cur_missing = (
            (len(current_raw) - len(cur_valid)) / len(current_raw)
            if current_raw
            else 0.0
        )

        if not ref_valid or not cur_valid:
            return ChannelDriftReport(
                channel=channel,
                ref_total=len(ref_valid),
                cur_total=len(cur_valid),
                ref_missing_rate=round(ref_missing, 6),
                cur_missing_rate=round(cur_missing, 6),
                psi=0.0,
                ks_stat=0.0,
                drift_status=SLICE_EMPTY,
                empty_bucket_indices=tuple(range(len(bin_edges) - 1)),
                buckets=[],
            )

        num_buckets = len(bin_edges) - 1
        ref_counts = [0] * num_buckets
        cur_counts = [0] * num_buckets
        for v in ref_valid:
            ref_counts[self._assign_bucket(v, bin_edges)] += 1
        for v in cur_valid:
            cur_counts[self._assign_bucket(v, bin_edges)] += 1

        psi_total = 0.0
        bucket_details: list[BucketDriftDetail] = []
        empty_indices: list[int] = []
        n_ref = len(ref_valid)
        n_cur = len(cur_valid)

        for idx in range(num_buckets):
            rc = ref_counts[idx]
            cc = cur_counts[idx]
            raw_r_share = rc / n_ref
            raw_c_share = cc / n_cur

            if rc == 0 and cc == 0:
                status = BUCKET_BOTH_EMPTY
                empty_indices.append(idx)
                contrib = 0.0
            else:
                if rc == 0:
                    status = BUCKET_EMPTY_REF
                    empty_indices.append(idx)
                elif cc == 0:
                    status = BUCKET_EMPTY_CUR
                    empty_indices.append(idx)
                else:
                    status = BUCKET_VALID
                eff_r = max(raw_r_share, self.smoothing_eps)
                eff_c = max(raw_c_share, self.smoothing_eps)
                contrib = (eff_c - eff_r) * math.log(eff_c / eff_r)
                psi_total += contrib

            bucket_details.append(
                BucketDriftDetail(
                    bucket_index=idx,
                    lower_bound=bin_edges[idx],
                    upper_bound=bin_edges[idx + 1],
                    ref_count=rc,
                    cur_count=cc,
                    ref_share=round(raw_r_share, 6),
                    cur_share=round(raw_c_share, 6),
                    psi_contribution=round(contrib, 8),
                    bucket_status=status,
                )
            )

        ks_stat, _ = self.compute_ks(ref_valid, cur_valid)
        psi_rounded = round(psi_total, 8)
        if psi_rounded >= self.psi_severe_threshold:
            drift_status = DRIFT_SEVERE
        elif psi_rounded >= self.psi_moderate_threshold:
            drift_status = DRIFT_MODERATE
        else:
            drift_status = DRIFT_OK

        return ChannelDriftReport(
            channel=channel,
            ref_total=n_ref,
            cur_total=n_cur,
            ref_missing_rate=round(ref_missing, 6),
            cur_missing_rate=round(cur_missing, 6),
            psi=psi_rounded,
            ks_stat=ks_stat,
            drift_status=drift_status,
            empty_bucket_indices=tuple(empty_indices),
            buckets=bucket_details,
        )

    @staticmethod
    def _compute_pr_auc(y_true: list[int], y_prob: list[float]) -> float | None:
        total_pos = sum(1 for y in y_true if y == 1)
        if total_pos == 0:
            return None
        ranked = sorted(zip(y_prob, y_true), key=lambda item: item[0], reverse=True)
        tp = 0
        fp = 0
        prev_recall = 0.0
        auc = 0.0
        for _, label in ranked:
            if label == 1:
                tp += 1
            else:
                fp += 1
            recall = tp / total_pos
            precision = tp / (tp + fp)
            auc += (recall - prev_recall) * precision
            prev_recall = recall
        return round(auc, 8)

    def evaluate_single_slice(
        self,
        slice_name: str,
        y_true: list[int],
        y_prob: list[float],
        threshold: float = 0.5,
    ) -> SliceClassificationEval:
        total = len(y_true)
        if total == 0:
            return SliceClassificationEval(
                slice_name=slice_name,
                total_count=0,
                positive_count=0,
                negative_count=0,
                positive_rate=0.0,
                accuracy=None,
                precision=None,
                recall=None,
                f1=None,
                pr_auc=None,
                status_code=SLICE_EMPTY,
            )

        pos_count = sum(1 for y in y_true if y == 1)
        neg_count = total - pos_count
        pos_rate = round(pos_count / total, 6)

        preds = [1 if p >= threshold else 0 for p in y_prob]
        tp = sum(1 for y, p in zip(y_true, preds) if y == 1 and p == 1)
        fp = sum(1 for y, p in zip(y_true, preds) if y == 0 and p == 1)
        tn = sum(1 for y, p in zip(y_true, preds) if y == 0 and p == 0)
        fn = sum(1 for y, p in zip(y_true, preds) if y == 1 and p == 0)
        accuracy = round((tp + tn) / total, 6)

        if pos_count == 0:
            return SliceClassificationEval(
                slice_name=slice_name,
                total_count=total,
                positive_count=0,
                negative_count=neg_count,
                positive_rate=0.0,
                accuracy=accuracy,
                precision=0.0 if fp > 0 else None,
                recall=None,
                f1=None,
                pr_auc=None,
                status_code=SLICE_NO_POSITIVES,
            )

        precision = round(tp / (tp + fp), 6) if (tp + fp) > 0 else 0.0
        recall = round(tp / (tp + fn), 6) if (tp + fn) > 0 else 0.0
        f1 = round(2 * precision * recall / (precision + recall), 6) if (precision + recall) > 0 else 0.0
        pr_auc = self._compute_pr_auc(y_true, y_prob)
        status = SLICE_NO_NEGATIVES if neg_count == 0 else SLICE_VALID

        return SliceClassificationEval(
            slice_name=slice_name,
            total_count=total,
            positive_count=pos_count,
            negative_count=neg_count,
            positive_rate=pos_rate,
            accuracy=accuracy,
            precision=precision,
            recall=recall,
            f1=f1,
            pr_auc=pr_auc,
            status_code=status,
        )

    def evaluate_slices(
        self,
        y_true: list[int],
        y_prob: list[float],
        slice_keys: list[str],
        threshold: float = 0.5,
    ) -> dict[str, SliceClassificationEval]:
        if not (len(y_true) == len(y_prob) == len(slice_keys)):
            raise ValueError("y_true, y_prob, and slice_keys must have identical length")
        grouped: dict[str, tuple[list[int], list[float]]] = {}
        for y, p, sk in zip(y_true, y_prob, slice_keys):
            bucket = grouped.setdefault(sk, ([], []))
            bucket[0].append(int(y))
            bucket[1].append(float(p))

        results: dict[str, SliceClassificationEval] = {
            "__ALL__": self.evaluate_single_slice("__ALL__", y_true, y_prob, threshold=threshold)
        }
        for sk in sorted(grouped):
            ys, ps = grouped[sk]
            results[sk] = self.evaluate_single_slice(sk, ys, ps, threshold=threshold)
        return results

    def probe_dataset(
        self,
        reference_records: list[dict[str, Any]],
        current_records: list[dict[str, Any]],
        drift_bins: dict[str, list[float]],
        slice_eval: dict[str, Any] | None = None,
    ) -> DriftProbeReport:
        channel_reports: dict[str, ChannelDriftReport] = {}
        alerts: list[str] = []

        for ch, edges in sorted(drift_bins.items()):
            ref_vals = [rec.get(ch) for rec in reference_records]
            cur_vals = [rec.get(ch) for rec in current_records]
            rep = self.compute_channel_drift(ch, ref_vals, cur_vals, edges)
            channel_reports[ch] = rep
            if rep.drift_status in (DRIFT_MODERATE, DRIFT_SEVERE):
                alerts.append(ch)

        slice_results: dict[str, SliceClassificationEval] = {}
        if slice_eval:
            slice_results = self.evaluate_slices(
                y_true=list(slice_eval.get("y_true", [])),
                y_prob=list(slice_eval.get("y_prob", [])),
                slice_keys=list(slice_eval.get("slices", [])),
                threshold=float(slice_eval.get("threshold", 0.5)),
            )

        if any(r.drift_status == DRIFT_SEVERE for r in channel_reports.values()):
            overall = DRIFT_SEVERE
        elif any(r.drift_status == DRIFT_MODERATE for r in channel_reports.values()):
            overall = DRIFT_MODERATE
        elif all(r.drift_status == SLICE_EMPTY for r in channel_reports.values()) and channel_reports:
            overall = SLICE_EMPTY
        else:
            overall = DRIFT_OK

        return DriftProbeReport(
            channel_reports=channel_reports,
            slice_evaluations=slice_results,
            overall_status=overall,
            alert_channels=tuple(alerts),
        )
