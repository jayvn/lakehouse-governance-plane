"""MLOps statistical drift detection (PSI, 2-sample KS test, null/schema drift, anomaly bursts)."""

from __future__ import annotations

from typing import Any, Literal

import numpy as np

from governance_plane.models import DriftMetricDetail, DriftReport, DriftThresholds, PurposeScope


def compute_psi(baseline: np.ndarray, current: np.ndarray, num_bins: int = 10) -> float:
    """Compute Population Stability Index (PSI) across baseline quantile edges."""
    if baseline.size < 2 or current.size < 2:
        return 0.0
    quantiles = np.linspace(0.0, 1.0, num_bins + 1)
    edges = np.quantile(baseline, quantiles)
    edges = np.unique(edges)
    if edges.size < 2:
        return 0.0
    edges[0] = -np.inf
    edges[-1] = np.inf

    base_counts, _ = np.histogram(baseline, bins=edges)
    curr_counts, _ = np.histogram(current, bins=edges)
    eps = 1e-6
    base_pct = np.clip(base_counts / max(baseline.size, 1), eps, 1.0)
    curr_pct = np.clip(curr_counts / max(current.size, 1), eps, 1.0)
    psi = float(np.sum((curr_pct - base_pct) * np.log(curr_pct / base_pct)))
    return round(max(0.0, psi), 6)


def compute_ks_2samp(baseline: np.ndarray, current: np.ndarray) -> float:
    """Compute exact 2-sample Kolmogorov-Smirnov statistic D = sup_x |F_1(x) - F_2(x)|."""
    if baseline.size == 0 or current.size == 0:
        return 0.0
    b_sorted = np.sort(baseline)
    c_sorted = np.sort(current)
    all_vals = np.concatenate([b_sorted, c_sorted])
    cdf_b = np.searchsorted(b_sorted, all_vals, side="right") / b_sorted.size
    cdf_c = np.searchsorted(c_sorted, all_vals, side="right") / c_sorted.size
    return round(float(np.max(np.abs(cdf_b - cdf_c))), 6)


class DriftDetector:
    """Monitors numeric feature distribution drift & adversarial anomaly-rate spikes between Iceberg snapshots."""

    def __init__(self, thresholds: DriftThresholds | None = None) -> None:
        self.thresholds = thresholds or DriftThresholds()

    def evaluate(
        self,
        run_id: str,
        purpose: PurposeScope,
        baseline_rows: list[dict[str, Any]],
        current_rows: list[dict[str, Any]],
        baseline_snapshot_id: int | None = None,
        current_snapshot_id: int | None = None,
        features: tuple[str, ...] = ("risk_score", "amount_chf"),
    ) -> DriftReport:
        metrics: list[DriftMetricDetail] = []
        reasons: list[str] = []
        overall: Literal["OK", "WARN", "CRITICAL"] = "OK"

        # Compute anomaly burst rate on current window
        anomalies = sum(1 for r in current_rows if bool(r.get("anomaly_flag")))
        anomaly_rate = round(anomalies / max(len(current_rows), 1), 6) if current_rows else 0.0
        if current_rows and anomaly_rate >= self.thresholds.anomaly_rate_critical:
            overall = "CRITICAL"
            reasons.append(
                f"anomaly_rate={anomaly_rate:.3f} >= critical {self.thresholds.anomaly_rate_critical:.3f}"
            )

        for feat in features:
            base_vals_raw = [r.get(feat) for r in baseline_rows]
            curr_vals_raw = [r.get(feat) for r in current_rows]
            # For agentic_rag, amount_chf is intentionally bucketed/null by policy — skip null alarm
            if purpose == PurposeScope.AGENTIC_RAG and feat == "amount_chf":
                continue

            curr_nulls = sum(1 for v in curr_vals_raw if v is None)
            null_rate = round(curr_nulls / max(len(curr_vals_raw), 1), 6) if curr_vals_raw else 0.0

            base_arr = np.array([float(v) for v in base_vals_raw if v is not None], dtype=np.float64)
            curr_arr = np.array([float(v) for v in curr_vals_raw if v is not None], dtype=np.float64)

            if base_arr.size < 2 or curr_arr.size < 2:
                psi = 0.0
                ks = 0.0
                b_mean = float(np.mean(base_arr)) if base_arr.size else 0.0
                c_mean = float(np.mean(curr_arr)) if curr_arr.size else 0.0
            else:
                psi = compute_psi(base_arr, curr_arr)
                ks = compute_ks_2samp(base_arr, curr_arr)
                b_mean = float(np.mean(base_arr))
                c_mean = float(np.mean(curr_arr))

            feat_status: Literal["OK", "WARN", "CRITICAL"] = "OK"
            if (
                psi >= self.thresholds.psi_critical
                or ks >= self.thresholds.ks_critical
                or null_rate > self.thresholds.null_rate_max
            ):
                feat_status = "CRITICAL"
                overall = "CRITICAL"
                reasons.append(
                    f"{feat}: psi={psi:.3f}, ks={ks:.3f}, null_rate={null_rate:.3f}"
                )
            elif psi >= self.thresholds.psi_warn:
                feat_status = "WARN"
                if overall == "OK":
                    overall = "WARN"

            metrics.append(
                DriftMetricDetail(
                    feature=feat,
                    psi=psi,
                    ks_statistic=ks,
                    baseline_mean=round(b_mean, 4),
                    current_mean=round(c_mean, 4),
                    null_rate=null_rate,
                    status=feat_status,
                )
            )

        retrain_triggered = overall == "CRITICAL"
        return DriftReport(
            run_id=run_id,
            purpose=purpose,
            baseline_snapshot_id=baseline_snapshot_id,
            current_snapshot_id=current_snapshot_id,
            baseline_count=len(baseline_rows),
            current_count=len(current_rows),
            anomaly_rate=anomaly_rate,
            metrics=metrics,
            overall_status=overall,
            retrain_triggered=retrain_triggered,
            trigger_reasons=reasons,
        )
