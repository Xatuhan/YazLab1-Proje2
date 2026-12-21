# Threshold Tuning Notes (`config/thresholds.yaml`, 2026-12-17)

## Selected settings

- **Levels (`traffic.metrics` 60-second windows, OR rule):**
  - `medium`: `avg_queue >= 0.8` or `avg_waiting >= 18.0`
  - `high`: `avg_queue >= 1.5` or `avg_waiting >= 46.0`
- **Consecutive windows & cooldown:**
  - `consecutive_high_windows: 2`
  - `min_control_interval_seconds: 180` (2 full 90-second signal cycles)
- **Hysteresis (`return_to_normal`):**
  - Return to `normal` only when **both** `avg_queue <= 0.7` and `avg_waiting <= 15.0` for `2` consecutive windows.
- **Plan selection (`anayol` vs `yanyol`):**
  - Choose `anayol` when `avg_queue >= 3.5` or at least `2` junctions in the same `run_id` are currently `high`; otherwise choose `yanyol`.

## Empirical rationale across seeds 1–3

1. **Why `consecutive_high_windows: 2` and `high = (1.5, 46.0)`:**
   - Under S1 baseline (`fixed` / `normal`), seed 1 reaches at most `(1.40, 45.0s)` at K1 and seed 3 reaches `(1.32, 43.0s)` at K1 / `(1.60, 30.2s)` at K2, while seed 2 has isolated single-window spikes up to `(2.72, 73.3s)` at K1 followed by `(1.45, 38.3s)`.
   - Requiring 2 consecutive `high` windows (`>= 1.5` or `>= 46.0s`) produced **0 plan changes** across all 3 S1 seeds (`s1_adaptive_1..3`).
   - Earlier 3-second S3 flow or single-window triggers were either too weak or sensitive to S1 spikes.
2. **S2 behavior (seeds 1–3):**
   - K1, K2, and K3 reach `avg_queue` 4.9–14.6 and `avg_waiting` 50–370.8s across consecutive windows after `t = 600s`.
   - All 3 seeds (`s2_adaptive_1..3`) switch K1–K3 to `anayol` with zero oscillation.
   - Closed-loop seed 1 check improved arrived vehicles (`280 -> 348`) and reduced mean waiting time (`101.70s -> 75.10s`).
3. **S3 behavior (seeds 1–3):**
   - Bekçi Sokak (`213268474#1_0`) is 21.89 m long, capping K2 `avg_queue` around `1.5–2.4` while `avg_waiting` rises to `48–57s`.
   - All 3 seeds (`s3_adaptive_1..3`) switch K2 to `yanyol` without oscillation; in seed 2, K1 also later reaches `(1.62, 1.52)` once K2 discharge feeds downstream traffic and switches to `anayol`.
   - Closed-loop checks improved arrived vehicles and waiting times across all 3 seeds (`seed 1: 287 -> 310, 95.21s -> 81.20s`; `seed 2: 307 -> 372, 77.85s -> 45.67s`; `seed 3: 305 -> 364, 84.83s -> 51.49s`).
