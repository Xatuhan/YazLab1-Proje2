"""Batch experiment runner executing scenario x mode x seed matrices via simulation/runner.py."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import subprocess
import sys
import time

import yaml


ROOT = Path(__file__).resolve().parents[1]
SIMULATION_CONFIG = ROOT / "config" / "simulation.yaml"
RUNNER_SCRIPT = ROOT / "simulation" / "runner.py"
RUN_TAG_PATTERN = re.compile(r"^[A-Za-z0-9_.:-]+$")
MAX_RUN_ID_LENGTH = 64


def load_simulation_config() -> dict:
    with SIMULATION_CONFIG.open(encoding="utf-8-sig") as stream:
        return yaml.safe_load(stream)["simulation"]


def resolve_run_tag(cli_tag: str | None) -> str | None:
    """Resolve and validate --run-tag / SIM_RUN_TAG once per batch ('auto' -> single UTC timestamp)."""
    raw_tag = cli_tag if cli_tag is not None else os.getenv("SIM_RUN_TAG")
    if raw_tag is None or not raw_tag.strip():
        return None
    stripped = raw_tag.strip()
    tag = (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        if stripped.lower() == "auto"
        else stripped
    )
    if not RUN_TAG_PATTERN.fullmatch(tag):
        raise ValueError(f"Invalid run tag {tag!r}; allowed characters: A-Za-z0-9_.:-")
    return tag


def build_run_matrix(
    sim_cfg: dict,
    scenarios: list[str] | None,
    modes: list[str] | None,
    seeds: list[int] | None,
    run_tag: str | None = None,
) -> list[tuple[str, str, int, str]]:
    """Build ordered (scenario, mode, seed, run_id) tuples from config and optional filters."""
    allowed_scenarios = [str(s).upper() for s in sim_cfg["scenarios"]]
    allowed_modes = [str(m).lower() for m in sim_cfg["modes"]]
    allowed_seeds = [int(s) for s in sim_cfg["seeds"]]

    chosen_scenarios = [s.upper() for s in scenarios] if scenarios else allowed_scenarios
    chosen_modes = [m.lower() for m in modes] if modes else allowed_modes
    chosen_seeds = list(seeds) if seeds else allowed_seeds

    for s in chosen_scenarios:
        if s not in allowed_scenarios:
            raise ValueError(f"Unsupported scenario {s!r}; expected one of {allowed_scenarios}")
    for m in chosen_modes:
        if m not in allowed_modes:
            raise ValueError(f"Unsupported mode {m!r}; expected one of {allowed_modes}")
    for seed in chosen_seeds:
        if seed not in allowed_seeds:
            raise ValueError(f"Unsupported seed {seed!r}; expected one of {allowed_seeds}")

    matrix: list[tuple[str, str, int, str]] = []
    for scenario in chosen_scenarios:
        for mode in chosen_modes:
            for seed in chosen_seeds:
                base_id = f"{scenario.lower()}_{mode}_{seed}"
                run_id = f"{base_id}_{run_tag}" if run_tag else base_id
                if len(run_id) > MAX_RUN_ID_LENGTH:
                    raise ValueError(
                        f"run_id {run_id!r} exceeds {MAX_RUN_ID_LENGTH}-character ClickHouse/Grafana limit"
                    )
                matrix.append((scenario, mode, seed, run_id))
    return matrix


def outputs_ready(output_dir: Path) -> bool:
    """Return True if both tripinfo.xml and summary.xml exist and are non-empty."""
    tripinfo = output_dir / "tripinfo.xml"
    summary = output_dir / "summary.xml"
    return (
        tripinfo.is_file()
        and tripinfo.stat().st_size > 0
        and summary.is_file()
        and summary.stat().st_size > 0
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenarios", nargs="+", help="Subset of scenarios from config/simulation.yaml")
    parser.add_argument("--modes", nargs="+", help="Subset of modes from config/simulation.yaml")
    parser.add_argument("--seeds", nargs="+", type=int, help="Subset of seeds from config/simulation.yaml")
    parser.add_argument("--speed-factor", type=float, help="Optional speed_factor override passed to runner.py")
    parser.add_argument("--no-kafka", action="store_true", help="Pass --no-kafka to runner.py")
    parser.add_argument("--skip-existing", action="store_true", help="Skip runs with existing non-empty outputs")
    parser.add_argument("--pause-seconds", type=float, default=0.0, help="Optional pause between runs")
    parser.add_argument("--log-interval", type=int, default=300, help="Forward --log-interval to runner.py")
    parser.add_argument("--run-tag", help="Forward --run-tag (e.g. 'auto') to runner.py")
    parser.add_argument("--dry-run", action="store_true", help="Print run matrix without executing SUMO")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    sim_cfg = load_simulation_config()
    results_root = ROOT / sim_cfg["results_dir"]
    run_tag = resolve_run_tag(args.run_tag)
    matrix = build_run_matrix(
        sim_cfg,
        args.scenarios,
        args.modes,
        args.seeds,
        run_tag=run_tag,
    )

    print(f"Experiment matrix: {len(matrix)} run(s)", flush=True)
    for idx, (scenario, mode, seed, run_id) in enumerate(matrix, start=1):
        print(f"  [{idx}/{len(matrix)}] {run_id} (scenario={scenario}, mode={mode}, seed={seed})", flush=True)

    if args.dry_run:
        return 0

    batch_start = time.monotonic()
    completed = 0
    skipped = 0
    for idx, (scenario, mode, seed, run_id) in enumerate(matrix, start=1):
        out_dir = results_root / run_id
        if args.skip_existing and outputs_ready(out_dir):
            print(f"[{idx}/{len(matrix)}] SKIP {run_id} (existing outputs in {out_dir})", flush=True)
            skipped += 1
            continue

        cmd = [
            sys.executable,
            "-u",
            str(RUNNER_SCRIPT),
            "--scenario",
            scenario,
            "--seed",
            str(seed),
            "--mode",
            mode,
            "--log-interval",
            str(args.log_interval),
        ]
        if args.speed_factor is not None:
            cmd.extend(["--speed-factor", str(args.speed_factor)])
        elif os.getenv("SIM_SPEED_FACTOR") is not None:
            cmd.extend(["--speed-factor", os.environ["SIM_SPEED_FACTOR"]])
        if args.no_kafka:
            cmd.append("--no-kafka")
        if run_tag:
            cmd.extend(["--run-tag", run_tag])

        print(f"\n[{idx}/{len(matrix)}] START {run_id}", flush=True)
        run_start = time.monotonic()
        subprocess.run(cmd, cwd=str(ROOT), check=True)
        if not outputs_ready(out_dir):
            raise RuntimeError(f"{run_id} finished without non-empty tripinfo.xml and summary.xml in {out_dir}")
        completed += 1
        print(
            f"[{idx}/{len(matrix)}] DONE {run_id} in {time.monotonic() - run_start:.2f}s",
            flush=True,
        )
        if args.pause_seconds > 0 and idx < len(matrix):
            time.sleep(args.pause_seconds)

    print(
        f"\nExperiment batch finished: completed={completed} skipped={skipped} "
        f"total={len(matrix)} wall={time.monotonic() - batch_start:.2f}s",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
