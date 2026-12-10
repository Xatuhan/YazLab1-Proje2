"""Step-by-step TraCI simulation runner and junction telemetry collector."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import os
from pathlib import Path
import time

from sumolib import checkBinary
import traci
import yaml


ROOT = Path(__file__).resolve().parents[1]
NETWORK_CONFIG = ROOT / "config" / "network.yaml"
SIMULATION_CONFIG = ROOT / "config" / "simulation.yaml"


@dataclass(frozen=True)
class RunSettings:
    """Resolved execution parameters for a single simulation run."""

    scenario: str
    seed: int
    mode: str
    run_id: str
    speed_factor: float
    step_length_seconds: float
    begin_seconds: int
    duration_seconds: int
    sample_interval_seconds: int
    random_seed: int
    sumocfg_path: Path
    plans_path: Path
    initial_plan_id: str
    output_dir: Path


def load_yaml(path: Path) -> dict:
    with path.open(encoding="utf-8-sig") as stream:
        return yaml.safe_load(stream)


def resolve_run_settings(
    sim_cfg: dict,
    telemetry_cfg: dict,
    args: argparse.Namespace,
) -> RunSettings:
    """Resolve scenario, seed, mode, and pacing from CLI, env, and config."""
    scenario = (
        args.scenario
        or os.getenv("SIM_SCENARIO")
        or sim_cfg["default_scenario"]
    ).upper()
    seed = int(
        args.seed
        if args.seed is not None
        else os.getenv("SIM_SEED") or sim_cfg["default_seed"]
    )
    mode = (
        args.mode
        or os.getenv("SIM_MODE")
        or sim_cfg["default_mode"]
    ).lower()
    speed_factor = float(
        args.speed_factor
        if args.speed_factor is not None
        else os.getenv("SIM_SPEED_FACTOR") or sim_cfg["speed_factor"]
    )

    allowed_scenarios = {item.upper() for item in sim_cfg["scenarios"]}
    allowed_seeds = {int(item) for item in sim_cfg["seeds"]}
    allowed_modes = {item.lower() for item in sim_cfg["modes"]}
    if scenario not in allowed_scenarios:
        raise ValueError(f"Unsupported scenario {scenario!r}; expected one of {sorted(allowed_scenarios)}")
    if seed not in allowed_seeds:
        raise ValueError(f"Unsupported seed {seed!r}; expected one of {sorted(allowed_seeds)}")
    if mode not in allowed_modes:
        raise ValueError(f"Unsupported mode {mode!r}; expected one of {sorted(allowed_modes)}")
    if speed_factor < 0:
        raise ValueError(f"speed_factor must be >= 0, got {speed_factor}")

    run_id = f"{scenario.lower()}_{mode}_{seed}"
    sumocfg_name = sim_cfg["sumocfg_pattern"].format(scenario=scenario.lower(), seed=seed)
    sumocfg_path = ROOT / sim_cfg["sumocfg_dir"] / sumocfg_name
    plans_path = ROOT / sim_cfg["plans_file"]
    output_dir = ROOT / sim_cfg["results_dir"] / run_id
    if not sumocfg_path.is_file():
        raise FileNotFoundError(f"SUMO config not found: {sumocfg_path}")
    if not plans_path.is_file():
        raise FileNotFoundError(f"Signal plans file not found: {plans_path}")

    return RunSettings(
        scenario=scenario,
        seed=seed,
        mode=mode,
        run_id=run_id,
        speed_factor=speed_factor,
        step_length_seconds=float(sim_cfg["step_length_seconds"]),
        begin_seconds=int(sim_cfg["begin_seconds"]),
        duration_seconds=int(sim_cfg["duration_seconds"]),
        sample_interval_seconds=int(telemetry_cfg["raw_sample_interval_seconds"]),
        random_seed=int(sim_cfg["random_seed"]),
        sumocfg_path=sumocfg_path,
        plans_path=plans_path,
        initial_plan_id=str(sim_cfg["initial_plan_id"]),
        output_dir=output_dir,
    )


def build_sumo_command(settings: RunSettings, gui: bool) -> list[str]:
    """Build the SUMO CLI command writing tripinfo and summary under results/<run_id>/."""
    binary = checkBinary("sumo-gui" if gui else "sumo")
    cmd = [
        binary,
        "-c",
        str(settings.sumocfg_path),
        "--additional-files",
        str(settings.plans_path),
        "--begin",
        str(settings.begin_seconds),
        "--end",
        str(settings.duration_seconds),
        "--step-length",
        str(settings.step_length_seconds),
        "--seed",
        str(settings.random_seed),
        "--tripinfo-output",
        str(settings.output_dir / "tripinfo.xml"),
        "--summary-output",
        str(settings.output_dir / "summary.xml"),
        "--statistic-output",
        str(settings.output_dir / "stats.xml"),
        "--no-step-log",
        "true",
    ]
    if gui:
        cmd.extend(["--start", "--quit-on-end"])
    return cmd


def initialize_signals(conn: traci.Connection, junctions: dict, initial_plan_id: str) -> None:
    """Ensure every configured junction starts on the reference signal plan."""
    for cfg in junctions.values():
        conn.trafficlight.setProgram(cfg["tls_id"], initial_plan_id)


def cache_lane_lengths(conn: traci.Connection, junctions: dict) -> dict[str, float]:
    """Cache static incoming lane lengths once at simulation start."""
    return {
        lane_id: conn.lane.getLength(lane_id)
        for cfg in junctions.values()
        for lane_id in cfg["incoming_lanes"]
    }


def collect_junction_sample(
    conn: traci.Connection,
    run_id: str,
    junction_id: str,
    lanes: list[str],
    lane_lengths: dict[str, float],
    sim_time: float,
    seq: int,
) -> dict:
    """Collect one raw junction telemetry record matching the A/B contract schema."""
    queue = 0
    waiting = 0.0
    vehicle_speeds: list[float] = []
    weighted_occupancy_sum = 0.0
    total_length = 0.0

    for lane_id in lanes:
        queue += int(conn.lane.getLastStepHaltingNumber(lane_id))
        lane_len = lane_lengths[lane_id]
        total_length += lane_len
        weighted_occupancy_sum += conn.lane.getLastStepOccupancy(lane_id) * lane_len

        for vehicle_id in conn.lane.getLastStepVehicleIDs(lane_id):
            waiting += conn.vehicle.getWaitingTime(vehicle_id)
            vehicle_speeds.append(conn.vehicle.getSpeed(vehicle_id))

    if vehicle_speeds:
        speed = sum(vehicle_speeds) / len(vehicle_speeds)
    else:
        speed = sum(conn.lane.getLastStepMeanSpeed(lane_id) for lane_id in lanes) / len(lanes)

    occupancy_percent = (100.0 * weighted_occupancy_sum / total_length) if total_length > 0 else 0.0
    return {
        "run_id": run_id,
        "junction_id": junction_id,
        "sim_time": round(sim_time, 3),
        "seq": seq,
        "produced_at": int(time.time() * 1000),
        "queue": queue,
        "waiting": round(waiting, 3),
        "speed": round(speed, 3),
        "occupancy": round(occupancy_percent, 3),
    }


def pace_step(step_started: float, target_wall_seconds: float) -> None:
    """Sleep remaining step budget to maintain the configured speed_factor."""
    if target_wall_seconds <= 0:
        return
    remaining = target_wall_seconds - (time.monotonic() - step_started)
    if remaining > 0:
        time.sleep(remaining)


def run_simulation(
    settings: RunSettings,
    network_cfg: dict,
    max_steps: int | None = None,
    gui: bool = False,
    log_interval: int = 300,
) -> dict[str, dict[str, float]]:
    """Run SUMO via TraCI, pace steps, and aggregate junction sample statistics."""
    settings.output_dir.mkdir(parents=True, exist_ok=True)
    junctions = network_cfg["junctions"]
    cmd = build_sumo_command(settings, gui=gui)
    target_wall_seconds = (
        settings.step_length_seconds / settings.speed_factor
        if settings.speed_factor > 0
        else 0.0
    )
    sample_steps = max(1, round(settings.sample_interval_seconds / settings.step_length_seconds))

    stats: dict[str, dict[str, float]] = {
        jid: {
            "samples": 0,
            "queue_sum": 0.0,
            "queue_max": 0.0,
            "waiting_sum": 0.0,
            "waiting_max": 0.0,
            "speed_sum": 0.0,
            "occupancy_sum": 0.0,
            "occupancy_max": 0.0,
        }
        for jid in junctions
    }

    run_started = time.monotonic()
    traci.start(cmd, label=settings.run_id)
    conn = traci.getConnection(settings.run_id)
    seq = 0
    step_count = 0
    try:
        initialize_signals(conn, junctions, settings.initial_plan_id)
        lane_lengths = cache_lane_lengths(conn, junctions)

        while conn.simulation.getTime() < settings.duration_seconds:
            if max_steps is not None and step_count >= max_steps:
                break
            step_started = time.monotonic()
            conn.simulationStep()
            step_count += 1
            sim_time = conn.simulation.getTime()

            if step_count % sample_steps == 0:
                latest_records: list[dict] = []
                for jid, j_cfg in junctions.items():
                    record = collect_junction_sample(
                        conn=conn,
                        run_id=settings.run_id,
                        junction_id=jid,
                        lanes=j_cfg["incoming_lanes"],
                        lane_lengths=lane_lengths,
                        sim_time=sim_time,
                        seq=seq,
                    )
                    seq += 1
                    latest_records.append(record)
                    s = stats[jid]
                    s["samples"] += 1
                    s["queue_sum"] += record["queue"]
                    s["queue_max"] = max(s["queue_max"], record["queue"])
                    s["waiting_sum"] += record["waiting"]
                    s["waiting_max"] = max(s["waiting_max"], record["waiting"])
                    s["speed_sum"] += record["speed"]
                    s["occupancy_sum"] += record["occupancy"]
                    s["occupancy_max"] = max(s["occupancy_max"], record["occupancy"])

                if log_interval > 0 and int(sim_time) % log_interval == 0:
                    summary = " | ".join(
                        f"{r['junction_id']}: q={r['queue']} w={r['waiting']:.1f}s "
                        f"v={r['speed']:.1f}m/s occ={r['occupancy']:.1f}%"
                        for r in latest_records
                    )
                    print(f"[{settings.run_id} t={sim_time:.0f}s] {summary}", flush=True)

            pace_step(step_started, target_wall_seconds)
    finally:
        conn.close()

    wall_elapsed = time.monotonic() - run_started
    print(
        f"Completed run_id={settings.run_id} steps={step_count} messages={seq} "
        f"wall={wall_elapsed:.2f}s outputs={settings.output_dir}",
        flush=True,
    )
    for jid, s in stats.items():
        n = s["samples"] or 1
        print(
            f"  {jid}: samples={int(s['samples'])} "
            f"avg_queue={s['queue_sum'] / n:.3f} (max={int(s['queue_max'])}) "
            f"avg_waiting={s['waiting_sum'] / n:.3f}s (max={s['waiting_max']:.1f}s) "
            f"avg_speed={s['speed_sum'] / n:.3f}m/s "
            f"avg_occ={s['occupancy_sum'] / n:.3f}% (max={s['occupancy_max']:.2f}%)",
            flush=True,
        )
    return stats


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", help="Scenario code from config/simulation.yaml (e.g. S1, S2, S3)")
    parser.add_argument("--seed", type=int, help="Scenario seed from config/simulation.yaml")
    parser.add_argument("--mode", help="Control mode from config/simulation.yaml (fixed or adaptive)")
    parser.add_argument("--speed-factor", type=float, help="Override simulation.speed_factor (0 disables sleep)")
    parser.add_argument("--max-steps", type=int, help="Optional step limit for quick smoke tests")
    parser.add_argument("--log-interval", type=int, default=300, help="Log telemetry every N sim seconds (0 disables)")
    parser.add_argument("--gui", action="store_true", help="Run with sumo-gui instead of headless sumo")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    sim_yaml = load_yaml(SIMULATION_CONFIG)
    network_cfg = load_yaml(NETWORK_CONFIG)
    settings = resolve_run_settings(
        sim_cfg=sim_yaml["simulation"],
        telemetry_cfg=sim_yaml["telemetry"],
        args=args,
    )
    run_simulation(
        settings=settings,
        network_cfg=network_cfg,
        max_steps=args.max_steps,
        gui=args.gui,
        log_interval=args.log_interval,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
