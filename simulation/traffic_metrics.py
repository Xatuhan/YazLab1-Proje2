"""Extract per-run traffic metrics from SUMO tripinfo.xml and summary.xml into CSV."""
from __future__ import annotations

import argparse
import csv
from pathlib import Path
import xml.etree.ElementTree as ET

import yaml


ROOT = Path(__file__).resolve().parents[1]
SIMULATION_CONFIG = ROOT / "config" / "simulation.yaml"
DEFAULT_OUTPUT = ROOT / "analysis" / "data" / "traffic_metrics.csv"


def load_simulation_config() -> dict:
    with SIMULATION_CONFIG.open(encoding="utf-8-sig") as stream:
        return yaml.safe_load(stream)["simulation"]


def parse_tripinfo(path: Path) -> dict[str, float | int]:
    """Compute mean waiting time, travel time, stops, and trip speed from tripinfo.xml."""
    if not path.is_file() or path.stat().st_size == 0:
        raise FileNotFoundError(f"Missing or empty tripinfo.xml: {path}")

    root = ET.parse(path).getroot()
    trips = root.findall("tripinfo")
    if not trips:
        raise ValueError(f"No <tripinfo> entries found in {path}")

    waiting_sum = 0.0
    duration_sum = 0.0
    stops_sum = 0
    speed_sum = 0.0
    valid_speed_count = 0

    for trip in trips:
        duration = float(trip.attrib["duration"])
        route_length = float(trip.attrib["routeLength"])
        waiting_sum += float(trip.attrib["waitingTime"])
        duration_sum += duration
        stops_sum += int(float(trip.attrib["waitingCount"]))
        if duration > 0:
            speed_sum += route_length / duration
            valid_speed_count += 1

    count = len(trips)
    return {
        "tripinfo_count": count,
        "avg_waiting_time_s": round(waiting_sum / count, 3),
        "avg_travel_time_s": round(duration_sum / count, 3),
        "avg_stops": round(stops_sum / count, 3),
        "avg_speed_mps": round(speed_sum / valid_speed_count, 3) if valid_speed_count else 0.0,
    }


def parse_summary(path: Path, expected_duration_s: int, step_length_s: float) -> dict[str, float | int]:
    """Extract throughput (arrived vehicles/hour) and mean/max halting queue from summary.xml."""
    if not path.is_file() or path.stat().st_size == 0:
        raise FileNotFoundError(f"Missing or empty summary.xml: {path}")

    root = ET.parse(path).getroot()
    steps = root.findall("step")
    if not steps:
        raise ValueError(f"No <step> entries found in {path}")

    last = steps[-1]
    last_time = float(last.attrib["time"])
    # SUMO summary step times run 0.0 .. (end - step_length)
    sim_duration_s = last_time + step_length_s
    if sim_duration_s < expected_duration_s:
        raise ValueError(
            f"Incomplete summary.xml {path}: reached {sim_duration_s:.1f}s < expected {expected_duration_s}s"
        )

    halting_values = [int(step.attrib["halting"]) for step in steps]
    arrived = int(last.attrib["arrived"])
    throughput_veh_per_h = arrived * (3600.0 / sim_duration_s) if sim_duration_s > 0 else 0.0

    return {
        "sim_duration_s": round(sim_duration_s, 1),
        "loaded_vehicles": int(last.attrib["loaded"]),
        "inserted_vehicles": int(last.attrib["inserted"]),
        "arrived_vehicles": arrived,
        "running_at_end": int(last.attrib["running"]),
        "waiting_at_end": int(last.attrib["waiting"]),
        "teleports": int(last.attrib["teleports"]),
        "throughput_veh_per_h": round(throughput_veh_per_h, 3),
        "avg_queue_vehicles": round(sum(halting_values) / len(halting_values), 3),
        "max_queue_vehicles": max(halting_values),
    }


def collect_metrics(sim_cfg: dict, results_root: Path, run_tag: str | None = None) -> list[dict[str, object]]:
    """Collect one metric row for every (scenario, mode, seed) run in the 18-run matrix."""
    expected_duration_s = int(sim_cfg["duration_seconds"])
    step_length_s = float(sim_cfg["step_length_seconds"])
    rows: list[dict[str, object]] = []
    errors: list[str] = []

    for scenario in sim_cfg["scenarios"]:
        for mode in sim_cfg["modes"]:
            for seed in sim_cfg["seeds"]:
                base_id = f"{str(scenario).lower()}_{str(mode).lower()}_{int(seed)}"
                run_id = f"{base_id}_{run_tag}" if run_tag else base_id
                run_dir = results_root / run_id
                try:
                    trip_metrics = parse_tripinfo(run_dir / "tripinfo.xml")
                    summary_metrics = parse_summary(
                        run_dir / "summary.xml",
                        expected_duration_s=expected_duration_s,
                        step_length_s=step_length_s,
                    )
                except (FileNotFoundError, ValueError, ET.ParseError) as exc:
                    errors.append(f"{run_id}: {exc}")
                    continue

                rows.append(
                    {
                        "run_id": run_id,
                        "scenario": str(scenario).upper(),
                        "mode": str(mode).lower(),
                        "seed": int(seed),
                        **summary_metrics,
                        **trip_metrics,
                    }
                )

    if errors:
        raise RuntimeError("Incomplete or missing run outputs:\n  " + "\n  ".join(errors))
    return rows


def write_csv(rows: list[dict[str, object]], output_path: Path) -> None:
    if not rows:
        raise ValueError("No metric rows to write")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", type=Path, help="Override results directory from config/simulation.yaml")
    parser.add_argument("--run-tag", help="Optional suffix appended to run_id directories (e.g. b18)")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help="Output CSV path")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    sim_cfg = load_simulation_config()
    results_root = args.results_dir or (ROOT / sim_cfg["results_dir"])
    rows = collect_metrics(sim_cfg, results_root, run_tag=args.run_tag)
    write_csv(rows, args.output)
    print(f"Wrote {len(rows)} row(s) to {args.output}", flush=True)
    for row in rows:
        print(
            f"  {row['run_id']}: arrived={row['arrived_vehicles']} "
            f"throughput={row['throughput_veh_per_h']}/h "
            f"wait={row['avg_waiting_time_s']}s travel={row['avg_travel_time_s']}s "
            f"stops={row['avg_stops']} speed={row['avg_speed_mps']}m/s "
            f"queue={row['avg_queue_vehicles']} (max={row['max_queue_vehicles']}) "
            f"teleports={row['teleports']}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
