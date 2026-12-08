"""Measure per-junction and side-road queue/waiting values for S2 or S3."""
from __future__ import annotations

import argparse
import csv
from pathlib import Path

import traci
import yaml


ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = ROOT / "simulation" / "pendik_osm"
NETWORK_CONFIG = ROOT / "config" / "network.yaml"
SIMULATION_CONFIG = ROOT / "config" / "simulation.yaml"
SIDE_LANES = {"K1": "-213268566#1_0", "K2": "213268474#1_0"}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=("S2", "S3"), required=True)
    parser.add_argument("--seeds", nargs="+", type=int, default=[1, 2, 3])
    args = parser.parse_args()
    network = yaml.safe_load(NETWORK_CONFIG.read_text(encoding="utf-8"))
    simulation = yaml.safe_load(SIMULATION_CONFIG.read_text(encoding="utf-8"))["simulation"]
    duration_seconds = simulation["duration_seconds"]
    junction_lanes = {
        name: settings["incoming_lanes"]
        for name, settings in network["junctions"].items()
    }
    rows = []

    for seed in args.seeds:
        label = f"{args.scenario.lower()}_seed{seed}"
        config = CONFIG_DIR / f"{label}.sumocfg"
        traci.start(["sumo", "-c", str(config), "--no-step-log", "true"], label=label)
        conn = traci.getConnection(label)
        samples = {
            (junction, scope): []
            for junction, lanes in junction_lanes.items()
            for scope in ("all_incoming", "side_road")
            if scope == "all_incoming" or junction in SIDE_LANES
        }
        try:
            while conn.simulation.getTime() < duration_seconds:
                conn.simulationStep()
                for junction, lanes in junction_lanes.items():
                    scopes = [("all_incoming", lanes)]
                    if junction in SIDE_LANES:
                        scopes.append(("side_road", [SIDE_LANES[junction]]))
                    for scope, scope_lanes in scopes:
                        queue = sum(conn.lane.getLastStepHaltingNumber(lane) for lane in scope_lanes)
                        waiting = sum(
                            conn.vehicle.getWaitingTime(vehicle_id)
                            for lane in scope_lanes
                            for vehicle_id in conn.lane.getLastStepVehicleIDs(lane)
                        )
                        samples[(junction, scope)].append((queue, waiting))
        finally:
            conn.close(wait=False)

        for (junction, scope), values in samples.items():
            count = len(values)
            lanes = junction_lanes[junction] if scope == "all_incoming" else [SIDE_LANES[junction]]
            rows.append({
                "scenario": args.scenario,
                "seed": seed,
                "junction": junction,
                "scope": scope,
                "lane_ids": ";".join(lanes),
                "samples_seconds": count,
                "mean_queue_vehicles": sum(q for q, _ in values) / count if count else 0,
                "max_queue_vehicles": max((q for q, _ in values), default=0),
                "mean_waiting_seconds_sum": sum(w for _, w in values) / count if count else 0,
                "max_waiting_seconds_sum": max((w for _, w in values), default=0),
            })

    output = ROOT / "results" / args.scenario.lower() / f"{args.scenario.lower()}_queue_wait.csv"
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {output}")
    for row in rows:
        print(row)


if __name__ == "__main__":
    main()
