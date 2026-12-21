"""Measure contract-style queue and waiting values on K1/K2 side roads."""
from __future__ import annotations

import csv
import os
from pathlib import Path

import traci


ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = ROOT / "simulation" / "pendik_osm"
OUTPUT = ROOT / "results" / "s1" / "s1_side_road_metrics.csv"
SIDE_LANES = {"K1": ["-213268566#1_0"], "K2": ["213268474#1_0"]}


def main() -> None:
    os.environ.setdefault("SUMO_HOME", r"C:\Program Files\SUMO")
    rows = []
    for seed in (1, 2, 3):
        config = CONFIG_DIR / f"s1_seed{seed}.sumocfg"
        traci.start(["sumo", "-c", str(config), "--no-step-log", "true"], label=f"s1_seed{seed}")
        conn = traci.getConnection(f"s1_seed{seed}")
        samples = {junction: [] for junction in SIDE_LANES}
        try:
            while conn.simulation.getTime() < 1800:
                conn.simulationStep()
                for junction, lane_ids in SIDE_LANES.items():
                    queue = sum(conn.lane.getLastStepHaltingNumber(lane) for lane in lane_ids)
                    waiting = sum(
                        conn.vehicle.getWaitingTime(vehicle_id)
                        for lane in lane_ids
                        for vehicle_id in conn.lane.getLastStepVehicleIDs(lane)
                    )
                    samples[junction].append((queue, waiting))
        finally:
            conn.close(wait=False)
        for junction, values in samples.items():
            count = len(values)
            rows.append({
                "seed": seed,
                "junction": junction,
                "lane_ids": ";".join(SIDE_LANES[junction]),
                "samples_seconds": count,
                "mean_queue_vehicles": sum(q for q, _ in values) / count if count else 0,
                "max_queue_vehicles": max((q for q, _ in values), default=0),
                "mean_waiting_seconds_sum": sum(w for _, w in values) / count if count else 0,
                "max_waiting_seconds_sum": max((w for _, w in values), default=0),
            })
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {OUTPUT}")
    for row in rows:
        print(row)


if __name__ == "__main__":
    main()
