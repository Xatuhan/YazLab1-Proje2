"""Print one TraCI occupancy reading from a halted configured approach lane."""

from __future__ import annotations

import json
from pathlib import Path

import traci
import yaml
from sumolib import checkBinary


ROOT = Path(__file__).resolve().parents[1]
NETWORK_CONFIG = ROOT / "config" / "network.yaml"
SIMULATION_CONFIG = ROOT / "config" / "simulation.yaml"
SUMO_CONFIG = ROOT / "simulation" / "pendik_osm" / "osm_project.sumocfg"


def main() -> int:
    with NETWORK_CONFIG.open(encoding="utf-8-sig") as stream:
        network = yaml.safe_load(stream)
    with SIMULATION_CONFIG.open(encoding="utf-8-sig") as stream:
        settings = yaml.safe_load(stream)

    duration = settings["simulation"]["duration_seconds"]
    seed = settings["simulation"]["random_seed"]
    approaches = [
        (junction_id, lane_id)
        for junction_id, junction in network["junctions"].items()
        for lane_id in junction["incoming_lanes"]
    ]

    traci.start(
        [
            checkBinary("sumo"),
            "-c",
            str(SUMO_CONFIG),
            "--end",
            str(duration),
            "--seed",
            str(seed),
            "--no-step-log",
            "true",
        ]
    )
    try:
        while traci.simulation.getTime() < duration:
            traci.simulationStep()
            for junction_id, lane_id in approaches:
                halting = traci.lane.getLastStepHaltingNumber(lane_id)
                if halting:
                    vehicle_ids = traci.lane.getLastStepVehicleIDs(lane_id)
                    vehicle_lengths = [traci.vehicle.getLength(vehicle_id) for vehicle_id in vehicle_ids]
                    lane_length = traci.lane.getLength(lane_id)
                    reading = {
                        "junction_id": junction_id,
                        "lane_id": lane_id,
                        "sim_time": traci.simulation.getTime(),
                        "halting_vehicles": halting,
                        "occupancy_raw": traci.lane.getLastStepOccupancy(lane_id),
                        "lane_length_m": lane_length,
                        "vehicle_lengths_m": vehicle_lengths,
                        "length_ratio": sum(vehicle_lengths) / lane_length if lane_length else None,
                    }
                    print(json.dumps(reading, ensure_ascii=False))
                    return 0
        print("No halted vehicle appeared on the configured incoming lanes.")
        return 1
    finally:
        traci.close()


if __name__ == "__main__":
    raise SystemExit(main())

