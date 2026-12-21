"""Cross-platform generator for focused S1 baseline route files."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import subprocess
import sys

import sumolib
import yaml


ROOT = Path(__file__).resolve().parents[1]
NETWORK_CONFIG = ROOT / "config" / "network.yaml"
SIMULATION_CONFIG = ROOT / "config" / "simulation.yaml"
FOCUS_SCRIPT = ROOT / "scripts" / "generate_s1_focus_weights.py"
DEMAND_DIR = ROOT / "simulation" / "demand"
WORK_DIR = ROOT / "results" / "s1"


def locate_random_trips() -> Path:
    """Locate SUMO randomTrips.py from SUMO_HOME or installed sumolib package."""
    candidates: list[Path] = []
    sumo_home = os.environ.get("SUMO_HOME")
    if sumo_home:
        candidates.append(Path(sumo_home) / "tools" / "randomTrips.py")
    candidates.append(Path(sumolib.__file__).resolve().parents[1] / "tools" / "randomTrips.py")
    try:
        import sumo  # type: ignore

        candidates.append(Path(sumo.__file__).resolve().parent / "tools" / "randomTrips.py")
    except ImportError:
        pass
    for path in candidates:
        if path.is_file():
            return path
    raise FileNotFoundError("Could not find SUMO tools/randomTrips.py; set SUMO_HOME or install eclipse-sumo.")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seeds", nargs="+", type=int)
    parser.add_argument("--radius-m", type=float, default=250.0)
    args = parser.parse_args()

    network_cfg = yaml.safe_load(NETWORK_CONFIG.read_text(encoding="utf-8-sig"))
    sim_cfg = yaml.safe_load(SIMULATION_CONFIG.read_text(encoding="utf-8-sig"))["simulation"]
    net_path = ROOT / network_cfg["network_file"]
    seeds = args.seeds or [int(s) for s in sim_cfg["seeds"]]
    duration = int(sim_cfg["duration_seconds"])
    random_trips = locate_random_trips()

    DEMAND_DIR.mkdir(parents=True, exist_ok=True)
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    focus_prefix = WORK_DIR / "s1_focus"

    subprocess.run(
        [
            sys.executable,
            str(FOCUS_SCRIPT),
            "--network",
            str(net_path),
            "--network-config",
            str(NETWORK_CONFIG),
            "--output-prefix",
            str(focus_prefix),
            "--radius-m",
            str(args.radius_m),
        ],
        check=True,
    )

    via_types = (
        "highway.motorway,highway.motorway_link,highway.trunk_link,"
        "highway.primary_link,highway.secondary_link,highway.tertiary_link"
    )
    for seed in seeds:
        trips_out = WORK_DIR / f"s1_seed{seed}.trips.xml"
        route_out = DEMAND_DIR / f"s1_seed{seed}.rou.xml"
        print(f"Generating focused S1 seed {seed} -> {route_out.relative_to(ROOT)}", flush=True)
        subprocess.run(
            [
                sys.executable,
                str(random_trips),
                "-n",
                str(net_path),
                "--weights-prefix",
                str(focus_prefix),
                "--fringe-factor",
                "5",
                "--insertion-density",
                "12",
                "-o",
                str(trips_out),
                "-r",
                str(route_out),
                "-b",
                str(int(sim_cfg["begin_seconds"])),
                "-e",
                str(duration),
                "--trip-attributes",
                'departLane="best"',
                "--fringe-start-attributes",
                'departSpeed="max"',
                "--validate",
                "--remove-loops",
                "--via-edge-types",
                via_types,
                "--vehicle-class",
                "passenger",
                "--vclass",
                "passenger",
                "--prefix",
                "veh",
                "--min-distance",
                "300",
                "--min-distance.fringe",
                "10",
                "--allow-fringe.min-length",
                "1000",
                "--lanes",
                "--seed",
                str(seed),
            ],
            check=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
