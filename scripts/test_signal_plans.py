"""Verify static signal plans and TraCI setProgram switching in SUMO/SUMO-GUI."""
from __future__ import annotations

import argparse
from pathlib import Path
import tempfile

import traci
import yaml


ROOT = Path(__file__).resolve().parents[1]
NETWORK_CONFIG = ROOT / "config" / "network.yaml"
DEFAULT_CONFIG = ROOT / "simulation" / "pendik_osm" / "s2_seed1.sumocfg"
DEFAULT_PLANS = ROOT / "simulation" / "net" / "plans.add.xml"
EXPECTED_PROGRAMS = ("normal", "anayol", "yanyol")


def load_junction_tls() -> dict[str, str]:
    network = yaml.safe_load(NETWORK_CONFIG.read_text(encoding="utf-8"))
    return {name: cfg["tls_id"] for name, cfg in network["junctions"].items()}


def active_durations(conn: traci.Connection, tls_id: str) -> list[float]:
    active_id = conn.trafficlight.getProgram(tls_id)
    for logic in conn.trafficlight.getAllProgramLogics(tls_id):
        if logic.programID == active_id:
            return [phase.duration for phase in logic.phases]
    raise RuntimeError(f"Active program {active_id!r} missing from {tls_id}")


def main() -> None:
    junction_tls = load_junction_tls()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--plans", type=Path, default=DEFAULT_PLANS)
    parser.add_argument("--junction", choices=tuple(junction_tls), default="K1")
    parser.add_argument("--plan", choices=EXPECTED_PROGRAMS, default="anayol")
    parser.add_argument("--switch-step", type=int, default=200)
    parser.add_argument("--hold-steps", type=int, default=50)
    parser.add_argument("--headless", action="store_true")
    parser.add_argument("--delay", type=int, default=0)
    parser.add_argument("--screenshot", type=Path)
    args = parser.parse_args()

    binary = "sumo" if args.headless else "sumo-gui"
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp = Path(tmp_dir)
        cmd = [
            binary,
            "-c",
            str(args.config),
            "--additional-files",
            str(args.plans),
            "--tripinfo-output",
            str(tmp / "tripinfo.xml"),
            "--statistic-output",
            str(tmp / "stats.xml"),
            "--no-step-log",
            "true",
        ]
        if not args.headless:
            cmd.extend(["--start", "--quit-on-end", "--delay", str(args.delay)])

        label = f"plans_{args.junction}_{args.plan}"
        traci.start(cmd, label=label)
        conn = traci.getConnection(label)
        try:
            for jid, tls_id in junction_tls.items():
                loaded = {logic.programID for logic in conn.trafficlight.getAllProgramLogics(tls_id)}
                missing = set(EXPECTED_PROGRAMS) - loaded
                if missing:
                    raise RuntimeError(f"{jid} missing programs: {sorted(missing)}")
                initial = conn.trafficlight.getProgram(tls_id)
                if initial != "normal":
                    raise RuntimeError(f"{jid} started on {initial!r}, expected 'normal'")
                print(f"[t=0] {jid} active={initial} durations={active_durations(conn, tls_id)}")

            conn.simulationStep(float(args.switch_step))
            target_tls = junction_tls[args.junction]
            before = conn.trafficlight.getProgram(target_tls)
            conn.trafficlight.setProgram(target_tls, args.plan)
            conn.simulationStep(float(args.switch_step + args.hold_steps))
            after = conn.trafficlight.getProgram(target_tls)
            if after != args.plan:
                raise RuntimeError(f"{args.junction} stayed on {after!r}, expected {args.plan!r}")

            print(
                f"[t={int(conn.simulation.getTime())}] {args.junction} switched "
                f"{before!r} -> {after!r} durations={active_durations(conn, target_tls)}"
            )
            if args.screenshot and not args.headless:
                pos = conn.junction.getPosition(target_tls)
                view_id = conn.gui.DEFAULT_VIEW
                conn.gui.setOffset(view_id, pos[0], pos[1])
                conn.gui.setZoom(view_id, 420.0)
                conn.gui.screenshot(view_id, str(args.screenshot))
                conn.simulationStep()
                print(f"Saved GUI screenshot: {args.screenshot}")
        finally:
            conn.close()


if __name__ == "__main__":
    main()
