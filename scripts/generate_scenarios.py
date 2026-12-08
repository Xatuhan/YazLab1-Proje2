"""Generate reproducible SUMO demand/config files for S2 and S3."""
from __future__ import annotations

from pathlib import Path
import xml.etree.ElementTree as ET

import sumolib
import yaml


ROOT = Path(__file__).resolve().parents[1]
NETWORK_CONFIG = ROOT / "config" / "network.yaml"
SIMULATION_CONFIG = ROOT / "config" / "simulation.yaml"
SCENARIOS_CONFIG = ROOT / "config" / "scenarios.yaml"
GUI_SETTINGS = ROOT / "simulation" / "pendik_osm" / "osm.view.xml"
DEMAND_DIR = ROOT / "simulation" / "demand"
SUMOCFG_DIR = ROOT / "simulation" / "pendik_osm"


def write_flow_file(code: str, settings: dict, flow_window: dict) -> Path:
    route_edges = settings["route_edges"]
    route_id = f"{code.lower()}_flow_route"
    root = ET.Element("routes")
    ET.SubElement(root, "route", id=route_id, edges=" ".join(route_edges))
    ET.SubElement(
        root,
        "flow",
        id=settings["flow_id"],
        type=flow_window["vehicle_type"],
        route=route_id,
        begin=str(flow_window["begin_seconds"]),
        end=str(flow_window["end_seconds"]),
        period=str(settings["period_seconds"]),
        departLane=flow_window["departure_lane"],
        departSpeed=flow_window["departure_speed"],
    )
    ET.indent(root, space="  ")
    path = DEMAND_DIR / f"{code.lower()}_flow.rou.xml"
    path.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(root).write(path, encoding="utf-8", xml_declaration=True)
    return path


def write_sumocfg(code: str, seed: int, simulation: dict, flow_file: Path) -> Path:
    scenario = code.lower()
    out_dir = ROOT / "results" / scenario
    out_dir.mkdir(parents=True, exist_ok=True)
    route_files = (
        f"../../results/s1/s1_seed{seed}.rou.xml,"
        f"../demand/{flow_file.name}"
    )
    root = ET.Element(
        "sumoConfiguration",
        {
            "xmlns:xsi": "http://www.w3.org/2001/XMLSchema-instance",
            "xsi:noNamespaceSchemaLocation": "http://sumo.dlr.de/xsd/sumoConfiguration.xsd",
        },
    )
    inputs = ET.SubElement(root, "input")
    ET.SubElement(inputs, "net-file", value="osm_project.net.xml.gz")
    ET.SubElement(inputs, "route-files", value=route_files)
    timing = ET.SubElement(root, "time")
    ET.SubElement(timing, "begin", value=str(simulation["begin_seconds"]))
    ET.SubElement(timing, "end", value=str(simulation["duration_seconds"]))
    ET.SubElement(timing, "step-length", value=str(simulation["step_length_seconds"]))
    random = ET.SubElement(root, "random_number")
    ET.SubElement(random, "seed", value=str(seed))
    output = ET.SubElement(root, "output")
    ET.SubElement(output, "tripinfo-output", value=f"../../results/{scenario}/{scenario}_seed{seed}.tripinfos.xml")
    ET.SubElement(output, "statistic-output", value=f"../../results/{scenario}/{scenario}_seed{seed}.stats.xml")
    processing = ET.SubElement(root, "processing")
    ET.SubElement(processing, "tls.actuated.jam-threshold", value="30")
    routing = ET.SubElement(root, "routing")
    ET.SubElement(routing, "device.rerouting.adaptation-steps", value="18")
    ET.SubElement(routing, "device.rerouting.adaptation-interval", value="10")
    report = ET.SubElement(root, "report")
    ET.SubElement(report, "verbose", value="true")
    ET.SubElement(report, "duration-log.statistics", value="true")
    ET.SubElement(report, "no-step-log", value="true")
    gui = ET.SubElement(root, "gui_only")
    ET.SubElement(gui, "gui-settings-file", value="osm.view.xml")
    ET.indent(root, space="  ")
    path = SUMOCFG_DIR / f"{scenario}_seed{seed}.sumocfg"
    ET.ElementTree(root).write(path, encoding="utf-8", xml_declaration=True)
    return path


def validate_route(net, code: str, edges: list[str]) -> None:
    route = []
    for edge_id in edges:
        edge = net.getEdge(edge_id)
        if edge is None:
            raise SystemExit(f"{code}: unknown route edge {edge_id!r}")
        if not edge.allows("passenger"):
            raise SystemExit(f"{code}: edge {edge_id!r} does not allow passenger vehicles")
        route.append(edge)
    for first, second in zip(route, route[1:]):
        if not first.getConnections(second):
            raise SystemExit(f"{code}: no SUMO lane connection from {first.getID()} to {second.getID()}")
    shortest, _ = net.getShortestPath(route[0], route[-1], vClass="passenger")
    shortest_ids = [edge.getID() for edge in shortest] if shortest else []
    if not shortest_ids or shortest_ids[0] != edges[0] or shortest_ids[-1] != edges[-1]:
        raise SystemExit(f"{code}: SUMO cannot route from {edges[0]} to {edges[-1]}")


def main() -> None:
    network_settings = yaml.safe_load(NETWORK_CONFIG.read_text(encoding="utf-8"))
    simulation = yaml.safe_load(SIMULATION_CONFIG.read_text(encoding="utf-8"))["simulation"]
    settings = yaml.safe_load(SCENARIOS_CONFIG.read_text(encoding="utf-8"))
    net_path = ROOT / network_settings["network_file"]
    net = sumolib.net.readNet(str(net_path), withInternal=False)
    flow_window = settings["flow_window"]
    seeds = settings["simulation"]["seeds"]

    for seed in seeds:
        s1_route = ROOT / "results" / "s1" / f"s1_seed{seed}.rou.xml"
        if not s1_route.is_file():
            raise SystemExit(f"Missing {s1_route}; generate the S1 routes first.")

    for code, scenario in settings["scenarios"].items():
        validate_route(net, code, scenario["route_edges"])
        flow_file = write_flow_file(code, scenario, flow_window)
        for seed in seeds:
            cfg = write_sumocfg(code, seed, simulation, flow_file)
            print(f"{cfg.relative_to(ROOT)} -> {flow_file.relative_to(ROOT)} + S1 seed {seed}")
        flow_count = (flow_window["end_seconds"] - flow_window["begin_seconds"]) / scenario["period_seconds"]
        print(f"{code}: valid {len(scenario['route_edges'])}-edge route; about {flow_count:.0f} extra vehicles")


if __name__ == "__main__":
    main()
