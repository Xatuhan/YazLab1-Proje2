"""Create randomTrips endpoint weights around the configured K1-K3 junctions.

Trip endpoints are restricted to a 250 m buffer around signal approaches. The
SUMO network itself is unchanged, so duarouter still finds routes through the
complete road network.
"""
from __future__ import annotations

import argparse
import math
from pathlib import Path
import xml.etree.ElementTree as ET

import sumolib
import yaml


def point_segment_distance(point, start, end):
    px, py = point
    ax, ay = start
    bx, by = end
    dx, dy = bx - ax, by - ay
    length_squared = dx * dx + dy * dy
    if length_squared == 0:
        return math.hypot(px - ax, py - ay)
    t = max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / length_squared))
    return math.hypot(px - (ax + t * dx), py - (ay + t * dy))


def distance_to_shape(point, shape):
    if len(shape) == 1:
        return math.hypot(point[0] - shape[0][0], point[1] - shape[0][1])
    return min(point_segment_distance(point, a, b) for a, b in zip(shape, shape[1:]))


def write_weights(path: Path, weighted_edges):
    root = ET.Element("weights")
    for edge_id, weight in sorted(weighted_edges.items()):
        ET.SubElement(root, "edge", id=edge_id, value=f"{weight:.6f}")
    ET.indent(root, space="  ")
    path.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(root).write(path, encoding="utf-8", xml_declaration=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--network", required=True, type=Path)
    parser.add_argument("--network-config", required=True, type=Path)
    parser.add_argument("--output-prefix", required=True, type=Path)
    parser.add_argument("--radius-m", type=float, default=250.0)
    parser.add_argument("--fringe-factor", type=float, default=5.0)
    parser.add_argument("--min-fringe-length-m", type=float, default=1000.0)
    args = parser.parse_args()

    config = yaml.safe_load(args.network_config.read_text(encoding="utf-8"))
    net = sumolib.net.readNet(str(args.network), withInternal=False)

    # Incoming lane endpoints are the actual SUMO nodes used by each signal.
    junction_centers = {}
    for junction_id, junction in config["junctions"].items():
        centers = set()
        for lane_id in junction["incoming_lanes"]:
            edge_id = lane_id.rsplit("_", 1)[0]
            edge = net.getEdge(edge_id)
            if edge is None:
                raise SystemExit(f"Lane {lane_id!r} refers to missing edge {edge_id!r}")
            node = edge.getToNode()
            centers.add((node.getID(), node.getCoord()))
        junction_centers[junction_id] = [coord for _, coord in sorted(centers)]
        if not junction_centers[junction_id]:
            raise SystemExit(f"No signal approach nodes found for {junction_id}")

    focus_centers = [point for points in junction_centers.values() for point in points]
    via_edge_types = {
        "highway.motorway", "highway.motorway_link", "highway.trunk_link",
        "highway.primary_link", "highway.secondary_link", "highway.tertiary_link",
    }
    roundabout_edges = {
        edge.getID() for roundabout in net.getRoundabouts() for edge in roundabout.getEdges()
    }

    source_weights = {}
    destination_weights = {}
    focus_edge_count = 0
    for edge in net.getEdges():
        shape = edge.getShape()
        if not any(distance_to_shape(center, shape) <= args.radius_m for center in focus_centers):
            continue
        focus_edge_count += 1
        if not edge.allows("passenger") or edge.getID() in roundabout_edges:
            continue

        source_bonus = edge.is_fringe(edge._incoming)
        destination_bonus = edge.is_fringe(edge._outgoing)
        if edge.is_fringe(edge._outgoing) and edge.getLength() < args.min_fringe_length_m:
            continue
        if edge.getType() in via_edge_types and not source_bonus:
            continue
        weight = float(edge.getLaneNumber())
        if source_bonus:
            source_weights[edge.getID()] = weight * args.fringe_factor
        else:
            source_weights[edge.getID()] = weight

        if edge.is_fringe(edge._incoming) and edge.getLength() < args.min_fringe_length_m:
            continue
        if edge.getType() in via_edge_types and not destination_bonus:
            continue
        if destination_bonus:
            destination_weights[edge.getID()] = weight * args.fringe_factor
        else:
            destination_weights[edge.getID()] = weight

    if not source_weights or not destination_weights:
        raise SystemExit("Focus area produced no valid passenger source/destination edges")

    src_path = Path(str(args.output_prefix) + ".src.xml")
    dst_path = Path(str(args.output_prefix) + ".dst.xml")
    write_weights(src_path, source_weights)
    write_weights(dst_path, destination_weights)
    print(f"Focus radius: {args.radius_m:.0f} m around K1/K2/K3 signal approaches")
    print(f"Edges in geometric focus area: {focus_edge_count}")
    print(f"Passenger source edges: {len(source_weights)}; destination edges: {len(destination_weights)}")
    print(f"Wrote {src_path} and {dst_path}")


if __name__ == "__main__":
    main()
