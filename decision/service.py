"""Threshold-based traffic density classifier consuming traffic.metrics."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import signal
import time

import yaml


ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = ROOT / ".env"
NETWORK_CONFIG = ROOT / "config" / "network.yaml"
SIMULATION_CONFIG = ROOT / "config" / "simulation.yaml"
THRESHOLDS_CONFIG = ROOT / "config" / "thresholds.yaml"


def load_yaml(path: Path) -> dict:
    with path.open(encoding="utf-8-sig") as stream:
        return yaml.safe_load(stream)


def load_env_file(path: Path) -> None:
    """Load key=value pairs from .env without overriding existing environment variables."""
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        if key:
            os.environ.setdefault(key, value)


def resolve_kafka_settings(kafka_cfg: dict, args: argparse.Namespace) -> tuple[str, str]:
    """Resolve Kafka bootstrap servers and traffic.metrics topic from CLI, env, or .env."""
    bootstrap = (
        args.kafka_bootstrap
        or os.getenv("KAFKA_BOOTSTRAP")
        or os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    )
    if not bootstrap:
        external_port = os.getenv("KAFKA_EXTERNAL_PORT")
        local_host = os.getenv("KAFKA_EXTERNAL_HOST") or kafka_cfg.get("local_host")
        if external_port and local_host:
            bootstrap = f"{local_host}:{external_port}"

    topic_metrics = args.topic_metrics or os.getenv("TOPIC_TRAFFIC_METRICS")
    missing = []
    if not bootstrap:
        missing.append("KAFKA_BOOTSTRAP (or KAFKA_EXTERNAL_PORT)")
    if not topic_metrics:
        missing.append("TOPIC_TRAFFIC_METRICS")
    if missing:
        raise RuntimeError(
            "Missing Kafka setting(s): "
            + ", ".join(missing)
            + ". Copy .env.example to .env or set them in the environment."
        )
    return bootstrap, topic_metrics


def classify_density(avg_queue: float, avg_waiting: float, levels_cfg: dict) -> str:
    """Classify a junction window as low, medium, or high density.

    Classification rule (checked from highest severity to lowest):
      1. If avg_queue >= high.avg_queue OR avg_waiting >= high.avg_waiting -> "high"
      2. Else if avg_queue >= medium.avg_queue OR avg_waiting >= medium.avg_waiting -> "medium"
      3. Otherwise -> "low"

    Using OR ensures both long main-road queues (high avg_queue) and short
    side-road bottlenecks (fewer queued vehicles, high avg_waiting) are caught.
    """
    high = levels_cfg["high"]
    medium = levels_cfg["medium"]
    if avg_queue >= float(high["avg_queue"]) or avg_waiting >= float(high["avg_waiting"]):
        return "high"
    if avg_queue >= float(medium["avg_queue"]) or avg_waiting >= float(medium["avg_waiting"]):
        return "medium"
    return "low"


def process_metric_message(
    payload: dict,
    levels_cfg: dict,
    known_junctions: set[str],
) -> str | None:
    """Validate one traffic.metrics payload, classify its density, and log it."""
    required = ("run_id", "junction_id", "window_start", "window_end", "avg_queue", "avg_waiting")
    if any(payload.get(field) is None for field in required):
        print(f"[decision] ignoring incomplete metrics message: {payload}", flush=True)
        return None

    junction_id = str(payload["junction_id"])
    if known_junctions and junction_id not in known_junctions:
        print(f"[decision] ignoring unknown junction_id={junction_id!r}", flush=True)
        return None

    avg_queue = float(payload["avg_queue"])
    avg_waiting = float(payload["avg_waiting"])
    avg_speed = payload.get("avg_speed")
    avg_occ = payload.get("avg_occupancy")
    level = classify_density(avg_queue=avg_queue, avg_waiting=avg_waiting, levels_cfg=levels_cfg)

    speed_str = f" avg_speed={float(avg_speed):.2f}m/s" if avg_speed is not None else ""
    occ_str = f" avg_occ={float(avg_occ):.2f}%" if avg_occ is not None else ""
    print(
        f"[decision] run_id={payload['run_id']} junction={junction_id} "
        f"window=[{float(payload['window_start']):.0f},{float(payload['window_end']):.0f}) "
        f"avg_queue={avg_queue:.2f} avg_waiting={avg_waiting:.2f}s{speed_str}{occ_str} "
        f"-> level={level}",
        flush=True,
    )
    return level


def run_input_file(
    input_file: Path,
    levels_cfg: dict,
    known_junctions: set[str],
) -> dict[str, int]:
    """Classify JSONL metrics messages from a local file for offline verification."""
    counts = {"low": 0, "medium": 0, "high": 0}
    for line_no, raw_line in enumerate(input_file.read_text(encoding="utf-8-sig").splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError as exc:
            print(f"[decision] line {line_no}: invalid JSON: {exc}", flush=True)
            continue
        if not isinstance(payload, dict):
            continue
        level = process_metric_message(payload, levels_cfg, known_junctions)
        if level in counts:
            counts[level] += 1
    return counts


def run_kafka_loop(
    bootstrap_servers: str,
    topic_metrics: str,
    group_id: str,
    from_beginning: bool,
    levels_cfg: dict,
    known_junctions: set[str],
    max_messages: int | None = None,
) -> dict[str, int]:
    """Consume traffic.metrics messages from Kafka and log density levels."""
    from confluent_kafka import Consumer

    offset_reset = "earliest" if from_beginning else "latest"
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": offset_reset,
        }
    )
    consumer.subscribe([topic_metrics])
    print(
        f"Decision classifier started: bootstrap={bootstrap_servers} topic={topic_metrics} "
        f"group_id={group_id} offset_reset={offset_reset}",
        flush=True,
    )

    running = True

    def _stop(_signum, _frame) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    counts = {"low": 0, "medium": 0, "high": 0}
    processed = 0
    try:
        while running:
            if max_messages is not None and processed >= max_messages:
                break
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                print(f"[decision] Kafka consumer error: {msg.error()}", flush=True)
                continue
            raw_value = msg.value()
            if raw_value is None:
                continue
            try:
                payload = json.loads(raw_value.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                print(f"[decision] ignoring malformed JSON on {topic_metrics}: {exc}", flush=True)
                continue
            if not isinstance(payload, dict):
                continue
            level = process_metric_message(payload, levels_cfg, known_junctions)
            if level in counts:
                counts[level] += 1
                processed += 1
    finally:
        consumer.close()
    return counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bootstrap", help="Override Kafka bootstrap servers (else env/.env)")
    parser.add_argument("--topic-metrics", help="Override metrics topic name (else env/.env)")
    parser.add_argument(
        "--group-id",
        default=os.getenv("DECISION_GROUP_ID") or f"decision-service-{int(time.time())}",
        help="Kafka consumer group id",
    )
    parser.add_argument(
        "--from-beginning",
        action="store_true",
        help="Read metrics from earliest offset when no committed group offset exists",
    )
    parser.add_argument("--max-messages", type=int, help="Stop after classifying N valid metrics messages")
    parser.add_argument("--input-file", type=Path, help="Optional JSONL file for offline classification checks")
    return parser.parse_args()


def main() -> int:
    load_env_file(ENV_FILE)
    args = parse_args()
    thresholds_cfg = load_yaml(THRESHOLDS_CONFIG)
    network_cfg = load_yaml(NETWORK_CONFIG)
    sim_yaml = load_yaml(SIMULATION_CONFIG)

    levels_cfg = thresholds_cfg["levels"]
    known_junctions = set(network_cfg["junctions"].keys())

    if args.input_file is not None:
        counts = run_input_file(args.input_file, levels_cfg, known_junctions)
        print(f"Summary counts: {counts}", flush=True)
        return 0

    bootstrap, topic_metrics = resolve_kafka_settings(sim_yaml.get("kafka", {}), args)
    counts = run_kafka_loop(
        bootstrap_servers=bootstrap,
        topic_metrics=topic_metrics,
        group_id=args.group_id,
        from_beginning=args.from_beginning,
        levels_cfg=levels_cfg,
        known_junctions=known_junctions,
        max_messages=args.max_messages,
    )
    print(f"Summary counts: {counts}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
