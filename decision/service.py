"""Threshold-based traffic density classifier and signal command decision service."""
from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import dataclass, field
import json
import math
import os
from pathlib import Path
import signal
import time
from typing import ClassVar

import yaml


ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = ROOT / ".env"
NETWORK_CONFIG = ROOT / "config" / "network.yaml"
SIMULATION_CONFIG = ROOT / "config" / "simulation.yaml"
THRESHOLDS_CONFIG = ROOT / "config" / "thresholds.yaml"


@dataclass(frozen=True)
class MetricsWindow:
    """One traffic.metrics message: a junction's indicators for a single time window."""

    REQUIRED: ClassVar[tuple[str, ...]] = (
        "run_id", "junction_id", "window_start", "window_end", "avg_queue", "avg_waiting",
    )

    run_id: str
    junction_id: str
    start: float
    end: float
    avg_queue: float
    avg_waiting: float
    avg_speed: float | None
    avg_occupancy: float | None
    record_count: int | None
    min_produced_at: int | None

    @classmethod
    def from_payload(cls, payload: dict) -> MetricsWindow:
        def optional(name: str, convert):
            value = payload.get(name)
            return None if value is None else convert(value)

        return cls(
            run_id=str(payload["run_id"]),
            junction_id=str(payload["junction_id"]),
            start=float(payload["window_start"]),
            end=float(payload["window_end"]),
            avg_queue=float(payload["avg_queue"]),
            avg_waiting=float(payload["avg_waiting"]),
            avg_speed=optional("avg_speed", float),
            avg_occupancy=optional("avg_occupancy", float),
            record_count=optional("record_count", int),
            min_produced_at=optional("min_produced_at", int),
        )

    @property
    def key(self) -> tuple[float, float]:
        return round(self.start, 3), round(self.end, 3)

    def __str__(self) -> str:
        return (
            f"run_id={self.run_id} junction={self.junction_id} "
            f"window=[{self.start:.0f},{self.end:.0f})"
        )


@dataclass
class JunctionState:
    """Per-(run_id, junction_id) state for consecutive windows, hysteresis, and cooldown."""

    active_plan: str
    high_streak: int = 0
    recovery_streak: int = 0
    last_change_sim_time: float | None = None
    last_level: str = "low"
    last_window_end: float | None = None
    seen_windows: set[tuple[float, float]] = field(default_factory=set)

    def is_out_of_order(self, window: MetricsWindow) -> bool:
        return self.last_window_end is not None and window.end <= self.last_window_end + 1e-6

    def accept(self, window: MetricsWindow, level: str) -> None:
        """Register a new window; a gap since the previous one breaks both streaks."""
        if self.last_window_end is not None and abs(window.start - self.last_window_end) > 1e-6:
            self._reset_streaks()
        self.seen_windows.add(window.key)
        self.last_window_end = window.end
        self.last_level = level

    def update_streaks(self, level: str, recovered: bool) -> None:
        self.high_streak = self.high_streak + 1 if level == "high" else 0
        self.recovery_streak = self.recovery_streak + 1 if level != "high" and recovered else 0

    def in_cooldown(self, sim_time: float, min_interval_s: float) -> bool:
        return self.last_change_sim_time is not None and sim_time - self.last_change_sim_time < min_interval_s

    def change_plan(self, plan_id: str, sim_time: float) -> None:
        self.active_plan = plan_id
        self.last_change_sim_time = sim_time
        self._reset_streaks()

    def _reset_streaks(self) -> None:
        self.high_streak = 0
        self.recovery_streak = 0


class CommandKafkaPublisher:
    """Publish signal.commands UTF-8 JSON messages keyed by junction_id."""

    def __init__(self, bootstrap_servers: str, topic: str, client_id: str = "decision-service") -> None:
        from confluent_kafka import Producer

        self._topic = topic
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": client_id,
            }
        )
        self.delivered = 0
        self.failed = 0

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.failed += 1
            print(f"[decision] Kafka delivery error on {self._topic}: {err}", flush=True)
        else:
            self.delivered += 1

    def publish(self, command: dict) -> None:
        key = str(command["junction_id"]).encode("utf-8")
        value = json.dumps(command, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        try:
            self._producer.produce(topic=self._topic, key=key, value=value, callback=self._on_delivery)
        except BufferError:
            self._producer.poll(0.5)
            self._producer.produce(topic=self._topic, key=key, value=value, callback=self._on_delivery)
        self._producer.poll(0)

    def close(self) -> tuple[int, int]:
        remaining = self._producer.flush(10.0)
        if remaining:
            self.failed += remaining
            print(f"[decision] flush timed out with {remaining} undelivered command(s)", flush=True)
        return self.delivered, self.failed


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


def resolve_kafka_settings(
    kafka_cfg: dict,
    args: argparse.Namespace,
    require_commands: bool,
) -> tuple[str, str, str | None]:
    """Resolve Kafka bootstrap, metrics topic, and commands topic from CLI, env, or .env."""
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
    topic_commands = args.topic_commands or os.getenv("TOPIC_SIGNAL_COMMANDS")
    missing = []
    if not bootstrap:
        missing.append("KAFKA_BOOTSTRAP (or KAFKA_EXTERNAL_PORT)")
    if not topic_metrics:
        missing.append("TOPIC_TRAFFIC_METRICS")
    if require_commands and not topic_commands:
        missing.append("TOPIC_SIGNAL_COMMANDS")
    if missing:
        raise RuntimeError(
            "Missing Kafka setting(s): "
            + ", ".join(missing)
            + ". Copy .env.example to .env or set them in the environment."
        )
    return bootstrap, topic_metrics, topic_commands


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


def extract_run_mode(run_id: str, mode_override: str | None = None) -> str:
    """Extract control mode from run_id (<scenario>_<mode>_<seed>) unless overridden."""
    if mode_override:
        return mode_override.lower()
    parts = run_id.split("_")
    return parts[1].lower() if len(parts) >= 3 else ""


class DecisionEngine:
    """Stateful threshold engine implementing consecutive-window, hysteresis, and cooldown rules."""

    def __init__(
        self,
        thresholds_cfg: dict,
        known_junctions: set[str],
        mode_override: str | None = None,
        sample_interval_seconds: float = 1.0,
    ) -> None:
        self._levels = thresholds_cfg["levels"]
        rules = thresholds_cfg["rules"]
        hysteresis = thresholds_cfg["hysteresis"]
        plans = thresholds_cfg["plans"]

        self._known_junctions = known_junctions
        self._mode_override = mode_override
        self._sample_interval_s = float(sample_interval_seconds)
        self._consecutive_high = int(rules["consecutive_high_windows"])
        self._min_interval_s = float(rules["min_control_interval_seconds"])
        self._min_record_fraction = float(rules.get("min_window_record_fraction", 0.0))
        self._enabled_modes = {m.lower() for m in rules["enabled_modes"]}

        ret = hysteresis["return_to_normal"]
        self._recovery_queue = float(ret["avg_queue"])
        self._recovery_waiting = float(ret["avg_waiting"])
        self._consecutive_recovery = int(hysteresis["consecutive_recovery_windows"])

        self._default_plan = str(plans["default_plan"])
        self._mainline_plan = str(plans["mainline_plan"])
        self._side_road_plan = str(plans["side_road_plan"])
        self._mainline_avg_queue_min = float(plans["mainline_avg_queue_min"])
        self._mainline_min_high_junctions = int(plans["mainline_min_high_junctions"])

        self._states: dict[str, dict[str, JunctionState]] = defaultdict(dict)

    def _get_state(self, run_id: str, junction_id: str) -> JunctionState:
        run_states = self._states[run_id]
        state = run_states.get(junction_id)
        if state is None:
            state = JunctionState(active_plan=self._default_plan)
            run_states[junction_id] = state
        return state

    def _select_high_plan(self, run_id: str, avg_queue: float) -> str:
        high_junctions = sum(
            1 for s in self._states[run_id].values() if s.last_level == "high"
        )
        if (
            avg_queue >= self._mainline_avg_queue_min
            or high_junctions >= self._mainline_min_high_junctions
        ):
            return self._mainline_plan
        return self._side_road_plan

    def evaluate(self, payload: dict) -> tuple[str | None, dict | None]:
        """Validate a metrics message, classify density, update state, and optionally emit a command."""
        window = self._parse_window(payload)
        if window is None or self._is_partial(window):
            return None, None
        state = self._get_state(window.run_id, window.junction_id)
        if self._is_repeated(window, state):
            return None, None

        level = classify_density(avg_queue=window.avg_queue, avg_waiting=window.avg_waiting, levels_cfg=self._levels)
        state.accept(window, level)
        command = None
        if extract_run_mode(window.run_id, self._mode_override) in self._enabled_modes:
            command = self._decide(window, state, level)
        self._log_result(window, state, level, command)
        return level, command

    def _parse_window(self, payload: dict) -> MetricsWindow | None:
        """Return the window, or None for incomplete, unknown-junction, or invalid-bounds messages."""
        if any(payload.get(name) is None for name in MetricsWindow.REQUIRED):
            print(f"[decision] ignoring incomplete metrics message: {payload}", flush=True)
            return None
        junction_id = str(payload["junction_id"])
        if self._known_junctions and junction_id not in self._known_junctions:
            print(f"[decision] ignoring unknown junction_id={junction_id!r}", flush=True)
            return None
        window = MetricsWindow.from_payload(payload)
        if window.end <= window.start:
            print(
                f"[decision] ignoring invalid window bounds [{window.start},{window.end}) "
                f"for run_id={window.run_id} junction={window.junction_id}",
                flush=True,
            )
            return None
        return window

    def _is_partial(self, window: MetricsWindow) -> bool:
        """True when the window holds too few raw records to be representative."""
        if window.record_count is None or self._min_record_fraction <= 0 or self._sample_interval_s <= 0:
            return False
        expected_records = (window.end - window.start) / self._sample_interval_s
        min_records = max(1, math.ceil(expected_records * self._min_record_fraction))
        if window.record_count >= min_records:
            return False
        print(
            f"[decision] {window} record_count={window.record_count} < min_records={min_records} "
            "-> SKIP partial window",
            flush=True,
        )
        return True

    @staticmethod
    def _is_repeated(window: MetricsWindow, state: JunctionState) -> bool:
        """True for a window that was already evaluated or that arrives after a newer one."""
        if window.key in state.seen_windows:
            print(f"[decision] {window} -> SKIP duplicate window", flush=True)
            return True
        if state.is_out_of_order(window):
            print(
                f"[decision] {window} <= last_window_end={state.last_window_end:.0f} "
                "-> SKIP out-of-order window",
                flush=True,
            )
            return True
        return False

    def _decide(self, window: MetricsWindow, state: JunctionState, level: str) -> dict | None:
        """Apply the consecutive-window, hysteresis, and cooldown rules; return a command on a plan change."""
        recovered = window.avg_queue <= self._recovery_queue and window.avg_waiting <= self._recovery_waiting
        state.update_streaks(level, recovered)
        if window.min_produced_at is None or state.in_cooldown(window.end, self._min_interval_s):
            return None
        target_plan = self._select_target_plan(window, state)
        if target_plan == state.active_plan:
            return None
        state.change_plan(target_plan, window.end)
        return {
            "run_id": window.run_id,
            "junction_id": window.junction_id,
            "plan_id": target_plan,
            "level": level,
            "decided_at": int(time.time() * 1000),
            "source_produced_at": window.min_produced_at,
        }

    def _select_target_plan(self, window: MetricsWindow, state: JunctionState) -> str:
        """Plan the junction should run now; the active plan when no rule fires."""
        if state.active_plan == self._default_plan:
            if state.high_streak >= self._consecutive_high:
                return self._select_high_plan(window.run_id, window.avg_queue)
        elif state.recovery_streak >= self._consecutive_recovery:
            return self._default_plan
        return state.active_plan

    @staticmethod
    def _log_result(window: MetricsWindow, state: JunctionState, level: str, command: dict | None) -> None:
        speed_str = f" avg_speed={window.avg_speed:.2f}m/s" if window.avg_speed is not None else ""
        occ_str = f" avg_occ={window.avg_occupancy:.2f}%" if window.avg_occupancy is not None else ""
        cmd_str = f" -> COMMAND plan={command['plan_id']}" if command else f" (plan={state.active_plan})"
        print(
            f"[decision] {window} avg_queue={window.avg_queue:.2f} "
            f"avg_waiting={window.avg_waiting:.2f}s{speed_str}{occ_str} level={level}{cmd_str}",
            flush=True,
        )


def run_input_file(
    input_file: Path,
    engine: DecisionEngine,
    publisher: CommandKafkaPublisher | None = None,
) -> tuple[dict[str, int], list[dict]]:
    """Evaluate JSONL metrics messages from a local file."""
    counts = {"low": 0, "medium": 0, "high": 0}
    commands: list[dict] = []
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
        level, command = engine.evaluate(payload)
        if level in counts:
            counts[level] += 1
        if command is not None:
            commands.append(command)
            if publisher is not None:
                publisher.publish(command)
    return counts, commands


def run_kafka_loop(
    bootstrap_servers: str,
    topic_metrics: str,
    group_id: str,
    from_beginning: bool,
    engine: DecisionEngine,
    publisher: CommandKafkaPublisher | None = None,
    max_messages: int | None = None,
) -> tuple[dict[str, int], list[dict]]:
    """Consume traffic.metrics messages from Kafka, classify density, and publish signal.commands."""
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
        f"Decision service started: bootstrap={bootstrap_servers} metrics={topic_metrics} "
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
    commands: list[dict] = []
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
            level, command = engine.evaluate(payload)
            if level in counts:
                counts[level] += 1
                processed += 1
            if command is not None:
                commands.append(command)
                if publisher is not None:
                    publisher.publish(command)
    finally:
        consumer.close()
        if publisher is not None:
            publisher.close()
    return counts, commands


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bootstrap", help="Override Kafka bootstrap servers (else env/.env)")
    parser.add_argument("--topic-metrics", help="Override metrics topic name (else env/.env)")
    parser.add_argument("--topic-commands", help="Override signal commands topic name (else env/.env)")
    parser.add_argument(
        "--mode",
        default=os.getenv("DECISION_MODE"),
        help="Optional mode override (otherwise parsed from run_id)",
    )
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
    parser.add_argument("--max-messages", type=int, help="Stop after processing N valid metrics messages")
    parser.add_argument("--no-publish", action="store_true", help="Evaluate decisions without publishing commands")
    parser.add_argument("--input-file", type=Path, help="Optional JSONL file for offline decision checks")
    return parser.parse_args()


def main() -> int:
    load_env_file(ENV_FILE)
    args = parse_args()
    thresholds_cfg = load_yaml(THRESHOLDS_CONFIG)
    network_cfg = load_yaml(NETWORK_CONFIG)
    sim_yaml = load_yaml(SIMULATION_CONFIG)

    known_junctions = set(network_cfg["junctions"].keys())
    sample_interval_seconds = float(sim_yaml.get("telemetry", {}).get("raw_sample_interval_seconds", 1.0))
    engine = DecisionEngine(
        thresholds_cfg=thresholds_cfg,
        known_junctions=known_junctions,
        mode_override=args.mode,
        sample_interval_seconds=sample_interval_seconds,
    )

    if args.input_file is not None:
        counts, commands = run_input_file(args.input_file, engine, publisher=None)
        print(f"Summary counts: {counts} commands_emitted={len(commands)}", flush=True)
        return 0

    bootstrap, topic_metrics, topic_commands = resolve_kafka_settings(
        sim_yaml.get("kafka", {}),
        args,
        require_commands=not args.no_publish,
    )
    publisher = (
        None
        if args.no_publish or not topic_commands
        else CommandKafkaPublisher(bootstrap_servers=bootstrap, topic=topic_commands)
    )
    counts, commands = run_kafka_loop(
        bootstrap_servers=bootstrap,
        topic_metrics=topic_metrics,
        group_id=args.group_id,
        from_beginning=args.from_beginning,
        engine=engine,
        publisher=publisher,
        max_messages=args.max_messages,
    )
    print(f"Summary counts: {counts} commands_emitted={len(commands)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
