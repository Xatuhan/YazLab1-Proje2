"""Step-by-step TraCI simulation runner, Kafka telemetry producer, and plan applier."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import time

from sumolib import checkBinary
import traci
import yaml


ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = ROOT / ".env"
NETWORK_CONFIG = ROOT / "config" / "network.yaml"
SIMULATION_CONFIG = ROOT / "config" / "simulation.yaml"


@dataclass(frozen=True)
class RunSettings:
    """Resolved execution parameters for a single simulation run."""

    scenario: str
    seed: int
    mode: str
    run_id: str
    speed_factor: float
    step_length_seconds: float
    begin_seconds: int
    duration_seconds: int
    sample_interval_seconds: int
    random_seed: int
    sumocfg_path: Path
    plans_path: Path
    initial_plan_id: str
    output_dir: Path
    kafka_bootstrap: str | None
    topic_raw: str | None
    topic_commands: str | None
    topic_events: str | None


class KafkaJsonPublisher:
    """Publish UTF-8 JSON records to Kafka topics keyed by junction_id."""

    def __init__(self, bootstrap_servers: str, client_id: str) -> None:
        from confluent_kafka import Producer

        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": client_id,
            }
        )
        self.delivered = 0
        self.failed = 0

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.failed += 1
            topic = msg.topic() if msg is not None else "unknown"
            print(f"[kafka] delivery error on topic={topic}: {err}", flush=True)
        else:
            self.delivered += 1

    def publish(self, topic: str, key: str, payload: dict) -> None:
        encoded_key = key.encode("utf-8")
        encoded_value = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        try:
            self._producer.produce(
                topic=topic,
                key=encoded_key,
                value=encoded_value,
                callback=self._on_delivery,
            )
        except BufferError:
            self._producer.poll(0.5)
            self._producer.produce(
                topic=topic,
                key=encoded_key,
                value=encoded_value,
                callback=self._on_delivery,
            )
        self._producer.poll(0)

    def close(self) -> tuple[int, int]:
        remaining = self._producer.flush(10.0)
        if remaining:
            self.failed += remaining
            print(f"[kafka] flush timed out with {remaining} undelivered message(s)", flush=True)
        return self.delivered, self.failed


class SignalCommandConsumer:
    """Non-blocking Kafka consumer for signal.commands messages."""

    def __init__(self, bootstrap_servers: str, topic: str, run_id: str) -> None:
        from confluent_kafka import Consumer

        self._topic = topic
        self._run_id = run_id
        self._consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": f"runner-{run_id}-{int(time.time() * 1000)}",
                "auto.offset.reset": "latest",
                "enable.auto.commit": False,
            }
        )
        self._consumer.subscribe([topic])
        # Wait briefly for initial partition assignment so latest offset is anchored before step 1.
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            self._consumer.poll(0.05)
            if self._consumer.assignment():
                break

    def poll_commands(self, max_batch: int = 50) -> list[dict]:
        """Drain currently buffered commands without blocking the simulation step."""
        messages = self._consumer.consume(num_messages=max_batch, timeout=0.0)
        commands: list[dict] = []
        for msg in messages:
            if msg is None:
                continue
            if msg.error():
                print(f"[kafka] command consumer error on {self._topic}: {msg.error()}", flush=True)
                continue
            raw_value = msg.value()
            if raw_value is None:
                continue
            try:
                payload = json.loads(raw_value.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                print(f"[kafka] ignoring malformed command JSON: {exc}", flush=True)
                continue
            if not isinstance(payload, dict):
                continue
            if payload.get("run_id") != self._run_id:
                continue
            commands.append(payload)
        return commands

    def close(self) -> None:
        self._consumer.close()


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
    mode: str,
    args: argparse.Namespace,
) -> tuple[str | None, str | None, str | None, str | None]:
    """Resolve Kafka bootstrap and topic names from CLI, env, or .env."""
    if args.no_kafka:
        return None, None, None, None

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

    topic_raw = args.topic_raw or os.getenv("TOPIC_TRAFFIC_RAW")
    topic_events = args.topic_events or os.getenv("TOPIC_SIGNAL_EVENTS")
    topic_commands = args.topic_commands or os.getenv("TOPIC_SIGNAL_COMMANDS")

    missing = []
    if not bootstrap:
        missing.append("KAFKA_BOOTSTRAP (or KAFKA_EXTERNAL_PORT)")
    if not topic_raw:
        missing.append("TOPIC_TRAFFIC_RAW")
    if not topic_events:
        missing.append("TOPIC_SIGNAL_EVENTS")
    if mode == "adaptive" and not topic_commands:
        missing.append("TOPIC_SIGNAL_COMMANDS")
    if missing:
        raise RuntimeError(
            "Missing Kafka setting(s): "
            + ", ".join(missing)
            + ". Copy .env.example to .env, set them in the environment, or pass --no-kafka."
        )
    return bootstrap, topic_raw, topic_commands, topic_events


def resolve_run_settings(
    sim_yaml: dict,
    args: argparse.Namespace,
) -> RunSettings:
    """Resolve scenario, seed, mode, pacing, and Kafka settings from CLI, env, and config."""
    sim_cfg = sim_yaml["simulation"]
    telemetry_cfg = sim_yaml["telemetry"]
    kafka_cfg = sim_yaml.get("kafka", {})

    scenario = (
        args.scenario
        or os.getenv("SIM_SCENARIO")
        or sim_cfg["default_scenario"]
    ).upper()
    seed = int(
        args.seed
        if args.seed is not None
        else os.getenv("SIM_SEED") or sim_cfg["default_seed"]
    )
    mode = (
        args.mode
        or os.getenv("SIM_MODE")
        or sim_cfg["default_mode"]
    ).lower()
    speed_factor = float(
        args.speed_factor
        if args.speed_factor is not None
        else os.getenv("SIM_SPEED_FACTOR") or sim_cfg["speed_factor"]
    )

    allowed_scenarios = {item.upper() for item in sim_cfg["scenarios"]}
    allowed_seeds = {int(item) for item in sim_cfg["seeds"]}
    allowed_modes = {item.lower() for item in sim_cfg["modes"]}
    if scenario not in allowed_scenarios:
        raise ValueError(f"Unsupported scenario {scenario!r}; expected one of {sorted(allowed_scenarios)}")
    if seed not in allowed_seeds:
        raise ValueError(f"Unsupported seed {seed!r}; expected one of {sorted(allowed_seeds)}")
    if mode not in allowed_modes:
        raise ValueError(f"Unsupported mode {mode!r}; expected one of {sorted(allowed_modes)}")
    if speed_factor < 0:
        raise ValueError(f"speed_factor must be >= 0, got {speed_factor}")

    raw_tag = getattr(args, "run_tag", None)
    if raw_tag is None:
        raw_tag = os.getenv("SIM_RUN_TAG")
    run_id = f"{scenario.lower()}_{mode}_{seed}"
    if raw_tag:
        tag = (
            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
            if raw_tag.strip().lower() == "auto"
            else raw_tag.strip()
        )
        if not re.fullmatch(r"[A-Za-z0-9_.:-]+", tag):
            raise ValueError(f"Invalid run tag {tag!r}; allowed characters: A-Za-z0-9_.:-")
        run_id = f"{run_id}_{tag}"
        if len(run_id) > 64:
            raise ValueError(f"run_id {run_id!r} exceeds 64-character ClickHouse/Grafana limit")
    sumocfg_name = sim_cfg["sumocfg_pattern"].format(scenario=scenario.lower(), seed=seed)
    sumocfg_path = ROOT / sim_cfg["sumocfg_dir"] / sumocfg_name
    plans_path = ROOT / sim_cfg["plans_file"]
    output_dir = ROOT / sim_cfg["results_dir"] / run_id
    if not sumocfg_path.is_file():
        raise FileNotFoundError(f"SUMO config not found: {sumocfg_path}")
    if not plans_path.is_file():
        raise FileNotFoundError(f"Signal plans file not found: {plans_path}")

    kafka_bootstrap, topic_raw, topic_commands, topic_events = resolve_kafka_settings(
        kafka_cfg=kafka_cfg,
        mode=mode,
        args=args,
    )

    return RunSettings(
        scenario=scenario,
        seed=seed,
        mode=mode,
        run_id=run_id,
        speed_factor=speed_factor,
        step_length_seconds=float(sim_cfg["step_length_seconds"]),
        begin_seconds=int(sim_cfg["begin_seconds"]),
        duration_seconds=int(sim_cfg["duration_seconds"]),
        sample_interval_seconds=int(telemetry_cfg["raw_sample_interval_seconds"]),
        random_seed=int(sim_cfg["random_seed"]),
        sumocfg_path=sumocfg_path,
        plans_path=plans_path,
        initial_plan_id=str(sim_cfg["initial_plan_id"]),
        output_dir=output_dir,
        kafka_bootstrap=kafka_bootstrap,
        topic_raw=topic_raw,
        topic_commands=topic_commands,
        topic_events=topic_events,
    )


def build_sumo_command(settings: RunSettings, gui: bool) -> list[str]:
    """Build the SUMO CLI command writing tripinfo and summary under results/<run_id>/."""
    binary = checkBinary("sumo-gui" if gui else "sumo")
    cmd = [
        binary,
        "-c",
        str(settings.sumocfg_path),
        "--additional-files",
        str(settings.plans_path),
        "--begin",
        str(settings.begin_seconds),
        "--end",
        str(settings.duration_seconds),
        "--step-length",
        str(settings.step_length_seconds),
        "--seed",
        str(settings.random_seed),
        "--tripinfo-output",
        str(settings.output_dir / "tripinfo.xml"),
        "--summary-output",
        str(settings.output_dir / "summary.xml"),
        "--statistic-output",
        str(settings.output_dir / "stats.xml"),
        "--no-step-log",
        "true",
    ]
    if gui:
        cmd.extend(["--start", "--quit-on-end"])
    return cmd


def build_signal_event(
    run_id: str,
    junction_id: str,
    plan_id: str,
    sim_time: float,
    applied_at: int,
    source_produced_at: int | None = None,
) -> dict:
    """Build a signal.events JSON payload matching docs/sozlesme.md."""
    end_to_end_ms = (
        applied_at - int(source_produced_at)
        if source_produced_at is not None
        else None
    )
    return {
        "run_id": run_id,
        "junction_id": junction_id,
        "plan_id": plan_id,
        "sim_time": round(float(sim_time), 3),
        "applied_at": int(applied_at),
        "end_to_end_ms": end_to_end_ms,
    }


def initialize_signals(
    conn: traci.Connection,
    junctions: dict,
    settings: RunSettings,
    publisher: KafkaJsonPublisher | None,
) -> dict[str, set[str]]:
    """Set initial signal plans, cache valid program IDs, and emit startup events."""
    valid_plans: dict[str, set[str]] = {}
    for jid, cfg in junctions.items():
        tls_id = cfg["tls_id"]
        program_ids = {logic.programID for logic in conn.trafficlight.getAllProgramLogics(tls_id)}
        if settings.initial_plan_id not in program_ids:
            raise RuntimeError(
                f"Initial plan {settings.initial_plan_id!r} not found for {jid} ({tls_id})"
            )
        conn.trafficlight.setProgram(tls_id, settings.initial_plan_id)
        valid_plans[jid] = program_ids
        if publisher is not None and settings.topic_events:
            event = build_signal_event(
                run_id=settings.run_id,
                junction_id=jid,
                plan_id=settings.initial_plan_id,
                sim_time=settings.begin_seconds,
                applied_at=int(time.time() * 1000),
                source_produced_at=None,
            )
            publisher.publish(settings.topic_events, jid, event)
    return valid_plans


def apply_signal_commands(
    conn: traci.Connection,
    commands: list[dict],
    junctions: dict,
    valid_plans: dict[str, set[str]],
    settings: RunSettings,
    publisher: KafkaJsonPublisher | None,
    sim_time: float,
) -> int:
    """Apply valid signal.commands via TraCI and emit signal.events records."""
    applied_count = 0
    for cmd in commands:
        jid = cmd.get("junction_id")
        plan_id = cmd.get("plan_id")
        if jid not in junctions:
            print(f"[signal] ignoring command for unknown junction_id={jid!r}", flush=True)
            continue
        if plan_id not in valid_plans[jid]:
            print(f"[signal] ignoring unknown plan_id={plan_id!r} for {jid}", flush=True)
            continue

        conn.trafficlight.setProgram(junctions[jid]["tls_id"], plan_id)
        applied_at = int(time.time() * 1000)
        raw_source_ts = cmd.get("source_produced_at")
        source_produced_at = int(raw_source_ts) if raw_source_ts is not None else None
        event = build_signal_event(
            run_id=settings.run_id,
            junction_id=jid,
            plan_id=plan_id,
            sim_time=sim_time,
            applied_at=applied_at,
            source_produced_at=source_produced_at,
        )
        if publisher is not None and settings.topic_events:
            publisher.publish(settings.topic_events, jid, event)
        applied_count += 1
        print(
            f"[{settings.run_id} t={sim_time:.0f}s] Applied signal command: "
            f"{jid} -> {plan_id} (level={cmd.get('level')}, end_to_end_ms={event['end_to_end_ms']})",
            flush=True,
        )
    return applied_count


def cache_lane_lengths(conn: traci.Connection, junctions: dict) -> dict[str, float]:
    """Cache static incoming lane lengths once at simulation start."""
    return {
        lane_id: conn.lane.getLength(lane_id)
        for cfg in junctions.values()
        for lane_id in cfg["incoming_lanes"]
    }


def collect_junction_sample(
    conn: traci.Connection,
    run_id: str,
    junction_id: str,
    lanes: list[str],
    lane_lengths: dict[str, float],
    sim_time: float,
    seq: int,
) -> dict:
    """Collect one raw junction telemetry record matching docs/sozlesme.md."""
    queue = 0
    waiting = 0.0
    vehicle_speeds: list[float] = []
    weighted_occupancy_sum = 0.0
    total_length = 0.0

    for lane_id in lanes:
        queue += int(conn.lane.getLastStepHaltingNumber(lane_id))
        lane_len = lane_lengths[lane_id]
        total_length += lane_len
        weighted_occupancy_sum += conn.lane.getLastStepOccupancy(lane_id) * lane_len

        for vehicle_id in conn.lane.getLastStepVehicleIDs(lane_id):
            waiting += conn.vehicle.getWaitingTime(vehicle_id)
            vehicle_speeds.append(conn.vehicle.getSpeed(vehicle_id))

    if vehicle_speeds:
        speed = sum(vehicle_speeds) / len(vehicle_speeds)
    else:
        speed = sum(conn.lane.getLastStepMeanSpeed(lane_id) for lane_id in lanes) / len(lanes)

    occupancy_percent = (100.0 * weighted_occupancy_sum / total_length) if total_length > 0 else 0.0
    return {
        "run_id": run_id,
        "junction_id": junction_id,
        "sim_time": round(sim_time, 3),
        "seq": seq,
        "produced_at": int(time.time() * 1000),
        "queue": queue,
        "waiting": round(waiting, 3),
        "speed": round(speed, 3),
        "occupancy": round(occupancy_percent, 3),
    }


def pace_step(step_started: float, target_wall_seconds: float) -> None:
    """Sleep remaining step budget to maintain the configured speed_factor."""
    if target_wall_seconds <= 0:
        return
    remaining = target_wall_seconds - (time.monotonic() - step_started)
    if remaining > 0:
        time.sleep(remaining)


class JunctionStats:
    """Running totals of one junction's raw samples, reported at the end of a run."""

    def __init__(self) -> None:
        self.samples = 0
        self.queue_sum = 0.0
        self.queue_max = 0.0
        self.waiting_sum = 0.0
        self.waiting_max = 0.0
        self.speed_sum = 0.0
        self.occupancy_sum = 0.0
        self.occupancy_max = 0.0

    def add(self, record: dict) -> None:
        self.samples += 1
        self.queue_sum += record["queue"]
        self.queue_max = max(self.queue_max, record["queue"])
        self.waiting_sum += record["waiting"]
        self.waiting_max = max(self.waiting_max, record["waiting"])
        self.speed_sum += record["speed"]
        self.occupancy_sum += record["occupancy"]
        self.occupancy_max = max(self.occupancy_max, record["occupancy"])

    def summary(self) -> str:
        n = self.samples or 1
        return (
            f"samples={self.samples} "
            f"avg_queue={self.queue_sum / n:.3f} (max={int(self.queue_max)}) "
            f"avg_waiting={self.waiting_sum / n:.3f}s (max={self.waiting_max:.1f}s) "
            f"avg_speed={self.speed_sum / n:.3f}m/s "
            f"avg_occ={self.occupancy_sum / n:.3f}% (max={self.occupancy_max:.2f}%)"
        )


class SimulationLoop:
    """Advance one open SUMO run: apply signal commands, publish telemetry, and keep the pace."""

    def __init__(
        self,
        conn: traci.Connection,
        settings: RunSettings,
        junctions: dict,
        publisher: KafkaJsonPublisher | None,
        command_consumer: SignalCommandConsumer | None,
        log_interval: int,
    ) -> None:
        self._conn = conn
        self._settings = settings
        self._junctions = junctions
        self._publisher = publisher
        # Fixed runs never apply commands, even if a consumer is supplied.
        self._command_consumer = command_consumer if settings.mode == "adaptive" else None
        self._log_interval = log_interval
        self._sample_steps = max(1, round(settings.sample_interval_seconds / settings.step_length_seconds))
        self._step_wall_seconds = (
            settings.step_length_seconds / settings.speed_factor if settings.speed_factor > 0 else 0.0
        )
        self._valid_plans: dict[str, set[str]] = {}
        self._lane_lengths: dict[str, float] = {}
        self.step_count = 0
        self.message_count = 0
        self.applied_commands = 0
        self.stats = {jid: JunctionStats() for jid in junctions}

    def run(self, max_steps: int | None = None) -> None:
        self._valid_plans = initialize_signals(self._conn, self._junctions, self._settings, self._publisher)
        self._lane_lengths = cache_lane_lengths(self._conn, self._junctions)
        while self._conn.simulation.getTime() < self._settings.duration_seconds:
            if max_steps is not None and self.step_count >= max_steps:
                break
            step_started = time.monotonic()
            self._step()
            pace_step(step_started, self._step_wall_seconds)

    def _step(self) -> None:
        self._conn.simulationStep()
        self.step_count += 1
        sim_time = self._conn.simulation.getTime()
        self._apply_commands(sim_time)
        if self.step_count % self._sample_steps == 0:
            records = [self._sample(jid, sim_time) for jid in self._junctions]
            self._log_progress(sim_time, records)

    def _apply_commands(self, sim_time: float) -> None:
        commands = self._command_consumer.poll_commands() if self._command_consumer is not None else []
        if commands:
            self.applied_commands += apply_signal_commands(
                conn=self._conn,
                commands=commands,
                junctions=self._junctions,
                valid_plans=self._valid_plans,
                settings=self._settings,
                publisher=self._publisher,
                sim_time=sim_time,
            )

    def _sample(self, junction_id: str, sim_time: float) -> dict:
        """Collect, publish, and accumulate one raw record."""
        record = collect_junction_sample(
            conn=self._conn,
            run_id=self._settings.run_id,
            junction_id=junction_id,
            lanes=self._junctions[junction_id]["incoming_lanes"],
            lane_lengths=self._lane_lengths,
            sim_time=sim_time,
            seq=self.message_count,
        )
        self.message_count += 1
        if self._publisher is not None and self._settings.topic_raw:
            # Refresh produced_at at send time so end-to-end latency starts right before produce.
            record["produced_at"] = int(time.time() * 1000)
            self._publisher.publish(self._settings.topic_raw, junction_id, record)
        self.stats[junction_id].add(record)
        return record

    def _log_progress(self, sim_time: float, records: list[dict]) -> None:
        if self._log_interval <= 0 or int(sim_time) % self._log_interval != 0:
            return
        summary = " | ".join(
            f"{r['junction_id']}: q={r['queue']} w={r['waiting']:.1f}s "
            f"v={r['speed']:.1f}m/s occ={r['occupancy']:.1f}%"
            for r in records
        )
        print(f"[{self._settings.run_id} t={sim_time:.0f}s] {summary}", flush=True)


def prepare_output_dir(settings: RunSettings) -> None:
    """Create results/<run_id>/ and warn when an earlier run already used it."""
    if settings.output_dir.is_dir() and any(settings.output_dir.iterdir()):
        print(
            f"[warning] {settings.output_dir} already exists; re-using run_id={settings.run_id!r} "
            "can mix rows in ClickHouse. Pass --run-tag (or SIM_RUN_TAG=auto) for a unique run_id.",
            flush=True,
        )
    settings.output_dir.mkdir(parents=True, exist_ok=True)


def finish_run(
    settings: RunSettings,
    loop: SimulationLoop,
    publisher: KafkaJsonPublisher | None,
    run_started: float,
) -> None:
    """Flush Kafka, print the run summary, and fail when any message was not delivered."""
    kafka_summary = ""
    if publisher is not None:
        delivered, failed = publisher.close()
        kafka_summary = (
            f" commands_applied={loop.applied_commands}"
            f" kafka_delivered={delivered} kafka_failed={failed}"
        )
    wall_elapsed = time.monotonic() - run_started
    print(
        f"Completed run_id={settings.run_id} steps={loop.step_count} messages={loop.message_count}"
        f"{kafka_summary} wall={wall_elapsed:.2f}s outputs={settings.output_dir}",
        flush=True,
    )
    for jid, stats in loop.stats.items():
        print(f"  {jid}: {stats.summary()}", flush=True)
    if publisher is not None and publisher.failed:
        raise RuntimeError(f"{publisher.failed} Kafka message(s) failed delivery")


def run_simulation(
    settings: RunSettings,
    network_cfg: dict,
    publisher: KafkaJsonPublisher | None = None,
    command_consumer: SignalCommandConsumer | None = None,
    max_steps: int | None = None,
    gui: bool = False,
    log_interval: int = 300,
) -> dict[str, JunctionStats]:
    """Run SUMO via TraCI, apply signal commands in adaptive mode, and publish telemetry."""
    prepare_output_dir(settings)
    run_started = time.monotonic()
    traci.start(build_sumo_command(settings, gui=gui), label=settings.run_id)
    conn = traci.getConnection(settings.run_id)
    loop = SimulationLoop(conn, settings, network_cfg["junctions"], publisher, command_consumer, log_interval)
    try:
        loop.run(max_steps)
    finally:
        conn.close()
        if command_consumer is not None:
            command_consumer.close()
    finish_run(settings, loop, publisher, run_started)
    return loop.stats


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", help="Scenario code from config/simulation.yaml (e.g. S1, S2, S3)")
    parser.add_argument("--seed", type=int, help="Scenario seed from config/simulation.yaml")
    parser.add_argument("--mode", help="Control mode from config/simulation.yaml (fixed or adaptive)")
    parser.add_argument(
        "--run-tag",
        help="Optional suffix for run_id (e.g. 'auto' for UTC timestamp) to avoid ClickHouse collisions on re-runs",
    )
    parser.add_argument("--speed-factor", type=float, help="Override simulation.speed_factor (0 disables sleep)")
    parser.add_argument("--kafka-bootstrap", help="Override Kafka bootstrap servers (else env/.env)")
    parser.add_argument("--topic-raw", help="Override raw telemetry topic name (else env/.env)")
    parser.add_argument("--topic-commands", help="Override signal commands topic name (else env/.env)")
    parser.add_argument("--topic-events", help="Override signal events topic name (else env/.env)")
    parser.add_argument("--no-kafka", action="store_true", help="Run simulation without publishing/consuming Kafka")
    parser.add_argument("--max-steps", type=int, help="Optional step limit for quick smoke tests")
    parser.add_argument("--log-interval", type=int, default=300, help="Log telemetry every N sim seconds (0 disables)")
    parser.add_argument("--gui", action="store_true", help="Run with sumo-gui instead of headless sumo")
    return parser.parse_args()


def main() -> int:
    load_env_file(ENV_FILE)
    args = parse_args()
    sim_yaml = load_yaml(SIMULATION_CONFIG)
    network_cfg = load_yaml(NETWORK_CONFIG)
    settings = resolve_run_settings(sim_yaml=sim_yaml, args=args)

    publisher: KafkaJsonPublisher | None = None
    command_consumer: SignalCommandConsumer | None = None
    if settings.kafka_bootstrap:
        publisher = KafkaJsonPublisher(
            bootstrap_servers=settings.kafka_bootstrap,
            client_id=settings.run_id,
        )
        if settings.mode == "adaptive" and settings.topic_commands:
            command_consumer = SignalCommandConsumer(
                bootstrap_servers=settings.kafka_bootstrap,
                topic=settings.topic_commands,
                run_id=settings.run_id,
            )
        print(
            f"Kafka configured: bootstrap={settings.kafka_bootstrap} raw={settings.topic_raw} "
            f"commands={settings.topic_commands if settings.mode == 'adaptive' else 'disabled(fixed)'} "
            f"events={settings.topic_events}",
            flush=True,
        )

    run_simulation(
        settings=settings,
        network_cfg=network_cfg,
        publisher=publisher,
        command_consumer=command_consumer,
        max_steps=args.max_steps,
        gui=args.gui,
        log_interval=args.log_interval,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
