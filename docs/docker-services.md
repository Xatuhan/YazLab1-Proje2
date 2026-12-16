# Docker Services and Control Mode (`runner` & `decision`)

## Service definitions for `docker-compose.yml`

After merging `dev-b` and `feature/a-simulation` into `main`, add the `decision` and `runner` services below to `docker-compose.yml` (with build context `.`, matching the `kafka`, `kafka-init`, and `spark` conventions):

```yaml
  # Threshold-based decision service: reads traffic.metrics, emits signal.commands in adaptive mode.
  decision:
    build:
      context: .
      dockerfile: decision/Dockerfile
    image: yazlab-trafik/decision:py3.12
    mem_limit: 512m
    cpus: 1
    depends_on:
      kafka-init:
        condition: service_completed_successfully
    environment:
      KAFKA_BOOTSTRAP: kafka:9092
      TOPIC_TRAFFIC_METRICS: ${TOPIC_TRAFFIC_METRICS:?.env eksik}
      TOPIC_SIGNAL_COMMANDS: ${TOPIC_SIGNAL_COMMANDS:?.env eksik}
      DECISION_GROUP_ID: ${DECISION_GROUP_ID:-decision-service}
      DECISION_MODE: ${DECISION_MODE:-}
    volumes:
      - ./config:/app/config:ro
    restart: unless-stopped

  # Headless SUMO + TraCI runner: publishes traffic.raw and signal.events, applies signal.commands in adaptive mode.
  runner:
    build:
      context: .
      dockerfile: simulation/Dockerfile
    image: yazlab-trafik/runner:sumo1.29
    mem_limit: 1536m
    cpus: 2
    depends_on:
      kafka-init:
        condition: service_completed_successfully
    environment:
      KAFKA_BOOTSTRAP: kafka:9092
      TOPIC_TRAFFIC_RAW: ${TOPIC_TRAFFIC_RAW:?.env eksik}
      TOPIC_SIGNAL_COMMANDS: ${TOPIC_SIGNAL_COMMANDS:?.env eksik}
      TOPIC_SIGNAL_EVENTS: ${TOPIC_SIGNAL_EVENTS:?.env eksik}
      SIM_SCENARIO: ${SIM_SCENARIO:-S1}
      SIM_SEED: ${SIM_SEED:-1}
      SIM_MODE: ${SIM_MODE:-fixed}
      SIM_SPEED_FACTOR: ${SIM_SPEED_FACTOR:-5}
    volumes:
      - ./config:/app/config:ro
      - ./results:/app/results
    restart: "no"
```

## Notes

- **Layer separation:** `decision/Dockerfile` installs only `confluent-kafka` and `PyYAML` (no `eclipse-sumo` or `traci`).
- **Volume mounts:** `./results:/app/results` is required on `runner` both to read `results/s1/s1_seed*.rou.xml` and to persist `results/<run_id>/tripinfo.xml`, `summary.xml`, and `stats.xml` on the host.
- **Control mode separation:**
  - `fixed`: `runner` does not subscribe to or apply `signal.commands` (only emits startup `normal` events with `end_to_end_ms: null`), and `decision` parses `_fixed_` from `run_id` (`s2_fixed_1`) and emits zero commands while keeping the telemetry pipeline identical.
  - `adaptive`: `decision` emits `signal.commands` when thresholds trigger and `runner` applies them via TraCI and records `end_to_end_ms`.

## Verification commands (when Docker Desktop is running)

```powershell
# 1. Build images and verify SUMO inside the Linux image
docker compose build decision runner
docker compose run --rm --no-deps runner sumo --version

# 2. Start core stack + decision service
docker compose up -d kafka kafka-init clickhouse clickhouse-init grafana spark decision

# 3. Run the same scenario in fixed and adaptive modes (run_id: s2_fixed_1 vs s2_adaptive_1)
docker compose run --rm -e SIM_SCENARIO=S2 -e SIM_SEED=1 -e SIM_MODE=fixed runner
docker compose run --rm -e SIM_SCENARIO=S2 -e SIM_SEED=1 -e SIM_MODE=adaptive runner
```
