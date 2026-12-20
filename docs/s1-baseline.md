# S1 baseline run (2026-12-07)

## Run setup

- SUMO: 1.29.0
- Network: `simulation/pendik_osm/osm_project.net.xml.gz` (full network retained)
- Demand: three `randomTrips` runs, seeds 1–3; 143 valid vehicles per seed
- Demand endpoint pool: passenger edges within 250 m of the configured K1–K3 signal approaches; connecting streets remain available. The full network is still used for route finding.
- Run length: 1800 seconds; simulation step: 1 second
- Generator: `scripts/generate_s1.py` (or `simulation/pendik_osm/generate_s1.bat` on Windows), writing tracked routes to `simulation/demand/s1_seed{1..3}.rou.xml`

The generator reports some unreachable directed edge pairs and discards those candidate trips. The generated route files contain no invalid routes. Re-running the generator produced byte-equivalent vehicle route lists for all three seeds; all endpoints were within the focused edge pools, and the three seeds differed from one another.

## Side-road telemetry

Measured every simulation second on K1 lane `-213268566#1_0` (Künye Sokak) and K2 lane `213268474#1_0` (Bekçi Sokak). `queue` is the number of halting vehicles from `lane.getLastStepHaltingNumber`. `waiting` is the sum, in seconds, of `vehicle.getWaitingTime` for vehicles currently on that side-road lane. The table reports the time mean and peak of each raw value over 1800 samples. This defines the open contract field `waiting` as a per-lane total at each sample; `traffic.metrics.avg_waiting` can then average those raw samples over its window.

| Seed | Junction | Mean queue (vehicles) | Peak queue (vehicles) | Mean waiting sum (s) | Peak waiting sum (s) |
|---:|:---:|---:|---:|---:|---:|
| 1 | K1 | 0.062 | 1 | 1.099 | 37 |
| 1 | K2 | 0.125 | 2 | 0.946 | 34 |
| 2 | K1 | 0.060 | 2 | 0.626 | 46 |
| 2 | K2 | 0.079 | 1 | 0.488 | 19 |
| 3 | K1 | 0.070 | 1 | 1.223 | 38 |
| 3 | K2 | 0.099 | 2 | 0.767 | 21 |

Use this as the S1 reference when selecting S3 thresholds. These are side-road-only values; the Kafka `queue` field for a complete junction still sums all of that junction's incoming lanes.

## GUI check

`s1_seed1.sumocfg` loaded in SUMO GUI and reached the configured end at 1799 seconds without a route error. `osm.view.xml` opens centered on the K1–K3 area. At a close zoom, consecutive GUI frames showed vehicles moving on the corridor and near its signalized junctions; no route error appeared in the GUI log.

## Re-running

From the repository root, run `python scripts/generate_s1.py` (or `simulation/pendik_osm/generate_s1.bat` on Windows). To refresh the side-road measurements, run `python scripts/measure_s1_side_roads.py` from the repository root.
