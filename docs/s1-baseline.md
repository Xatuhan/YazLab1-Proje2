# S1 baseline run (2026-12-07)

## Run setup

- SUMO: 1.29.0
- Network: `simulation/pendik_osm/osm_project.net.xml.gz`
- Demand: S1 seeds 1, 2, and 3; 1800-second runs at a 1-second step
- Queue sampling: SUMO `--queue-output`, 60-second period
- Queue lanes: K1 `-213268566#1_0` (Künye Sokak); K2 `213268474#1_0` (Bekçi Sokak)
- Values below use 30 queue-output samples per seed. Missing lane entries count as zero. `queueing_time` is recorded as emitted by SUMO, in seconds.

## Side-road baseline

| Seed | K1 mean queue (m) | K1 max queue (m) | K1 mean queueing_time (s) | K1 max queueing_time (s) | K2 mean queue (m) | K2 max queue (m) | K2 mean queueing_time (s) | K2 max queueing_time (s) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0.40 | 6.00 | 0.47 | 10 | 0.40 | 13.55 | 0.57 | 14 |
| 2 | 0.20 | 6.00 | 0.20 | 6 | 0.85 | 13.50 | 0.60 | 12 |
| 3 | 0.40 | 6.00 | 0.50 | 8 | 0.80 | 6.01 | 0.50 | 6 |

## GUI check

Opened `s1_seed1.sumocfg` in SUMO GUI. The network and route file loaded, and the run reached the configured end without a route error. The whole network was visible; this pass did not clearly resolve individual moving vehicles at K1–K3, so the close-up visual check remains outstanding.

## Notes

- Queue and queueing-time values are low in this baseline. Use them as S1 reference measurements before choosing S3 congestion thresholds.
- These queue-output `queueing_time` values are SUMO's lane queue measurements. Do not treat them as the Kafka contract's published `waiting` metric until the producer calculation is wired and compared.
- Raw queue XML files are generated under ignored `results/s1/`; the summary here is the tracked record.
