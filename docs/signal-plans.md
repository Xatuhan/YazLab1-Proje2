# Signal plans (`K1`–`K3`, 2026-12-09)

## Design rules

- Defined in `simulation/net/plans.add.xml` for all three signalized junctions mapped in `config/network.yaml`.
- All plans use `type="static"` and keep the exact phase order and signal `state` strings generated in `simulation/pendik_osm/osm_project.net.xml.gz`.
- Only phase durations differ across `normal`, `anayol`, and `yanyol`; every plan preserves a **90-second** cycle and **6-second** clearance intervals.
- `normal` is the fixed-time baseline (using `netconvert`'s nominal phase durations) and is placed last per junction so SUMO activates it at `t = 0` when `plans.add.xml` is loaded.

## Phase durations (seconds)

### K1 (`cluster_13158426526_13158426543_1842915369_2229990893`)

| Phase | State | Role | `normal` | `anayol` | `yanyol` |
|---:|---|---|---:|---:|---:|
| 0 | `rrrGGGgGGrr` | Sahil Bulvarı mainline green | 33 | 49 | 18 |
| 1 | `rrryyyyGGrr` | Mainline transition/clearance | 6 | 6 | 6 |
| 2 | `rrrrrrrGGGG` | Sahil Bulvarı eastbound + left turn green | 6 | 8 | 6 |
| 3 | `rrrrrrryyyy` | Mainline clearance | 6 | 6 | 6 |
| 4 | `GGgGrrrrrrr` | Künye Sokak side-road green | 33 | 15 | 48 |
| 5 | `yyyGrrrrrrr` | Side-road clearance | 6 | 6 | 6 |

### K2 (`cluster_13158426525_13158426532_13158426556_1842915393_#1more`)

| Phase | State | Role | `normal` | `anayol` | `yanyol` |
|---:|---|---|---:|---:|---:|
| 0 | `rrGGgGG` | Sahil Bulvarı mainline green | 39 | 58 | 24 |
| 1 | `rryyyyy` | Mainline clearance | 6 | 6 | 6 |
| 2 | `GGrrrrr` | Bekçi Sokak side-road green | 39 | 20 | 54 |
| 3 | `yyrrrrr` | Side-road clearance | 6 | 6 | 6 |

### K3 (`joinedS_13158426553_cluster_13158426529_13158426538_1842915337_2229990796_#1more`)

| Phase | State | Role | `normal` | `anayol` | `yanyol` |
|---:|---|---|---:|---:|---:|
| 0 | `GGGGGrrGGGgg` | Sahil Bulvarı mainline green | 39 | 58 | 24 |
| 1 | `GGGGGrrGyyyy` | Mainline clearance | 6 | 6 | 6 |
| 2 | `GGGGGGgGrrrr` | Side/service approach green | 39 | 20 | 54 |
| 3 | `GGGGGyyGrrrr` | Side-road clearance | 6 | 6 | 6 |

## TraCI verification

Run from the repository root (with `.venv` or SUMO Python):

```bat
python scripts\test_signal_plans.py
```

By default this starts `sumo-gui` with `simulation/pendik_osm/s2_seed1.sumocfg` and `simulation/net/plans.add.xml`, advances 200 steps, switches `K1` to `anayol` via `traci.trafficlight.setProgram`, and verifies the active program and phase durations. Use `--headless` to run with `sumo` instead of `sumo-gui`.
