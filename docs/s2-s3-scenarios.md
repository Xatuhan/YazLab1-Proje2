# S2 and S3 scenarios (2026-12-08)

## Shared setup

- Network: the full `simulation/pendik_osm/osm_project.net.xml.gz` network; no cropping.
- Duration: 1800 seconds; step length: 1 second.
- Baseline: the matching S1 route file for each seed (1, 2, 3).
- Added demand window: 600–1200 seconds.
- Each scenario flow uses `veh_passenger`, defined in the S1 routes.
- The scenario routes are explicitly configured in `config/scenarios.yaml` and validated against the SUMO network by `scripts/generate_scenarios.py`.

## S2: Sahil Bulvarı mainline flow

Adds one eastbound route from K1 through K2 and K3, at one vehicle every 2 seconds (1800 vehicles/hour during the 10-minute window; 300 generated departures). Period 1 second was tried first but caused a teleport on one seed, so period 2 seconds is the stable setting used here.

All three seed configurations loaded and ended at 1800 seconds without route warnings or teleports. The K2 all-incoming queue mean was 4.112, 4.267, and 3.479 vehicles for seeds 1–3, with peak 22 in each. K1 and K3 also had elevated queues, consistent with the added flow crossing the corridor.

## S3: Bekçi Sokak inflow at K2

Adds a route from Bekçi Sokak into K2, then onto Sahil Bulvarı, at one vehicle every 2 seconds (1800 vehicles/hour during the 10-minute window; 300 generated departures). The route ends on the mainline after the side-road junction; no artificial signal or lane closure is added.

All three seed configurations loaded and ended at 1800 seconds without route warnings or teleports. K2's Bekçi Sokak lane (`213268474#1_0`) had a mean queue of 0.672, 0.599, and 0.607 vehicles and a peak of 3 for all seeds. S1 baseline means on that lane were 0.125, 0.079, and 0.099, with peaks 2, 1, and 2. K1 and K3 remained low, so the change is localized to K2. A 3-second period was too mild and was replaced with the 2-second setting.

## Queue and waiting definition

`queue` is the count of halting vehicles sampled each second. `waiting` is the sum, in seconds, of each vehicle's current `getWaitingTime()` while it is on the measured lane. CSV files report temporal means and peaks across 1800 samples. This is a raw per-lane total at each sample, consistent with the S1 baseline measurement method.

## GUI check

- `s3_seed1.sumocfg`: Loaded in SUMO-GUI and ran to `1799` seconds without route errors or teleports. Before the added demand window (`t=550`), Bekçi Sokak (`213268474#1_0`) was clear. During the window (`t=700`, `t=850`, `t=1050`), vehicles queued on `213268474#1_0` (up to 3 halting vehicles on the 21.89 m approach), spilled back along the upstream side-road feeder edges (`213268474#0`, `-860709483#0`, `-653978200#0`, `213280366#2`), and discharged onto Sahil Bulvarı (`880759187#0`) on K2's side-road green phase (`GGrrrrr`). Under fixed-time signal timing, a side-road backlog remained at `t=1799`.
- `s2_seed1.sumocfg`: Loaded in SUMO-GUI and verified during the demand window (`t=900`, `t=1100`). Eastbound Sahil Bulvarı platoons formed across K1–K2–K3, stopping at red on K2's eastbound approach (`173490327#4`, predominantly in the left lane) and clearing on green while Bekçi Sokak remained unaffected.

## Regenerate and run

From the repository root, activate `.venv` and run `simulation/pendik_osm/build_scenarios.bat`. This regenerates both flow files and all six seeded SUMO configurations. Run one scenario in SUMO-GUI with:

```bat
sumo-gui -c simulation\pendik_osm\s2_seed1.sumocfg
sumo-gui -c simulation\pendik_osm\s3_seed1.sumocfg
```

Measure all seeds with:

```bat
python scripts\measure_scenario_queues.py --scenario S2
python scripts\measure_scenario_queues.py --scenario S3
```

The generated queue/waiting CSVs are under ignored `results/s2` and `results/s3` directories. Headless runs, telemetry, and SUMO-GUI visual checks for S2 and S3 are complete.
