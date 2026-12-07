@echo off
setlocal
pushd "%~dp0"

if not defined SUMO_HOME (
    echo SUMO_HOME is not set.
    popd
    exit /b 1
)

for %%I in ("%~dp0..\..\results\s1") do set "OUT_DIR=%%~fI"
if not exist "%OUT_DIR%" mkdir "%OUT_DIR%"

python "%~dp0..\..\scripts\generate_s1_focus_weights.py" --network "%~dp0osm_project.net.xml.gz" --network-config "%~dp0..\..\config\network.yaml" --output-prefix "%OUT_DIR%\s1_focus" --radius-m 250
if errorlevel 1 (
    echo Failed to create focused S1 edge weights.
    popd
    exit /b 1
)

for %%S in (1 2 3) do (
    echo Generating focused S1 seed %%S...
    python "%SUMO_HOME%\tools\randomTrips.py" -n osm_project.net.xml.gz --weights-prefix "%OUT_DIR%\s1_focus" --fringe-factor 5 --insertion-density 12 -o "%OUT_DIR%\s1_seed%%S.trips.xml" -r "%OUT_DIR%\s1_seed%%S.rou.xml" -b 0 -e 1800 --trip-attributes "departLane=\"best\"" --fringe-start-attributes "departSpeed=\"max\"" --validate --remove-loops --via-edge-types highway.motorway,highway.motorway_link,highway.trunk_link,highway.primary_link,highway.secondary_link,highway.tertiary_link --vehicle-class passenger --vclass passenger --prefix veh --min-distance 300 --min-distance.fringe 10 --allow-fringe.min-length 1000 --lanes --seed %%S
    if errorlevel 1 (
        echo Failed to generate seed %%S.
        popd
        exit /b 1
    )
)

echo Focused S1 demands written to %OUT_DIR%.
popd
