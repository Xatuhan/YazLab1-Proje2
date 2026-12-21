@echo off
setlocal
pushd "%~dp0..\.."

if not defined SUMO_HOME (
    echo SUMO_HOME is not set.
    popd
    exit /b 1
)

python scripts\generate_scenarios.py
if errorlevel 1 (
    echo Failed to generate S2/S3 demand and configuration files.
    popd
    exit /b 1
)

echo S2/S3 flow files and six seeded SUMO configurations are ready.
popd
