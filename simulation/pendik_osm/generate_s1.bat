@echo off
setlocal
pushd "%~dp0..\.."

python scripts\generate_s1.py %*
if errorlevel 1 (
    echo Failed to generate S1 demand files.
    popd
    exit /b 1
)

echo Focused S1 demands written to simulation\demand.
popd
