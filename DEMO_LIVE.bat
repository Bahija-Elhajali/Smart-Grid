
@echo off
title SMART GRID - Live Demonstration
cd /d "%~dp0"

powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0DEMO_LIVE.ps1"

if errorlevel 1 (
    echo.
    echo LIVE DEMONSTRATION FAILED
)

pause
