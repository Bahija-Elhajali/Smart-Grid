
@echo off
title SMART GRID - Run Pipeline
cd /d "%~dp0"
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0RUN_PIPELINE.ps1"
pause
