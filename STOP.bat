
@echo off
title SMART GRID - Shutdown
cd /d "%~dp0"
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0STOP.ps1"
pause
