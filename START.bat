@echo off
cd /d "%~dp0"
title SMART GRID - Automatic Deployment
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0START.ps1"
pause