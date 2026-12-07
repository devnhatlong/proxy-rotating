@echo off
cd /d "%~dp0"
python rotator.py serve --mode time --interval 120
pause
