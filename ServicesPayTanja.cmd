@echo off
cd /d "%~dp0"
python -B -u -m suite.live_server --services
pause
