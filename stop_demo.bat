@echo off
REM Stops the Kafka cluster. Add -v to also delete all Kafka data: docker compose down -v
cd /d "%~dp0"
docker compose down
pause
