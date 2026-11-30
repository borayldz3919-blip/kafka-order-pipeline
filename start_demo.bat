@echo off
REM One-click start on Windows: Kafka cluster + web demo panel.
cd /d "%~dp0"

echo.
echo [1/4] Starting Kafka (3 brokers) and Kafka UI...
docker compose up -d
if errorlevel 1 (
  echo.
  echo Docker is not running. Open Docker Desktop, wait for "Engine running", then try again.
  pause
  exit /b 1
)

echo.
echo [2/4] Preparing Python environment...
if not exist ".venv\Scripts\python.exe" (
  py -m venv .venv || python -m venv .venv
)
call .venv\Scripts\activate
pip install -q -r requirements.txt

echo.
echo [3/4] Waiting for the brokers and creating the topic...
:wait
python -m scripts.setup_topics >nul 2>&1
if errorlevel 1 (
  timeout /t 5 /nobreak >nul
  goto wait
)
python -m scripts.setup_topics

echo.
echo [4/4] Opening the demo panel...  (close this window or press Ctrl+C to stop it)
start "" http://localhost:5000
python -m dashboard.app
