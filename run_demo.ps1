# Run the full User Signup Event Pipeline demo on Windows

Write-Host "Starting Kafka..."
docker compose up -d
Start-Sleep -Seconds 15

Write-Host "Running pipeline demo..."
.\.venv\Scripts\python -m src.main

Write-Host "Demo complete. Stopping Kafka..."
docker compose down
