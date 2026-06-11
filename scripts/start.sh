#!/bin/bash
# One-command startup script for the Real-Time Fraud Detection System
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$SCRIPT_DIR"

echo "=== Real-Time Fraud Detection System ==="
echo "Working directory: $SCRIPT_DIR"
echo ""

# Build images if not already built
echo "[1/4] Building Docker images..."
docker compose build

# Train ML model if model.pkl does not exist
if [ ! -f "ml_model/model.pkl" ]; then
  echo "[2/4] Training XGBoost model..."
  docker run --rm \
    -v "$(pwd)/ml_model:/app/ml_model" \
    -v "$(pwd)/docs:/app/docs" \
    fraud-spark:latest \
    python3 /app/ml_model/train_model.py
else
  echo "[2/4] ML model already exists, skipping training."
fi

# Start all services
echo "[3/4] Starting all services..."
docker compose up -d

# Wait for dashboard to be reachable
echo "[4/4] Waiting for services to be ready..."
for i in $(seq 1 30); do
  if curl -sf http://localhost:8501 > /dev/null 2>&1; then
    break
  fi
  printf "."
  sleep 2
done
echo ""

echo ""
echo "=== System Ready ==="
echo "  Spark UI:  http://localhost:8080"
echo "  Dashboard: http://localhost:8501"
echo "  Kafka:     localhost:9092"
echo ""
echo "View logs:       docker compose logs -f"
echo "Stop system:     docker compose down"
echo ""
