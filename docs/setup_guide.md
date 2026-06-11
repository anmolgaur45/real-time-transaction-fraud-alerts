# Setup Guide

## Windows + Docker Desktop (WSL 2) Setup

### 1. System Requirements

| Resource | Minimum | Recommended |
|----------|---------|-------------|
| RAM | 12 GB (Docker allocation) | 16 GB |
| CPU | 4 cores | 6 cores |
| Disk | 10 GB free | 20 GB free |
| OS | Windows 10 22H2+ | Windows 11 |

### 2. Docker Desktop Configuration

1. Open Docker Desktop → Settings → General: enable "Use WSL 2 based engine"
2. Settings → Resources → Advanced: set Memory to 12288 MB (12 GB), CPUs to 4
3. Settings → Resources → WSL Integration: toggle on your WSL distro
4. Click "Apply & Restart"

### 3. Check Port Availability

```powershell
netstat -ano | findstr ":9092"
netstat -ano | findstr ":8080"
netstat -ano | findstr ":8501"
```

If any port is in use, identify the PID from the last column and kill it:
```powershell
taskkill /PID <pid> /F
```

### 4. One-Command Startup

```powershell
# Windows PowerShell
.\scripts\start.ps1
```

```bash
# bash / WSL
./scripts/start.sh
```

This builds the images, trains the XGBoost model if `ml_model/model.pkl` is missing
(also regenerating `docs/model_evaluation.md`), starts all services, and waits for
the dashboard to respond.

### 5. Manual Startup (alternative)

```bash
docker compose build

# Train the model (only needed if ml_model/model.pkl is missing)
docker run --rm -v "$(pwd)/ml_model:/app/ml_model" -v "$(pwd)/docs:/app/docs" \
  fraud-spark:latest python3 /app/ml_model/train_model.py

docker compose up -d
```

Services start in dependency order:
1. `kafka` (KRaft broker, ~15s to healthy)
2. `kafka-init` (creates `transactions`, `fraud-alerts`, `txn-metrics`, exits)
3. `spark-master` (UI at :8080, ~15s to healthy)
4. `spark-worker`, `generator`, `dashboard`
5. `spark-submit` (5 streaming queries)

### 6. Verify

```bash
docker compose ps
# All services "Up" (kafka shows "healthy")
```

Open:
- Spark UI: http://localhost:8080 (5 named streaming queries)
- Dashboard: http://localhost:8501

### 7. Configuration

All tunables live in `.env` and flow through `docker-compose.yml`:

| Variable | Default |
|---|---|
| `TXN_RATE` | 20 |
| `FRAUD_RATE` | 0.03 |
| `FRAUD_SCORE_THRESHOLD` | 0.40 |
| `VELOCITY_THRESHOLD` | 10 |
| `AMOUNT_MULTIPLIER` | 3 |
| `HIGH_VALUE_THRESHOLD` | 10000 |
| `SPARK_WORKER_MEMORY` | 4G |
| `SPARK_WORKER_CORES` | 2 |

Edit `.env`, then `docker compose up -d` to apply.

### 8. Running the Tests

```bash
pip install -r ml_model/requirements.txt -r requirements-dev.txt
pytest          # 54 unit tests
ruff check .    # lint
```

The same checks run in GitHub Actions on every push.

---

## Troubleshooting

### Kafka won't start
```bash
docker compose logs kafka | tail -20
```
Check for a port 9092 conflict or insufficient memory.

### Spark submit keeps restarting
```bash
docker compose logs spark-submit | tail -30
```
Common causes:
- Kafka not yet healthy when spark-submit started (wait and retry)
- Checkpoint corruption: `rm -rf output/checkpoints && docker compose restart spark-submit`

### Dashboard shows "Waiting for data"
The dashboard polls the `fraud-alerts` and `txn-metrics` topics. Metrics appear
within ~10 seconds of the Spark job's first batch; alerts appear once a fraud
scenario fires. To force alerts quickly, set `FRAUD_RATE=0.2` in `.env` and
`docker compose up -d generator`.

### Out of memory errors
Reduce worker memory in `.env`:
```
SPARK_WORKER_MEMORY=2G
```
Then apply: `docker compose up -d --force-recreate spark-worker`
