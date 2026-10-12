# Quickstart

## Prerequisites

- Docker Engine or Docker Desktop with Docker Compose v2
- Git
- Node.js and npm only when running the UI outside Docker

## Start the stack

From the repository root, run the script for your platform. It creates `.env` from `.env.example` if needed, builds the images, and starts the services.

Windows PowerShell:

```powershell
.\scripts\setup\setup.ps1
```

Linux, macOS, WSL, or Git Bash:

```bash
./scripts/setup/setup.sh
```

For manual startup, create `.env` from `.env.example`, then run `docker compose up -d --build`.
Never commit `.env`; replace development credentials and configure production secrets before deployment.

## Wait for health

```bash
docker compose ps
```

Healthy services should include: `postgres`, `kafka`, `kafka-topics-init`, `elasticsearch`, `clickhouse`, `minio`, `ollama`, `api`, `surface-worker`, `parser-worker`, `deep-worker`, and `dark-worker`.

## Pull the Ollama model

```bash
docker exec ollama ollama pull qwen2.5:14b
```

## Access URLs

- Kafka UI: http://localhost:8088
- MinIO Console: http://localhost:9001
- pgAdmin: http://localhost:5050
- Kibana: http://localhost:5601
- ClickHouse HTTP: http://localhost:8123

Credentials:
- pgAdmin: `admin@example.com` / `admin`
- MinIO: `minioadmin` / `minioadmin`

These are local development defaults only. Change them before exposing the stack to a network.

## Run the UI separately

From the repository root:

```bash
npm ci --prefix ui
npm --prefix ui run dev -- --host 0.0.0.0
```

The Vite development server prints the local URL when ready.

## Run tests

Install the Python dependencies, then run the suite from the repository root:

```bash
python -m pip install -r requirements.txt
python -m pytest tests/ -q
```

See [CONTRIBUTING.md](../../CONTRIBUTING.md) for lint, formatting, and UI build commands.
