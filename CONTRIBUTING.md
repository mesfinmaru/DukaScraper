# Contributing to Duka Scraper

## Development Workflow

This guide covers the repository's local setup and the same checks used by CI. Submit changes through a pull request.

### 1. Setup Your Environment

If this is your first time, install Docker with Compose v2 and run the setup script for your operating system. The script creates `.env` from `.env.example` when needed and starts the application services in Docker.

- **Windows (PowerShell):** `.\scripts\setup\setup.ps1`
- **Linux/macOS:** `./scripts\setup\setup.sh`

### 2. Run the UI locally

```bash
npm ci --prefix ui
npm --prefix ui run dev -- --host 0.0.0.0
```

To run the API outside Docker, install Python dependencies with `python -m pip install -r requirements.txt` and start it with `python -m uvicorn app.main:app --reload --host 0.0.0.0 --port 8000`.

### 3. Test and lint

Install the development dependencies, then run the Python checks and UI checks used by CI:

```bash
python -m pip install -r requirements.txt
python -m pip install ".[dev]"
python -m ruff check .
python -m ruff format --check .
python -m pytest tests/ -q
npm ci --prefix ui
npm --prefix ui run lint
npm --prefix ui run build
```

Tests are organized by scope under `tests/unit/`, `tests/integration/`, `tests/system/`, and `tests/performance/`. To run one group, pass its path to pytest, for example `python -m pytest tests/unit/ -q`.

## UI screenshots

Keep application screenshots in `docs/screenshots/` and add each capture to [the screenshot gallery](docs/screenshots/README.md). Before publishing, remove personal information, credentials, tokens, and private hostnames from the image.

### 4. Open a Pull Request

Open a pull request against the repository's maintained integration or production branch and include the checks you ran.

## Development Dependencies

Python runtime and test dependencies are listed in `requirements.txt`; optional project development dependencies are in `pyproject.toml`. UI dependencies and scripts are defined in `ui/package.json` and locked in `ui/package-lock.json`.

## Data Contracts (Schemas)

All shared data structures, such as API schemas and Kafka message payloads, are defined as Pydantic models in `app/pipeline/schemas.py`. This file is the single source of truth for data exchange between services.

## Worker ownership (suggested)

| Worker | Folder | Kafka topic (reads → writes) |
|--------|--------|------------------------------|
| surface-worker | `workers/surface-worker/` | `crawl.requests` → `crawl.raw` |
| deep-worker | `workers/deep-worker/` | `crawl.requests` → `crawl.raw` |
| dark-worker | `workers/dark-worker/` | `crawl.requests` → `crawl.raw` |
| parser-worker | `workers/parser-worker/` | `crawl.raw` → `crawl.parsed` |
| exporter-worker | `workers/exporter-worker/` | `crawl.parsed` → `crawl.parsed` (export side effects) |
| llm-worker | `workers/llm-worker/` | `crawl.parsed` → `ClickHouse` |

## Dark worker safety

- **Off by default** (`DARK_ENABLED=false`)
- Requires explicit onion domain allowlist in `DARK_ALLOWED_DOMAINS`
- Start with: `docker compose --profile dark up -d tor dark-worker`
- Never mix dark crawl results with surface/deep without tagging `network: tor`

## Branch strategy

- `main` — production-ready
- `develop` — integration branch for the team
- `feature/*` — your work branches
